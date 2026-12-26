//! zstd compression of message bodies, with optional trained dictionaries (`WIRE.md` §14).
//!
//! A compressed entry carries `z` = `zstd` and `b` is one zstd frame. The dictionary, if any, is named
//! by the frame header and lives in the hash `<prefix>zd:{topic}` on the topic's own store.
//! Writers opt in per topic; readers need no configuration.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use zstd::bulk::{Compressor, Decompressor};
use zstd::zstd_safe;

use crate::connection::Connection;
use crate::error::{Error, Result};
use crate::wire::Keys;
use crate::wire::codec::CODEC_VERSION_COMPRESSED;

/// The value of the `z` field.
pub const ZSTD: &str = "zstd";
/// The compression level writers use.
pub const LEVEL: i32 = 3;
/// Bodies shorter than this are written plain.
pub const MIN_BODY_LEN: usize = 128;
/// The largest body a writer compresses and the largest a reader will expand.
pub const MAX_BODY_LEN: usize = 16 * 1024 * 1024;
/// How long a writer trusts the current dictionary before reading it again.
pub const REFRESH: Duration = Duration::from_secs(60);
/// The field of `zd:{topic}` naming the dictionary writers use.
pub const CURRENT_FIELD: &str = "current";

fn codec_error(what: &str, source: std::io::Error) -> Error {
    Error::transport_with(format!("zstd: {what}"), source)
}

/// The dictionary id a frame names; `None` when it was compressed without one.
#[must_use]
pub fn frame_dictionary_id(frame: &[u8]) -> Option<u32> {
    zstd_safe::get_dict_id_from_frame(frame).map(std::num::NonZeroU32::get)
}

fn is_stored_under_its_id(dictionary: &[u8], field: &str) -> bool {
    zstd_safe::get_dict_id_from_dict(dictionary).is_some_and(|id| id.to_string() == field)
}

/// A dictionary prepared for reading. Preparing one costs far more than expanding a body.
pub struct Dictionary(Mutex<Decompressor<'static>>);

impl std::fmt::Debug for Dictionary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Dictionary")
    }
}

impl Dictionary {
    /// Prepares `bytes`, as stored in `zd:{topic}`.
    ///
    /// # Errors
    /// [`Error::Transport`] when zstd refuses them.
    pub fn new(bytes: &[u8]) -> Result<Self> {
        Decompressor::with_dictionary(bytes)
            .map(|d| Self(Mutex::new(d)))
            .map_err(|e| codec_error("could not load a dictionary", e))
    }
}

/// Expands one frame. `dictionary` must be the one [`frame_dictionary_id`] names.
///
/// # Errors
/// [`Error::Transport`] for a frame that is corrupt, declares no content size, declares more than
/// [`MAX_BODY_LEN`], or does not match the dictionary.
pub fn decompress(frame: &[u8], dictionary: Option<&Dictionary>) -> Result<Bytes> {
    let size = zstd_safe::get_frame_content_size(frame)
        .ok()
        .flatten()
        .and_then(|n| usize::try_from(n).ok())
        .ok_or_else(|| Error::transport("zstd: the frame does not declare its content size"))?;
    if size > MAX_BODY_LEN {
        return Err(Error::transport(format!(
            "zstd: the frame declares {size} bytes, over the {MAX_BODY_LEN} byte limit"
        )));
    }
    let out = match dictionary {
        Some(d) => {
            d.0.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .decompress(frame, size)
        }
        None => Decompressor::new().and_then(|mut d| d.decompress(frame, size)),
    }
    .map_err(|e| codec_error("could not decompress an entry body", e))?;
    Ok(Bytes::from(out))
}

/// A writer's prepared compressor: level [`LEVEL`], with or without a dictionary.
pub struct Encoder(Mutex<Compressor<'static>>);

impl std::fmt::Debug for Encoder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Encoder")
    }
}

impl Encoder {
    /// Prepares an encoder.
    ///
    /// # Errors
    /// [`Error::Transport`] when zstd refuses the dictionary.
    pub fn new(dictionary: Option<&[u8]>) -> Result<Self> {
        match dictionary {
            Some(d) => Compressor::with_dictionary(LEVEL, d),
            None => Compressor::new(LEVEL),
        }
        .map(|c| Self(Mutex::new(c)))
        .map_err(|e| codec_error("could not create a compressor", e))
    }

    /// Compresses `body`; `None` when it should be written plain (too small, too large, or no
    /// gain).
    ///
    /// # Errors
    /// [`Error::Transport`] when zstd itself fails.
    pub fn compress(&self, body: &[u8]) -> Result<Option<Vec<u8>>> {
        if body.len() < MIN_BODY_LEN || body.len() > MAX_BODY_LEN {
            return Ok(None);
        }
        let frame = self.frame(body)?;
        Ok((frame.len() < body.len()).then_some(frame))
    }

    /// `body` as one frame, whatever its size and whether or not that is smaller.
    pub(crate) fn frame(&self, body: &[u8]) -> Result<Vec<u8>> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .compress(body)
            .map_err(|e| codec_error("could not compress an entry body", e))
    }
}

/// The bytes to write for `body`, and whether they are compressed.
pub(crate) fn encode<'a>(
    encoder: Option<&Encoder>,
    body: &'a [u8],
) -> Result<(Cow<'a, [u8]>, bool)> {
    Ok(
        match encoder.map(|e| e.compress(body)).transpose()?.flatten() {
            Some(frame) => (Cow::Owned(frame), true),
            None => (Cow::Borrowed(body), false),
        },
    )
}

/// The writer's side for one topic: keeps the topic at codec version 2 and follows the current
/// dictionary, re-reading both every [`REFRESH`].
#[derive(Debug)]
pub(crate) struct TopicCompressor {
    /// `None` for values, which have no topic version to stamp.
    meta_key: Option<String>,
    dictionaries_key: String,
    state: Mutex<Option<WriterState>>,
}

#[derive(Debug, Clone)]
struct WriterState {
    /// The `current` field the encoder was built from.
    id: Option<String>,
    encoder: Arc<Encoder>,
    loaded: Instant,
}

impl TopicCompressor {
    pub(crate) fn new(keys: &Keys, topic: &str) -> Self {
        Self {
            meta_key: Some(keys.topic_meta(topic)),
            dictionaries_key: keys.dictionaries(topic),
            state: Mutex::new(None),
        }
    }

    pub(crate) fn for_values(dictionaries_key: String) -> Self {
        Self {
            meta_key: None,
            dictionaries_key,
            state: Mutex::new(None),
        }
    }

    fn known(&self) -> Option<WriterState> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The encoder to write with. Must succeed before a compressed entry is written: the version
    /// stamp it sets is what keeps an older library off the topic.
    pub(crate) async fn encoder(&self, conn: &Connection) -> Result<Arc<Encoder>> {
        let known = self.known();
        if let Some(state) = &known
            && state.loaded.elapsed() < REFRESH
        {
            return Ok(state.encoder.clone());
        }
        let state = match (self.load(conn, known.as_ref()).await, known) {
            (Ok(state), _) => state,
            // A dictionary confirmed once stays usable: the library never deletes one.
            (Err(e), Some(state)) => {
                tracing::warn!(error = %e, key = %self.dictionaries_key, "Streams: could not refresh the compression dictionary; keeping the last one.");
                state
            }
            (Err(e), None) => return Err(e),
        };
        let encoder = state.encoder.clone();
        *self.state.lock().unwrap_or_else(PoisonError::into_inner) = Some(state);
        Ok(encoder)
    }

    async fn load(&self, conn: &Connection, known: Option<&WriterState>) -> Result<WriterState> {
        let mut shared = conn.shared();
        if let Some(meta_key) = &self.meta_key {
            let _: i64 = redis::cmd("HSET")
                .arg(meta_key)
                .arg("v")
                .arg(CODEC_VERSION_COMPRESSED)
                .query_async(&mut shared)
                .await?;
        }
        let current: Option<String> = redis::cmd("HGET")
            .arg(&self.dictionaries_key)
            .arg(CURRENT_FIELD)
            .query_async(&mut shared)
            .await?;
        let mut bytes: Option<Vec<u8>> = None;
        if let Some(id) = &current {
            bytes = redis::cmd("HGET")
                .arg(&self.dictionaries_key)
                .arg(id)
                .query_async(&mut shared)
                .await?;
            if bytes.is_none() {
                tracing::warn!(key = %self.dictionaries_key, id, "Streams: the current compression dictionary is missing; compressing without one.");
            }
            if bytes
                .as_deref()
                .is_some_and(|b| !is_stored_under_its_id(b, id))
            {
                tracing::warn!(key = %self.dictionaries_key, id, "Streams: the current compression dictionary does not carry its field name as its id; compressing without one.");
                bytes = None;
            }
        }
        let id = current.filter(|_| bytes.is_some());
        let encoder = match known {
            Some(k) if k.id == id => k.encoder.clone(),
            _ => Arc::new(Encoder::new(bytes.as_deref())?),
        };
        Ok(WriterState {
            id,
            encoder,
            loaded: Instant::now(),
        })
    }
}

/// The reader's side for one topic: dictionaries by id, fetched once.
#[derive(Debug, Clone)]
pub(crate) struct DictionaryCache {
    conn: redis::aio::ConnectionManager,
    key: String,
    known: Arc<Mutex<HashMap<u32, Arc<Dictionary>>>>,
}

impl DictionaryCache {
    pub(crate) fn new(conn: &Connection, keys: &Keys, topic: &str) -> Self {
        Self::with_key(conn, keys.dictionaries(topic))
    }

    pub(crate) fn with_key(conn: &Connection, key: String) -> Self {
        Self {
            conn: conn.shared(),
            key,
            known: Arc::default(),
        }
    }

    pub(crate) fn get(&self, id: u32) -> Option<Arc<Dictionary>> {
        self.known
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&id)
            .cloned()
    }

    /// Makes [`DictionaryCache::get`] answer for every id.
    ///
    /// # Errors
    /// [`Error::Redis`] when the read fails; [`Error::Transport`] for an id the topic does not hold.
    /// Both leave the entries undelivered.
    pub(crate) async fn ensure(&self, ids: impl IntoIterator<Item = u32>) -> Result<()> {
        for id in ids {
            if self.get(id).is_some() {
                continue;
            }
            let bytes: Option<Vec<u8>> = redis::cmd("HGET")
                .arg(&self.key)
                .arg(id)
                .query_async(&mut self.conn.clone())
                .await?;
            let Some(bytes) = bytes else {
                tracing::error!(key = %self.key, id, "Streams: a compression dictionary that is needed is not there; what was compressed with it cannot be read until it is restored.");
                return Err(Error::transport(format!(
                    "Compression dictionary {id} is not in '{}'. Entries compressed with it cannot be read.",
                    self.key
                )));
            };
            let prepared = Arc::new(Dictionary::new(&bytes)?);
            self.known
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(id, prepared);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Vec<u8> {
        br#"{"eventId":12345,"market":"win","price":2.5,"selection":"a"}"#.repeat(8)
    }

    #[test]
    fn round_trips_without_a_dictionary() {
        let body = sample();
        let frame = Encoder::new(None)
            .unwrap()
            .compress(&body)
            .unwrap()
            .unwrap();
        assert!(frame.len() < body.len());
        assert_eq!(frame_dictionary_id(&frame), None);
        assert_eq!(decompress(&frame, None).unwrap(), body);
    }

    #[test]
    fn small_and_incompressible_bodies_stay_plain() {
        let encoder = Encoder::new(None).unwrap();
        assert_eq!(encoder.compress(&[b'a'; MIN_BODY_LEN - 1]).unwrap(), None);
        let noise: Vec<u8> = (0..200u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8)
            .collect();
        assert_eq!(encoder.compress(&noise).unwrap(), None);
    }

    #[test]
    fn a_corrupt_frame_is_refused() {
        assert!(
            decompress(b"not a zstd frame", None)
                .unwrap_err()
                .is_blocking()
        );
    }
}
