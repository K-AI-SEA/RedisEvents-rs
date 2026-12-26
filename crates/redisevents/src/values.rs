//! zstd compression of ordinary Redis values: strings and hash field values (`WIRE.md` §15).
//!
//! A stored value is one zstd frame or the caller's own bytes, told apart by the zstd magic, so
//! **every write to a compressed key family must go through [`ValueCodec::encode`]**. The caller
//! keeps its own Redis commands and passes only value bytes through the codec.

use std::borrow::Cow;
use std::sync::Arc;

use serde::Deserialize;
use zstd::zstd_safe;

use crate::compression::{
    self, DictionaryCache, Encoder, MAX_BODY_LEN, TopicCompressor, frame_dictionary_id,
};
use crate::connection::Connection;
use crate::error::{Error, Result};
use crate::wire::Keys;

/// The first bytes of a zstd frame.
pub const MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];
/// Values shorter than this are stored as they are.
pub const MIN_VALUE_LEN: usize = 64;

/// What [`ValueCodec::encode`] does. It never changes what [`ValueCodec::decode`] accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ValueCompression {
    /// Values are stored as given.
    #[default]
    None,
    /// zstd, with the name's current dictionary if it has one. Every reader must decode first.
    Zstd,
}

/// The dictionaries of one name, on the store that holds its values.
#[derive(Debug)]
struct Stored {
    connection: Connection,
    writer: TopicCompressor,
    reader: DictionaryCache,
}

/// Encodes and decodes the values of one key family.
#[derive(Debug)]
pub struct ValueCodec {
    compression: ValueCompression,
    stored: Option<Stored>,
}

impl ValueCodec {
    /// A codec whose dictionaries are in `<prefix>zv:{name}`, under the prefix of
    /// [`Keys::from_env`]. `name` starts with the environment that owns the values, as a topic
    /// does. `connection` must be to the store that holds them.
    #[must_use]
    pub fn new(connection: &Connection, name: &str, compression: ValueCompression) -> Self {
        Self::with_keys(connection, &Keys::from_env(), name, compression)
    }

    /// [`ValueCodec::new`] under `keys`.
    #[must_use]
    pub fn with_keys(
        connection: &Connection,
        keys: &Keys,
        name: &str,
        compression: ValueCompression,
    ) -> Self {
        let key = keys.value_dictionaries(name);
        Self {
            compression,
            stored: Some(Stored {
                connection: connection.clone(),
                writer: TopicCompressor::for_values(key.clone()),
                reader: DictionaryCache::with_key(connection, key),
            }),
        }
    }

    /// A codec with no connection, for in-memory fakes: it compresses without a dictionary and
    /// refuses a frame that names one.
    #[must_use]
    pub fn offline(compression: ValueCompression) -> Self {
        Self {
            compression,
            stored: None,
        }
    }

    /// The bytes to store for `value`: a frame when that is smaller, otherwise `value` itself.
    /// A `value` that starts with [`MAGIC`] is always framed, under either setting, so that
    /// [`ValueCodec::decode`] can never mistake it for a frame.
    ///
    /// # Errors
    /// [`Error::Redis`] when the first read of the current dictionary fails;
    /// [`Error::Transport`] when zstd fails; [`Error::InvalidArgument`] for a value that starts
    /// with the magic and is over [`MAX_BODY_LEN`].
    pub async fn encode<'a>(&self, value: &'a [u8]) -> Result<Cow<'a, [u8]>> {
        let must_frame = value.starts_with(&MAGIC);
        if must_frame && value.len() > MAX_BODY_LEN {
            return Err(Error::invalid_argument(format!(
                "A value over {MAX_BODY_LEN} bytes cannot start with the zstd magic."
            )));
        }
        let worth_trying = self.compression == ValueCompression::Zstd
            && (MIN_VALUE_LEN..=MAX_BODY_LEN).contains(&value.len());
        if !must_frame && !worth_trying {
            return Ok(Cow::Borrowed(value));
        }
        let frame = self.encoder().await?.frame(value)?;
        Ok(if must_frame || frame.len() < value.len() {
            Cow::Owned(frame)
        } else {
            Cow::Borrowed(value)
        })
    }

    async fn encoder(&self) -> Result<Arc<Encoder>> {
        match &self.stored {
            // With compression off a frame is only an escape, and takes no dictionary.
            Some(stored) if self.compression == ValueCompression::Zstd => {
                stored.writer.encoder(&stored.connection).await
            }
            _ => Encoder::new(None).map(Arc::new),
        }
    }

    /// The value that was given to [`ValueCodec::encode`]. Bytes that do not start with
    /// [`MAGIC`] are returned as they are.
    ///
    /// An error means the value is there but cannot be read: never treat it as a missing key.
    ///
    /// # Errors
    /// [`Error::Redis`] when a dictionary cannot be read; [`Error::Transport`] for a frame that is
    /// truncated, corrupt, too large or followed by other bytes, or names a dictionary that is not
    /// there.
    pub async fn decode<'a>(&self, stored: &'a [u8]) -> Result<Cow<'a, [u8]>> {
        if !stored.starts_with(&MAGIC) {
            return Ok(Cow::Borrowed(stored));
        }
        if zstd_safe::find_frame_compressed_size(stored).ok() != Some(stored.len()) {
            return Err(Error::transport("zstd: the value is not exactly one frame"));
        }
        let dictionary = match frame_dictionary_id(stored) {
            None => None,
            Some(id) => {
                let Some(source) = &self.stored else {
                    return Err(Error::transport(format!(
                        "zstd: the value needs dictionary {id} and this codec has no connection"
                    )));
                };
                source.reader.ensure([id]).await?;
                source.reader.get(id)
            }
        };
        let value = compression::decompress(stored, dictionary.as_deref())?;
        Ok(Cow::Owned(value.into()))
    }
}
