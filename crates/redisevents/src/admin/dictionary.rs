//! Training a topic's compression dictionary (`WIRE.md` §14). Run by a person: nothing retrains on
//! its own.

use bytes::Bytes;
use redis::Value;

use super::stream_admin::StreamAdmin;
use crate::compression::{self, CURRENT_FIELD, DictionaryCache, Encoder};
use crate::config::TopicOptions;
use crate::consumer::fetch::{needed_dictionaries, parse_entry_list};
use crate::error::{Error, Result};
use crate::wire::{StreamId, codec};

/// Entries read per command, so one reply stays well inside the response timeout.
const SAMPLE_PAGE: usize = 500;

/// Fewer sampled bodies than this cannot train a useful dictionary.
const MIN_SAMPLES: usize = 100;

/// How to train.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrainOptions {
    /// The newest entries to sample, across all partitions.
    pub samples: usize,
    /// The largest dictionary, in bytes.
    pub max_size: usize,
}

impl Default for TrainOptions {
    fn default() -> Self {
        Self {
            samples: 10_000,
            max_size: 64 * 1024,
        }
    }
}

/// What a training run found. Ratios are written size over plain size on bodies the dictionary was
/// not trained on.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub struct TrainReport {
    /// The trained dictionary's id.
    pub dictionary_id: u32,
    /// Bodies sampled, half for training and half for measuring.
    pub samples: usize,
    /// The trained dictionary's ratio.
    pub ratio: f64,
    /// The ratio of what writers use now: the current dictionary, or zstd alone.
    pub current_ratio: f64,
    /// Whether the new dictionary was made current. It is not when it is no better.
    pub installed: bool,
}

/// A topic's stored dictionaries.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Dictionaries {
    /// Every stored id, ascending.
    pub ids: Vec<u32>,
    /// The one writers compress with; `None` is plain zstd.
    pub current: Option<u32>,
}

impl StreamAdmin {
    /// The dictionaries stored for `topic`.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for a blank topic; [`Error::Redis`].
    pub async fn list_dictionaries(&self, topic: &str) -> Result<Dictionaries> {
        self.list_at(&self.dictionaries_key(topic)?).await
    }

    pub(super) async fn list_at(&self, key: &str) -> Result<Dictionaries> {
        let fields: Vec<String> = redis::cmd("HKEYS")
            .arg(key)
            .query_async(&mut self.connection().shared())
            .await?;
        let current: Option<String> = redis::cmd("HGET")
            .arg(key)
            .arg(CURRENT_FIELD)
            .query_async(&mut self.connection().shared())
            .await?;
        let mut ids: Vec<u32> = fields.iter().filter_map(|f| f.parse().ok()).collect();
        ids.sort_unstable();
        Ok(Dictionaries {
            ids,
            current: current.and_then(|id| id.parse().ok()),
        })
    }

    /// Makes writers use plain zstd, within [`compression::REFRESH`]. Every dictionary stays, so
    /// entries already written with one are still read.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for a blank topic; [`Error::Redis`].
    pub async fn stop_using_dictionary(&self, topic: &str) -> Result<()> {
        self.stop_at(&self.dictionaries_key(topic)?).await
    }

    pub(super) async fn stop_at(&self, key: &str) -> Result<()> {
        let _: i64 = redis::cmd("HDEL")
            .arg(key)
            .arg(CURRENT_FIELD)
            .query_async(&mut self.connection().shared())
            .await?;
        Ok(())
    }

    /// Makes a stored dictionary the one writers use.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for a blank topic or an id that is not stored; [`Error::Redis`].
    pub async fn use_dictionary(&self, topic: &str, id: u32) -> Result<()> {
        self.use_at(&self.dictionaries_key(topic)?, id).await
    }

    pub(super) async fn use_at(&self, key: &str, id: u32) -> Result<()> {
        let stored: bool = redis::cmd("HEXISTS")
            .arg(key)
            .arg(id)
            .query_async(&mut self.connection().shared())
            .await?;
        if !stored {
            return Err(Error::invalid_argument(format!(
                "'{key}' holds no dictionary {id}; nothing was changed."
            )));
        }
        let _: i64 = redis::cmd("HSET")
            .arg(key)
            .arg(CURRENT_FIELD)
            .arg(id)
            .query_async(&mut self.connection().shared())
            .await?;
        Ok(())
    }

    fn dictionaries_key(&self, topic: &str) -> Result<String> {
        if topic.trim().is_empty() {
            return Err(Error::invalid_argument("A topic name is required."));
        }
        Ok(self.keys().dictionaries(topic))
    }

    /// Trains a dictionary from the newest entries of `topic` and makes it current if it beats what
    /// writers use now. Writers pick it up within [`compression::REFRESH`]. Old dictionaries stay.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for a blank topic or too few bodies of at least
    /// [`compression::MIN_BODY_LEN`] bytes; [`Error::Transport`] when zstd fails or the id is taken
    /// by different bytes; [`Error::Redis`].
    pub async fn train_dictionary(
        &self,
        topic: &str,
        options: &TopicOptions,
        train: &TrainOptions,
    ) -> Result<TrainReport> {
        self.train(topic, options, train, true).await
    }

    /// [`StreamAdmin::train_dictionary`] without installing anything: the report says what a new
    /// dictionary would do, and [`TrainReport::installed`] is false.
    ///
    /// # Errors
    /// As [`StreamAdmin::train_dictionary`].
    pub async fn measure_dictionary(
        &self,
        topic: &str,
        options: &TopicOptions,
        train: &TrainOptions,
    ) -> Result<TrainReport> {
        self.train(topic, options, train, false).await
    }

    async fn train(
        &self,
        topic: &str,
        options: &TopicOptions,
        train: &TrainOptions,
        install: bool,
    ) -> Result<TrainReport> {
        if topic.trim().is_empty() || options.partitions == 0 {
            return Err(Error::invalid_argument(
                "train_dictionary needs a topic with at least one partition.",
            ));
        }
        let bodies = self.sample_bodies(topic, options, train.samples).await?;
        if bodies.len() < MIN_SAMPLES {
            return Err(Error::invalid_argument(format!(
                "Topic '{topic}' gave {} bodies of at least {} bytes; training needs {MIN_SAMPLES}.",
                bodies.len(),
                compression::MIN_BODY_LEN
            )));
        }
        let (training, held_out): (Vec<_>, Vec<_>) =
            bodies.iter().enumerate().partition(|(i, _)| i % 2 == 0);
        let training: Vec<&[u8]> = training.iter().map(|(_, b)| b.as_ref()).collect();
        let held_out: Vec<&[u8]> = held_out.iter().map(|(_, b)| b.as_ref()).collect();
        let dictionary = zstd::dict::from_samples(&training, train.max_size)
            .map_err(|e| Error::transport_with("zstd: could not train a dictionary", e))?;
        let dictionary_id = zstd::zstd_safe::get_dict_id_from_dict(&dictionary)
            .ok_or_else(|| Error::transport("zstd: the trained dictionary has no id"))?
            .get();

        let key = self.keys().dictionaries(topic);
        let in_use = self.current_at(&key).await?;
        let ratio = ratio(&Encoder::new(Some(&dictionary))?, &held_out)?;
        let current_ratio = self::ratio(&Encoder::new(in_use.as_deref())?, &held_out)?;
        let installed = install && ratio < current_ratio;
        if installed {
            self.install_at(&key, dictionary_id, &dictionary).await?;
        }
        Ok(TrainReport {
            dictionary_id,
            samples: bodies.len(),
            ratio,
            current_ratio,
            installed,
        })
    }

    /// The bytes of the dictionary writers use now.
    pub(super) async fn current_at(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let mut shared = self.connection().shared();
        let current: Option<String> = redis::cmd("HGET")
            .arg(key)
            .arg(CURRENT_FIELD)
            .query_async(&mut shared)
            .await?;
        let Some(id) = current else { return Ok(None) };
        Ok(redis::cmd("HGET")
            .arg(key)
            .arg(id)
            .query_async(&mut shared)
            .await?)
    }

    /// Stores `dictionary` and makes it current; refuses an id already taken by other bytes.
    pub(super) async fn install_at(&self, key: &str, id: u32, dictionary: &[u8]) -> Result<()> {
        let mut shared = self.connection().shared();
        let _: i64 = redis::cmd("HSETNX")
            .arg(key)
            .arg(id)
            .arg(dictionary)
            .query_async(&mut shared)
            .await?;
        let stored: Vec<u8> = redis::cmd("HGET")
            .arg(key)
            .arg(id)
            .query_async(&mut shared)
            .await?;
        if stored != dictionary {
            return Err(Error::transport(format!(
                "'{key}' already holds a different dictionary under id {id}; nothing was changed. Sample again later."
            )));
        }
        self.use_at(key, id).await
    }

    /// The newest plain bodies of every partition that are long enough to be compressed.
    async fn sample_bodies(
        &self,
        topic: &str,
        options: &TopicOptions,
        samples: usize,
    ) -> Result<Vec<Bytes>> {
        let cache = DictionaryCache::new(self.connection(), self.keys(), topic);
        let mut shared = self.connection().shared();
        let per_partition = samples.div_ceil(options.partitions as usize);
        let mut bodies = Vec::new();
        for partition in 0..options.partitions {
            let key = self
                .keys()
                .stream(topic, partition, options.co_locate_partitions);
            let mut end = "+".to_owned();
            let mut left = per_partition;
            while left > 0 {
                let count = left.min(SAMPLE_PAGE);
                let reply: Value = redis::cmd("XREVRANGE")
                    .arg(&key)
                    .arg(&end)
                    .arg("-")
                    .arg("COUNT")
                    .arg(count)
                    .query_async(&mut shared)
                    .await?;
                let entries = parse_entry_list(reply, false)?;
                let read = entries.len();
                let Some(oldest) = entries.last() else { break };
                end = format!("({}", oldest.id);
                cache.ensure(needed_dictionaries(&entries)).await?;
                for entry in entries {
                    let msg = codec::decode_with(
                        StreamId::MIN,
                        partition,
                        entry.fields,
                        codec::CODEC_VERSION,
                        |id| cache.get(id),
                    )?;
                    if msg.body().len() >= compression::MIN_BODY_LEN {
                        bodies.push(Bytes::copy_from_slice(msg.body()));
                    }
                }
                if read < count {
                    break;
                }
                left -= read;
            }
        }
        Ok(bodies)
    }
}

/// Written bytes over plain bytes.
fn ratio(encoder: &Encoder, bodies: &[&[u8]]) -> Result<f64> {
    let (mut plain, mut written) = (0_usize, 0_usize);
    for body in bodies {
        plain += body.len();
        written += encoder.compress(body)?.map_or(body.len(), |f| f.len());
    }
    #[allow(clippy::cast_precision_loss, reason = "a ratio of sampled byte counts")]
    Ok(written as f64 / plain.max(1) as f64)
}
