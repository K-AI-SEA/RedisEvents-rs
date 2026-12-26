//! Operating the dictionaries of compressed values (`WIRE.md` §15): list, switch, train and
//! rewrite. Run by a person: nothing retrains on its own, and no dictionary is ever deleted.

use std::borrow::Cow;

use redis::Script;

use super::dictionary::{Dictionaries, TrainOptions, TrainReport};
use super::stream_admin::StreamAdmin;
use crate::compression::{Encoder, MAX_BODY_LEN};
use crate::error::{Error, Result};
use crate::values::{MIN_VALUE_LEN, ValueCodec, ValueCompression};

/// Keys or hash fields asked for per `SCAN` / `HSCAN` command.
const SCAN_PAGE: usize = 500;

/// Fewer sampled values than this cannot train a useful dictionary.
const MIN_SAMPLES: usize = 100;

/// Writes only over the bytes that were read, and keeps the key's TTL.
const SET_IF_SAME: &str = "if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[1], ARGV[2], 'KEEPTTL') return 1";

/// Writes only over the bytes that were read, and keeps the field's TTL (`HSET` would drop it).
const HSET_IF_SAME: &str = "if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
redis.call('HSETEX', KEYS[1], 'KEEPTTL', 'FIELDS', 1, ARGV[1], ARGV[3]) return 1";

/// What a rewrite did, counting values: a string key, or one field of a hash.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RewriteReport {
    /// Values read.
    pub scanned: u64,
    /// Values stored in a different form.
    pub rewritten: u64,
    /// Values that changed between the read and the write, and were left as they are.
    pub skipped_changed: u64,
    /// Values that could not be decoded or encoded, and were left as they are.
    pub unreadable: u64,
}

/// One stored value and where it is.
struct Found {
    key: Vec<u8>,
    /// `None` for a string key.
    field: Option<Vec<u8>>,
    stored: Vec<u8>,
}

/// Walks the values of the string and hash keys that match a pattern.
struct Scan<'a> {
    admin: &'a StreamAdmin,
    pattern: &'a str,
    key_cursor: u64,
    keys: Vec<Vec<u8>>,
    hash: Option<(Vec<u8>, u64)>,
    done: bool,
}

impl<'a> Scan<'a> {
    fn new(admin: &'a StreamAdmin, pattern: &'a str) -> Result<Self> {
        if pattern.trim().is_empty() {
            return Err(Error::invalid_argument("A key pattern is required."));
        }
        Ok(Self {
            admin,
            pattern,
            key_cursor: 0,
            keys: Vec::new(),
            hash: None,
            done: false,
        })
    }

    /// The next values, at most one page of one hash; `None` when the keyspace is walked.
    async fn next(&mut self) -> Result<Option<Vec<Found>>> {
        let mut shared = self.admin.connection().shared();
        loop {
            if let Some((key, cursor)) = self.hash.take() {
                let (next, flat): (u64, Vec<Vec<u8>>) = redis::cmd("HSCAN")
                    .arg(&key)
                    .arg(cursor)
                    .arg("COUNT")
                    .arg(SCAN_PAGE)
                    .query_async(&mut shared)
                    .await?;
                if next != 0 {
                    self.hash = Some((key.clone(), next));
                }
                let mut flat = flat.into_iter();
                let mut found = Vec::new();
                while let (Some(field), Some(stored)) = (flat.next(), flat.next()) {
                    found.push(Found {
                        key: key.clone(),
                        field: Some(field),
                        stored,
                    });
                }
                return Ok(Some(found));
            }
            if let Some(key) = self.keys.pop() {
                let kind: String = redis::cmd("TYPE")
                    .arg(&key)
                    .query_async(&mut shared)
                    .await?;
                match kind.as_str() {
                    "hash" => self.hash = Some((key, 0)),
                    "string" => {
                        let stored: Option<Vec<u8>> =
                            redis::cmd("GET").arg(&key).query_async(&mut shared).await?;
                        if let Some(stored) = stored {
                            return Ok(Some(vec![Found {
                                key,
                                field: None,
                                stored,
                            }]));
                        }
                    }
                    // Gone since the scan, or not a value key.
                    _ => {}
                }
                continue;
            }
            if self.done {
                return Ok(None);
            }
            let (next, keys): (u64, Vec<Vec<u8>>) = redis::cmd("SCAN")
                .arg(self.key_cursor)
                .arg("MATCH")
                .arg(self.pattern)
                .arg("COUNT")
                .arg(SCAN_PAGE)
                .query_async(&mut shared)
                .await?;
            self.key_cursor = next;
            self.done = next == 0;
            self.keys = keys;
        }
    }
}

impl StreamAdmin {
    /// The dictionaries stored for the value family `name`.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for a blank name; [`Error::Redis`].
    pub async fn list_value_dictionaries(&self, name: &str) -> Result<Dictionaries> {
        self.list_at(&self.value_key(name)?).await
    }

    /// Makes writers of `name` use plain zstd, within [`crate::compression::REFRESH`]. Every dictionary
    /// stays.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for a blank name; [`Error::Redis`].
    pub async fn stop_using_value_dictionary(&self, name: &str) -> Result<()> {
        self.stop_at(&self.value_key(name)?).await
    }

    /// Makes a stored dictionary the one writers of `name` use.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for a blank name or an id that is not stored; [`Error::Redis`].
    pub async fn use_value_dictionary(&self, name: &str, id: u32) -> Result<()> {
        self.use_at(&self.value_key(name)?, id).await
    }

    fn value_key(&self, name: &str) -> Result<String> {
        if name.trim().is_empty() {
            return Err(Error::invalid_argument("A value family name is required."));
        }
        Ok(self.keys().value_dictionaries(name))
    }

    fn value_codec(&self, name: &str, compression: ValueCompression) -> ValueCodec {
        ValueCodec::with_keys(self.connection(), self.keys(), name, compression)
    }

    /// Trains a dictionary from the values under `pattern` and makes it current if it beats what
    /// writers of `name` use now. `train.samples` values are read, in `SCAN` order.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for a blank name or pattern, or too few values of at least
    /// [`MIN_VALUE_LEN`] bytes; [`Error::Transport`] when zstd fails, a value cannot be decoded,
    /// or the id is taken by different bytes; [`Error::Redis`].
    pub async fn train_value_dictionary(
        &self,
        name: &str,
        pattern: &str,
        train: &TrainOptions,
    ) -> Result<TrainReport> {
        let key = self.value_key(name)?;
        let codec = self.value_codec(name, ValueCompression::None);
        let mut scan = Scan::new(self, pattern)?;
        let mut values: Vec<Vec<u8>> = Vec::new();
        while values.len() < train.samples {
            let Some(found) = scan.next().await? else {
                break;
            };
            for one in found {
                let value = codec.decode(&one.stored).await?;
                if value.len() >= MIN_VALUE_LEN && values.len() < train.samples {
                    values.push(value.into_owned());
                }
            }
        }
        if values.len() < MIN_SAMPLES {
            return Err(Error::invalid_argument(format!(
                "'{pattern}' gave {} values of at least {MIN_VALUE_LEN} bytes; training needs {MIN_SAMPLES}.",
                values.len()
            )));
        }
        let training: Vec<&[u8]> = values.iter().step_by(2).map(Vec::as_slice).collect();
        let held_out: Vec<&[u8]> = values
            .iter()
            .skip(1)
            .step_by(2)
            .map(Vec::as_slice)
            .collect();
        let dictionary = zstd::dict::from_samples(&training, train.max_size)
            .map_err(|e| Error::transport_with("zstd: could not train a dictionary", e))?;
        let dictionary_id = zstd::zstd_safe::get_dict_id_from_dict(&dictionary)
            .ok_or_else(|| Error::transport("zstd: the trained dictionary has no id"))?
            .get();
        let in_use = self.current_at(&key).await?;
        let ratio = ratio(&Encoder::new(Some(&dictionary))?, &held_out)?;
        let current_ratio = self::ratio(&Encoder::new(in_use.as_deref())?, &held_out)?;
        let installed = ratio < current_ratio;
        if installed {
            self.install_at(&key, dictionary_id, &dictionary).await?;
        }
        Ok(TrainReport {
            dictionary_id,
            samples: values.len(),
            ratio,
            current_ratio,
            installed,
        })
    }

    /// Stores every value under `pattern` as a writer of `name` would now: compressed with the
    /// current dictionary, or plain with [`ValueCompression::None`]. A value that another client
    /// writes meanwhile is left alone, and TTLs are kept. Needs Redis 8 for hash fields.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] for a blank name or pattern; [`Error::Redis`].
    pub async fn rewrite_values(
        &self,
        name: &str,
        pattern: &str,
        compression: ValueCompression,
    ) -> Result<RewriteReport> {
        self.value_key(name)?;
        let codec = self.value_codec(name, compression);
        let mut scan = Scan::new(self, pattern)?;
        let mut report = RewriteReport::default();
        while let Some(found) = scan.next().await? {
            for one in found {
                self.rewrite_one(&codec, &one, &mut report).await?;
            }
        }
        Ok(report)
    }

    async fn rewrite_one(
        &self,
        codec: &ValueCodec,
        one: &Found,
        report: &mut RewriteReport,
    ) -> Result<()> {
        report.scanned += 1;
        let wanted = match recode(codec, &one.stored).await {
            Ok(wanted) => wanted,
            Err(error @ (Error::Transport { .. } | Error::InvalidArgument(_))) => {
                tracing::warn!(key = %String::from_utf8_lossy(&one.key), %error, "Streams: a value could not be rewritten and was left as it is.");
                report.unreadable += 1;
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        if wanted.as_slice() == one.stored {
            return Ok(());
        }
        let mut shared = self.connection().shared();
        let script = Script::new(if one.field.is_some() {
            HSET_IF_SAME
        } else {
            SET_IF_SAME
        });
        let mut call = script.key(&one.key);
        if let Some(field) = &one.field {
            call.arg(field);
        }
        let written: bool = call
            .arg(&one.stored)
            .arg(wanted.as_slice())
            .invoke_async(&mut shared)
            .await?;
        if written {
            report.rewritten += 1;
        } else {
            report.skipped_changed += 1;
        }
        Ok(())
    }
}

async fn recode(codec: &ValueCodec, stored: &[u8]) -> Result<Vec<u8>> {
    let value: Cow<'_, [u8]> = codec.decode(stored).await?;
    Ok(codec.encode(&value).await?.into_owned())
}

/// Stored bytes over plain bytes, under the codec's rule of keeping plain what does not shrink.
fn ratio(encoder: &Encoder, values: &[&[u8]]) -> Result<f64> {
    let (mut plain, mut written) = (0_usize, 0_usize);
    for value in values {
        plain += value.len();
        written += if value.len() > MAX_BODY_LEN {
            value.len()
        } else {
            encoder.frame(value)?.len().min(value.len())
        };
    }
    #[allow(clippy::cast_precision_loss, reason = "a ratio of sampled byte counts")]
    Ok(written as f64 / plain.max(1) as f64)
}
