//! Compressed values (`WIRE.md` §15): the golden vectors, and dictionaries against real Redis.

use std::path::PathBuf;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use redisevents::compression::frame_dictionary_id;
use redisevents::values::{MAGIC, MIN_VALUE_LEN, ValueCodec, ValueCompression};
use redisevents::wire::Keys;
use redisevents_test_support::{RedisFixture, require_redis};
use serde_json::Value;

fn vectors() -> Value {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../wire-spec/vectors/values.json");
    serde_json::from_str(&std::fs::read_to_string(path).expect("values.json")).expect("JSON")
}

fn b64(v: &Value) -> Vec<u8> {
    STANDARD
        .decode(v.as_str().expect("a string"))
        .expect("base64")
}

fn json(i: u32) -> Vec<u8> {
    let h = i.wrapping_mul(2_654_435_761);
    format!(
        r#"{{"eventId":"evt-{h}","marketId":"mkt-{}","selectionName":"Runner number {}","price":{}.{},"status":"open","updatedUtc":"2026-03-04T10:{:02}:{:02}Z","source":"exchange-feed"}}"#,
        h % 977, h % 24, h % 40, h % 100, h % 60, h % 59,
    )
    .into_bytes()
}

fn dictionary(seed: u32) -> (u32, Vec<u8>) {
    let samples: Vec<Vec<u8>> = (seed..seed + 600).map(json).collect();
    let bytes = zstd::dict::from_samples(&samples, 4096).expect("train");
    let id = zstd::zstd_safe::get_dict_id_from_dict(&bytes)
        .expect("an id")
        .get();
    (id, bytes)
}

async fn hset(redis: &RedisFixture, key: &str, field: impl redis::ToSingleRedisArg, value: &[u8]) {
    let _: i64 = redis::cmd("HSET")
        .arg(key)
        .arg(field)
        .arg(value)
        .query_async(&mut redis.connect().await.shared())
        .await
        .expect("HSET");
}

async fn codec(redis: &RedisFixture, name: &str, compression: ValueCompression) -> ValueCodec {
    ValueCodec::with_keys(&redis.connect().await, &redis.keys(), name, compression)
}

#[tokio::test]
async fn every_vector_reads_or_is_refused() {
    let redis = require_redis!();
    let v = vectors();
    let name = redis.new_topic("values");
    let id = v["dictionaryId"].as_u64().expect("id");
    hset(
        redis,
        &redis.keys().value_dictionaries(&name),
        id,
        &b64(&v["dictionary_b64"]),
    )
    .await;
    let codec = codec(redis, &name, ValueCompression::None).await;

    for case in v["cases"].as_array().expect("cases") {
        let stored = b64(&case["stored_b64"]);
        let value = codec
            .decode(&stored)
            .await
            .unwrap_or_else(|e| panic!("{}: {e}", case["name"]));
        assert_eq!(value.as_ref(), b64(&case["value_b64"]), "{}", case["name"]);
        let named = u64::from(frame_dictionary_id(&stored).unwrap_or(0));
        assert_eq!(
            named,
            case["dictionaryId"].as_u64().expect("id"),
            "{}",
            case["name"]
        );
    }
    for case in v["refused"].as_array().expect("refused") {
        let error = codec
            .decode(&b64(&case["stored_b64"]))
            .await
            .expect_err("refused");
        assert!(error.is_blocking(), "{}: {error}", case["name"]);
    }
}

#[tokio::test]
async fn without_a_connection_it_compresses_but_refuses_a_dictionary_frame() {
    let codec = ValueCodec::offline(ValueCompression::Zstd);
    let value = json(1).repeat(3);
    let stored = codec.encode(&value).await.unwrap();
    assert!(stored.starts_with(&MAGIC) && stored.len() < value.len());
    assert_eq!(codec.decode(&stored).await.unwrap(), value.as_slice());

    let v = vectors();
    let with_dictionary = b64(&v["cases"][2]["stored_b64"]);
    assert!(codec.decode(&with_dictionary).await.is_err());
}

#[tokio::test]
async fn values_that_gain_nothing_are_stored_as_given() {
    let on = ValueCodec::offline(ValueCompression::Zstd);
    let off = ValueCodec::offline(ValueCompression::None);
    let short = vec![b'a'; MIN_VALUE_LEN - 1];
    assert_eq!(on.encode(&short).await.unwrap(), short.as_slice());
    let at_floor = vec![b'a'; MIN_VALUE_LEN];
    assert!(on.encode(&at_floor).await.unwrap().len() < MIN_VALUE_LEN);
    let noise: Vec<u8> = (0..200u32)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8)
        .collect();
    assert_eq!(on.encode(&noise).await.unwrap(), noise.as_slice());
    let long = json(2).repeat(3);
    assert_eq!(off.encode(&long).await.unwrap(), long.as_slice());
}

#[tokio::test]
async fn a_value_starting_with_the_magic_is_always_framed() {
    for compression in [ValueCompression::None, ValueCompression::Zstd] {
        let codec = ValueCodec::offline(compression);
        let value = [&MAGIC[..], b"short"].concat();
        let stored = codec.encode(&value).await.unwrap();
        assert!(stored.len() > value.len(), "framed although it grows");
        assert_eq!(codec.decode(&stored).await.unwrap(), value.as_slice());
    }
}

#[tokio::test]
async fn a_frame_followed_by_other_bytes_is_refused() {
    let codec = ValueCodec::offline(ValueCompression::Zstd);
    let stored = codec.encode(&json(3).repeat(3)).await.unwrap().into_owned();
    let twice = stored.repeat(2);
    assert!(codec.decode(&twice).await.is_err());
    assert!(
        codec
            .decode(&[stored.as_slice(), b"x"].concat())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_current_dictionary_is_used_and_an_older_one_stays_readable() {
    let redis = require_redis!();
    let name = redis.new_topic("values");
    let key = redis.keys().value_dictionaries(&name);
    let (first, first_bytes) = dictionary(0);
    let (second, second_bytes) = dictionary(10_000);
    assert_ne!(first, second);
    let value = json(99_999);

    hset(redis, &key, first, &first_bytes).await;
    hset(redis, &key, "current", first.to_string().as_bytes()).await;
    let old = codec(redis, &name, ValueCompression::Zstd)
        .await
        .encode(&value)
        .await
        .unwrap()
        .into_owned();
    assert_eq!(frame_dictionary_id(&old), Some(first));

    hset(redis, &key, second, &second_bytes).await;
    hset(redis, &key, "current", second.to_string().as_bytes()).await;
    // A new writer picks up `current`; a reader that never wrote fetches both by id.
    let new = codec(redis, &name, ValueCompression::Zstd)
        .await
        .encode(&value)
        .await
        .unwrap()
        .into_owned();
    assert_eq!(frame_dictionary_id(&new), Some(second));
    let reader = codec(redis, &name, ValueCompression::None).await;
    assert_eq!(reader.decode(&old).await.unwrap(), value.as_slice());
    assert_eq!(reader.decode(&new).await.unwrap(), value.as_slice());
}

#[tokio::test]
async fn a_dictionary_under_the_wrong_field_is_not_written_with() {
    let redis = require_redis!();
    let name = redis.new_topic("values");
    let key = redis.keys().value_dictionaries(&name);
    let (_, bytes) = dictionary(0);
    hset(redis, &key, 7, &bytes).await;
    hset(redis, &key, "current", b"7").await;
    let value = json(5).repeat(3);

    let stored = codec(redis, &name, ValueCompression::Zstd)
        .await
        .encode(&value)
        .await
        .unwrap()
        .into_owned();

    assert_eq!(frame_dictionary_id(&stored), None);
}

#[tokio::test]
async fn an_unknown_dictionary_is_an_error_and_no_version_key_is_written() {
    let redis = require_redis!();
    let name = redis.new_topic("values");
    let writer = codec(redis, &name, ValueCompression::Zstd).await;
    writer.encode(&json(5).repeat(3)).await.unwrap();
    let meta: bool = redis::cmd("EXISTS")
        .arg(redis.keys().topic_meta(&name))
        .query_async(&mut redis.connect().await.shared())
        .await
        .expect("EXISTS");
    assert!(!meta);

    let stored = b64(&vectors()["cases"][2]["stored_b64"]);
    assert!(writer.decode(&stored).await.unwrap_err().is_blocking());
}

#[test]
fn dictionaries_live_beside_the_stream_ones_under_their_own_tag() {
    let keys = Keys::with_prefix("re:").with_hash_tag(false);
    assert_eq!(
        keys.value_dictionaries("dev:event:market"),
        "re:zv:dev:event:market"
    );
}
