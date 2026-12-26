//! zstd body compression against real Redis (`WIRE.md` §14). Skips without Redis.

mod host_common;

use std::sync::Arc;

use bytes::Bytes;
use host_common::*;
use redisevents::admin::dictionary::TrainOptions;
use redisevents::admin::stream_admin::StreamAdmin;
use redisevents::config::{Compression, StartFrom, TopicOptions};
use redisevents::producer::{Outbox, OutboxPublish, PublishOptions, StateEvent, StreamStore};
use redisevents::wire::{StreamId, partition_for_key};
use redisevents::{Error, Publisher};
use redisevents_test_support::{RecordingHandler, RedisFixture, require_redis};

fn zstd(partitions: u32) -> TopicOptions {
    TopicOptions {
        compression: Compression::Zstd,
        ..volume(partitions)
    }
}

/// A JSON body that varies enough to train on and repeats enough to compress.
fn json(i: u32) -> Bytes {
    let h = i.wrapping_mul(2_654_435_761);
    Bytes::from(format!(
        r#"{{"eventId":"evt-{h}","marketId":"mkt-{}","selectionName":"Runner number {}","price":{}.{},"status":"open","updatedUtc":"2026-03-04T10:{:02}:{:02}Z","source":"exchange-feed"}}"#,
        h % 977,
        h % 24,
        h % 40,
        h % 100,
        h % 60,
        h % 59,
    ))
}

async fn field(redis: &RedisFixture, key: &str, name: &str) -> Vec<Vec<u8>> {
    let reply: redis::streams::StreamRangeReply = redis::cmd("XRANGE")
        .arg(key)
        .arg("-")
        .arg("+")
        .query_async(&mut redis.connect().await.shared())
        .await
        .expect("XRANGE");
    reply
        .ids
        .into_iter()
        .filter_map(|e| e.map.get(name).cloned())
        .map(|v| redis::from_redis_value::<Vec<u8>>(v).expect("bytes"))
        .collect()
}

async fn meta_version(redis: &RedisFixture, topic: &str) -> String {
    redis::cmd("HGET")
        .arg(redis.keys().topic_meta(topic))
        .arg("v")
        .query_async(&mut redis.connect().await.shared())
        .await
        .expect("HGET")
}

async fn consume(redis: &RedisFixture, topic: &str, count: usize) -> Vec<Bytes> {
    let recorder = Arc::new(RecordingHandler::new());
    let host = start_host(
        redis,
        topic,
        volume(1),
        &redis.new_consumer("zstd"),
        |o| {
            o.start_from = StartFrom::Beginning;
            o.block_ms = 250;
        },
        recorder.clone(),
    )
    .await;
    wait_for_count(&recorder, count, "compressed entries").await;
    host.shutdown().await.expect("shutdown");
    recorder
        .messages()
        .iter()
        .map(|m| m.body().clone())
        .collect()
}

#[tokio::test]
async fn compressed_bodies_reach_the_handler_as_published() {
    let redis = require_redis!();
    let topic = redis.new_topic("zstd");
    let plain = publisher(redis, &topic, volume(1)).await;
    plain
        .publish("k", json(0), MESSAGE_TYPE, &PublishOptions::new())
        .await
        .expect("plain");
    assert_eq!(meta_version(redis, &topic).await, "1");

    let compressed = publisher(redis, &topic, zstd(1)).await;
    compressed
        .publish("k", json(1), MESSAGE_TYPE, &PublishOptions::new())
        .await
        .expect("one");
    compressed
        .publish_batch(
            "k",
            &[json(2), Bytes::from_static(b"{}")],
            MESSAGE_TYPE,
            &PublishOptions::new(),
        )
        .await
        .expect("batch");

    let key = redis.keys().stream(&topic, 0, true);
    assert_eq!(
        field(redis, &key, "z").await.len(),
        2,
        "the plain and the tiny entry have no z"
    );
    assert_eq!(meta_version(redis, &topic).await, "2");
    // A plain writer joining a compressed topic is accepted and leaves the version alone.
    publisher(redis, &topic, volume(1)).await;
    assert_eq!(meta_version(redis, &topic).await, "2");

    let got = consume(redis, &topic, 4).await;
    assert_eq!(got, [json(0), json(1), json(2), Bytes::from_static(b"{}")]);
}

#[tokio::test]
async fn outbox_and_state_store_compress_the_topic_but_never_the_state() {
    let redis = require_redis!();
    let topic = redis.new_topic("zstd-state");
    let conn = redis.connect().await;
    let outbox = Outbox::new(conn.clone(), redis.keys());
    let options = zstd(1);
    let body = json(7);
    let publish_options = PublishOptions::new();
    outbox
        .write_and_publish(
            |_| {},
            &OutboxPublish {
                topic: &topic,
                partition_key: "k",
                body: &body,
                msg_type: MESSAGE_TYPE,
                options: &publish_options,
                topic_options: &options,
            },
            &[],
            &[],
        )
        .await
        .expect("outbox");
    let store = StreamStore::new(conn, redis.keys(), &topic, options.clone()).expect("store");
    store
        .append_and_publish("a", 0, "k", &[StateEvent::new(json(8), MESSAGE_TYPE)])
        .await
        .expect("append")
        .expect("version matched");

    let stream = redis
        .keys()
        .stream(&topic, partition_for_key(b"k", 1), true);
    assert_eq!(field(redis, &stream, "z").await.len(), 2);
    assert_eq!(
        field(redis, &store.state_key("a").expect("key"), "z")
            .await
            .len(),
        0
    );
    assert_eq!(meta_version(redis, &topic).await, "2");
    let read = store.read("a", StreamId::MIN, 10).await.expect("read");
    assert_eq!(read[0].body(), &json(8));
    assert_eq!(consume(redis, &topic, 2).await, [json(7), json(8)]);
}

#[tokio::test]
async fn a_trained_dictionary_is_used_and_resolved_by_readers() {
    let redis = require_redis!();
    let topic = redis.new_topic("zstd-dict");
    let writer = publisher(redis, &topic, zstd(1)).await;
    let bodies: Vec<Bytes> = (0..2000).map(json).collect();
    writer
        .publish_batch("k", &bodies, MESSAGE_TYPE, &PublishOptions::new())
        .await
        .expect("seed");

    let admin = StreamAdmin::new(redis.connect().await, redis.keys());
    let train = TrainOptions {
        max_size: 8 * 1024,
        ..TrainOptions::default()
    };
    let report = admin
        .train_dictionary(&topic, &zstd(1), &train)
        .await
        .expect("train");
    assert!(
        report.installed && report.ratio < report.current_ratio,
        "{report:?}"
    );

    // A new writer reads `current` on its first publish.
    let writer = publisher(redis, &topic, zstd(1)).await;
    writer
        .publish("k", json(5000), MESSAGE_TYPE, &PublishOptions::new())
        .await
        .expect("with dictionary");
    let key = redis.keys().stream(&topic, 0, true);
    let frames = field(redis, &key, "b").await;
    let last = frames.last().expect("an entry");
    assert_eq!(
        redisevents::compression::frame_dictionary_id(last),
        Some(report.dictionary_id)
    );

    let got = consume(redis, &topic, 2001).await;
    assert_eq!(got.last(), Some(&json(5000)));

    // Sampling a topic that already holds dictionary frames works.
    admin
        .train_dictionary(&topic, &zstd(1), &train)
        .await
        .expect("retrain");
}

#[tokio::test]
async fn too_few_samples_change_nothing() {
    let redis = require_redis!();
    let topic = redis.new_topic("zstd-few");
    publisher(redis, &topic, zstd(1))
        .await
        .publish("k", json(1), MESSAGE_TYPE, &PublishOptions::new())
        .await
        .expect("publish");
    let admin = StreamAdmin::new(redis.connect().await, redis.keys());
    let err = admin
        .train_dictionary(&topic, &zstd(1), &TrainOptions::default())
        .await
        .expect_err("too few");
    assert!(matches!(err, Error::InvalidArgument(_)));
}

#[tokio::test]
async fn measuring_reports_the_gain_and_installs_nothing() {
    let redis = require_redis!();
    let topic = redis.new_topic("zstd-measure");
    let bodies: Vec<Bytes> = (0..1200).map(json).collect();
    publisher(redis, &topic, zstd(1))
        .await
        .publish_batch("k", &bodies, MESSAGE_TYPE, &PublishOptions::new())
        .await
        .expect("seed");

    let admin = StreamAdmin::new(redis.connect().await, redis.keys());
    let layout = admin.read_topic_layout(&topic).await.expect("layout");
    let report = admin
        .measure_dictionary(&topic, &layout, &TrainOptions::default())
        .await
        .expect("measure");

    assert_eq!(report.samples, 1200, "read over more than one page");
    assert!(
        !report.installed && report.ratio < report.current_ratio,
        "{report:?}"
    );
    let exists: bool = redis::cmd("EXISTS")
        .arg(redis.keys().dictionaries(&topic))
        .query_async(&mut redis.connect().await.shared())
        .await
        .expect("exists");
    assert!(!exists);
}

#[tokio::test]
async fn switching_the_dictionary_off_and_on_keeps_it() {
    let redis = require_redis!();
    let topic = redis.new_topic("zstd-switch");
    let bodies: Vec<Bytes> = (0..1000).map(json).collect();
    publisher(redis, &topic, zstd(1))
        .await
        .publish_batch("k", &bodies, MESSAGE_TYPE, &PublishOptions::new())
        .await
        .expect("seed");
    let admin = StreamAdmin::new(redis.connect().await, redis.keys());
    let report = admin
        .train_dictionary(&topic, &zstd(1), &TrainOptions::default())
        .await
        .expect("train");
    let id = report.dictionary_id;

    admin.stop_using_dictionary(&topic).await.expect("off");
    let off = admin.list_dictionaries(&topic).await.expect("list");
    assert_eq!((off.ids.clone(), off.current), (vec![id], None));

    admin.use_dictionary(&topic, id).await.expect("on");
    let on = admin.list_dictionaries(&topic).await.expect("list");
    assert_eq!(on.current, Some(id));

    let err = admin
        .use_dictionary(&topic, id.wrapping_add(1))
        .await
        .expect_err("unknown id");
    assert!(matches!(err, Error::InvalidArgument(_)));
}
