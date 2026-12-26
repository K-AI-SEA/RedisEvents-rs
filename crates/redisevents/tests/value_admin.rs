//! Training and rewriting value dictionaries (`WIRE.md` §15) against real Redis.

use redisevents::admin::dictionary::TrainOptions;
use redisevents::admin::stream_admin::StreamAdmin;
use redisevents::compression::frame_dictionary_id;
use redisevents::values::{MAGIC, ValueCodec, ValueCompression};
use redisevents_test_support::{RedisFixture, require_redis};

fn json(i: u32) -> Vec<u8> {
    let h = i.wrapping_mul(2_654_435_761);
    format!(
        r#"{{"eventId":"evt-{h}","marketId":"mkt-{}","selectionName":"Runner number {}","price":{}.{},"status":"open","source":"exchange-feed"}}"#,
        h % 977, h % 24, h % 40, h % 100,
    )
    .into_bytes()
}

async fn command<T: redis::FromRedisValue>(redis: &RedisFixture, cmd: redis::Cmd) -> T {
    cmd.query_async(&mut redis.connect().await.shared())
        .await
        .expect("command")
}

async fn get(redis: &RedisFixture, key: &str) -> Vec<u8> {
    let mut cmd = redis::cmd("GET");
    cmd.arg(key);
    command(redis, cmd).await
}

async fn hget(redis: &RedisFixture, key: &str, field: u32) -> Vec<u8> {
    let mut cmd = redis::cmd("HGET");
    cmd.arg(key).arg(field);
    command(redis, cmd).await
}

#[tokio::test]
async fn train_then_rewrite_and_back_keeps_every_value_and_ttl() {
    let redis = require_redis!();
    let name = redis.new_topic("values");
    let (hash, string) = (format!("{name}:data:hash"), format!("{name}:data:string"));
    for i in 0..600 {
        let mut cmd = redis::cmd("HSET");
        cmd.arg(&hash).arg(i).arg(json(i));
        let _: i64 = command(redis, cmd).await;
    }
    let mut cmd = redis::cmd("HEXPIRE");
    cmd.arg(&hash).arg(1000).arg("FIELDS").arg(1).arg(3);
    let _: Vec<i64> = command(redis, cmd).await;
    let mut cmd = redis::cmd("SET");
    cmd.arg(&string).arg(json(9_999)).arg("EX").arg(1000);
    let _: () = command(redis, cmd).await;
    let admin = StreamAdmin::new(redis.connect().await, redis.keys());
    let pattern = format!("{name}:data:*");
    let options = TrainOptions {
        max_size: 4096,
        ..TrainOptions::default()
    };

    let trained = admin
        .train_value_dictionary(&name, &pattern, &options)
        .await
        .expect("train");
    assert!(trained.installed && trained.ratio < trained.current_ratio);
    let report = admin
        .rewrite_values(&name, &pattern, ValueCompression::Zstd)
        .await
        .expect("rewrite");

    assert_eq!((report.scanned, report.rewritten), (601, 601));
    assert_eq!((report.skipped_changed, report.unreadable), (0, 0));
    let stored = hget(redis, &hash, 3).await;
    assert_eq!(frame_dictionary_id(&stored), Some(trained.dictionary_id));
    let codec = ValueCodec::with_keys(
        &redis.connect().await,
        &redis.keys(),
        &name,
        ValueCompression::None,
    );
    assert_eq!(
        codec.decode(&stored).await.expect("decode"),
        json(3).as_slice()
    );
    let mut cmd = redis::cmd("HTTL");
    cmd.arg(&hash).arg("FIELDS").arg(2).arg(3).arg(4);
    let ttls: Vec<i64> = command(redis, cmd).await;
    assert!(ttls[0] > 900 && ttls[1] == -1, "{ttls:?}");
    let mut cmd = redis::cmd("TTL");
    cmd.arg(&string);
    let ttl: i64 = command(redis, cmd).await;
    assert!(ttl > 900, "{ttl}");

    let back = admin
        .rewrite_values(&name, &pattern, ValueCompression::None)
        .await
        .expect("rewrite off");
    assert_eq!(back.rewritten, 601);
    assert_eq!(hget(redis, &hash, 3).await, json(3));
    assert_eq!(get(redis, &string).await, json(9_999));
}

#[tokio::test]
async fn an_unreadable_value_is_reported_and_left() {
    let redis = require_redis!();
    let name = redis.new_topic("values");
    let bad = [&MAGIC[..], b"not a frame"].concat();
    let mut cmd = redis::cmd("SET");
    cmd.arg(format!("{name}:data:bad")).arg(&bad);
    let _: () = command(redis, cmd).await;
    let admin = StreamAdmin::new(redis.connect().await, redis.keys());

    let report = admin
        .rewrite_values(&name, &format!("{name}:data:*"), ValueCompression::Zstd)
        .await
        .expect("rewrite");

    assert_eq!(
        (report.scanned, report.unreadable, report.rewritten),
        (1, 1, 0)
    );
    assert_eq!(get(redis, &format!("{name}:data:bad")).await, bad);
}
