//! Tests the notifications that an append publishes for a watched Stream. See `rules.rs` for
//! checks on the outbox contents.

use crate::support::{
    NOTIFIERS, NoRequestId, Redis, append, bucket, create, describe, outbox, reason, runtime,
    standalone, watch,
};
use futures_util::StreamExt;
use temporalio_streams_redis::proto::{DescribeStreamResponse, StreamErrorReason};

const PREFIX: &str = "temporal-streams";

#[tokio::test]
#[ignore = "needs Redis"]
async fn the_first_append_after_a_watch_tells_each_notifier_the_bucket() {
    let redis = Redis::start(&[]);
    let mut admin = redis.admin().await;
    let store = runtime(standalone(redis.url()));
    store.create_no_id(&create("s")).await.unwrap();
    let channels = NOTIFIERS.map(|notifier| format!("{PREFIX}:due:{notifier}"));
    let subscriber = redis::Client::open(redis.url()).unwrap();
    let mut subscriber = subscriber.get_async_pubsub().await.unwrap();
    subscriber.subscribe(&channels).await.unwrap();

    watch(&mut admin, PREFIX, "s", &NOTIFIERS).await;
    store
        .append_no_id(&append("s", &[b"a", b"b"]))
        .await
        .unwrap();
    store.append_no_id(&append("s", &[b"c"])).await.unwrap();
    // Redis keeps the order of the messages, so every message of an append comes before this one.
    let mut last = redis::cmd("PUBLISH");
    let _: i64 = (last
        .arg(&channels[0])
        .arg("last")
        .query_async(&mut admin)
        .await)
        .unwrap();

    let mut messages = subscriber.on_message();
    let mut told = Vec::new();
    while let Some(message) = messages.next().await {
        let payload: String = message.get_payload().unwrap();
        if payload == "last" {
            break;
        }
        told.push((message.get_channel_name().to_string(), payload));
    }
    assert_eq!(
        told,
        channels.map(|channel| (channel, bucket("s").to_string()))
    );
}

// An outbox failure must stop the write. Otherwise a retry could find the Record and skip the
// notification.
#[tokio::test]
#[ignore = "needs Redis"]
async fn an_append_writes_no_record_when_redis_refuses_to_mark_its_stream() {
    let redis = Redis::start(&[]);
    let mut admin = redis.admin().await;
    let store = runtime(standalone(redis.url()));
    store.create_no_id(&create("s")).await.unwrap();
    watch(&mut admin, PREFIX, "s", &NOTIFIERS).await;
    let mut wrong_type = redis::cmd("SET");
    wrong_type.arg(outbox(PREFIX, "s")).arg("text");
    let _: () = wrong_type.query_async(&mut admin).await.unwrap();
    let appended = store.append_no_id(&append("s", &[b"a"])).await;
    assert_eq!(reason(appended), StreamErrorReason::StoreCorrupt);
    let described = store.describe_stream(&describe("s")).await;
    assert_eq!(described, Ok(DescribeStreamResponse::default()));
}
