//! The checks of a request, which come before any call of Redis.

use crate::support::{self, free_port, record, redis_store, standalone};
use temporalio_streams_redis::{
    RedisStore, StreamError,
    proto::{
        AppendRecordsRequest, CreateStreamRequest, DescribeStreamRequest, ReadRecordsRequest,
        StreamErrorReason,
    },
};

/// Returns a Store of a port that nothing listens on, so a call that passes its checks fails
/// with `STORE_UNAVAILABLE`.
fn no_server() -> RedisStore {
    redis_store(standalone(format!("redis://127.0.0.1:{}", free_port())))
}

fn seconds(seconds: i64) -> Option<prost_types::Duration> {
    Some(prost_types::Duration { seconds, nanos: 0 })
}

fn message<T>(result: Result<T, StreamError>) -> Result<(), String> {
    result.map(drop).map_err(|error| error.to_string())
}

#[tokio::test]
async fn a_bad_request_fails_before_the_store_calls_redis() {
    let store = no_server();
    let create = async |change: fn(&mut CreateStreamRequest)| {
        let mut request = support::create("s");
        change(&mut request);
        message(store.create_stream(request, "r".to_string()).await)
    };
    let append = async |change: fn(&mut AppendRecordsRequest)| {
        let mut request = support::append("s", &[b"a", b"b"]);
        change(&mut request);
        message(store.append_records(request, "r".to_string()).await)
    };
    let read = async |change: fn(&mut ReadRecordsRequest)| {
        let mut request = support::read("s", &[]);
        change(&mut request);
        message(store.read_records(request).await)
    };
    let describe = async |change: fn(&mut DescribeStreamRequest)| {
        let mut request = support::describe("s");
        change(&mut request);
        message(store.describe_stream(request).await)
    };
    let invalid = |message: &str| format!("stream_invalid_argument: {message}");
    let no_id = || invalid("The Stream id is empty");
    let long_id = || invalid("The Stream id has 4097 bytes, more than 4096");
    let cases = [
        (create(|r| r.stream_id.clear()).await, no_id()),
        (create(|r| r.stream_id = "s".repeat(4097)).await, long_id()),
        (
            create(|r| r.id_conflict_policy = 99).await,
            invalid("The conflict policy 99 is unknown"),
        ),
        (append(|r| r.stream_id.clear()).await, no_id()),
        (
            append(|r| r.producer = None).await,
            invalid("The request has no Producer"),
        ),
        (
            append(|r| r.producer.as_mut().unwrap().kind = None).await,
            invalid("The Producer has no kind"),
        ),
        (
            append(|r| r.records.clear()).await,
            invalid("The batch has no Record"),
        ),
        (
            append(|r| r.records[1].body = None).await,
            invalid("Record 1 of the batch has no body"),
        ),
        (read(|r| r.stream_id.clear()).await, no_id()),
        (
            read(|r| r.after_offset = vec![0; 1025]).await,
            invalid("The after_offset of the read has 1025 bytes, more than 1024"),
        ),
        (
            read(|r| r.after_offset = vec![0; 15]).await,
            invalid(
                "The after_offset of the read is wrong: it has 15 bytes, and an offset of this \
                 Store has 16",
            ),
        ),
        (
            read(|r| r.max_records = -1).await,
            invalid("max_records must be 0 or more"),
        ),
        (
            read(|r| r.max_bytes = -1).await,
            invalid("max_bytes must be 0 or more"),
        ),
        (
            read(|r| r.wait = seconds(-1)).await,
            invalid("wait must be 0 or more"),
        ),
        (
            read(|r| {
                r.wait = Some(prost_types::Duration {
                    seconds: 0,
                    nanos: 1_000_000_000,
                })
            })
            .await,
            invalid("wait exceeds the protobuf Duration range"),
        ),
        (
            read(|r| r.wait = seconds(315_576_000_001)).await,
            invalid("wait exceeds the protobuf Duration range"),
        ),
        (describe(|r| r.stream_id.clear()).await, no_id()),
        // The first check that a request fails decides its error.
        (
            append(|r| {
                r.stream_id.clear();
                r.producer = None;
            })
            .await,
            no_id(),
        ),
        (
            append(|r| {
                r.producer = None;
                r.records.clear();
            })
            .await,
            invalid("The request has no Producer"),
        ),
        (
            read(|r| {
                r.after_offset = vec![0; 15];
                r.max_records = -1;
            })
            .await,
            invalid("max_records must be 0 or more"),
        ),
    ];
    for (result, error) in cases {
        assert_eq!(result, Err(error));
    }

    // The largest values of each check pass it, and the call then needs Redis.
    let longest_wait = ReadRecordsRequest {
        wait: Some(prost_types::Duration {
            seconds: 315_576_000_000,
            nanos: 999_999_999,
        }),
        ..support::read(&"s".repeat(4096), &[0; 16])
    };
    let mut longest_batch = support::append("s", &[]);
    longest_batch.records = vec![record(b""); 1001];
    let unavailable = [
        store.read_records(longest_wait).await.map(drop),
        store
            .append_records(longest_batch, String::new())
            .await
            .map(drop),
    ];
    for result in unavailable {
        let error = result.unwrap_err();
        assert_eq!(error.reason, StreamErrorReason::StoreUnavailable, "{error}");
    }
}
