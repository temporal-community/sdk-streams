//! The checks of a request, which come before any call of Redis.

use crate::support::{self, free_port, record, standalone, stream_ref};
use std::{fmt::Display, sync::Arc};
use temporalio_streams_redis::{
    RedisStore, StreamError, StreamRuntime,
    proto::{
        StreamErrorReason,
        sdk::{
            AppendRecordsRequest, CreateStreamRequest, DescribeStreamRequest, ReadRecordsRequest,
        },
    },
    record::StoreLimits,
};

/// Returns the Store of a port that nothing listens on, behind the runtime with no batch limits as
/// a lang bridge has it. A call that passes the checks fails with `STORE_UNAVAILABLE`.
fn no_server() -> StreamRuntime {
    let options = standalone(format!("redis://127.0.0.1:{}", free_port()));
    let store = RedisStore::new(options).unwrap();
    StreamRuntime::new(Arc::new(store), StoreLimits::UNBOUNDED)
}

fn seconds(seconds: i64) -> Option<prost_types::Duration> {
    Some(prost_types::Duration { seconds, nanos: 0 })
}

fn message<T, R>(result: Result<T, StreamError<R>>) -> Result<(), String>
where
    StreamError<R>: Display,
{
    result.map(drop).map_err(|error| error.to_string())
}

#[tokio::test]
async fn a_bad_request_fails_before_the_store_calls_redis() {
    let runtime = no_server();
    let create = async |change: fn(&mut CreateStreamRequest)| {
        let mut request = support::create("s");
        change(&mut request);
        message(runtime.create_stream(request, "r".to_string()).await)
    };
    let append = async |change: fn(&mut AppendRecordsRequest)| {
        let mut request = support::append("s", &[b"a", b"b"]);
        change(&mut request);
        message(runtime.append_records(request, "r".to_string()).await)
    };
    let read = async |change: fn(&mut ReadRecordsRequest)| {
        let mut request = support::read("s", &[]);
        change(&mut request);
        message(runtime.read_records(request).await)
    };
    let describe = async |change: fn(&mut DescribeStreamRequest)| {
        let mut request = support::describe("s");
        change(&mut request);
        message(runtime.describe_stream(request).await)
    };
    let invalid = |message: &str| format!("stream_invalid_argument: {message}");
    let no_id = || invalid("The Stream id is empty");
    let long_id = || invalid("The Stream id has 4097 bytes, more than 4096");
    let cases = [
        (create(|r| r.new_stream_ref = stream_ref("")).await, no_id()),
        (
            create(|r| r.new_stream_ref = stream_ref(&"s".repeat(4097))).await,
            long_id(),
        ),
        (
            create(|r| r.id_conflict_policy = 99).await,
            invalid("The conflict policy 99 is unknown"),
        ),
        (append(|r| r.stream_ref = stream_ref("")).await, no_id()),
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
        (read(|r| r.stream_ref = stream_ref("")).await, no_id()),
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
        (describe(|r| r.stream_ref = stream_ref("")).await, no_id()),
        // The first check that a request fails decides its error.
        (
            append(|r| {
                r.stream_ref = stream_ref("");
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
    let read = runtime.read_records(longest_wait).await.unwrap_err();
    let appended = runtime.append_records(longest_batch, String::new()).await;
    let appended = appended.unwrap_err();
    for (reason, error) in [
        (StreamErrorReason::from(read.reason), read.to_string()),
        (
            StreamErrorReason::from(appended.reason),
            appended.to_string(),
        ),
    ] {
        assert_eq!(reason, StreamErrorReason::StoreUnavailable, "{error}");
    }
}
