//! Reads that wait for a Record.

use crate::support::{
    NoRequestId, Redis, admin, append, client, create, read, record, redis_store, standalone,
};
use redis::aio::MultiplexedConnection;
use std::{num::NonZeroUsize, sync::Arc, time::Duration};
use temporalio_streams_redis::{
    RedisStore,
    proto::{ReadRecordsRequest, ReadRecordsResponse, StreamRecord},
};
use tokio::time::Instant;

/// Returns a read that waits for up to `seconds`.
pub(crate) fn waiting(stream_id: &str, after_offset: &[u8], seconds: i64) -> ReadRecordsRequest {
    let mut request = read(stream_id, after_offset);
    request.wait = Some(Default::default());
    request.wait.as_mut().unwrap().seconds = seconds;
    request
}

/// Returns the number of clients that block in `command` on the server.
async fn blocked(admin: &mut MultiplexedConnection, command: &str) -> usize {
    let clients: String = redis::cmd("CLIENT")
        .arg("LIST")
        .query_async(admin)
        .await
        .unwrap();
    let command = format!(" cmd={command} ");
    let blocked = |client: &&str| client.contains(&command) && client.contains(" flags=b");
    clients.lines().filter(blocked).count()
}

/// Waits until `count` clients block in `XREAD`, so the next write of the test finds them there.
pub(crate) async fn until_blocked(url: &str, count: usize) {
    until_blocked_in(url, "xread", count).await;
}

pub(crate) async fn until_blocked_in(url: &str, command: &str, count: usize) {
    let mut admin = admin(url).await;
    let started = Instant::now();
    while blocked(&mut admin, command).await != count {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "no call blocked"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Returns a page with one Record of the test's client.
pub(crate) fn page(offset: &[u8], data: &[u8]) -> ReadRecordsResponse {
    ReadRecordsResponse {
        records: vec![StreamRecord {
            producer: Some(client("client:test")),
            body: record(data).body,
            offset: offset.to_vec(),
        }],
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_waiting_read_wakes_on_an_append() {
    let redis = Redis::start(&[]);
    let store = Arc::new(redis_store(standalone(redis.url())));
    store.create_no_id(create("s")).await.unwrap();
    let spawn = |request| {
        let store = store.clone();
        tokio::spawn(async move { store.read_records(request).await })
    };

    let read = spawn(waiting("s", &[], 60));
    until_blocked(&redis.url(), 1).await;
    let first = store.append_no_id(append("s", &[b"a"])).await.unwrap();
    assert_eq!(read.await.unwrap(), Ok(page(&first.first_offset, b"a")));

    // An append that comes at any moment of a read wakes it, also before the read blocks.
    let mut after = first.last_offset;
    for round in 0..20 {
        let read = spawn(waiting("s", &after, 60));
        if round % 2 == 0 {
            tokio::task::yield_now().await;
        }
        let appended = store.append_no_id(append("s", &[b"b"])).await.unwrap();
        assert_eq!(read.await.unwrap(), Ok(page(&appended.first_offset, b"b")));
        after = appended.last_offset;
    }

    // With nothing to wake it, a read ends at its deadline with an empty page.
    store.create_no_id(create("quiet")).await.unwrap();
    let mut request = read_for_millis("quiet", 300);
    let started = Instant::now();
    let empty = store.read_records(request.clone()).await.unwrap();
    assert_eq!(empty, ReadRecordsResponse::default());
    assert!(started.elapsed() >= Duration::from_millis(300));
    // A read with no `wait` answers immediately, so a caller can poll.
    request.wait = None;
    assert_eq!(
        store.read_records(request).await,
        Ok(ReadRecordsResponse::default())
    );
    // A read on a Store with the maximum `response_timeout` ends at its own deadline too.
    let mut patient = standalone(redis.url());
    patient.response_timeout = Duration::MAX;
    let patient = redis_store(patient);
    let waited = patient.read_records(read_for_millis("quiet", 50)).await;
    assert_eq!(waited, Ok(ReadRecordsResponse::default()));
}

fn read_for_millis(stream_id: &str, millis: i32) -> ReadRecordsRequest {
    let mut request = read(stream_id, &[]);
    request.wait = Some(Default::default());
    request.wait.as_mut().unwrap().nanos = millis * 1_000_000;
    request
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn reads_over_the_connection_limit_still_get_their_records() {
    let redis = Redis::start(&[]);
    let mut options = standalone(redis.url());
    options.max_blocking_connections = NonZeroUsize::MIN;
    let store: Arc<RedisStore> = Arc::new(redis_store(options));
    store.create_no_id(create("s")).await.unwrap();
    let spawn = |request| {
        let store = store.clone();
        tokio::spawn(async move { store.read_records(request).await })
    };

    let holder = spawn(waiting("s", &[], 60));
    until_blocked(&redis.url(), 1).await;
    let next = spawn(waiting("s", &[], 1));
    tokio::time::sleep(Duration::from_millis(600)).await;
    holder.abort();
    let page_after_wait = tokio::time::timeout(Duration::from_millis(800), next)
        .await
        .expect("pool wait counts toward the read deadline")
        .unwrap()
        .unwrap();
    assert!(page_after_wait.records.is_empty());

    let readers = [spawn(waiting("s", &[], 60)), spawn(waiting("s", &[], 60))];
    until_blocked(&redis.url(), 1).await;
    let appended = store.append_no_id(append("s", &[b"a"])).await.unwrap();
    for reader in readers {
        assert_eq!(
            reader.await.unwrap(),
            Ok(page(&appended.first_offset, b"a"))
        );
    }

    // A read that is dropped closes its connection, since its `XREAD` still blocks on the server.
    // The place is free for the next read.
    let dropped = spawn(waiting("s", &appended.last_offset, 60));
    until_blocked(&redis.url(), 1).await;
    dropped.abort();
    until_blocked(&redis.url(), 0).await;
    let read = spawn(waiting("s", &appended.last_offset, 60));
    until_blocked(&redis.url(), 1).await;
    let next = store.append_no_id(append("s", &[b"b"])).await.unwrap();
    assert_eq!(read.await.unwrap(), Ok(page(&next.first_offset, b"b")));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_read_with_no_limits_gets_a_page_of_the_default_size() {
    let redis = Redis::start(&[]);
    let store = redis_store(standalone(redis.url()));
    // 1,100 Records in batches that end inside a page and inside a range of the read script.
    store.create_no_id(create("many")).await.unwrap();
    for batch in 0..11_u8 {
        let body = [batch];
        let records = [&body[..]; 100];
        store.append_no_id(append("many", &records)).await.unwrap();
    }
    let first = store.read_records(read("many", &[])).await.unwrap();
    let rest = store.read_records(read("many", &first.records.last().unwrap().offset));
    let rest = rest.await.unwrap();
    assert_eq!((first.records.len(), rest.records.len()), (1000, 100));
    for (at, record) in first.records.iter().chain(&rest.records).enumerate() {
        let body = record.body.as_ref().unwrap();
        assert_eq!(body.data, [u8::try_from(at / 100).unwrap()], "Record {at}");
        assert_eq!(record.producer, Some(client("client:test")), "Record {at}");
    }

    // Five Records of 1 MiB, of which three fit in the 4 MiB of a page.
    store.create_no_id(create("large")).await.unwrap();
    let body = vec![7; 1024 * 1024];
    for _ in 0..5 {
        let batch = append("large", &[&body]);
        store.append_no_id(batch).await.unwrap();
    }
    let page = store.read_records(read("large", &[])).await.unwrap();
    assert_eq!(page.records.len(), 3);
}

/// Returns the bytes that the server has sent to its clients so far.
async fn bytes_sent(admin: &mut MultiplexedConnection) -> usize {
    let stats: String = redis::cmd("INFO")
        .arg("stats")
        .query_async(admin)
        .await
        .unwrap();
    let sent = stats
        .lines()
        .find_map(|line| line.strip_prefix("total_net_output_bytes:"));
    sent.unwrap().parse().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_read_with_a_byte_limit_takes_little_more_from_redis() {
    let redis = Redis::start(&[]);
    let mut admin = redis.admin().await;
    let store = redis_store(standalone(redis.url()));
    store.create_no_id(create("s")).await.unwrap();
    // 300 Records of 2 KiB, which is 30 times the limit of the read.
    let body = [7; 2048];
    for _ in 0..3 {
        let batch = append("s", &[&body[..]; 100]);
        store.append_no_id(batch).await.unwrap();
    }
    let limit = 20 * 1024;
    let mut request = read("s", &[]);
    request.max_bytes = limit as i64;
    let before = bytes_sent(&mut admin).await;
    let page = store.read_records(request).await.unwrap();
    let taken = bytes_sent(&mut admin).await - before;
    let size = prost::encoding::message::encoded_len(1, &page.records[0]);
    assert_eq!(page.records.len(), limit / size);
    // The script stops at the limit too, so Redis doesn't send the rest of the Stream for one
    // page. The count has the answers to the test's own two commands, which are small.
    assert!(
        taken < 2 * limit,
        "Redis sent {taken} bytes for a page of {limit}"
    );
}
