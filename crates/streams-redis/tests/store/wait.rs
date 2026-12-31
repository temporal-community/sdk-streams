//! Writes that wait for their replicas.

use crate::{
    cluster::slot_of,
    faults::after_outage,
    order::{by, records},
    reads::until_blocked_in,
    support::{
        Cluster, MADE, NoRequestId, Proxy, Redis, append, client, create, keys, read, runtime,
        standalone,
    },
};
use std::{num::NonZeroUsize, sync::Arc, time::Duration};
use temporalio_streams_redis::{
    AnyReason, RedisStoreOptions, StreamError, StreamRuntime, WaitForReplicas,
    proto::{CreateStreamRequest, CreateStreamResponse, StreamIdConflictPolicy},
};

/// Returns a Store whose writes wait for one replica, for up to `timeout`.
fn waits(mut options: RedisStoreOptions, timeout: Duration) -> StreamRuntime {
    let mut wait = WaitForReplicas::new(NonZeroUsize::MIN);
    wait.timeout = timeout;
    options.wait = Some(wait);
    // Redis ends a `WAIT` at its next timer tick, which can be 100 ms after the timeout.
    options.response_timeout = timeout + Duration::from_secs(5);
    runtime(options)
}

/// Panics unless the write failed because its one replica doesn't have it.
fn assert_not_replicated<T, R>(written: Result<T, StreamError<R>>)
where
    R: From<AnyReason> + PartialEq,
{
    let Err(error) = written else {
        panic!("the write didn't wait for its replica");
    };
    let outage = error.reason == R::from(AnyReason::StoreUnavailable);
    let cause = error.message.starts_with("0 of 1 replicas have the write");
    assert!(outage && cause, "{}", error.message);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_write_waits_for_its_replicas() {
    let redis = Redis::start(&[]);
    let replica = redis.start_replica();
    let plain = runtime(standalone(redis.url()));
    let proxy = Proxy::start(redis.port).await;
    // Each Store has its own connections. A `WAIT` covers the last write of its connection, so
    // a call on the connection of an earlier write would wait for that write anyway.
    let short = Duration::from_millis(100);
    let first = waits(standalone(proxy.url()), short);
    let [third, fourth] = [(); 2].map(|()| waits(standalone(redis.url()), short));
    first.create_no_id(&create("s")).await.unwrap();
    first.append_no_id(&append("s", &[b"a"])).await.unwrap();

    replica.pause();
    // Check that retries still wait for replication on a new connection. Lose the first reply
    // after the write. A third request shows that the second timed out waiting for the replica.
    let (batch, batch_id) = (append("s", &[b"b"]), "append-1");
    let tries = proxy.scripts();
    proxy.lose_next_reply();
    let appended = first.append_records(&batch, batch_id);
    proxy.until_scripts(tries + 3).await;
    let (other, other_id) = (create("other"), "create-1");
    plain.create_stream(&other, other_id).await.unwrap();
    assert_not_replicated(third.create_stream(&other, other_id).await);
    let found = CreateStreamRequest {
        id_conflict_policy: StreamIdConflictPolicy::UseExisting as i32,
        ..create("other")
    };
    assert_not_replicated(fourth.create_no_id(&found).await);

    replica.resume();
    let appended = appended.await.unwrap();
    let created = after_outage(|| third.create_stream(&other, other_id)).await;
    assert_eq!(created, Ok(MADE));
    let found = after_outage(|| fourth.create_no_id(&found)).await;
    let existing = CreateStreamResponse { created: false };
    assert_eq!(found, Ok(existing));
    let all = plain.read_records(&read("s", &[])).await.unwrap();
    let bodies = all
        .records
        .iter()
        .map(|record| record.body.clone().unwrap().data);
    assert_eq!(bodies.collect::<Vec<_>>(), [b"a", b"b"]);
    assert_eq!(all.records.last().unwrap().offset, appended.last_offset);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn writes_wait_for_their_replicas_at_the_same_time() {
    let redis = Redis::start(&[]);
    let replica = redis.start_replica();
    let store = Arc::new(waits(standalone(redis.url()), Duration::from_secs(60)));
    let streams = ["a", "b", "c", "d"];
    for stream_id in streams {
        store.create_no_id(&create(stream_id)).await.unwrap();
    }
    replica.pause();
    // Use four Streams because the Store serializes writes to each Stream.
    let writes = streams.map(|stream_id| {
        let store = store.clone();
        tokio::spawn(async move { store.append_no_id(&append(stream_id, &[b"x"])).await })
    });
    // Writes on one connection would block in `WAIT` one after the other.
    until_blocked_in(&redis.url(), "wait", 4).await;
    replica.resume();
    for write in writes {
        write.await.unwrap().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_write_that_waits_gets_a_usable_connection() {
    let redis = Redis::start(&[]);
    let replica = redis.start_replica();
    let store = Arc::new(waits(standalone(redis.url()), Duration::from_secs(60)));
    store.create_no_id(&create("s")).await.unwrap();
    // The server closes the connection of the create, which is idle in the pool, as its idle
    // timeout does.
    let mut kill = redis::cmd("CLIENT");
    kill.arg("KILL").arg("TYPE").arg("normal");
    let _: i64 = kill.query_async(&mut redis.admin().await).await.unwrap();
    store.append_no_id(&append("s", &[b"a"])).await.unwrap();

    // A create that is dropped closes its connection, since its `WAIT` still blocks on the
    // server. So the next write doesn't wait behind it.
    replica.pause();
    let dropped = store.clone();
    let dropped = tokio::spawn(async move { dropped.create_no_id(&create("t")).await });
    until_blocked_in(&redis.url(), "wait", 1).await;
    dropped.abort();
    until_blocked_in(&redis.url(), "wait", 0).await;
    replica.resume();
    store.append_no_id(&append("s", &[b"c"])).await.unwrap();
}

// Check cancellation while waiting for a connection. The append to `s2` holds the only connection
// after the sender for `s` dequeues `a` and `b`.
#[tokio::test]
#[ignore = "needs Redis"]
async fn a_call_dropped_while_its_request_waits_for_a_connection_is_not_written() {
    let redis = Redis::start(&[]);
    let _replica = redis.start_replica();
    let proxy = Proxy::start(redis.port).await;
    let mut options = standalone(proxy.url());
    options.max_blocking_connections = NonZeroUsize::MIN;
    let store = waits(options, Duration::from_secs(60));
    for stream_id in ["s", "s2"] {
        store.create_no_id(&create(stream_id)).await.unwrap();
    }
    store.append_no_id(&append("s", &[b"warm"])).await.unwrap();
    let held = proxy.scripts();
    proxy.pass(held);
    let calls = [b"x", b"a", b"b"].map(|data| by(client("c"), data));
    let first = store.append_records(&calls[0], "");
    proxy.until_scripts(held + 1).await;
    let [kept, dropped] = [1, 2].map(|at| store.append_records(&calls[at], ""));
    let other = append("s2", &[b"y"]);
    let other = store.append_records(&other, "");
    proxy.pass(held + 1);
    first.await.unwrap();
    drop(dropped);
    proxy.pass(usize::MAX);
    kept.await.unwrap();
    other.await.unwrap();
    let data: Vec<_> = records(&store, "s").await;
    let data: Vec<_> = data.iter().map(|(data, _)| data.as_slice()).collect();
    assert_eq!(data, [&b"warm"[..], b"x", b"a"]);
}

// While Redis is down, each request to it opens one connection. The shared connection of the Store
// connects one more time.
#[tokio::test]
#[ignore = "needs Redis"]
async fn a_request_ends_once_its_callers_are_gone_while_redis_is_down() {
    let redis = Redis::start(&[]);
    let _replica = redis.start_replica();
    let proxy = Proxy::start(redis.port).await;
    let store = waits(standalone(proxy.url()), Duration::from_millis(100));
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"warm"])).await.unwrap();
    proxy.down();
    let calls = [b"a", b"b", b"c"].map(|data| by(client("c"), data));
    let dropped = store.append_records(&calls[0], "");
    proxy.until_refused(2).await;
    drop(dropped);
    let next = store.append_records(&calls[1], "");
    // Three connection attempts allow for a pending retry and a reconnect before `b` starts.
    proxy.until_refused(proxy.refused() + 3).await;
    let last = store.append_records(&calls[2], "");
    let tries = proxy.scripts();
    proxy.up();
    next.await.unwrap();
    last.await.unwrap();
    assert_eq!(proxy.scripts(), tries + 2);
}

#[tokio::test]
#[ignore = "needs Redis"]
async fn a_request_whose_callers_are_gone_is_not_sent_again_for_its_replicas() {
    let redis = Redis::start(&[]);
    let replica = redis.start_replica();
    let proxy = Proxy::start(redis.port).await;
    let store = waits(standalone(proxy.url()), Duration::from_millis(100));
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"warm"])).await.unwrap();
    replica.pause();
    // Block the retry at the proxy after the first request writes the batch.
    let tries = proxy.scripts();
    proxy.pass(tries + 1);
    let calls = [&b"gone-call"[..], b"later-call"].map(|data| by(client("c"), data));
    let gone = store.append_records(&calls[0], "");
    proxy.until_scripts(tries + 2).await;
    drop(gone);
    let later = store.append_records(&calls[1], "");
    proxy.pass(tries + 2);
    proxy.until_scripts(tries + 3).await;
    let next = proxy.last_script();
    let has = |data: &[u8]| next.windows(data.len()).any(|bytes| bytes == data);
    assert!(has(b"later-call") && !has(b"gone-call"));
    replica.resume();
    proxy.pass(usize::MAX);
    later.await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_cluster_write_waits_for_the_replica_of_its_own_node() {
    let cluster = Cluster::start_with_replicas().await;
    let store = waits(cluster.options(), Duration::from_millis(100));
    // The Store connects here, while every node of the cluster answers.
    store.create_no_id(&create("first")).await.unwrap();
    // A Stream of the first node, and one of another node.
    let mut streams = [None, None];
    for id in 0.. {
        let [meta, ..] = keys("temporal-streams", &id.to_string());
        let node = cluster.node_of(slot_of(&cluster.nodes[0], &meta).await);
        let on_first = usize::from(node.port != cluster.nodes[0].port);
        streams[on_first].get_or_insert(create(&id.to_string()));
        if streams.iter().all(Option::is_some) {
            break;
        }
    }
    let [Some(first), Some(other)] = streams else {
        unreachable!("the loop ends with both Streams");
    };
    let request_id = "create-1".to_string();
    cluster.replicas[0].pause();
    assert_not_replicated(store.create_stream(&first, &request_id).await);
    // A `WAIT` on any other node would also answer for the first Stream.
    let created = store.create_stream(&other, &request_id).await;
    assert_eq!(created, Ok(MADE));
    cluster.replicas[0].resume();
    let retried = after_outage(|| store.create_stream(&first, &request_id)).await;
    assert_eq!(retried, Ok(MADE));
}

// The `SET` of the count gets no `WAIT`, so a Store that starts while the shard of the count has
// no replica still writes the Streams of the other shards.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_new_store_writes_while_the_shard_of_the_count_has_no_replica() {
    let cluster = Cluster::start_with_replicas().await;
    let short = Duration::from_millis(100);
    // This Store records the count while every replica is there.
    let recorded = waits(cluster.options(), short);
    recorded.create_no_id(&create("first")).await.unwrap();
    let node_of = async |key: &str| cluster.node_of(slot_of(&cluster.nodes[0], key).await);
    let shard = node_of("temporal-streams:{temporal-streams/buckets}").await;
    let mut ids = (0..).map(|id: u32| id.to_string());
    let other = loop {
        let id = ids.next().unwrap();
        let [meta, ..] = keys("temporal-streams", &id);
        if node_of(&meta).await.port != shard.port {
            break create(&id);
        }
    };
    // The shard loses its replica, which can't connect again while it's paused.
    let mut nodes = cluster.nodes.iter();
    let at = nodes.position(|node| node.port == shard.port).unwrap();
    cluster.replicas[at].pause();
    let mut kill = redis::cmd("CLIENT");
    kill.arg("KILL").arg("TYPE").arg("replica");
    let killed: i64 = kill.query_async(&mut shard.admin().await).await.unwrap();
    assert_eq!(killed, 1);
    let created = waits(cluster.options(), short).create_no_id(&other).await;
    assert_eq!(created, Ok(MADE));
}
