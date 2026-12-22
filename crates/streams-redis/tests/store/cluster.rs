//! The cases that only a Redis Cluster has. They are the node of a read that waits, the slots of
//! the buckets, a call that the client sends twice, a slot that migrates, and options for the
//! wrong kind of servers.

use crate::{
    order::{by, records},
    reads::{page, until_blocked, waiting},
    support::{
        Cluster, NoRequestId, Redis, Rng, append, base, bucket, client, create, describe, keys,
        read, reason, recent_keys, requests_key, runtime, seeds, standalone, tries_keys, workflow,
    },
};
use futures_util::FutureExt;
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use temporalio_streams_redis::{
    AnyReason, CreateReason, Fence, RedisServers, RedisStoreOptions,
    proto::{AppendRecordsRequest, StreamErrorReason},
};

const PREFIX: &str = "temporal-streams";

pub(crate) async fn slot_of(node: &Redis, key: &str) -> u16 {
    let mut keyslot = redis::cmd("CLUSTER");
    keyslot.arg("KEYSLOT").arg(key);
    keyslot.query_async(&mut node.admin().await).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_null_endpoint_uses_the_host_of_the_seed_that_answered() {
    let cluster = Cluster::start().await;
    for node in &cluster.nodes {
        redis::cmd("CONFIG")
            .arg(("SET", "cluster-preferred-endpoint-type", "unknown-endpoint"))
            .query_async::<()>(&mut node.admin().await)
            .await
            .unwrap();
    }
    let mut options = cluster.options();
    let RedisServers::Cluster { first, rest } = &mut options.servers else {
        unreachable!()
    };
    let unreachable_seed = format!("redis://127.0.0.2:{}", cluster.seed_port());
    rest.push(std::mem::replace(first, unreachable_seed.parse().unwrap()));
    let store = Arc::new(runtime(options));
    store.create_no_id(&create("s")).await.unwrap();
    let reader = store.clone();
    let read = tokio::spawn(async move { reader.read_records(&waiting("s", &[], 60)).await });
    let [_, log, _] = keys(PREFIX, "s");
    let primary = cluster.node_of(slot_of(&cluster.nodes[0], &log).await);
    until_blocked(&primary.url(), 1).await;
    let appended = store.append_no_id(&append("s", &[b"x"])).await.unwrap();
    assert_eq!(read.await.unwrap(), Ok(page(&appended.last_offset, b"x")));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_waiting_read_blocks_on_the_node_of_its_stream() {
    let cluster = Cluster::start().await;
    let store = Arc::new(runtime(cluster.options()));
    // An id with hash tag characters, or one that isn't ASCII, keeps its bucket as the tag.
    let characters = ['a', '7', '{', '}', '%', ':', '-', 'é'];
    for seed in seeds(1) {
        let mut rng = Rng::new(seed);
        for round in 0..20 {
            let text: String = (0..rng.below(12)).map(|_| rng.pick(&characters)).collect();
            let id = format!("{text}{round}");
            store.create_no_id(&create(&id)).await.unwrap();
            let request = waiting(&id, &[], 60);
            let reader = store.clone();
            let read = tokio::spawn(async move { reader.read_records(&request).await });
            // The three keys are in one slot, or the scripts of the Stream would fail. A read
            // that computes another slot never blocks on this node.
            let [_, log, ..] = keys(PREFIX, &id);
            let node = cluster.node_of(slot_of(&cluster.nodes[0], &log).await);
            until_blocked(&node.url(), 1).await;
            let appended = store.append_no_id(&append(&id, &[b"x"])).await.unwrap();
            let got = read.await.unwrap();
            assert_eq!(
                got,
                Ok(page(&appended.last_offset, b"x")),
                "seed {seed}, {id:?}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn the_streams_of_a_bucket_share_a_slot_and_buckets_and_prefixes_spread() {
    let cluster = Cluster::start().await;
    let store = runtime(cluster.options());
    let node = &cluster.nodes[0];
    let mut admin = cluster.admin().await;
    // Two Streams of one bucket, each with the keys of a client and of a Workflow Producer.
    let ids = (0..).map(|n| format!("pair-{n}"));
    let pair: Vec<_> = ids
        .filter(|id| bucket(id) == bucket("pair-0"))
        .take(2)
        .collect();
    let mut slots = BTreeSet::new();
    for id in &pair {
        store.create_no_id(&create(id)).await.unwrap();
        store.append_no_id(&append(id, &[b"c"])).await.unwrap();
        let by_workflow = AppendRecordsRequest {
            producer: Some(workflow(1)),
            ..append(id, &[b"w"])
        };
        store.append_no_id(&by_workflow).await.unwrap();
        let pattern = format!("{}:*", base(PREFIX, id));
        let written: Vec<String> = redis::cmd("KEYS")
            .arg(pattern)
            .query_async(&mut admin)
            .await
            .unwrap();
        // The meta key, the log, the Producers, the try number and a hash of each Producer.
        assert!(written.len() >= 6, "{written:?}");
        for key in &written {
            slots.insert(slot_of(node, key).await);
        }
    }
    assert_eq!(slots.len(), 1, "{pair:?}");

    // The buckets of these Streams are in different slots, which are on every node.
    let spread: Vec<_> = (0..128).map(|n| format!("spread-{n}")).collect();
    let mut slots = BTreeSet::new();
    for id in &spread {
        store.create_no_id(&create(id)).await.unwrap();
        let [meta, ..] = keys(PREFIX, id);
        let exists: bool = redis::cmd("EXISTS")
            .arg(&meta)
            .query_async(&mut admin)
            .await
            .unwrap();
        assert!(exists, "{meta}");
        slots.insert(slot_of(node, &meta).await);
    }
    let buckets: BTreeSet<_> = spread.iter().map(|id| bucket(id)).collect();
    assert!(buckets.len() > 1);
    assert_eq!(slots.len(), buckets.len());
    for at in &cluster.nodes {
        let served = slots
            .iter()
            .any(|&slot| cluster.node_of(slot).port == at.port);
        assert!(served, "{slots:?}");
    }

    // Another prefix has another hash tag for the same Stream, and here another slot.
    let mut options = cluster.options();
    options.key_prefix = "other".parse().unwrap();
    let other = runtime(options);
    other.create_no_id(&create("spread-0")).await.unwrap();
    let [theirs, ..] = keys("other", "spread-0");
    let exists: bool = redis::cmd("EXISTS")
        .arg(&theirs)
        .query_async(&mut admin)
        .await
        .unwrap();
    assert!(exists, "{theirs}");
    let [ours, ..] = keys(PREFIX, "spread-0");
    assert_ne!(slot_of(node, &theirs).await, slot_of(node, &ours).await);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_cluster_resend_of_one_call_writes_once() {
    let cluster = Cluster::start().await;
    let store = runtime(cluster.options());
    store.create_no_id(&create("s")).await.unwrap();
    // The node has the append script after this call, so the next append runs at its first try.
    store.append_no_id(&append("s", &[b"a"])).await.unwrap();
    // The cluster connection sends a call again when its connection drops. This batch has an
    // empty request id, so only its request key tells Redis that the second one is the same call.
    cluster.lose_next_reply();
    let appended = store.append_no_id(&append("s", &[b"b"])).await.unwrap();
    assert!(cluster.lost_the_reply());
    let all = store.read_records(&read("s", &[])).await.unwrap();
    let bodies = all
        .records
        .iter()
        .map(|record| record.body.clone().unwrap().data);
    assert_eq!(bodies.collect::<Vec<_>>(), [b"a", b"b"]);
    assert_eq!(all.records.last().unwrap().offset, appended.last_offset);
    // The key of the newest try sits in the slot of the Stream, so one script reaches both, and
    // it expires an hour after the last try.
    let [meta, ..] = keys(PREFIX, "s");
    let slot = slot_of(&cluster.nodes[0], &meta).await;
    let node = cluster.node_of(slot);
    let [tries] = tries_keys(&mut node.admin().await, PREFIX, "s")
        .await
        .try_into()
        .unwrap();
    assert_eq!(slot_of(node, &tries).await, slot);
    let left: i64 = redis::cmd("PTTL")
        .arg(&tries)
        .query_async(&mut node.admin().await)
        .await
        .unwrap();
    assert!(0 < left && left <= 60 * 60 * 1000, "{left}");
}

async fn cluster_command(node: &Redis, args: &[&str]) -> String {
    let mut command = redis::cmd("CLUSTER");
    let answer = command.arg(args).query_async(&mut node.admin().await).await;
    answer.unwrap()
}

/// A slot of the test cluster that migrates from the node that has it to another one.
pub(crate) struct Migration<'a> {
    cluster: &'a Cluster,
    slot: String,
    pub(crate) source: &'a Redis,
    pub(crate) target: &'a Redis,
    target_id: String,
}

impl<'a> Migration<'a> {
    /// Starts the migration of the slot of `key`. Every key of the slot is still on its node.
    pub(crate) async fn start(cluster: &'a Cluster, key: &str) -> Self {
        let slot = slot_of(&cluster.nodes[0], key).await;
        let source = cluster.node_of(slot);
        let other = |node: &&Redis| node.port != source.port;
        let target = cluster.nodes.iter().find(other).unwrap();
        let source_id = cluster_command(source, &["MYID"]).await;
        let target_id = cluster_command(target, &["MYID"]).await;
        let slot = slot.to_string();
        cluster_command(target, &["SETSLOT", &slot, "IMPORTING", &source_id]).await;
        cluster_command(source, &["SETSLOT", &slot, "MIGRATING", &target_id]).await;
        Self {
            cluster,
            slot,
            source,
            target,
            target_id,
        }
    }

    /// Moves `keys` to the new node, as a resharding does with each key of the slot.
    pub(crate) async fn move_keys(&self, keys: &[&String]) {
        let _: () = redis::cmd("MIGRATE")
            .arg("127.0.0.1")
            .arg(self.target.port)
            .arg("")
            .arg(0)
            .arg(5000)
            .arg("KEYS")
            .arg(keys)
            .query_async(&mut self.source.admin().await)
            .await
            .unwrap();
    }

    /// Ends the migration, so the new node serves the slot.
    pub(crate) async fn finish(self) {
        for node in &self.cluster.nodes {
            cluster_command(node, &["SETSLOT", &self.slot, "NODE", &self.target_id]).await;
        }
    }
}

/// Returns the keys that a node has, whatever slot they are in.
async fn keys_on(node: &Redis) -> Vec<String> {
    let mut keys: Vec<String> = redis::cmd("KEYS")
        .arg("*")
        .query_async(&mut node.admin().await)
        .await
        .unwrap();
    keys.sort();
    keys
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_stream_is_served_while_its_slot_migrates() {
    let cluster = Cluster::start().await;
    let mut options = cluster.options();
    // The cluster connection tries a call again for most of this time.
    options.response_timeout = Duration::from_secs(1);
    // A later attempt of a Workflow Producer then replaces what its hash holds.
    options.fence = Fence::On;
    let store = Arc::new(runtime(options));
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"a"])).await.unwrap();
    let attempt = |started| AppendRecordsRequest {
        producer: Some(workflow(started)),
        ..append("s", &[b"w"])
    };
    store.append_no_id(&attempt(1)).await.unwrap();

    // A Stream with no Record in the bucket of `s`. Its first append makes its log and its
    // Producers, so its keys exist only in part while the slot migrates, on either node.
    let mut ids = (0..).map(|n| format!("fresh-{n}"));
    let fresh = ids.find(|id| bucket(id) == bucket("s")).unwrap();
    store.create_no_id(&create(&fresh)).await.unwrap();
    let [meta, log, producers] = keys(PREFIX, "s");
    let [fresh_meta, fresh_log, _] = keys(PREFIX, &fresh);
    let migration = Migration::start(&cluster, &meta).await;
    let (source, target) = (migration.source, migration.target);

    // Redis refuses to run an append that makes a key, and nothing of it is written. That's the
    // first append of a Stream, and the first append of a Producer to a Stream with Records. The
    // Store tries such an append again until the slot is on one node.
    let first_of_stream = append(&fresh, &[b"x"]);
    let first_of_producer = AppendRecordsRequest {
        producer: Some(client("new")),
        ..append("s", &[b"n"])
    };
    let unchanged = async || {
        let described = store.describe_stream(&describe(&fresh)).await;
        let (on_source, on_target) = (keys_on(source).await, keys_on(target).await);
        assert!(!on_source.contains(&fresh_log) && !on_target.contains(&fresh_log));
        (described, on_source, on_target)
    };
    let before = unchanged().await;
    let tries = cluster.scripts();
    let mut fresh_append = Box::pin(store.append_no_id(&first_of_stream));
    assert!(fresh_append.as_mut().now_or_never().is_none());
    cluster.until_scripts(tries + 2).await;
    assert_eq!(unchanged().await, before);

    // The source still has every key of the Stream, so it serves it. A new period replaces what a
    // hash of the client holds, and the test makes it start now.
    let [recent_0, recent_1] = recent_keys(PREFIX, "s", &client("client:test"));
    for key in [&recent_0, &recent_1] {
        let _: i64 = redis::cmd("HINCRBY")
            .arg(key)
            .arg("p")
            .arg(-2)
            .query_async(&mut source.admin().await)
            .await
            .unwrap();
    }
    store.append_no_id(&append("s", &[b"b"])).await.unwrap();
    store.append_no_id(&attempt(2)).await.unwrap();

    let requests = requests_key(PREFIX, "s", &workflow(1));
    let [tries] = tries_keys(&mut source.admin().await, PREFIX, "s")
        .await
        .try_into()
        .unwrap();
    migration
        .move_keys(&[
            &meta,
            &log,
            &producers,
            &tries,
            &requests,
            &recent_0,
            &recent_1,
            &fresh_meta,
        ])
        .await;
    // The target has every key, and the source redirects each call to it. The Stream doesn't wait
    // for the append of another Stream.
    store.append_no_id(&attempt(3)).await.unwrap();
    let third = store.append_no_id(&append("s", &[b"c"])).await.unwrap();
    let all = store.read_records(&read("s", &[])).await.unwrap();
    assert_eq!(all.records.len(), 6);
    assert_eq!(all.records.last().unwrap().offset, third.last_offset);
    // A read that waits can't block while the slot migrates, so it polls and still gets a Record.
    let request = waiting("s", &third.last_offset, 60);
    let reader = store.clone();
    let waiting_read = tokio::spawn(async move { reader.read_records(&request).await });
    let fourth = store.append_no_id(&append("s", &[b"d"])).await.unwrap();
    assert_eq!(
        waiting_read.await.unwrap(),
        Ok(page(&fourth.last_offset, b"d"))
    );
    let before = (keys_on(source).await, keys_on(target).await);
    let described = store.describe_stream(&describe("s")).await;
    let tries = cluster.scripts();
    let mut producer_append = Box::pin(store.append_no_id(&first_of_producer));
    assert!(producer_append.as_mut().now_or_never().is_none());
    cluster.until_scripts(tries + 2).await;
    assert!(fresh_append.as_mut().now_or_never().is_none());
    assert!(producer_append.as_mut().now_or_never().is_none());
    assert_eq!(store.describe_stream(&describe("s")).await, described);
    assert_eq!((keys_on(source).await, keys_on(target).await), before);

    migration.finish().await;
    let first = fresh_append.await.unwrap();
    let all = store.read_records(&read(&fresh, &[])).await;
    assert_eq!(all, Ok(page(&first.last_offset, b"x")));
    let newest = producer_append.await.unwrap();
    let all = store.read_records(&read("s", &[])).await.unwrap();
    assert_eq!(all.records.len(), 8);
    assert_eq!(all.records.last().unwrap().offset, newest.last_offset);
}

// The sender of the Stream runs at the first await, so the calls before it go in one request.
#[tokio::test]
#[ignore = "needs Redis"]
async fn a_known_producer_waits_behind_a_new_one_while_their_slot_migrates() {
    let cluster = Cluster::start().await;
    let mut options = cluster.options();
    // The cluster connection tries a call again for most of this time.
    options.response_timeout = Duration::from_secs(1);
    let store = runtime(options);
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&by(workflow(1), b"w")).await.unwrap();
    // The script of a request has the keys of each call. One script call shows they share a slot.
    let tries = cluster.scripts();
    let calls = [by(client("known"), b"k"), by(workflow(1), b"x")];
    let appends: Vec<_> = calls
        .iter()
        .map(|call| store.append_records(call, ""))
        .collect();
    for append in appends {
        append.await.unwrap();
    }
    assert_eq!(cluster.scripts(), tries + 1);

    let [meta, log, producers] = keys(PREFIX, "s");
    let requests = requests_key(PREFIX, "s", &workflow(1));
    let [recent_0, recent_1] = recent_keys(PREFIX, "s", &client("known"));
    let migration = Migration::start(&cluster, &meta).await;
    let described = store.describe_stream(&describe("s")).await;
    // Redis refuses the first append of a Producer while the slot migrates, since it makes keys.
    // It refuses the whole script, so the known Producer's append after it waits too.
    let tries = cluster.scripts();
    let calls = [by(client("new"), b"n"), by(workflow(1), b"y")];
    let mut appends: Vec<_> = calls
        .iter()
        .map(|call| Box::pin(store.append_records(call, "")))
        .collect();
    cluster.until_scripts(tries + 2).await;
    for append in &mut appends {
        assert!(append.as_mut().now_or_never().is_none());
    }
    assert_eq!(store.describe_stream(&describe("s")).await, described);

    let tries = tries_keys(&mut migration.source.admin().await, PREFIX, "s").await;
    let [tries] = tries.try_into().unwrap();
    let moved = [
        &meta, &log, &producers, &tries, &requests, &recent_0, &recent_1,
    ];
    migration.move_keys(&moved).await;
    migration.finish().await;
    let mut last = Vec::new();
    for append in appends {
        last.push(append.await.unwrap().last_offset);
    }
    let all = records(&store, "s").await;
    let data: Vec<_> = all.iter().map(|(data, _)| data.as_slice()).collect();
    assert_eq!(data, [&b"w"[..], b"k", b"x", b"n", b"y"]);
    let offsets: Vec<_> = all[3..].iter().map(|(_, offset)| offset.clone()).collect();
    assert_eq!(offsets, last);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn the_wrong_kind_of_servers_is_an_outage_that_says_its_cause() {
    let cluster = Cluster::start().await;
    let node = &cluster.nodes[0];
    // A Stream of another node, which this node redirects to.
    let mut id = 0;
    loop {
        let [meta, ..] = keys(PREFIX, &id.to_string());
        if cluster.node_of(slot_of(node, &meta).await).port != node.port {
            break;
        }
        id += 1;
    }
    let one_server = runtime(standalone(node.url()));
    let error = one_server
        .create_no_id(&create(&id.to_string()))
        .await
        .unwrap_err();
    assert_eq!(
        error.reason,
        CreateReason::Other(AnyReason::StoreUnavailable)
    );
    assert!(
        error.message.contains("needs `RedisServers::Cluster`"),
        "{error}"
    );

    let redis = Redis::start(&[]);
    let options = RedisStoreOptions::new(RedisServers::Cluster {
        first: redis.url().parse().unwrap(),
        rest: Vec::new(),
    });
    let created = runtime(options).create_no_id(&create("s")).await;
    assert_eq!(reason(created), StreamErrorReason::StoreUnavailable);
}
