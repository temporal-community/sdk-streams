//! Redis Cluster tests for blocking reads, bucket placement, calls that the cluster client sends
//! twice, slot migration and options for the wrong kind of servers.

use crate::{
    reads::{page, until_blocked, waiting},
    support::{
        Cluster, NOTIFIERS, NoRequestId, Redis, Rng, append, base, bucket, create, describe, keys,
        outbox, read, reason, runtime, seeds, standalone, store_keys, watch, workflow_append,
    },
};
use futures_util::FutureExt;
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use temporalio_streams_redis::{
    AnyReason, CreateReason, RedisServers, RedisStoreOptions, proto::StreamErrorReason,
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
    // The hash tag of a key is `<prefix>/<bucket>`, also when the Stream id has braces or
    // characters that aren't ASCII.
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
    // Two Streams of one bucket, each with every kind of key.
    let ids = (0..).map(|n| format!("pair-{n}"));
    let pair: Vec<_> = ids
        .filter(|id| bucket(id) == bucket("pair-0"))
        .take(2)
        .collect();
    let mut slots = BTreeSet::new();
    for id in &pair {
        store.create_no_id(&create(id)).await.unwrap();
        store.append_no_id(&append(id, &[b"a"])).await.unwrap();
        let pattern = format!("{}:*", base(PREFIX, id));
        let written: Vec<String> = redis::cmd("KEYS")
            .arg(pattern)
            .query_async(&mut admin)
            .await
            .unwrap();
        // The meta key, the log, the Producers, the request number and the window of the Store.
        assert_eq!(written.len(), 5, "{written:?}");
        for key in &written {
            slots.insert(slot_of(node, key).await);
        }
    }
    assert_eq!(slots.len(), 1, "{pair:?}");

    // Here each bucket of these Streams has a separate slot, and every node has some of them.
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

    // For this Stream the second prefix changes both the hash tag and the slot.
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
    // The request number key must share the slot of the Stream for the script to run. It expires 24
    // hours after the last request.
    let [meta, ..] = keys(PREFIX, "s");
    let slot = slot_of(&cluster.nodes[0], &meta).await;
    let node = cluster.node_of(slot);
    let [tries] = store_keys(&mut node.admin().await, PREFIX, "s", "tries")
        .await
        .try_into()
        .unwrap();
    assert_eq!(slot_of(node, &tries).await, slot);
    let left: i64 = redis::cmd("PTTL")
        .arg(&tries)
        .query_async(&mut node.admin().await)
        .await
        .unwrap();
    let hour = 60 * 60 * 1000;
    assert!(23 * hour < left && left <= 24 * hour, "{left}");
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
    let new_store = runtime(options.clone());
    let store = Arc::new(runtime(options));
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"a"])).await.unwrap();

    // A Stream with no Record in the bucket of `s`. Its first append makes its log and its
    // Producers, so its keys exist only in part while the slot migrates, on either node.
    let mut ids = (0..).map(|n| format!("fresh-{n}"));
    let fresh = ids.find(|id| bucket(id) == bucket("s")).unwrap();
    store.create_no_id(&create(&fresh)).await.unwrap();
    let [meta, log, producers] = keys(PREFIX, "s");
    let [fresh_meta, fresh_log, _] = keys(PREFIX, &fresh);
    let migration = Migration::start(&cluster, &meta).await;
    let (source, target) = (migration.source, migration.target);

    // During a migration, Redis rejects a script when only some of its keys exist, and writes
    // nothing. Check the retries of the first append to a Stream, and of the first append of a
    // Store to a Stream with Records.
    let first_of_stream = append(&fresh, &[b"x"]);
    let first_of_store = append("s", &[b"n"]);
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

    // The source node still has every key, so it serves the Stream. A new Producer only adds a hash
    // field.
    store.append_no_id(&append("s", &[b"b"])).await.unwrap();
    let new_producer = workflow_append(1, 1, b"w");
    store.append_no_id(&new_producer).await.unwrap();

    let mut admin = source.admin().await;
    let tries = store_keys(&mut admin, PREFIX, "s", "tries").await;
    let window = store_keys(&mut admin, PREFIX, "s", "window").await;
    migration
        .move_keys(&[&meta, &log, &producers, &tries[0], &window[0], &fresh_meta])
        .await;
    // Once the target has every key, the source redirects calls there. A blocked append on another
    // Stream must not delay this one.
    let third = store.append_no_id(&append("s", &[b"c"])).await.unwrap();
    let all = store.read_records(&read("s", &[])).await.unwrap();
    assert_eq!(all.records.len(), 4);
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
    let mut store_append = Box::pin(new_store.append_no_id(&first_of_store));
    assert!(store_append.as_mut().now_or_never().is_none());
    cluster.until_scripts(tries + 2).await;
    assert!(fresh_append.as_mut().now_or_never().is_none());
    assert!(store_append.as_mut().now_or_never().is_none());
    assert_eq!(store.describe_stream(&describe("s")).await, described);
    assert_eq!((keys_on(source).await, keys_on(target).await), before);

    migration.finish().await;
    let first = fresh_append.await.unwrap();
    let all = store.read_records(&read(&fresh, &[])).await;
    assert_eq!(all, Ok(page(&first.last_offset, b"x")));
    let newest = store_append.await.unwrap();
    let all = store.read_records(&read("s", &[])).await.unwrap();
    assert_eq!(all.records.len(), 6);
    assert_eq!(all.records.last().unwrap().offset, newest.last_offset);
}

// When a watched Stream needs a new outbox key, its append must wait until migration ends.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn an_append_to_a_watched_stream_waits_for_the_outbox_while_its_slot_migrates() {
    let cluster = Cluster::start().await;
    let mut options = cluster.options();
    // The cluster connection tries a call again for most of this time.
    options.response_timeout = Duration::from_secs(1);
    let store = runtime(options);
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"a"])).await.unwrap();
    let [meta, log, producers] = keys(PREFIX, "s");
    let migration = Migration::start(&cluster, &meta).await;
    let mut admin = migration.source.admin().await;
    watch(&mut admin, PREFIX, "s", &NOTIFIERS[..1]).await;

    // The first script call returns `WATCHED`. Redis refuses the retry, because the outbox doesn't
    // exist and its slot migrates.
    let (before, tries) = (
        store.describe_stream(&describe("s")).await,
        cluster.scripts(),
    );
    let second = append("s", &[b"b"]);
    let mut waits = Box::pin(store.append_no_id(&second));
    assert!(waits.as_mut().now_or_never().is_none());
    cluster.until_scripts(tries + 3).await;
    assert!(waits.as_mut().now_or_never().is_none());
    assert_eq!(store.describe_stream(&describe("s")).await, before);

    let tries = store_keys(&mut admin, PREFIX, "s", "tries").await;
    let window = store_keys(&mut admin, PREFIX, "s", "window").await;
    let target = migration.target;
    migration
        .move_keys(&[&meta, &log, &producers, &tries[0], &window[0]])
        .await;
    migration.finish().await;
    waits.await.unwrap();
    let mut due = redis::cmd("ZRANGE");
    due.arg(outbox(PREFIX, "s")).arg(0).arg(-1);
    let due: Vec<String> = due.query_async(&mut target.admin().await).await.unwrap();
    assert_eq!(due, [format!("{}s", NOTIFIERS[0])]);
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
