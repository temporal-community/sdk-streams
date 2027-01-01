//! The access rules of `docs/redis.md`. A Redis user with exactly the keys and the commands of
//! its role runs every call of that role.

use crate::{
    cluster::Migration,
    order::{by, records},
    reads::{page, until_blocked, waiting},
    support::{
        Cluster, NOTIFIERS, NoRequestId, Proxy, Redis, admin, append, base, client, create,
        describe, keys, outbox, read, reason, runtime, store_keys, watch,
    },
};
use redis::aio::ConnectionLike;
use std::{collections::BTreeSet, num::NonZeroUsize, sync::Arc};
use temporalio_streams_redis::{
    RedisServers, RedisStoreOptions, StreamRuntime, WaitForReplicas,
    proto::{AppendRecordsRequest, ReadRecordsResponse, StreamErrorReason},
};

const DOCS: &str = include_str!("../../docs/redis.md");
const PREFIX: &str = "acl";

/// How the access rule of each role starts in the docs.
const PRODUCER: &str = "A Producer creates";
const READER: &str = "A Reader reads";
const CLUSTER: &str = "On a Redis Cluster, each user";

/// Returns the commands that one access rule of the docs lists, each with its `+`. A rule is a
/// list item, and `start` is how it starts. The commands are those of its first sentence that
/// has any, or with `also`, those of its sentence that has that word.
fn documented(start: &str, also: Option<&str>) -> Vec<String> {
    let rule = DOCS.split("\n- ").find(|rule| rule.starts_with(start));
    let rule = rule
        .unwrap()
        .split("\n\n")
        .next()
        .unwrap()
        .replace('\n', " ");
    let mut sentences = rule.split(". ");
    let sentence = match also {
        None => sentences.find(|sentence| sentence.contains('+')),
        Some(word) => sentences.find(|sentence| sentence.contains(word)),
    };
    let words = sentence.unwrap().split_whitespace();
    let words = words.map(|word| word.trim_matches(['`', '.']));
    let commands = words.filter(|word| word.starts_with('+'));
    commands.map(str::to_string).collect()
}

/// Returns the Redis commands that a script calls, as the access rules write them.
fn called(script: &str) -> BTreeSet<String> {
    let calls = script.split("redis.call('").skip(1);
    let commands = calls.map(|call| format!("+{}", call.split('\'').next().unwrap()));
    commands.map(|command| command.to_lowercase()).collect()
}

#[test]
fn each_script_calls_the_commands_that_the_docs_list() {
    let state = include_str!("../../lua/state.lua");
    let writes = [
        state,
        include_str!("../../lua/write.lua"),
        include_str!("../../lua/create.lua"),
        include_str!("../../lua/append.lua"),
    ];
    let reads = [
        state,
        include_str!("../../lua/read.lua"),
        include_str!("../../lua/describe.lua"),
    ];
    // The Store sends these itself, to run a script and to load one that Redis lacks.
    let sent = |command: &String| command.starts_with("+evalsha") || command == "+script|load";
    // The Store also checks the bucket count with one command outside the scripts.
    for (role, scripts, count) in [
        (PRODUCER, &writes[..], "+set"),
        (READER, &reads[..], "+get"),
    ] {
        let listed = documented(role, None).into_iter().filter(|c| !sent(c));
        let listed: BTreeSet<String> = listed.collect();
        let mut needed: BTreeSet<String> =
            scripts.iter().flat_map(|script| called(script)).collect();
        needed.insert(count.to_string());
        assert_eq!(listed, needed, "{role}");
    }
}

/// How the ACL patterns of each role start. A Producer has the keys and the channels of the prefix.
/// A Reader can only read the keys.
const WRITES: &[&str] = &["~", "&"];
const READS: &[&str] = &["%R~"];

/// Creates a Redis user with the password `pw`, the access `patterns` of a role and the commands in
/// `rules`.
async fn user(
    admin: &mut impl ConnectionLike,
    name: &str,
    patterns: &[&str],
    rules: &[&Vec<String>],
) {
    let mut acl = redis::cmd("ACL");
    acl.arg("SETUSER")
        .arg(name)
        .arg("reset")
        .arg("on")
        .arg(">pw");
    for pattern in patterns {
        acl.arg(format!("{pattern}{PREFIX}:*"));
    }
    for commands in rules {
        acl.arg(commands);
    }
    let _: () = acl.query_async(admin).await.unwrap();
}

fn store(servers: RedisServers, wait: Option<WaitForReplicas>) -> Arc<StreamRuntime> {
    let mut options = RedisStoreOptions::new(servers);
    options.key_prefix = PREFIX.parse().unwrap();
    options.wait = wait;
    Arc::new(runtime(options))
}

/// Runs every call of the two roles on a Stream, each with the Store of its role.
async fn run_roles(producer: &StreamRuntime, reader: &Arc<StreamRuntime>, blocks_on: &str) {
    producer.create_no_id(&create("s")).await.unwrap();
    let request = waiting("s", &[], 60);
    let waiting_reader = reader.clone();
    let read_ahead = tokio::spawn(async move { waiting_reader.read_records(&request).await });
    until_blocked(blocks_on, 1).await;
    // With watches on the Stream, the append also runs `ZADD`, `PUBLISH` and `HDEL`.
    watch(&mut admin(blocks_on).await, PREFIX, "s", &NOTIFIERS).await;
    let first = producer.append_no_id(&append("s", &[b"a"])).await.unwrap();
    assert_eq!(
        read_ahead.await.unwrap(),
        Ok(page(&first.last_offset, b"a"))
    );
    let described = reader.describe_stream(&describe("s")).await.unwrap();
    assert_eq!(described.last_offset, first.last_offset);
    // A read with no wait, which runs only the script.
    let rest = reader.read_records(&read("s", &first.last_offset)).await;
    assert_eq!(rest, Ok(ReadRecordsResponse::default()));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_user_with_the_documented_access_runs_its_role() {
    let redis = Redis::start(&[]);
    let _replica = redis.start_replica();
    let mut admin = redis.admin().await;
    let url = |user: &str| format!("redis://{user}:pw@127.0.0.1:{}", redis.port);
    let store =
        |user: &str, wait| store(RedisServers::Standalone(url(user).parse().unwrap()), wait);
    let (writes, reads) = (documented(PRODUCER, None), documented(READER, None));
    let waits = documented(PRODUCER, Some("wait"));
    let blocks = documented(READER, Some("waits"));
    user(&mut admin, "producer", WRITES, &[&writes, &waits]).await;
    user(&mut admin, "reader", READS, &[&reads, &blocks]).await;
    let producer = store("producer", Some(WaitForReplicas::new(NonZeroUsize::MIN)));
    run_roles(&producer, &store("reader", None), &redis.url()).await;

    // Read access to the keys doesn't let a user write, whatever its commands are.
    user(&mut admin, "read-only", READS, &[&writes]).await;
    let read_only = store("read-only", None);
    let unavailable = StreamErrorReason::StoreUnavailable;
    assert_eq!(
        reason(read_only.create_no_id(&create("other")).await),
        unavailable
    );
    let [meta, ..] = keys(PREFIX, "other");
    let exists: bool = redis::cmd("EXISTS")
        .arg(meta)
        .query_async(&mut admin)
        .await
        .unwrap();
    assert!(!exists);

    // Redis commits the write and then rejects `WAIT`, so the error must identify the missing
    // `+wait` permission.
    user(&mut admin, "no-wait", WRITES, &[&writes]).await;
    let no_wait = store("no-wait", Some(WaitForReplicas::new(NonZeroUsize::MIN)));
    let error = no_wait.create_no_id(&create("w")).await.unwrap_err();
    assert_eq!(StreamErrorReason::from(error.reason), unavailable);
    assert!(error.message.contains("'wait'"), "{}", error.message);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_user_with_the_documented_access_runs_its_role_on_a_cluster() {
    let cluster = Cluster::start().await;
    let on_cluster = documented(CLUSTER, None);
    let (writes, reads) = (documented(PRODUCER, None), documented(READER, None));
    let blocks = documented(READER, Some("waits"));
    // Each node has its own users.
    for node in &cluster.nodes {
        let mut admin = node.admin().await;
        user(&mut admin, "producer", WRITES, &[&writes, &on_cluster]).await;
        user(&mut admin, "reader", READS, &[&reads, &blocks, &on_cluster]).await;
    }
    let store = |user: &str| {
        let url = format!("redis://{user}:pw@127.0.0.1:{}", cluster.seed_port());
        let (first, rest) = (url.parse().unwrap(), Vec::new());
        store(RedisServers::Cluster { first, rest }, None)
    };
    let (producer, reader) = (store("producer"), store("reader"));
    let [_, log, ..] = keys(PREFIX, "s");
    let node = cluster.node_of(crate::cluster::slot_of(&cluster.nodes[0], &log).await);
    run_roles(&producer, &reader, &node.url()).await;

    // While a slot migrates, the node that gives it away sends a call to the other node, and the
    // call needs one more command there.
    producer.create_no_id(&create("moves")).await.unwrap();
    let first = producer
        .append_no_id(&append("moves", &[b"a"]))
        .await
        .unwrap();
    let [moved_meta, moved_log, moved_producers] = keys(PREFIX, "moves");
    let migration = Migration::start(&cluster, &moved_meta).await;
    let mut admin = migration.source.admin().await;
    let tries = store_keys(&mut admin, PREFIX, "moves", "tries").await;
    let window = store_keys(&mut admin, PREFIX, "moves", "window").await;
    migration
        .move_keys(&[
            &moved_meta,
            &moved_log,
            &moved_producers,
            &tries[0],
            &window[0],
        ])
        .await;
    let second = producer
        .append_no_id(&append("moves", &[b"b"]))
        .await
        .unwrap();
    let after = reader
        .read_records(&read("moves", &first.last_offset))
        .await;
    assert_eq!(after, Ok(page(&second.last_offset, b"b")));
    let described = reader.describe_stream(&describe("moves")).await.unwrap();
    assert_eq!(described.last_offset, second.last_offset);
    migration.finish().await;
}

// The runtime has one thread, so the sender starts at the first await and batches all the appends
// that are queued before it.
#[tokio::test]
#[ignore = "needs Redis"]
async fn a_call_dropped_while_its_user_lacks_a_command_on_one_key_is_not_written() {
    let redis = Redis::start(&[]);
    let proxy = Proxy::start(redis.port).await;
    let mut admin = redis.admin().await;
    // Preload the script to avoid counting a `NOSCRIPT` retry.
    let loads = store(RedisServers::Standalone(redis.url().parse().unwrap()), None);
    // The commands that an append runs on each key, in this order: metadata, log, Producers,
    // request number, window and outbox. The script also runs `TIME` and `PUBLISH`.
    let runs: [&[&str]; 6] = [
        &["+hmget", "+hset", "+hdel", "+pexpireat"],
        &["+xrange", "+xadd", "+pexpireat"],
        &["+hget", "+hset", "+pexpireat"],
        &["+hget", "+hset", "+pexpireat"],
        &["+get", "+set", "+pexpireat"],
        &["+zadd"],
    ];
    let channels = format!("&{PREFIX}:*");
    let no_key = ["+time", "+publish", &channels];
    let on_keys: Vec<_> = documented(PRODUCER, None)
        .into_iter()
        .filter(|c| !["+evalsha", "+script|load"].contains(&c.as_str()))
        .filter(|c| !no_key.contains(&c.as_str()))
        .collect();
    let run: BTreeSet<_> = runs
        .iter()
        .flat_map(|commands| commands.iter().copied())
        .collect();
    assert_eq!(run, on_keys.iter().map(String::as_str).collect());
    let lacks = runs.iter().enumerate();
    let lacks = lacks.flat_map(|(at, commands)| commands.iter().map(move |c| (Some(at), *c)));
    let lacks = no_key.map(|c| (None, c)).into_iter().chain(lacks);
    for (n, (at, lacked)) in lacks.enumerate() {
        let stream_id = format!("s{n}");
        loads.create_no_id(&create(&stream_id)).await.unwrap();
        // A Record makes the script read the log with `XRANGE`.
        let warm = append(&stream_id, &[b"warm"]);
        loads.append_no_id(&warm).await.unwrap();
        let [meta, log, producers] = keys(PREFIX, &stream_id);
        let [tries, window] =
            ["tries", "window"].map(|kind| format!("{}:{kind}:*", base(PREFIX, &stream_id)));
        let outbox = outbox(PREFIX, &stream_id);
        let name = format!("u{n}");
        let mut acl = redis::cmd("ACL");
        acl.arg("SETUSER")
            .arg(&name)
            .arg("reset")
            .arg("on")
            .arg(">pw");
        acl.arg("~*").arg("+evalsha");
        // An append sends the count of buckets with `SET` before its script.
        acl.arg(format!("(~{PREFIX}:{{{PREFIX}/buckets}} +set)"));
        acl.arg(no_key.iter().filter(|c| **c != lacked).collect::<Vec<_>>());
        let on = [meta, log, producers, tries, window, outbox];
        for (place, key) in on.iter().enumerate() {
            let allowed = on_keys.iter().filter(|c| at != Some(place) || *c != lacked);
            let allowed: Vec<_> = allowed.map(String::as_str).collect();
            acl.arg(format!("(~{key} {})", allowed.join(" ")));
        }
        let _: () = acl.query_async(&mut admin).await.unwrap();
        let url = format!("redis://{name}:pw@127.0.0.1:{}", proxy.port);
        let store = store(RedisServers::Standalone(url.parse().unwrap()), None);
        let tries = proxy.scripts();
        let calls = [b"a", b"b"].map(|data| AppendRecordsRequest {
            stream_id: stream_id.clone(),
            ..by(client("c"), data)
        });
        let dropped = store.append_records(&calls[0], "");
        let later = store.append_records(&calls[1], "");
        proxy.until_scripts(tries + 2).await;
        drop(dropped);
        let mut grant = redis::cmd("ACL");
        grant
            .arg("SETUSER")
            .arg(&name)
            .arg("allcommands")
            .arg("allkeys")
            .arg("allchannels");
        let _: () = grant.query_async(&mut admin).await.unwrap();
        later.await.unwrap();
        let data = records(&loads, &stream_id).await;
        let data: Vec<_> = data.iter().map(|(data, _)| data.as_slice()).collect();
        assert_eq!(data, [&b"warm"[..], b"b"], "{lacked} on key {at:?}");
    }
}
