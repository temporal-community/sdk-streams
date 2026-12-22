//! The order of the appends to a Stream, the requests that carry them, and their tries through an
//! outage.

use crate::support::{
    NoRequestId, Proxy, Redis, Rng, append, client, create, keys, read, recent_keys, record,
    requests_key, runtime, seeds, send_raw, standalone, tries_keys, workflow,
};
use futures_util::FutureExt;
use std::{
    collections::{BTreeMap, HashMap},
    num::NonZeroUsize,
    sync::Arc,
    time::Duration,
};
use temporalio_streams_redis::{
    Fence, StreamRuntime,
    proto::{
        ActivityAttempt, AppendRecordsRequest, Producer, StandaloneActivityProducer,
        StreamErrorReason, producer::Kind,
    },
};

const PREFIX: &str = "temporal-streams";

/// Returns the data of each Record of a Stream, and the offset of each.
pub(crate) async fn records(store: &StreamRuntime, stream_id: &str) -> Vec<(Vec<u8>, Vec<u8>)> {
    let page = store.read_records(&read(stream_id, &[])).await.unwrap();
    let records = page.records.into_iter();
    records.map(|r| (r.body.unwrap().data, r.offset)).collect()
}

/// Returns the append of one Record of `data` by `producer`.
pub(crate) fn by(producer: Producer, data: &[u8]) -> AppendRecordsRequest {
    AppendRecordsRequest {
        producer: Some(producer),
        ..append("s", &[data])
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_stream_has_each_kept_call_once_in_the_order_of_the_calls() {
    let redis = Redis::start(&[]);
    let proxy = Proxy::start(redis.port).await;
    for seed in seeds(40) {
        let mut rng = Rng::new(seed);
        let mut options = standalone(proxy.url());
        options.key_prefix = format!("order-{seed}").parse().unwrap();
        options.resend_window = NonZeroUsize::new(1 + rng.below(3)).unwrap();
        let store = runtime(options);
        store.create_no_id(&create("s")).await.unwrap();
        let producers = [client("c0"), client("c1"), workflow(1), workflow(2)];
        let count = 2 + rng.below(30);
        let calls: Vec<_> = (0..count)
            .map(|at| {
                let data: Vec<_> = (0..1 + rng.below(3))
                    .map(|n| format!("{at}.{n}").into_bytes())
                    .collect();
                let data: Vec<_> = data.iter().map(Vec::as_slice).collect();
                let request = AppendRecordsRequest {
                    producer: Some(rng.pick(&producers)),
                    ..append("s", &data)
                };
                let request_id = match rng.chance(30) {
                    true => String::new(),
                    false => format!("r{at}"),
                };
                (request, request_id)
            })
            .collect();

        // The first call waits at the proxy, so the later calls wait in the queue of the Stream.
        // The Store doesn't send a call dropped there.
        let held = proxy.scripts();
        proxy.pass(held);
        let mut answers = Vec::new();
        for (request, request_id) in &calls {
            answers.push(Some(Box::pin(store.append_records(request, request_id))));
            if answers.len() == 1 {
                proxy.until_scripts(held + 1).await;
            }
        }
        for _ in 0..count {
            match (rng.chance(40), &mut answers[1 + rng.below(count - 1)]) {
                (true, answer) => *answer = None,
                (false, Some(answer)) => assert!(answer.as_mut().now_or_never().is_none()),
                (false, None) => {}
            }
        }
        proxy.pass(usize::MAX);
        let mut left: Vec<_> = (0..count).collect();
        let mut appended = HashMap::new();
        while !left.is_empty() {
            let at = left.swap_remove(rng.below(left.len()));
            if let Some(answer) = answers[at].take() {
                appended.insert(at, answer.await.unwrap().last_offset);
            }
        }

        let kept = (0..count).filter(|at| appended.contains_key(at));
        let kept = kept.flat_map(|at| &calls[at].0.records);
        let wanted: Vec<_> = kept
            .map(|record| record.body.clone().unwrap().data)
            .collect();
        let records = records(&store, "s").await;
        let data: Vec<_> = records.iter().map(|(data, _)| data.clone()).collect();
        assert_eq!(data, wanted, "seed {seed}");
        let offsets: HashMap<_, _> = records.into_iter().collect();
        for (at, last_offset) in &appended {
            let last = calls[*at].0.records.last().unwrap().body.as_ref().unwrap();
            assert_eq!(offsets.get(&last.data), Some(last_offset), "seed {seed}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn the_calls_that_wait_go_out_in_one_request() {
    let redis = Redis::start(&[]);
    let proxy = Proxy::start(redis.port).await;
    let store = runtime(standalone(proxy.url()));
    store.create_no_id(&create("s")).await.unwrap();
    // Redis has the script after this call, so the next call runs it at its first try.
    store.append_no_id(&append("s", &[b"warm"])).await.unwrap();
    let held = proxy.scripts();
    proxy.pass(held);
    let first = append("s", &[b"first"]);
    let first = store.append_records(&first, "");
    proxy.until_scripts(held + 1).await;
    let calls = [
        by(client("c1"), b"a"),
        by(workflow(1), b"b"),
        by(client("c2"), b"c"),
        by(workflow(1), b"d"),
    ];
    let answers: Vec<_> = calls
        .iter()
        .map(|call| store.append_records(call, ""))
        .collect();
    proxy.pass(usize::MAX);
    first.await.unwrap();
    for answer in answers {
        answer.await.unwrap();
    }
    assert_eq!(proxy.scripts(), held + 2);
    let data: Vec<_> = records(&store, "s")
        .await
        .into_iter()
        .map(|(d, _)| d)
        .collect();
    assert_eq!(data, [&b"warm"[..], b"first", b"a", b"b", b"c", b"d"]);
}

#[tokio::test]
#[ignore = "needs Redis"]
async fn a_call_dropped_before_its_request_goes_out_is_not_written() {
    let redis = Redis::start(&[]);
    runtime(standalone(redis.url()))
        .create_no_id(&create("s"))
        .await
        .unwrap();
    let proxy = Proxy::start(redis.port).await;
    // The Store has no connection yet, so each try fails before it sends its script.
    proxy.down();
    let store = runtime(standalone(proxy.url()));
    let calls = [b"a", b"b", b"c"].map(|data| by(client("c"), data));
    let [first, dropped, last] = [0, 1, 2].map(|at| store.append_records(&calls[at], ""));
    proxy.until_refused(2).await;
    drop(dropped);
    proxy.up();
    first.await.unwrap();
    last.await.unwrap();
    let data: Vec<_> = records(&store, "s").await;
    let data: Vec<_> = data.iter().map(|(data, _)| data.as_slice()).collect();
    assert_eq!(data, [&b"a"[..], b"c"]);
}

/// An outage that lasts until the test ends it.
#[derive(Clone, Copy, Debug)]
enum Outage {
    /// Redis has no memory for a write.
    Full,
    /// The Store reaches a replica.
    Replica,
    /// The user of the Store lacks a command that the script runs.
    Denied,
    /// Redis runs no write until the test ends the pause.
    Paused,
}

#[tokio::test]
#[ignore = "needs Redis"]
async fn a_request_with_no_caller_left_ends_at_once_through_an_outage() {
    for outage in [
        Outage::Full,
        Outage::Replica,
        Outage::Denied,
        Outage::Paused,
    ] {
        let redis = Redis::start(&[]);
        let replica = matches!(outage, Outage::Replica).then(|| redis.start_replica());
        let target = replica.as_ref().unwrap_or(&redis);
        let primary = runtime(standalone(redis.url()));
        primary.create_no_id(&create("s")).await.unwrap();
        primary
            .append_no_id(&append("s", &[b"warm"]))
            .await
            .unwrap();
        let mut admin = redis.admin().await;
        if replica.is_some() {
            let mut synced = redis::cmd("WAIT");
            let _: i64 = synced.arg(1).arg(0).query_async(&mut admin).await.unwrap();
        }
        let proxy = Proxy::start(target.port).await;
        let mut options = standalone(proxy.url());
        // A paused Redis holds each try until this timeout.
        options.response_timeout = Duration::from_millis(300);
        let store = runtime(options);
        // A read gets the count of buckets before the outage, so each try below is a script.
        store.read_records(&read("s", &[])).await.unwrap();
        let (start, end): (&[&str], &[&str]) = match outage {
            Outage::Full => (
                &["CONFIG", "SET", "maxmemory", "1"],
                &["CONFIG", "SET", "maxmemory", "0"],
            ),
            Outage::Replica => (&["PING"], &["REPLICAOF", "NO", "ONE"]),
            Outage::Denied => (
                &["ACL", "SETUSER", "default", "-hset"],
                &["ACL", "SETUSER", "default", "+hset"],
            ),
            Outage::Paused => (
                &["CLIENT", "PAUSE", "60000", "WRITE"],
                &["CLIENT", "UNPAUSE"],
            ),
        };
        let command = |words: &[&str]| {
            let mut command = redis::cmd(words[0]);
            command.arg(&words[1..]);
            command
        };
        let _: () = command(start).query_async(&mut admin).await.unwrap();
        let tries = proxy.scripts();
        let calls = [&b"dropped-call"[..], b"later-call"].map(|data| by(client("c"), data));
        let dropped = store.append_records(&calls[0], "");
        proxy.until_scripts(tries + 2).await;
        drop(dropped);
        let later = store.append_records(&calls[1], "");
        proxy.until_scripts(tries + 3).await;
        let next = proxy.last_script();
        let has = |data: &[u8]| next.windows(data.len()).any(|bytes| bytes == data);
        assert!(has(b"later-call") && !has(b"dropped-call"), "{outage:?}");
        let _: () = command(end)
            .query_async(&mut target.admin().await)
            .await
            .unwrap();
        later.await.unwrap();
        let data = records(&runtime(standalone(target.url())), "s").await;
        let data: Vec<_> = data.iter().map(|(data, _)| data.as_slice()).collect();
        // A paused Redis holds the tries of the dropped call before the later one, and runs them
        // in their order.
        let wanted: &[&[u8]] = match outage {
            Outage::Paused => &[b"warm", b"dropped-call", b"later-call"],
            Outage::Full | Outage::Replica | Outage::Denied => &[b"warm", b"later-call"],
        };
        assert_eq!(data, wanted, "{outage:?}");
    }
}

#[tokio::test]
#[ignore = "needs Redis"]
async fn a_dropped_store_stops_its_senders() {
    let redis = Redis::start(&[]);
    let proxy = Proxy::start(redis.port).await;
    let mut options = standalone(proxy.url());
    options.response_timeout = Duration::from_millis(300);
    let store = runtime(options);
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"warm"])).await.unwrap();
    let mut admin = redis.admin().await;
    let mut pause = redis::cmd("CLIENT");
    pause.arg("PAUSE").arg(60_000).arg("WRITE");
    // Redis holds each script, so each try times out after its script went out.
    let _: () = pause.query_async(&mut admin).await.unwrap();
    let tries = proxy.scripts();
    let call = by(client("c"), b"a");
    let call = store.append_records(&call, "");
    proxy.until_scripts(tries + 1).await;
    drop(call);
    drop(store);
    // No caller is left, so the sender stops at its next try, and the connection of the Store
    // closes.
    proxy.until_closed(1).await;
    let _: () = redis::cmd("CLIENT")
        .arg("UNPAUSE")
        .query_async(&mut admin)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "needs Redis"]
async fn a_call_dropped_after_its_try_was_lost_is_not_written() {
    let redis = Redis::start(&[]);
    let proxy = Proxy::start(redis.port).await;
    let store = runtime(standalone(proxy.url()));
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"warm"])).await.unwrap();
    let held = proxy.scripts();
    proxy.pass(held);
    let gone = by(client("c"), b"a");
    let gone = store.append_records(&gone, "");
    proxy.until_scripts(held + 1).await;
    drop(gone);
    // The proxy drops the held script, as a connection that dies on the way does.
    proxy.down();
    proxy.until_refused(1).await;
    let later = by(client("c"), b"b");
    let later = store.append_records(&later, "");
    proxy.up();
    proxy.pass(usize::MAX);
    later.await.unwrap();
    let data: Vec<_> = records(&store, "s").await;
    let data: Vec<_> = data.iter().map(|(data, _)| data.as_slice()).collect();
    assert_eq!(data, [&b"warm"[..], b"b"]);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_late_try_of_a_sender_that_stopped_writes_nothing() {
    let redis = Redis::start(&[]);
    let proxy = Proxy::start(redis.port).await;
    let store = Arc::new(runtime(standalone(proxy.url())));
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"warm"])).await.unwrap();
    let held = proxy.scripts();
    proxy.pass(held);
    // The call starts the sender of the Stream on a runtime of its own, which stops while the try
    // waits at the proxy. The next call then starts another sender of the same Store.
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let first = std::thread::spawn({
        let store = store.clone();
        move || {
            let other = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let call = by(client("c"), b"a");
            other.block_on(async {
                let _dropped = store.append_records(&call, "");
                stopped.await
            })
        }
    });
    proxy.until_scripts(held + 1).await;
    let late = proxy.last_script();
    stop.send(()).unwrap();
    tokio::task::spawn_blocking(|| first.join().unwrap())
        .await
        .unwrap()
        .unwrap();
    // The proxy drops the held try, and the test sends its bytes to Redis after the next sender
    // wrote. No sender is left to connect again while the proxy is down.
    proxy.down();
    proxy.until_closed(1).await;
    proxy.up();
    proxy.pass(usize::MAX);
    store.append_no_id(&by(client("c"), b"b")).await.unwrap();
    let reply = send_raw(redis.port, &late).await;
    assert!(late_try(&reply), "{reply:?}");
    let data: Vec<_> = records(&store, "s").await;
    let data: Vec<_> = data.iter().map(|(data, _)| data.as_slice()).collect();
    assert_eq!(data, [&b"warm"[..], b"b"]);
}

// A Store from a restored snapshot has the id of a Store that went on, with a count behind it.
#[tokio::test]
#[ignore = "needs Redis"]
async fn a_store_behind_the_newest_try_of_its_id_passes_it_after_one_refused_try() {
    let redis = Redis::start(&[]);
    let proxy = Proxy::start(redis.port).await;
    let store = runtime(standalone(proxy.url()));
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"a"])).await.unwrap();
    let mut admin = redis.admin().await;
    let [tries] = tries_keys(&mut admin, PREFIX, "s")
        .await
        .try_into()
        .unwrap();
    let newest: u64 = 1000;
    let mut went_on = redis::cmd("HSET");
    went_on.arg(&tries).arg("n").arg(newest);
    let _: () = went_on.query_async(&mut admin).await.unwrap();
    let scripts = proxy.scripts();
    let next = append("s", &[b"b"]);
    let appended = store.append_no_id(&next);
    let appended = tokio::time::timeout(Duration::from_secs(10), appended).await;
    appended.unwrap().unwrap();
    assert_eq!(proxy.scripts(), scripts + 2);
    let mut number = redis::cmd("HGET");
    number.arg(&tries).arg("n");
    let number: u64 = number.query_async(&mut admin).await.unwrap();
    assert_eq!(number, newest + 1);
}

/// Returns whether Redis refused a try because a later try of its Store ran first.
fn late_try(reply: &redis::Value) -> bool {
    matches!(reply, redis::Value::ServerError(error) if error.code() == "LATE_TRY")
}

/// Returns the number of an append try from the bytes of its script call, and the places of the
/// marks that the try holds, in its order.
fn read_try(script: &[u8], marks: &[Vec<u8>]) -> (u64, Vec<usize>) {
    let value = redis::parse_redis_value(script).unwrap();
    let args: Vec<Vec<u8>> = redis::from_redis_value(value).unwrap();
    let number = |at: usize| String::from_utf8_lossy(&args[at]).parse::<u64>().unwrap();
    // `EVALSHA`, the digest of the script and the count of the keys come before the keys.
    let keys = usize::try_from(number(2)).unwrap();
    let found = marks.iter().enumerate().filter_map(|(at, mark)| {
        let place = script.windows(mark.len()).position(|bytes| bytes == mark);
        place.map(|place| (place, at))
    });
    let found: BTreeMap<_, _> = found.collect();
    (number(3 + keys + 3), found.into_values().collect())
}

/// The Stream as the rule of the tries gives it: a try runs only when no try with a higher number
/// ran before it, and it writes each call that it holds and no try wrote yet.
#[derive(Default)]
struct Tried {
    newest: u64,
    written: Vec<usize>,
}

impl Tried {
    /// Returns whether the try runs, and writes its calls when it does.
    fn run(&mut self, number: u64, holds: &[usize]) -> bool {
        if number < self.newest {
            return false;
        }
        self.newest = number;
        for at in holds {
            if !self.written.contains(at) {
                self.written.push(*at);
            }
        }
        true
    }
}

// Each round holds the next try at the proxy, and Redis runs it, never gets it, or loses its reply.
// Before that, callers leave and the test sends earlier tries again, as a network that held them.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_try_runs_only_before_every_later_try_of_its_store() {
    let redis = Redis::start(&[]);
    for seed in seeds(8) {
        let mut rng = Rng::new(seed);
        // A seed can end while the proxy would still lose the next reply, so each has its own.
        let proxy = Proxy::start(redis.port).await;
        let prefix = format!("tries-{seed}");
        let mut options = standalone(proxy.url());
        options.key_prefix = prefix.parse().unwrap();
        let store = runtime(options);
        store.create_no_id(&create("s")).await.unwrap();
        store.append_no_id(&append("s", &[b"warm"])).await.unwrap();
        let producers = [client("c0"), client("c1"), workflow(1)];
        let marks: Vec<_> = (0..16)
            .map(|at| format!("<{seed}.{at}>").into_bytes())
            .collect();
        let calls: Vec<_> = marks
            .iter()
            .map(|mark| by(rng.pick(&producers), mark))
            .collect();
        let (mut waiting, mut made) = (BTreeMap::new(), 0);
        let (mut tried, mut gone) = (Tried::default(), Vec::new());
        let mut sent: Vec<(u64, Vec<usize>, Vec<u8>)> = Vec::new();
        let mut seen = proxy.scripts();
        proxy.pass(seen);
        let mut lose_reply = false;
        loop {
            while made < calls.len() && (waiting.is_empty() || rng.chance(30)) {
                waiting.insert(made, store.append_records(&calls[made], ""));
                made += 1;
            }
            if waiting.is_empty() {
                break;
            }
            seen += 1;
            proxy.until_scripts(seen).await;
            let script = proxy.last_script();
            let (number, holds) = read_try(&script, &marks);
            // The callers in `gone` left while the try before waited at the proxy, so the Store
            // built this one after.
            let earlier = sent.last().map_or(0, |(earlier, ..)| *earlier);
            assert!(
                number > earlier,
                "seed {seed}: try {number} after try {earlier}"
            );
            let held = holds.iter().find(|at| gone.contains(*at));
            assert_eq!(held, None, "seed {seed}: try {number}");
            sent.push((number, holds.clone(), script));
            while rng.chance(40) {
                let (number, holds, script) = &sent[rng.below(sent.len())];
                let reply = send_raw(redis.port, script).await;
                assert_eq!(
                    !late_try(&reply),
                    tried.run(*number, holds),
                    "seed {seed}: {reply:?}"
                );
            }
            // The last caller stays, so its answer comes after every try that Redis got.
            let left = waiting.keys().copied().filter(|&at| at + 1 < calls.len());
            let left: Vec<_> = left.filter(|_| rng.chance(20)).collect();
            for at in left {
                waiting.remove(&at);
                gone.push(at);
            }
            // The proxy checks this flag when the next try comes, so it's set before this one goes.
            let lost = !lose_reply && rng.chance(30);
            if !lost {
                assert!(tried.run(number, &holds), "seed {seed}");
            }
            let answered = !lost && !lose_reply;
            lose_reply = rng.chance(25);
            if lose_reply {
                proxy.lose_next_reply();
            }
            match lost {
                true => {
                    let refused = proxy.refused();
                    proxy.down();
                    proxy.until_refused(refused + 1).await;
                    proxy.up();
                }
                false => proxy.pass(seen),
            }
            if answered {
                for at in &holds {
                    if let Some(answer) = waiting.remove(at) {
                        answer.await.unwrap();
                    }
                }
            }
        }
        let direct = {
            let mut options = standalone(redis.url());
            options.key_prefix = prefix.parse().unwrap();
            runtime(options)
        };
        let data: Vec<_> = records(&direct, "s").await;
        let data: Vec<_> = data.into_iter().map(|(data, _)| data).collect();
        assert!(
            tried.written.is_sorted(),
            "seed {seed}: {:?}",
            tried.written
        );
        let wanted = tried.written.iter().map(|&at| marks[at].clone());
        let wanted: Vec<_> = std::iter::once(b"warm".to_vec()).chain(wanted).collect();
        assert_eq!(data, wanted, "seed {seed}");
    }
}

// The sender of the Stream runs at the first await, so the calls before it go in one request.
#[tokio::test]
#[ignore = "needs Redis"]
async fn a_request_has_more_records_than_lua_unpacks() {
    let redis = Redis::start(&[]);
    let proxy = Proxy::start(redis.port).await;
    let store = runtime(standalone(proxy.url()));
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"warm"])).await.unwrap();
    let tries = proxy.scripts();
    // Lua's `unpack` gives about 8,000 values, and these calls have 12,000 Records.
    let calls: Vec<_> = (0..12u8)
        .map(|at| AppendRecordsRequest {
            records: vec![record(&[at]); 1000],
            ..by(client(&format!("c{at}")), b"")
        })
        .collect();
    let appends: Vec<_> = calls
        .iter()
        .map(|call| store.append_records(call, ""))
        .collect();
    let mut last = Vec::new();
    for append in appends {
        last.push(append.await.unwrap().last_offset);
    }
    assert_eq!(proxy.scripts(), tries + 1);
    assert!(last.windows(2).all(|pair| pair[0] < pair[1]));
    let [_, log, _] = keys(PREFIX, "s");
    let mut admin = redis.admin().await;
    let length: usize = redis::cmd("XLEN")
        .arg(log)
        .query_async(&mut admin)
        .await
        .unwrap();
    assert_eq!(length, 1 + 12 * 1000);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_refused_call_fails_no_other_call_of_its_request() {
    let redis = Redis::start(&[]);
    let mut admin = redis.admin().await;
    let proxy = Proxy::start(redis.port).await;
    // A hash of the wrong type fails the whole script after the first call wrote. Then each call
    // goes alone, and the resend of the first call writes nothing.
    let mut broken = workflow(1);
    if let Some(Kind::Workflow(of)) = &mut broken.kind {
        of.workflow_id = "broken".to_string();
    }
    let mut set = redis::cmd("SET");
    set.arg(requests_key("broken", "s", &broken)).arg("x");
    let _: () = set.query_async(&mut admin).await.unwrap();
    for (prefix, middle, refusal, requests) in [
        ("fenced", workflow(1), StreamErrorReason::Fenced, 1),
        ("broken", broken, StreamErrorReason::StoreCorrupt, 4),
    ] {
        let mut options = standalone(proxy.url());
        options.key_prefix = prefix.parse().unwrap();
        options.fence = Fence::On;
        let store = runtime(options);
        store.create_no_id(&create("s")).await.unwrap();
        let later = by(workflow(2), b"w");
        store.append_records(&later, "w").await.unwrap();
        let held = proxy.scripts();
        proxy.pass(held);
        let first = by(client("c0"), b"first");
        let first = store.append_records(&first, "");
        proxy.until_scripts(held + 1).await;
        let calls = [
            by(client("c1"), b"a"),
            by(middle, b"refused"),
            by(client("c2"), b"b"),
        ];
        let answers: Vec<_> = calls
            .iter()
            .map(|call| store.append_records(call, ""))
            .collect();
        proxy.pass(usize::MAX);
        first.await.unwrap();
        let answers = futures_util::future::join_all(answers).await;
        assert_eq!(proxy.scripts(), held + 1 + requests, "{prefix}");
        let reasons: Vec<_> = answers
            .iter()
            .map(|answer| answer.as_ref().err().map(|error| error.reason.into()))
            .collect();
        assert_eq!(reasons, [None, Some(refusal), None], "{prefix}");
        let records = records(&store, "s").await;
        let data: Vec<_> = records.iter().map(|(data, _)| data.as_slice()).collect();
        assert_eq!(data, [&b"w"[..], b"first", b"a", b"b"], "{prefix}");
        let offsets =
            [&answers[0], &answers[2]].map(|answer| &answer.as_ref().unwrap().last_offset);
        assert_eq!(offsets, [&records[2].1, &records[3].1], "{prefix}");
    }
}

#[tokio::test]
#[ignore = "needs Redis"]
async fn calls_through_an_outage_answer_in_order_and_write_once() {
    let redis = Redis::start(&[]);
    let proxy = Proxy::start(redis.port).await;
    let store = runtime(standalone(proxy.url()));
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"warm"])).await.unwrap();
    proxy.down();
    // No call has a request id, so only the request keys that the Store made at the call tell
    // Redis that a try is a resend.
    let calls = [b"a", b"b", b"c"].map(|data| by(client(&format!("c{}", data[0])), data));
    let mut answers: Vec<_> = calls
        .iter()
        .map(|call| Box::pin(store.append_records(call, "")))
        .collect();
    proxy.until_refused(2).await;
    for answer in &mut answers {
        assert!(answer.as_mut().now_or_never().is_none());
    }
    // The first request after the outage is written, and its reply is lost.
    let tries = proxy.scripts();
    proxy.lose_next_reply();
    proxy.up();
    let mut offsets = Vec::new();
    for answer in answers {
        offsets.push(answer.await.unwrap().last_offset);
    }
    assert_eq!(proxy.scripts(), tries + 2);
    let records = records(&store, "s").await;
    let data: Vec<_> = records.iter().map(|(data, _)| data.as_slice()).collect();
    assert_eq!(data, [&b"warm"[..], b"a", b"b", b"c"]);
    let written: Vec<_> = records[1..]
        .iter()
        .map(|(_, offset)| offset.clone())
        .collect();
    assert_eq!(offsets, written);
}

#[tokio::test]
#[ignore = "needs Redis"]
async fn a_resend_of_a_whole_request_stays_in_the_window_of_its_producer() {
    let redis = Redis::start(&[]);
    let mut admin = redis.admin().await;
    let proxy = Proxy::start(redis.port).await;
    let mut options = standalone(proxy.url());
    options.resend_window = NonZeroUsize::new(2).unwrap();
    let store = runtime(options);
    let activity = Producer {
        kind: Some(Kind::StandaloneActivity(StandaloneActivityProducer {
            namespace: "default".to_string(),
            activity_id: "a".to_string(),
            run_id: "r".to_string(),
            attempt: Some(ActivityAttempt {
                attempt_scheduled_time: Some(Default::default()),
                attempt: 1,
            }),
        })),
    };
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"warm"])).await.unwrap();
    let held = proxy.scripts();
    proxy.pass(held);
    let calls: Vec<_> = (0..6)
        .map(|at| by(activity.clone(), format!("{at}").as_bytes()))
        .collect();
    let first = store.append_records(&calls[0], "r0");
    proxy.until_scripts(held + 1).await;
    let ids: Vec<_> = (1..6).map(|at| format!("r{at}")).collect();
    let rest: Vec<_> = calls[1..]
        .iter()
        .zip(&ids)
        .map(|(call, id)| store.append_records(call, id))
        .collect();
    // The second request is written and its reply is lost. Its resend waits at the proxy until
    // the resend time of the Producer ends, so only the window can answer it.
    proxy.lose_next_reply();
    proxy.pass(held + 2);
    proxy.until_scripts(held + 3).await;
    let recent = recent_keys(PREFIX, "s", &activity);
    let _: i64 = redis::cmd("DEL")
        .arg(&recent)
        .query_async(&mut admin)
        .await
        .unwrap();
    proxy.pass(usize::MAX);
    first.await.unwrap();
    for answer in rest {
        answer.await.unwrap();
    }
    let [_, log, _] = keys(PREFIX, "s");
    let length: usize = redis::cmd("XLEN")
        .arg(log)
        .query_async(&mut admin)
        .await
        .unwrap();
    assert_eq!(length, 1 + calls.len());
}
