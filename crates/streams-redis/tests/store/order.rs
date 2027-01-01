//! Checks the call order and the batching of appends, also when requests to Redis fail or arrive
//! out of order.

use crate::support::{
    NoRequestId, Proxy, Redis, Rng, append, client, create, keys, read, reason, record, runtime,
    seeds, send_raw, standalone, store_keys, workflow, workflow_append,
};
use futures_util::{
    FutureExt,
    future::{BoxFuture, join_all},
};
use std::{
    collections::{BTreeMap, HashMap},
    num::NonZeroUsize,
    sync::Arc,
    time::Duration,
};
use temporalio_streams_redis::{
    AppendError, AppendReason, Fence, StreamRuntime,
    attempt::{attempt_key, producer_key},
    proto::{
        AppendRecordsRequest, AppendRecordsResponse, Producer, StreamErrorReason, producer::Kind,
    },
};

const PREFIX: &str = "temporal-streams";

/// Returns the data and the offset of each Record in Stream order.
pub(crate) async fn records(store: &StreamRuntime, stream_id: &str) -> Vec<(Vec<u8>, Vec<u8>)> {
    let page = store.read_records(&read(stream_id, &[])).await.unwrap();
    let records = page.records.into_iter();
    records.map(|r| (r.body.unwrap().data, r.offset)).collect()
}

/// Builds an append of one Record with `data` from `producer`.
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
        let producers = ["c0", "c1", "c2"].map(client);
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

        // Block the first request at the proxy to check that the sender skips appends dropped
        // while queued.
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
    // Preload the script to exclude a `NOSCRIPT` retry.
    store.append_no_id(&append("s", &[b"warm"])).await.unwrap();
    let held = proxy.scripts();
    proxy.pass(held);
    let first = append("s", &[b"first"]);
    let first = store.append_records(&first, "");
    proxy.until_scripts(held + 1).await;
    let calls = [
        by(client("c1"), b"a"),
        workflow_append(1, 1, b"b"),
        by(client("c2"), b"c"),
        workflow_append(1, 2, b"d"),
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
    // Without a connection the Store cannot send the script before cancellation.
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

/// A simulated outage that the test can end.
#[derive(Clone, Copy, Debug)]
enum Outage {
    /// Redis has no memory for a write.
    Full,
    /// The Store reaches a replica.
    Replica,
    /// The Redis user lacks permission for a script command.
    Denied,
    /// Redis pauses writes until the test resumes them.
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
        // Allow requests to time out while Redis pauses writes.
        options.response_timeout = Duration::from_millis(300);
        let store = runtime(options);
        // Read before the outage to cache the bucket count. The proxy then sees only script calls.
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
        // Redis queues writes in arrival order while paused, including requests already sent for a
        // dropped append.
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
    // Pause Redis to force timeouts after the Store sends the script.
    let _: () = pause.query_async(&mut admin).await.unwrap();
    let tries = proxy.scripts();
    let call = by(client("c"), b"a");
    let call = store.append_records(&call, "");
    proxy.until_scripts(tries + 1).await;
    drop(call);
    drop(store);
    // After all callers leave, the sender should stop retrying and close the connection.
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
    // Discard the blocked script to simulate losing a request in transit.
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
    // Stop the runtime of the sender while the proxy holds a request. The next append starts a new
    // sender in the same Store.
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
    // Queue a call from another runtime behind the blocked request.
    let waits = by(client("c"), b"waits");
    let waits = store.append_records(&waits, "");
    stop.send(()).unwrap();
    tokio::task::spawn_blocking(|| first.join().unwrap())
        .await
        .unwrap()
        .unwrap();
    // Discard the blocked request, and send its bytes to Redis after the next sender wrote. The
    // first sender has stopped, so nothing reconnects while the proxy is down.
    proxy.down();
    proxy.until_closed(1).await;
    proxy.up();
    proxy.pass(usize::MAX);
    store.append_no_id(&by(client("c"), b"b")).await.unwrap();
    assert_eq!(reason(waits.await), StreamErrorReason::StoreCorrupt);
    let reply = send_raw(redis.port, &late).await;
    assert!(late_try(&reply), "{reply:?}");
    let data: Vec<_> = records(&store, "s").await;
    let data: Vec<_> = data.iter().map(|(data, _)| data.as_slice()).collect();
    assert_eq!(data, [&b"warm"[..], b"b"]);
}

// Check that a Store restored from a snapshot can recover when Redis has a higher request number
// for its id.
#[tokio::test]
#[ignore = "needs Redis"]
async fn a_store_behind_the_newest_try_of_its_id_passes_it_after_one_refused_try() {
    let redis = Redis::start(&[]);
    let proxy = Proxy::start(redis.port).await;
    let store = runtime(standalone(proxy.url()));
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"a"])).await.unwrap();
    let mut admin = redis.admin().await;
    let [tries] = store_keys(&mut admin, PREFIX, "s", "tries")
        .await
        .try_into()
        .unwrap();
    let newest: u64 = 1000;
    let mut went_on = redis::cmd("HSET");
    went_on.arg(&tries).arg("n").arg(newest);
    let _: () = went_on.query_async(&mut admin).await.unwrap();
    let scripts = proxy.scripts();
    store.append_no_id(&append("s", &[b"b"])).await.unwrap();
    assert_eq!(proxy.scripts(), scripts + 2);
    let mut number = redis::cmd("HGET");
    number.arg(&tries).arg("n");
    let number: u64 = number.query_async(&mut admin).await.unwrap();
    assert_eq!(number, newest + 1);
}

/// Returns whether Redis rejected a request because it already processed a higher number from that
/// Store.
fn late_try(reply: &redis::Value) -> bool {
    matches!(reply, redis::Value::ServerError(error) if error.code() == "LATE_TRY")
}

/// Decodes the request number and the indices of matching `marks` in script order.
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
    (number(3 + keys + 2), found.into_values().collect())
}

/// An append in the property test. Its single Record contains `mark`.
struct Append {
    mark: Vec<u8>,
    request: AppendRecordsRequest,
    request_id: String,
}

impl Append {
    fn is_after(&self, other: &Append) -> bool {
        self.of_attempt(other) && self.request.sequence > other.request.sequence
    }

    /// Returns whether both appends belong to the same Workflow Task attempt.
    fn of_attempt(&self, other: &Append) -> bool {
        self.request.sequence > 0 && self.request.producer == other.request.producer
    }
}

/// Generates appends for two clients, two Workflow Task attempts and a run after a reset. Omits
/// some positions, so that the Store receives appends after a gap.
fn appends(rng: &mut Rng) -> Vec<Append> {
    let mut reset = workflow(1);
    if let Some(Kind::Workflow(of)) = &mut reset.kind {
        of.run_id = "reset".to_string();
    }
    // The first appends of the run after a reset have their results in History.
    let mut attempts = [
        (workflow(1), 0),
        (workflow(2), 0),
        (reset, rng.pick(&[1, 2, 3])),
    ];
    let append = |at: usize| {
        let mark = format!("<{at}>").into_bytes();
        let (producer, sequence, request_id) = match rng.below(5) {
            writer @ 0..3 => {
                let (producer, sequence) = &mut attempts[writer];
                *sequence += if rng.chance(10) { 2 } else { 1 };
                let request_id = format!("{writer}/{sequence}");
                (producer.clone(), *sequence, request_id)
            }
            // The Store makes a request key for an append with no request id.
            writer => (client(&format!("c{writer}")), 0, String::new()),
        };
        Append {
            request: AppendRecordsRequest {
                sequence,
                ..by(producer, &mark)
            },
            mark,
            request_id,
        }
    };
    (0..24).map(append).collect()
}

/// An append index and a call number. Replay can issue another call for the same append.
type CallOf = (usize, usize);

/// Expected Stream contents. Each append appears once, with consecutive positions within a
/// Workflow Task attempt.
struct Model<'a> {
    appends: &'a [Append],
    /// Highest request number processed for each Store.
    newest: [u64; 2],
    written: Vec<CallOf>,
}

/// Expected result of an append.
#[derive(Clone, Copy, Debug)]
enum Outcome {
    /// The Store must return the offset.
    Offset,
    /// The Store may omit the offset.
    OffsetOrNone,
    OutOfSequence,
}

impl Model<'_> {
    /// Runs a request in the model. Returns the expected result of each call, or `None` if a
    /// request of this Store with a higher number already ran.
    fn run(&mut self, store: usize, number: u64, holds: &[CallOf]) -> Option<Vec<Outcome>> {
        if number < self.newest[store] {
            return None;
        }
        self.newest[store] = number;
        Some(holds.iter().map(|&call| self.append(call)).collect())
    }

    fn append(&mut self, call: CallOf) -> Outcome {
        let append = &self.appends[call.0];
        let mut others = self.written.iter().map(|(at, _)| &self.appends[*at]);
        if let Some((_, by)) = self.written.iter().find(|(at, _)| *at == call.0) {
            // A retry of the same call returns the original offset. Another call can recover only
            // the last offset of the attempt.
            let last = !others.any(|other| other.is_after(append));
            return match last || *by == call.1 {
                true => Outcome::Offset,
                false => Outcome::OffsetOrNone,
            };
        }
        let of_attempt = others.filter(|other| other.of_attempt(append));
        let highest = of_attempt.map(|other| other.request.sequence).max();
        if highest.is_some_and(|highest| append.request.sequence != highest + 1) {
            return Outcome::OutOfSequence;
        }
        self.written.push(call);
        Outcome::Offset
    }
}

/// A script call captured by the proxy.
#[derive(Clone)]
struct Try {
    number: u64,
    holds: Vec<CallOf>,
    script: Vec<u8>,
}

type Answer<'a> = BoxFuture<'a, Result<AppendRecordsResponse, AppendError>>;

/// Pending calls and captured requests for one Store.
#[derive(Default)]
struct Line<'a> {
    /// Call number and result future by append index.
    waiting: BTreeMap<usize, (usize, Answer<'a>)>,
    sent: Vec<Try>,
    held: Option<Try>,
    /// The script calls that reached the proxy.
    seen: usize,
    /// Whether to drop the reply to the blocked request.
    loses_reply: bool,
}

// Check that two Workers that replay a run write each append once, with no gap within an attempt.
// Each Store has a proxy that can delay a request, discard it or lose its reply. While a request
// waits, callers can cancel, a Worker can replay and Redis can receive delayed requests again.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_stream_has_each_append_once_with_none_missing_between_two_of_an_attempt() {
    let redis = Redis::start(&[]);
    // Run seeds concurrently to overlap retry delays.
    let seeds = seeds(20).into_iter();
    join_all(seeds.map(|seed| write_and_replay(&redis, seed))).await;
}

/// Runs the property test for one seed, on a Stream that no other seed uses.
async fn write_and_replay(redis: &Redis, seed: u64) {
    let mut rng = Rng::new(seed);
    let window = NonZeroUsize::new(1 + rng.below(4)).unwrap();
    let options = |url: String| {
        let mut options = standalone(url);
        options.key_prefix = format!("tries-{seed}").parse().unwrap();
        options.resend_window = window;
        // Only the test should release the blocked request.
        options.response_timeout = Duration::from_secs(600);
        options
    };
    let direct = runtime(options(redis.url()));
    direct.create_no_id(&create("s")).await.unwrap();
    // Preload the script to exclude a `NOSCRIPT` retry.
    direct.append_no_id(&append("s", &[b"warm"])).await.unwrap();
    // Use separate proxies per seed, because an instruction to drop the next reply can still be
    // pending after the last call.
    let proxies = [
        Proxy::start(redis.port).await,
        Proxy::start(redis.port).await,
    ];
    let stores = [0, 1].map(|at: usize| runtime(options(proxies[at].url())));
    for proxy in &proxies {
        proxy.pass(0);
    }

    let appends = appends(&mut rng);
    let marks: Vec<_> = appends.iter().map(|append| append.mark.clone()).collect();
    let mut model = Model {
        appends: &appends,
        newest: [0; 2],
        written: Vec::new(),
    };
    let mut lines = [Line::default(), Line::default()];
    let (mut made, mut calls) = (0, 0);
    let mut answers = Vec::new();
    loop {
        for (line, proxy) in lines.iter_mut().zip(&proxies) {
            if line.held.is_some() || line.waiting.is_empty() {
                continue;
            }
            line.seen += 1;
            proxy.until_scripts(line.seen).await;
            let script = proxy.last_script();
            let (number, holds) = read_try(&script, &marks);
            let earlier = line.sent.last().map_or(0, |sent| sent.number);
            assert!(number > earlier, "seed {seed}: {number} after {earlier}");
            // The request leaves out dropped appends, so `line.waiting` has each append of it.
            let holds = holds.iter().map(|at| (*at, line.waiting[at].0)).collect();
            let held = Try {
                number,
                holds,
                script,
            };
            line.sent.push(held.clone());
            line.held = Some(held);
        }

        for line in &mut lines {
            line.waiting.retain(|_, _| !rng.chance(10));
        }
        let mut call = |at: usize, store: usize| {
            let append = &appends[at];
            let answer = stores[store].append_records(&append.request, &append.request_id);
            calls += 1;
            (calls, answer.boxed())
        };
        if made > 0 && rng.chance(20) {
            // Replay starts at the first append without a result in History.
            let first = rng.below(made);
            let to = rng.below(2);
            for at in (first..made).filter(|&at| appends[at].of_attempt(&appends[first])) {
                // The previous Worker can still have pending appends.
                if rng.chance(70) {
                    lines[1 - to].waiting.remove(&at);
                }
                lines[to].waiting.insert(at, call(at, to));
            }
        }
        let idle = lines
            .iter()
            .all(|line| line.held.is_none() && line.waiting.is_empty());
        for _ in 0..usize::from(idle) + rng.below(3) {
            if made < appends.len() {
                let to = rng.below(2);
                lines[to].waiting.insert(made, call(made, to));
                made += 1;
            }
        }

        while rng.chance(30) {
            let store = rng.below(2);
            if !lines[store].sent.is_empty() {
                let Try {
                    number,
                    holds,
                    script,
                } = rng.pick(&lines[store].sent);
                let reply = send_raw(redis.port, &script).await;
                let ran = model.run(store, number, &holds).is_some();
                assert_eq!(!late_try(&reply), ran, "seed {seed}: {reply:?}");
            }
        }

        let held = [0, 1].into_iter().filter(|&at| lines[at].held.is_some());
        let held: Vec<_> = held.collect();
        if held.is_empty() {
            if made == appends.len() && lines.iter().all(|line| line.waiting.is_empty()) {
                break;
            }
            continue;
        }
        let store = rng.pick(&held);
        let (line, proxy) = (&mut lines[store], &proxies[store]);
        let Try { number, holds, .. } = line.held.take().unwrap();
        // Set the flag before releasing this request because the proxy checks it when the next
        // request arrives.
        let loses_reply = std::mem::replace(&mut line.loses_reply, rng.chance(25));
        if line.loses_reply {
            proxy.lose_next_reply();
        }
        if !loses_reply && rng.chance(30) {
            let refused = proxy.refused();
            proxy.down();
            proxy.until_refused(refused + 1).await;
            proxy.up();
            continue;
        }
        let outcomes = model.run(store, number, &holds).unwrap();
        let replies = proxy.replies();
        proxy.pass(line.seen);
        proxy.until_replies(replies + 1).await;
        if loses_reply {
            continue;
        }
        for ((at, number), outcome) in holds.into_iter().zip(outcomes) {
            // Replay may already have issued a new call for this append.
            if line
                .waiting
                .get(&at)
                .is_some_and(|(call, _)| *call == number)
            {
                let (_, answer) = line.waiting.remove(&at).unwrap();
                answers.push((at, outcome, answer.await));
            }
        }
    }

    let records = records(&direct, "s").await;
    let data: Vec<_> = records.iter().map(|(data, _)| data.clone()).collect();
    let written = model.written.iter().map(|(at, _)| marks[*at].clone());
    let written: Vec<_> = std::iter::once(b"warm".to_vec()).chain(written).collect();
    assert_eq!(data, written, "seed {seed}");
    let offsets: HashMap<_, _> = records.into_iter().collect();
    for (at, outcome, answer) in answers {
        let answer = answer.map(|answer| answer.last_offset);
        let offset = offsets.get(&marks[at]);
        let right = match (outcome, &answer) {
            (Outcome::OutOfSequence, Err(error)) => error.reason == AppendReason::OutOfSequence,
            (Outcome::Offset, Ok(last)) => Some(last) == offset,
            (Outcome::OffsetOrNone, Ok(last)) => last.is_empty() || Some(last) == offset,
            _ => false,
        };
        assert!(
            right,
            "seed {seed}, append {at}: {outcome:?}, {answer:?}, {offset:?}"
        );
    }
}

// Check that replay writes each Record once regardless of how Workers batch them. Each Worker
// starts at a written position or the next position and can stop after any batch.
#[tokio::test]
#[ignore = "needs Redis"]
async fn an_attempt_writes_each_record_once_for_any_calls_that_send_it() {
    let redis = Redis::start(&[]);
    for seed in seeds(40) {
        let mut rng = Rng::new(seed);
        let fence = rng.pick(&[Fence::Off, Fence::On]);
        let stores = [(); 2].map(|()| {
            let mut options = standalone(redis.url());
            options.key_prefix = format!("split-{seed}").parse().unwrap();
            options.fence = fence;
            runtime(options)
        });
        stores[0].create_no_id(&create("s")).await.unwrap();
        // A run after a reset has the results of its first Records in History.
        let first = 1 + rng.below(3);
        let data: Vec<_> = (0..20).map(|at| format!("{at}").into_bytes()).collect();
        let (mut written, mut answers) = (0, Vec::new());
        while written < data.len() {
            let store = rng.pick(&[0, 1]);
            let mut start = rng.below(written + 1);
            while start < data.len() && !rng.chance(20) {
                let end = data.len().min(start + 1 + rng.below(6));
                let call = AppendRecordsRequest {
                    sequence: (first + start) as i64,
                    records: data[start..end].iter().map(|data| record(data)).collect(),
                    ..workflow_append(1, 0, b"")
                };
                written = written.max(end);
                let answer = stores[store].append_no_id(&call).await.unwrap();
                answers.push((end, end == written, answer.last_offset));
                start = end;
            }
        }
        let records = records(&stores[0], "s").await;
        let (found, offsets): (Vec<_>, Vec<_>) = records.into_iter().unzip();
        assert_eq!(found, data, "seed {seed}");
        for (end, at_last, offset) in answers {
            let wanted = if at_last { &offsets[end - 1][..] } else { &[] };
            assert_eq!(offset, wanted, "seed {seed}, a call that ends at {end}");
        }
    }
}

// The runtime has one thread, so the sender starts at the first await and batches all the appends
// that are queued before it.
#[tokio::test]
#[ignore = "needs Redis"]
async fn a_request_has_more_records_than_lua_unpacks() {
    let redis = Redis::start(&[]);
    let proxy = Proxy::start(redis.port).await;
    let store = runtime(standalone(proxy.url()));
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"warm"])).await.unwrap();
    let tries = proxy.scripts();
    // Use 12,000 Records to exceed the roughly 8,000 values that `unpack` of Lua can return.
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
    // Corrupt Producer state stops the script after the first write. Retrying the calls
    // individually must leave the first batch in the Stream exactly once.
    let mut broken = workflow_append(1, 1, b"refused");
    let producer = broken.producer.as_mut().unwrap();
    if let Some(Kind::Workflow(of)) = &mut producer.kind {
        of.workflow_id = "broken".to_string();
    }
    // Truncate the stored value after the attempt key.
    let mut set = redis::cmd("HSET");
    set.arg(&keys("broken", "s")[2]);
    set.arg(producer_key(producer));
    set.arg(&attempt_key(producer.kind.as_ref()));
    let _: () = set.query_async(&mut admin).await.unwrap();
    let fenced = workflow_append(1, 1, b"refused");
    for (prefix, middle, refusal, requests) in [
        ("fenced", fenced, StreamErrorReason::Fenced, 1),
        ("broken", broken, StreamErrorReason::StoreCorrupt, 4),
    ] {
        let mut options = standalone(proxy.url());
        options.key_prefix = prefix.parse().unwrap();
        options.fence = Fence::On;
        let store = runtime(options);
        store.create_no_id(&create("s")).await.unwrap();
        let later = workflow_append(2, 1, b"w");
        store.append_records(&later, "w").await.unwrap();
        let held = proxy.scripts();
        proxy.pass(held);
        let first = by(client("c0"), b"first");
        let first = store.append_records(&first, "");
        proxy.until_scripts(held + 1).await;
        let calls = [by(client("c1"), b"a"), middle, by(client("c2"), b"b")];
        let answers: Vec<_> = calls
            .iter()
            .map(|call| store.append_records(call, ""))
            .collect();
        proxy.pass(usize::MAX);
        first.await.unwrap();
        let answers = join_all(answers).await;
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
    // Without request ids, Redis must recognize a retry by the request key that the Store generated
    // for each call.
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
