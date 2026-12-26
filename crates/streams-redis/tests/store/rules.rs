//! The rules of a Stream, over generated calls. The test keeps what it sent and what was
//! answered, states the rule of each call on that, and compares the whole answer.

use crate::support::{
    Cluster, NOTIFIERS, Redis, Rng, client, keys, outbox, seeds, snapshot, standalone, watch,
};
use futures_util::future::join_all;
use prost::{Message, encoding::message::encoded_len};
use redis::aio::ConnectionLike;
use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    num::NonZeroUsize,
    sync::Arc,
};
use temporalio_streams_redis::{
    Fence, RedisStore, RedisStoreOptions, StreamRuntime, StreamStore, WaitForReplicas,
    attempt::{ATTEMPT_KEY_LEN, attempt_key},
    proto::{
        ActivityAttempt, AppendRecord, AppendRecordsRequest, AppendRecordsResponse, ClientProducer,
        CreateStreamRequest, CreateStreamResponse, DescribeStreamRequest, DescribeStreamResponse,
        LocalActivityAttempt, LocalActivityProducer, Payload, Producer, ReadRecordsRequest,
        ReadRecordsResponse, StandaloneActivityProducer, StreamErrorReason, StreamIdConflictPolicy,
        StreamRecord, WorkflowActivityProducer, WorkflowProducer, WorkflowTaskAttempt,
        producer::Kind,
    },
    record::StoreLimits,
};

/// The batches that a Store of a run remembers for a Stream. They're few, so that a seed passes
/// the edge of a window often.
const WINDOWS: [usize; 2] = [2, 3];
/// The calls of one seed. All the Producers share them, so more Producers need more calls for a
/// seed to append again as often from one attempt.
const STEPS: usize = 160;
const STREAMS: [&str; 2] = ["a}{%é:{x/9}:\n\0", "b"];

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_store_follows_the_rules_for_any_calls() {
    let redis = Redis::start(&[]);
    run_seeds(80, || standalone(redis.url()), redis.admin().await).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_store_follows_the_rules_on_a_cluster() {
    let cluster = Cluster::start().await;
    run_seeds(20, || cluster.options(), cluster.admin().await).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_store_follows_the_rules_when_it_waits_for_a_replica() {
    let redis = Redis::start(&[]);
    let _replica = redis.start_replica();
    let options = || {
        let mut options = standalone(redis.url());
        options.wait = Some(WaitForReplicas::new(NonZeroUsize::MIN));
        options
    };
    run_seeds(10, options, redis.admin().await).await;
}

/// Runs the seeds of the generated calls on Stores with `options`. `admin` reads the keys of a
/// Stream and makes the faults.
async fn run_seeds<C: ConnectionLike + Clone>(
    count: u64,
    options: impl Fn() -> RedisStoreOptions,
    admin: C,
) {
    for seed in seeds(count) {
        Run::new(&options, admin.clone(), seed).run().await;
    }
}

type AttemptKey = [u8; ATTEMPT_KEY_LEN];

/// What a Stream has of one attempt of a Workflow Producer.
struct Written {
    /// The positions of the first and the last Record.
    first: i64,
    last: i64,
    /// The answer of the batch that ends at the last position.
    answer: AppendRecordsResponse,
}

/// What the Store has for one Producer of a Stream.
#[derive(Default)]
struct Writer {
    newest_attempt: Option<AttemptKey>,
    /// The attempts of a Workflow Producer. A Store that fences keeps only the newest one.
    written: HashMap<AttemptKey, Written>,
}

/// What the test knows of one Stream.
#[derive(Default)]
struct Known {
    /// The request id of the create that made the Stream.
    created_by: Option<String>,
    /// The Records of the accepted batches, in the order of their offsets.
    records: Vec<StreamRecord>,
    /// The offset up to which the log lost its Records, or empty.
    lost: Vec<u8>,
    writers: HashMap<WriterId, Writer>,
    /// The request id and the answer of the newest batches of each Store of the run, the newest
    /// first.
    windows: [VecDeque<(String, AppendRecordsResponse)>; 2],
    /// The notifiers with a watch that no written Record followed yet.
    watched: Vec<&'static str>,
    /// The notifiers that find the Stream in the outbox of its bucket.
    due: BTreeSet<&'static str>,
}

impl Known {
    fn newest(&self) -> Vec<u8> {
        self.records.last().map_or(Vec::new(), |r| r.offset.clone())
    }
}

#[derive(Debug)]
enum Call {
    /// A create, and its request id.
    Create(CreateStreamRequest, String),
    /// An append, and its request id.
    Append(AppendRecordsRequest, String),
    Read(ReadRecordsRequest),
    Describe(DescribeStreamRequest),
    /// Deletes the log of the Stream, as an eviction does.
    LoseLog(String),
    /// Leaves the newest Record of the Stream an hour ahead of the clock of Redis, as a clock
    /// that stepped back does.
    StepClockBack(String),
    /// Leaves watches of these notifiers on the Stream, after they took it out of the outbox.
    Watch(String, Vec<&'static str>),
}

#[derive(Debug, PartialEq)]
enum Answer {
    Created(CreateStreamResponse),
    Appended(AppendRecordsResponse),
    Page(ReadRecordsResponse),
    Described(DescribeStreamResponse),
    Refused(StreamErrorReason),
}

/// What the rules say about a call.
enum Expected {
    /// The answer, of a call that changes no key.
    Unchanged(Answer),
    /// The answer, of a call that writes.
    Written(Answer),
    /// A batch with Records that the Store writes, at offsets that only the Store knows.
    NewBatch,
}

/// One of the two Stores of a run, which share their Streams as two Workers do.
struct Via {
    fence: Fence,
    window: usize,
    /// The Store with no runtime in front, to see what the runtime changes of its answers.
    store: Arc<RedisStore>,
    runtime: StreamRuntime,
}

/// The run of one seed, with its Stores, the Streams that the test knows, and the generator.
struct Run<C> {
    seed: u64,
    prefix: String,
    stores: [Via; 2],
    admin: C,
    rng: Rng,
    known: HashMap<String, Known>,
    /// The appends that the test sent with their request ids, the newest last, for the resends.
    sent: Vec<(AppendRecordsRequest, String)>,
}

impl<C: ConnectionLike> Run<C> {
    fn new(options: &impl Fn() -> RedisStoreOptions, admin: C, seed: u64) -> Self {
        let mut rng = Rng::new(seed);
        let prefix = format!("rules:{seed}");
        // Each Store has its own fence and window, so a Stream gets writes of both settings.
        let stores = [(); 2].map(|()| {
            let (fence, window) = (rng.pick(&[Fence::Off, Fence::On]), rng.pick(&WINDOWS));
            let mut options = options();
            options.key_prefix = prefix.parse().unwrap();
            options.fence = fence;
            options.resend_window = NonZeroUsize::new(window).unwrap();
            let store = Arc::new(RedisStore::new(options).unwrap());
            Via {
                fence,
                window,
                runtime: StreamRuntime::new(store.clone(), StoreLimits::default()),
                store,
            }
        });
        Self {
            seed,
            prefix,
            stores,
            admin,
            rng,
            known: STREAMS.map(|id| (id.to_string(), Known::default())).into(),
            sent: Vec::new(),
        }
    }

    async fn run(mut self) {
        let seed = self.seed;
        for step in 0..STEPS {
            let via = self.rng.below(2);
            let (fence, window) = (self.stores[via].fence, self.stores[via].window);
            let context = |call: &Call| {
                let store = format!("a Store with fence {fence:?} and window {window}");
                format!("seed {seed}, step {step}, {store}, {call:?}")
            };
            // The Store sends the appends that wait together in one request, so the rules also hold
            // between the calls of one script.
            if self.rng.chance(20) {
                let stream_id = self.rng.pick(&STREAMS).to_string();
                let count = 2 + self.rng.below(4);
                let calls: Vec<_> = (0..count)
                    .map(|_| self.next_append(stream_id.clone()))
                    .collect();
                let runtime = &self.stores[via].runtime;
                let results = calls
                    .iter()
                    .map(|(request, request_id)| runtime.append_records(request, request_id));
                let results = join_all(results.collect::<Vec<_>>()).await;
                for ((request, request_id), result) in calls.into_iter().zip(results) {
                    let call = Call::Append(request, request_id);
                    let (answer, context) = (answer(result, Answer::Appended), context(&call));
                    // The other calls of the request change the keys, so only the answer counts.
                    match self.expected(&call, via) {
                        Expected::Unchanged(wanted) | Expected::Written(wanted) => {
                            assert_eq!(answer, wanted, "{context}");
                        }
                        Expected::NewBatch => self.accept(&call, via, answer, &context),
                    }
                }
                self.check_watches(&format!("seed {seed}, step {step}"))
                    .await;
                continue;
            }
            let call = self.next_call();
            let context = context(&call);
            let Some(stream_id) = self.apply_fault(&call).await else {
                continue;
            };
            let expected = self.expected(&call, via);
            let before = snapshot(&mut self.admin, &self.prefix, &stream_id).await;
            let answer = self.send(&call, &self.stores[via]).await;
            match expected {
                Expected::Unchanged(wanted) => {
                    assert_eq!(answer, wanted, "{context}");
                    let after = snapshot(&mut self.admin, &self.prefix, &stream_id).await;
                    assert_eq!(after, before, "a key changed. {context}");
                }
                Expected::Written(wanted) => assert_eq!(answer, wanted, "{context}"),
                Expected::NewBatch => self.accept(&call, via, answer, &context),
            }
            self.check_watches(&context).await;
        }
        for stream_id in STREAMS {
            self.read_all(stream_id).await;
        }
    }

    fn next_call(&mut self) -> Call {
        let stream_id = self.rng.pick(&STREAMS).to_string();
        match self.rng.below(100) {
            0..10 => Call::Create(
                CreateStreamRequest {
                    stream_id,
                    id_conflict_policy: self.rng.below(3) as i32,
                },
                self.rng.pick(&["", "c1", "c2"]).to_string(),
            ),
            10..59 => {
                let (request, request_id) = self.next_append(stream_id);
                Call::Append(request, request_id)
            }
            59..66 => Call::Describe(DescribeStreamRequest { stream_id }),
            66..68 => Call::LoseLog(stream_id),
            68..70 => Call::StepClockBack(stream_id),
            70..78 => {
                let mut notifiers = NOTIFIERS.to_vec();
                notifiers.retain(|_| self.rng.chance(60));
                Call::Watch(stream_id, notifiers)
            }
            _ => {
                let after_offset = self.next_after(&stream_id);
                let after = self.known[&stream_id].records.iter();
                let after = after.filter(|record| record.offset > after_offset);
                let max_bytes = match self.rng.below(10) {
                    0..2 => 1 + self.rng.below(300),
                    // The size of the next Records, so the limit is where a Record ends, or one
                    // byte off it.
                    2..5 => {
                        let sizes = after.map(|record| encoded_len(1, record));
                        let end: usize = sizes.take(1 + self.rng.below(3)).sum();
                        (end + self.rng.below(3)).saturating_sub(1)
                    }
                    _ => 0,
                };
                Call::Read(ReadRecordsRequest {
                    after_offset,
                    max_records: self.rng.below(6) as i32,
                    max_bytes: max_bytes as i64,
                    wait: None,
                    stream_id,
                })
            }
        }
    }

    /// Returns a new batch and its request id, or the Producer and the request id of an earlier
    /// batch. Its Records are new either way, since a resend doesn't compare them.
    fn next_append(&mut self, stream_id: String) -> (AppendRecordsRequest, String) {
        let records = (0..1 + self.rng.below(3)).map(|_| AppendRecord {
            body: Some(Payload {
                metadata: (0..self.rng.below(3))
                    .map(|key| (format!("k{key}"), self.rng.bytes(4)))
                    .collect(),
                data: self.rng.bytes(20),
                ..Default::default()
            }),
        });
        let records = records.collect();
        let recent = &self.sent[self.sent.len().saturating_sub(8)..];
        // Some batches come from an attempt that wrote before, as a Workflow Task appends many
        // times.
        let producer = match !recent.is_empty() && self.rng.chance(50) {
            true => self.rng.pick(recent).0.producer.unwrap(),
            false => producer(&mut self.rng),
        };
        let append = match recent.is_empty() || self.rng.chance(75) {
            true => (
                AppendRecordsRequest {
                    sequence: self.next_sequence(&stream_id, &producer),
                    stream_id,
                    producer: Some(producer),
                    records,
                },
                match self.rng.chance(30) {
                    true => String::new(),
                    false => format!("r{}", self.sent.len()),
                },
            ),
            false => {
                // The Store knows the batch by its request id alone, whatever attempt sends it.
                let (mut again, request_id) = self.rng.pick(recent);
                if self.rng.chance(15) && is_workflow(&producer) == (again.sequence > 0) {
                    again.producer = Some(producer);
                }
                (AppendRecordsRequest { records, ..again }, request_id)
            }
        };
        self.sent.push(append.clone());
        append
    }

    /// Returns the next position of the attempt, one that a replay sends again, or one after a
    /// missing Record.
    fn next_sequence(&mut self, stream_id: &str, producer: &Producer) -> i64 {
        if !is_workflow(producer) {
            return 0;
        }
        let of_attempt = |sent: &AppendRecordsRequest| {
            sent.stream_id == stream_id && sent.producer.as_ref() == Some(producer)
        };
        let sent = self.sent.iter().rev().find(|(sent, _)| of_attempt(sent));
        let sent = sent.map_or(0, |(sent, _)| last_position(sent));
        let (writer, attempt) = writer_of(producer);
        let writer = self.known[stream_id].writers.get(&writer);
        let written = writer.and_then(|writer| writer.written.get(&attempt));
        let last = written.map_or(0, |written| written.last);
        match self.rng.below(100) {
            // The calls that wait together don't have their answers yet.
            0..35 => sent + 1,
            35..65 => last + 1,
            65..90 => self.rng.pick(&Vec::from_iter(1..=last + 1)),
            _ => last + 2,
        }
    }

    fn next_after(&mut self, stream_id: &str) -> Vec<u8> {
        let known = &self.known[stream_id];
        let newest = known.newest();
        // An offset of this Store is the `<ms>` and the `<seq>` of an entry id, 8 bytes each.
        let after = |offset: &[u8], seq: u64| [&offset[..8], &seq.to_be_bytes()[..]].concat();
        match self.rng.below(100) {
            0..30 => Vec::new(),
            30..70 if !known.records.is_empty() => {
                let at = self.rng.below(known.records.len());
                known.records[at].offset.clone()
            }
            70..80 => newest,
            // Above the newest Record, by one entry or by far.
            80..84 if !newest.is_empty() => {
                let seq = u64::from_be_bytes(newest[8..].try_into().unwrap());
                after(&newest, seq + 1)
            }
            84..88 => vec![0xff; 16],
            // Between two Records, at an id that no entry has.
            88..95 if !known.records.is_empty() => {
                let at = self.rng.below(known.records.len());
                after(&known.records[at].offset, u64::MAX)
            }
            95..97 => vec![7; 5],
            _ => Vec::new(),
        }
    }

    /// Makes the fault of a call that is one, and returns the Stream of any other call.
    async fn apply_fault(&mut self, call: &Call) -> Option<String> {
        let stream_id = match call {
            Call::Create(request, _) => &request.stream_id,
            Call::Append(request, _) => &request.stream_id,
            Call::Read(request) => &request.stream_id,
            Call::Describe(request) => &request.stream_id,
            Call::LoseLog(stream_id) => {
                let known = self.known.get_mut(stream_id).unwrap();
                let [_, log, ..] = keys(&self.prefix, stream_id);
                let _: i64 = redis::cmd("DEL")
                    .arg(log)
                    .query_async(&mut self.admin)
                    .await
                    .unwrap();
                known.lost = known.newest();
                return None;
            }
            Call::StepClockBack(stream_id) => {
                let known = self.known.get_mut(stream_id).unwrap();
                // A Record of a lost log isn't what an append leaves.
                if known.newest() <= known.lost {
                    return None;
                }
                // The test writes the Record as an append does, at an id that the clock of
                // Redis reaches in an hour.
                let newest = known.newest();
                let ms = u64::from_be_bytes(newest[..8].try_into().unwrap()) + 3_600_000;
                let (producer, body) = (client("clock"), Payload::default());
                let [meta, log, ..] = keys(&self.prefix, stream_id);
                let id = format!("{ms}-7");
                let mut pipe = redis::pipe();
                pipe.cmd("XADD").arg(log).arg(&id);
                pipe.arg("p").arg(producer.encode_to_vec());
                pipe.arg("r").arg(body.encode_to_vec());
                pipe.cmd("HSET").arg(meta).arg("newest").arg(&id);
                let _: (String, i64) = pipe.query_async(&mut self.admin).await.unwrap();
                known.records.push(StreamRecord {
                    producer: Some(producer),
                    body: Some(body),
                    offset: [ms.to_be_bytes(), 7_u64.to_be_bytes()].concat(),
                });
                return None;
            }
            Call::Watch(stream_id, notifiers) => {
                let known = self.known.get_mut(stream_id).unwrap();
                // Only a Stream that exists has a watch.
                known.created_by.as_ref()?;
                for notifier in notifiers {
                    known.due.remove(notifier);
                    if !known.watched.contains(notifier) {
                        known.watched.push(notifier);
                    }
                    let _: i64 = redis::cmd("ZREM")
                        .arg(outbox(&self.prefix, stream_id))
                        .arg(format!("{notifier}{stream_id}"))
                        .query_async(&mut self.admin)
                        .await
                        .unwrap();
                }
                if !known.watched.is_empty() {
                    watch(&mut self.admin, &self.prefix, stream_id, &known.watched).await;
                }
                return None;
            }
        };
        Some(stream_id.clone())
    }

    /// States the rules of a call on what the test knows, and records what the call changes.
    fn expected(&mut self, call: &Call, via: usize) -> Expected {
        let refused = |reason| Expected::Unchanged(Answer::Refused(reason));
        let fences = self.stores[via].fence == Fence::On;
        match call {
            Call::Create(request, request_id) => {
                let known = self.known.get_mut(&request.stream_id).unwrap();
                let created = |created| Answer::Created(CreateStreamResponse { created });
                let Some(created_by) = &known.created_by else {
                    known.created_by = Some(request_id.clone());
                    return Expected::Written(created(true));
                };
                let use_existing = StreamIdConflictPolicy::UseExisting as i32;
                if !request_id.is_empty() && request_id == created_by {
                    Expected::Unchanged(created(true))
                } else if request.id_conflict_policy != use_existing {
                    refused(StreamErrorReason::AlreadyExists)
                } else {
                    Expected::Unchanged(created(false))
                }
            }
            Call::Append(request, request_id) => {
                let known = &self.known[&request.stream_id];
                if known.created_by.is_none() {
                    return refused(StreamErrorReason::NotFound);
                }
                let repeated = |answer| Expected::Unchanged(Answer::Appended(answer));
                let mut window = known.windows[via].iter();
                if let Some((_, answer)) = window.find(|(id, _)| !id.is_empty() && id == request_id)
                {
                    return repeated(answer.clone());
                }
                let (writer, attempt) = writer_of(request.producer.as_ref().unwrap());
                let writer = known.writers.get(&writer);
                let newest_attempt = writer.and_then(|w| w.newest_attempt);
                if fences && newest_attempt.is_some_and(|newest| attempt < newest) {
                    return refused(StreamErrorReason::Fenced);
                }
                let (first, last) = (request.sequence, last_position(request));
                if let Some(written) = writer.and_then(|w| w.written.get(&attempt)) {
                    if first < written.first || first > written.last + 1 {
                        return refused(StreamErrorReason::OutOfSequence);
                    }
                    if last == written.last {
                        return repeated(written.answer.clone());
                    }
                    if last < written.last {
                        return repeated(AppendRecordsResponse::default());
                    }
                }
                Expected::NewBatch
            }
            Call::Describe(request) => {
                let known = &self.known[&request.stream_id];
                if known.created_by.is_none() {
                    return refused(StreamErrorReason::NotFound);
                }
                Expected::Unchanged(Answer::Described(DescribeStreamResponse {
                    last_offset: known.newest(),
                }))
            }
            Call::Read(request) => {
                let known = &self.known[&request.stream_id];
                let after = &request.after_offset;
                if !after.is_empty() && after.len() != 16 {
                    return refused(StreamErrorReason::InvalidArgument);
                }
                if known.created_by.is_none() {
                    return refused(StreamErrorReason::NotFound);
                }
                if *after > known.newest() {
                    return refused(StreamErrorReason::OffsetTooHigh);
                }
                if *after < known.lost {
                    return refused(StreamErrorReason::Expired);
                }
                Expected::Unchanged(Answer::Page(page(known, request)))
            }
            Call::LoseLog(_) | Call::StepClockBack(_) | Call::Watch(..) => {
                unreachable!("a fault has no answer")
            }
        }
    }

    async fn send(&self, call: &Call, via: &Via) -> Answer {
        let runtime = &via.runtime;
        match call {
            Call::Create(request, request_id) => answer(
                runtime.create_stream(request, request_id).await,
                Answer::Created,
            ),
            Call::Append(request, request_id) => answer(
                runtime.append_records(request, request_id).await,
                Answer::Appended,
            ),
            Call::Read(request) => {
                let page = runtime.read_records(request).await;
                // The Store keeps to both limits of a read, so the runtime has nothing to cut.
                let bare = via.store.read_records(request).await;
                assert_eq!(bare, page, "seed {}, {request:?}", self.seed);
                answer(page, Answer::Page)
            }
            Call::Describe(request) => {
                answer(runtime.describe_stream(request).await, Answer::Described)
            }
            Call::LoseLog(_) | Call::StepClockBack(_) | Call::Watch(..) => {
                unreachable!("a fault is no call of the Store")
            }
        }
    }

    /// Checks the answer of a batch that a Store had to write, and records what it wrote.
    fn accept(&mut self, call: &Call, via: usize, answer: Answer, context: &str) {
        let (Call::Append(request, request_id), Answer::Appended(appended)) = (call, &answer)
        else {
            panic!("the Store didn't write the batch: {answer:?}. {context}");
        };
        let known = self.known.get_mut(&request.stream_id).unwrap();
        let producer = request.producer.as_ref().unwrap();
        let (writer, attempt) = writer_of(producer);
        let writer = known.writers.entry(writer).or_default();
        let written = writer.written.get(&attempt);
        let repeated = written.map_or(0, |w| w.last + 1 - request.sequence);
        let new = &request.records[usize::try_from(repeated).unwrap()..];
        let last = &appended.last_offset;
        assert_eq!(last.len(), 16, "{context}");
        // The ids of a batch have one `<ms>` and go up by one in `<seq>`.
        let last_seq = u64::from_be_bytes(last[8..].try_into().unwrap());
        let first_seq = last_seq + 1 - u64::try_from(new.len()).unwrap();
        let first = [&last[..8], &first_seq.to_be_bytes()[..]].concat();
        let newest = known.records.last();
        assert!(newest.is_none_or(|r| first > r.offset), "{context}");
        for (seq, record) in (first_seq..).zip(new) {
            known.records.push(StreamRecord {
                producer: Some(producer.clone()),
                body: record.body.clone(),
                offset: [&last[..8], &seq.to_be_bytes()[..]].concat(),
            });
        }
        writer.newest_attempt = writer.newest_attempt.max(Some(attempt));
        if is_workflow(producer) {
            let first = written.map_or(request.sequence, |w| w.first);
            if self.stores[via].fence == Fence::On {
                writer.written.clear();
            }
            let written = Written {
                first,
                last: last_position(request),
                answer: appended.clone(),
            };
            writer.written.insert(attempt, written);
        }
        let window = &mut known.windows[via];
        window.push_front((request_id.clone(), appended.clone()));
        window.truncate(self.stores[via].window);
        known.due.extend(known.watched.drain(..));
    }

    /// Compares the watches of each Stream and the outboxes with the ones that the test knows. A
    /// notifier that is in neither of them would miss the next Record.
    async fn check_watches(&mut self, context: &str) {
        for stream_id in STREAMS {
            let known = &self.known[stream_id];
            let [meta, ..] = keys(&self.prefix, stream_id);
            let mut pipe = redis::pipe();
            pipe.cmd("HGET").arg(meta).arg("watched");
            // Members with one score are in byte order, so a notifier can take its range.
            pipe.cmd("ZRANGEBYSCORE")
                .arg(outbox(&self.prefix, stream_id));
            pipe.arg(0).arg(0);
            let (watched, mut due): (Option<String>, BTreeSet<String>) =
                pipe.query_async(&mut self.admin).await.unwrap();
            assert_eq!(
                watched.unwrap_or_default(),
                known.watched.concat(),
                "{context}"
            );
            // The two Streams can share a bucket.
            due.retain(|member| member[32..] == *stream_id);
            let wanted = known
                .due
                .iter()
                .map(|notifier| format!("{notifier}{stream_id}"));
            assert_eq!(due, wanted.collect(), "{context}");
        }
    }

    /// Reads a Stream to its end, in pages of random sizes, and compares the Records with the
    /// ones of the accepted batches.
    async fn read_all(&mut self, stream_id: &str) {
        let known = &self.known[stream_id];
        if known.created_by.is_none() {
            return;
        }
        let mut after = known.lost.clone();
        let mut records = Vec::new();
        loop {
            let request = ReadRecordsRequest {
                stream_id: stream_id.to_string(),
                after_offset: after,
                max_records: self.rng.below(5) as i32,
                ..Default::default()
            };
            let page = self.stores[0].runtime.read_records(&request).await.unwrap();
            let Some(last) = page.records.last() else {
                break;
            };
            after = last.offset.clone();
            records.extend(page.records);
        }
        let kept = known.records.iter().filter(|r| r.offset > known.lost);
        let kept: Vec<_> = kept.cloned().collect();
        assert_eq!(records, kept, "seed {}, {stream_id}", self.seed);
    }
}

fn answer<T, R: Into<StreamErrorReason>>(
    result: Result<T, temporalio_streams_redis::StreamError<R>>,
    ok: fn(T) -> Answer,
) -> Answer {
    result.map_or_else(|error| Answer::Refused(error.reason.into()), ok)
}

/// The runtime counts a Record as the page encodes it, and it always keeps the first one.
fn page(known: &Known, request: &ReadRecordsRequest) -> ReadRecordsResponse {
    let after = known
        .records
        .iter()
        .filter(|r| r.offset > request.after_offset);
    let max_records = match request.max_records {
        0 => usize::MAX,
        max => max as usize,
    };
    let mut bytes = 0;
    let mut records = Vec::new();
    for record in after.take(max_records) {
        bytes += encoded_len(1, record);
        if request.max_bytes > 0 && bytes > request.max_bytes as usize && !records.is_empty() {
            break;
        }
        records.push(record.clone());
    }
    ReadRecordsResponse { records }
}

/// What identifies a Producer, as the proto field number of its kind and the ids of that kind.
type WriterId = (u8, Vec<String>);

/// Returns what identifies the Producer of a write in a Stream, and the key of its attempt.
fn writer_of(producer: &Producer) -> (WriterId, AttemptKey) {
    let (kind, ids) = match producer.kind.as_ref().unwrap() {
        Kind::Workflow(of) => (1, vec![&of.namespace, &of.workflow_id, &of.run_id]),
        Kind::LocalActivity(of) => {
            let ids = vec![&of.namespace, &of.workflow_id, &of.run_id, &of.activity_id];
            (2, ids)
        }
        Kind::WorkflowActivity(of) => {
            let ids = vec![&of.namespace, &of.workflow_id, &of.run_id, &of.activity_id];
            (3, ids)
        }
        Kind::StandaloneActivity(of) => (4, vec![&of.namespace, &of.activity_id, &of.run_id]),
        Kind::Client(of) => (5, vec![&of.namespace, &of.id]),
    };
    let mut ids: Vec<_> = ids.into_iter().cloned().collect();
    match &producer.kind {
        Some(Kind::Workflow(of)) => ids.push(of.workflow_task_id.to_string()),
        Some(Kind::LocalActivity(of)) => ids.push(of.seq.to_string()),
        Some(Kind::WorkflowActivity(of)) if of.scheduled_event_id != 0 => {
            ids.push(of.scheduled_event_id.to_string())
        }
        _ => {}
    }
    ((kind, ids), attempt_key(producer.kind.as_ref()))
}

/// Returns the position of the last Record of an append in its Workflow Task attempt.
fn last_position(request: &AppendRecordsRequest) -> i64 {
    request.sequence + request.records.len() as i64 - 1
}

fn is_workflow(producer: &Producer) -> bool {
    matches!(producer.kind, Some(Kind::Workflow(_)))
}

/// Returns a Producer of one of the five kinds, with one of two run ids and a random attempt.
/// A Local Activity with the seq 1 and a Workflow Activity with the scheduled event id 1 have
/// equal ids, so only the kind tells their Producers apart. The numbers of an attempt have bytes
/// on both sides of 0x80 and of a byte's end, where a wrong byte order shows.
fn producer(rng: &mut Rng) -> Producer {
    let namespace = "ns".to_string();
    let (workflow_id, activity_id) = ("w".to_string(), "a".to_string());
    let run_id = format!("r{}", rng.below(2));
    let number = |rng: &mut Rng| rng.pick(&[1, 255, 256, i32::MAX]);
    let task = |rng: &mut Rng| WorkflowTaskAttempt {
        started_event_id: number(rng) as i64,
        attempt: rng.pick(&[1, 2]),
        started_time: None,
    };
    let activity = |rng: &mut Rng| {
        let mut attempt = ActivityAttempt {
            attempt_scheduled_time: Some(Default::default()),
            attempt: rng.pick(&[1, 2]),
        };
        attempt.attempt_scheduled_time.as_mut().unwrap().seconds = number(rng) as i64;
        Some(attempt)
    };
    let kind = match rng.below(8) {
        0..4 => Kind::Workflow(WorkflowProducer {
            namespace,
            workflow_id,
            run_id,
            workflow_task_id: rng.below(2) as i64,
            attempt: Some(task(rng)),
        }),
        4 => Kind::LocalActivity(LocalActivityProducer {
            namespace,
            workflow_id,
            run_id,
            activity_id,
            seq: rng.below(2) as u32,
            attempt: Some(LocalActivityAttempt {
                task: Some(task(rng)),
                attempt: rng.pick(&[1, 256]),
            }),
        }),
        5 => Kind::WorkflowActivity(WorkflowActivityProducer {
            namespace,
            workflow_id,
            run_id,
            activity_id,
            scheduled_event_id: rng.below(2) as i64,
            attempt: activity(rng),
        }),
        6 => Kind::StandaloneActivity(StandaloneActivityProducer {
            namespace,
            activity_id,
            run_id,
            attempt: activity(rng),
        }),
        _ => Kind::Client(ClientProducer {
            namespace,
            id: run_id,
        }),
    };
    Producer { kind: Some(kind) }
}
