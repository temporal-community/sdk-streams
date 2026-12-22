//! When a Stream expires, and what an expired Stream answers.

use crate::{
    reads::until_blocked,
    support::{
        MADE, NoRequestId, Redis, append, client, create, describe, keys, period, period_offset,
        read, reason, recent_keys, requests_key, runtime, standalone, workflow,
    },
};
use redis::aio::MultiplexedConnection;
use std::time::Duration;
use temporalio_streams_redis::{
    RedisStoreOptions,
    proto::{
        AppendRecordsRequest, CreateStreamRequest, Producer, ReadRecordsResponse,
        StreamErrorReason, StreamIdConflictPolicy,
    },
};

/// How long the meta key stays after its Stream expired, in ms.
const TOMBSTONE: i64 = 30 * 24 * 60 * 60 * 1000;

/// Maximum TTL that a script gets, in ms.
const MAX_TTL: u128 = 1 << 52;

async fn time_ms(admin: &mut MultiplexedConnection) -> i64 {
    let (seconds, micros): (i64, i64) = redis::cmd("TIME").query_async(admin).await.unwrap();
    seconds * 1000 + micros / 1000
}

async fn now(admin: &mut MultiplexedConnection) -> u64 {
    u64::try_from(time_ms(admin).await).unwrap()
}

/// The resend time of the Store of `long_periods`, in ms.
const LONG_RESEND_TIME: u64 = 2 * 1_000_000_000;

/// Returns the options of a Store whose periods are about 23 days, so that no period ends while
/// a test runs. The resend time is twice `response_timeout`.
fn long_periods(url: String) -> RedisStoreOptions {
    let mut options = standalone(url);
    options.response_timeout = Duration::from_secs(1_000_000);
    options
}

/// Returns `exp` of a Stream and the expiry time of each of its keys. Redis gives -2 for a key
/// that doesn't exist.
async fn expiry(admin: &mut MultiplexedConnection, keys: &[String; 3]) -> (i64, [i64; 3]) {
    let mut pipe = redis::pipe();
    pipe.cmd("HGET").arg(&keys[0]).arg("exp");
    for key in keys {
        pipe.cmd("PEXPIRETIME").arg(key);
    }
    let (exp, meta, log, producers) = pipe.query_async(admin).await.unwrap();
    (exp, [meta, log, producers])
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn the_retention_starts_again_at_each_append() {
    #[derive(Debug)]
    enum Call {
        Create,
        Append,
        Resend,
        RetryCreate,
        UseExisting,
        Read,
        Describe,
    }

    let redis = Redis::start(&[]);
    let mut admin = redis.admin().await;
    let ttls = [
        Duration::from_secs(1),
        Duration::from_secs(90),
        Duration::from_secs(7 * 24 * 60 * 60),
        // A million years, which is longer than a script can add to the time.
        Duration::from_secs(1_000_000 * 365 * 24 * 60 * 60),
    ];
    for (case, ttl) in ttls.into_iter().enumerate() {
        let prefix = format!("time-{case}");
        // A later writer's configuration must not change the Stream's retention.
        let stores = [ttl, Duration::from_secs(3600)].map(|retention| {
            let mut options = standalone(redis.url());
            options.key_prefix = prefix.parse().unwrap();
            options.retention = retention;
            runtime(options)
        });
        let keys = keys(&prefix, "s");
        let retention = ttl.as_millis().min(MAX_TTL) as i64;
        let mut wrote = (0, 0);
        let mut appends = 0;
        for (call, via) in [
            (Call::Create, 0),
            (Call::Read, 1),
            (Call::Describe, 1),
            (Call::RetryCreate, 1),
            (Call::UseExisting, 1),
            (Call::Append, 1),
            (Call::Resend, 0),
            (Call::RetryCreate, 1),
            (Call::UseExisting, 1),
            (Call::Read, 1),
            (Call::Describe, 1),
            (Call::Append, 0),
        ] {
            let store = &stores[via];
            let context = format!("case {case}, {call:?}");
            // Expiry changes must be visible at Redis's millisecond precision.
            tokio::time::sleep(Duration::from_millis(2)).await;
            let before = time_ms(&mut admin).await;
            let writes = match call {
                Call::Create => {
                    let created = store.create_stream(&create("s"), "c").await;
                    assert_eq!(created, Ok(MADE), "{context}");
                    true
                }
                Call::Append => {
                    appends += 1;
                    let request_id = format!("a{appends}");
                    store
                        .append_records(&append("s", &[b"x", b"y"]), &request_id)
                        .await
                        .unwrap();
                    true
                }
                Call::Resend => {
                    let request_id = format!("a{appends}");
                    let resend = append("s", &[b"x"]);
                    store.append_records(&resend, &request_id).await.unwrap();
                    false
                }
                Call::RetryCreate => {
                    let retry = store.create_stream(&create("s"), "c").await;
                    assert_eq!(retry, Ok(MADE), "{context}");
                    false
                }
                Call::UseExisting => {
                    let again = CreateStreamRequest {
                        id_conflict_policy: StreamIdConflictPolicy::UseExisting as i32,
                        ..create("s")
                    };
                    let found = store.create_no_id(&again).await.unwrap();
                    assert!(!found.created, "{context}");
                    false
                }
                Call::Read => {
                    store.read_records(&read("s", &[])).await.unwrap();
                    false
                }
                Call::Describe => {
                    store.describe_stream(&describe("s")).await.unwrap();
                    false
                }
            };
            let after = time_ms(&mut admin).await;
            if writes {
                wrote = (before, after);
            }
            let (exp, expiries) = expiry(&mut admin, &keys).await;
            let (before, after) = wrote;
            assert!(
                before + retention <= exp && exp <= after + retention,
                "{exp}, {context}"
            );
            assert_eq!(expiries[0], exp + TOMBSTONE, "{context}");
            // A key that the Stream doesn't have yet gets its expiry with its first write.
            let mut others = expiries[1..].iter().filter(|at| **at != -2);
            assert!(others.all(|at| *at == exp), "{expiries:?}, {context}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn the_hashes_of_a_producer_expire_after_its_last_batch() {
    let redis = Redis::start(&[]);
    let mut admin = redis.admin().await;
    let store = runtime(standalone(redis.url()));
    store.create_no_id(&create("s")).await.unwrap();
    let workflow = AppendRecordsRequest {
        producer: Some(workflow(1)),
        ..append("s", &[b"x"])
    };
    let client = append("s", &[b"y"]);
    let [_, log, _] = keys("temporal-streams", "s");
    let requests = requests_key("temporal-streams", "s", workflow.producer.as_ref().unwrap());
    let recent = recent_keys("temporal-streams", "s", client.producer.as_ref().unwrap());
    // The expiry of the log at the last batch of each Producer. Redis gives -2 for a key that
    // doesn't exist.
    let mut wrote = [-2, -2];
    // Each call, and the Producer that it writes a batch of. A resend writes none.
    for (request, request_id, writes) in [
        (&workflow, "a", Some(0)),
        (&client, "b", Some(1)),
        (&workflow, "a", None),
        (&client, "b", None),
        (&workflow, "c", Some(0)),
        (&client, "d", Some(1)),
    ] {
        // Expiry changes must be visible at Redis's millisecond precision.
        tokio::time::sleep(Duration::from_millis(2)).await;
        store.append_records(request, request_id).await.unwrap();
        let mut pipe = redis::pipe();
        for key in [&log, &requests, &recent[0], &recent[1]] {
            pipe.cmd("PEXPIRETIME").arg(key);
        }
        let (log_at, requests_at, recent_0_at, recent_1_at): (i64, i64, i64, i64) =
            pipe.query_async(&mut admin).await.unwrap();
        if let Some(writer) = writes {
            wrote[writer] = log_at;
        }
        let expected = (wrote[0], wrote[1], wrote[1]);
        assert_eq!(
            (requests_at, recent_0_at, recent_1_at),
            expected,
            "{request_id}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_resend_within_the_resend_time_returns_its_first_answer() {
    let redis = Redis::start(&[]);
    let mut admin = redis.admin().await;
    let store = runtime(long_periods(redis.url()));
    store.create_no_id(&create("s")).await.unwrap();
    let batch = append("s", &[b"x"]);
    let producer = batch.producer.as_ref().unwrap();
    let recent = recent_keys("temporal-streams", "s", producer);
    let at = now(&mut admin).await + period_offset(producer, LONG_RESEND_TIME);
    let first = store.append_records(&batch, "r0").await.unwrap();
    let p = at / LONG_RESEND_TIME;
    assert_eq!(period(&mut admin, &recent).await, p);
    // More batches than the window holds.
    let mut answers = vec![first];
    for n in 1..=20 {
        let request_id = format!("r{n}");
        answers.push(store.append_records(&batch, &request_id).await.unwrap());
    }
    let mut newest = answers[20].last_offset.clone();
    assert_eq!(
        store.append_records(&batch, "r0").await,
        Ok(answers[0].clone())
    );
    // The batches are in the hash of the period before, and the hash of this period is from
    // the period before that.
    let [held, other] = [1 - p % 2, p % 2].map(|bucket| &recent[usize::try_from(bucket).unwrap()]);
    let swap = format!("{}:swap", recent[0]);
    let mut pipe = redis::pipe();
    pipe.cmd("RENAME").arg(&recent[0]).arg(&swap).ignore();
    pipe.cmd("RENAME").arg(&recent[1]).arg(&recent[0]).ignore();
    pipe.cmd("RENAME").arg(&swap).arg(&recent[1]).ignore();
    pipe.cmd("HSET").arg(held).arg("p").arg(p - 1).ignore();
    pipe.cmd("HSET").arg(other).arg("p").arg(p - 2).ignore();
    let () = pipe.query_async(&mut admin).await.unwrap();
    assert_eq!(
        store.append_records(&batch, "r0").await,
        Ok(answers[0].clone())
    );
    // Each hash now holds a period two periods back, so the Store has forgotten its batches.
    for key in &recent {
        let _: i64 = redis::cmd("HINCRBY")
            .arg(key)
            .arg("p")
            .arg(-2)
            .query_async(&mut admin)
            .await
            .unwrap();
    }
    for request_id in ["r0", "r1"] {
        let again = store.append_records(&batch, request_id).await.unwrap();
        assert!(again.last_offset > newest, "{request_id}");
        newest = again.last_offset;
    }
    // The window still has the last 16 batches.
    assert_eq!(
        store.append_records(&batch, "r20").await,
        Ok(answers[20].clone())
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_new_period_replaces_a_hash_of_any_size() {
    let redis = Redis::start(&[]);
    let mut admin = redis.admin().await;
    let store = runtime(long_periods(redis.url()));
    store.create_no_id(&create("s")).await.unwrap();
    let batch = append("s", &[b"x"]);
    store.append_records(&batch, "r0").await.unwrap();
    let recent = recent_keys("temporal-streams", "s", batch.producer.as_ref().unwrap());
    let p = period(&mut admin, &recent).await;
    let current = &recent[usize::try_from(p % 2).unwrap()];
    // More fields than Lua passes to one call.
    let mut fill = redis::cmd("HSET");
    fill.arg(current);
    for n in 0..8_100_u32 {
        fill.arg(&n.to_be_bytes()[..]).arg(&[0_u8; 24][..]);
    }
    let _: i64 = fill.query_async(&mut admin).await.unwrap();
    for key in &recent {
        let _: i64 = redis::cmd("HINCRBY")
            .arg(key)
            .arg("p")
            .arg(-2)
            .query_async(&mut admin)
            .await
            .unwrap();
    }
    store.append_records(&batch, "r1").await.unwrap();
    let fields: usize = redis::cmd("HLEN")
        .arg(current)
        .query_async(&mut admin)
        .await
        .unwrap();
    // The period and the batch of the append.
    assert_eq!(fields, 2);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn each_producer_starts_its_periods_at_its_own_time() {
    let redis = Redis::start(&[]);
    let mut admin = redis.admin().await;
    let store = runtime(long_periods(redis.url()));
    store.create_no_id(&create("s")).await.unwrap();
    let now = now(&mut admin).await;
    let into =
        |producer: &Producer| now % LONG_RESEND_TIME + period_offset(producer, LONG_RESEND_TIME);
    // A client in the period of `now` with no offset, with 10 seconds to spare, and a client in
    // the next period already.
    let mut clients = (0..10_000_000).map(|n| client(&format!("c{n}")));
    let same = clients
        .find(|c| into(c) + 10_000 < LONG_RESEND_TIME)
        .unwrap();
    let next = clients.find(|c| into(c) >= LONG_RESEND_TIME).unwrap();
    for producer in [&same, &next] {
        let request = AppendRecordsRequest {
            producer: Some(producer.clone()),
            ..append("s", &[b"x"])
        };
        store.append_records(&request, "r").await.unwrap();
    }
    let same = period(&mut admin, &recent_keys("temporal-streams", "s", &same)).await;
    let next = period(&mut admin, &recent_keys("temporal-streams", "s", &next)).await;
    let period = now / LONG_RESEND_TIME;
    assert_eq!((same, next), (period, period + 1));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn an_expired_stream_answers_expired_until_the_store_forgets_it() {
    let redis = Redis::start(&[]);
    let mut admin = redis.admin().await;
    // Long enough for the two reads to block before the Stream expires, also on a slow host.
    let retention = Duration::from_secs(2);
    let mut options = standalone(redis.url());
    options.retention = retention;
    let store = runtime(options);
    store.create_no_id(&create("s")).await.unwrap();
    let appended = store.append_no_id(&append("s", &[b"x"])).await.unwrap();
    let expired = StreamErrorReason::Expired;
    let [meta, ..] = keys("temporal-streams", "s");
    let exp: i64 = redis::cmd("HGET")
        .arg(&meta)
        .arg("exp")
        .query_async(&mut admin)
        .await
        .unwrap();
    // Even the longest valid protobuf wait must end when the Stream expires.
    let waiting = async |seconds| {
        let mut request = read("s", &appended.last_offset);
        request.wait = Some(Default::default());
        request.wait.as_mut().unwrap().seconds = seconds;
        store.read_records(&request).await
    };
    let url = redis.url();
    let reads = async {
        tokio::join!(
            waiting(60),
            waiting(315_576_000_000),
            until_blocked(&url, 2)
        )
    };
    let (bounded, unbounded, ()) = tokio::time::timeout(Duration::from_secs(30), reads)
        .await
        .expect("a read that waits didn't end at the expiry");
    assert_eq!((reason(bounded), reason(unbounded)), (expired, expired));
    assert!(time_ms(&mut admin).await >= exp);

    assert_eq!(
        reason(store.append_no_id(&append("s", &[b"y"])).await),
        expired
    );
    assert_eq!(reason(store.describe_stream(&describe("s")).await), expired);
    let mut waits = read("s", &[]);
    waits.wait = Some(Default::default());
    waits.wait.as_mut().unwrap().seconds = 30;
    assert_eq!(reason(store.read_records(&waits).await), expired);
    // The id is never used for a second Stream while the Store knows it.
    for policy in [
        StreamIdConflictPolicy::Fail,
        StreamIdConflictPolicy::UseExisting,
    ] {
        let again = CreateStreamRequest {
            id_conflict_policy: policy as i32,
            ..create("s")
        };
        assert_eq!(reason(store.create_no_id(&again).await), expired);
    }

    // Redis removes the meta key 30 days after the expiry. The test removes it itself.
    let _: i64 = redis::cmd("DEL")
        .arg(&meta)
        .query_async(&mut admin)
        .await
        .unwrap();
    assert_eq!(
        reason(store.describe_stream(&describe("s")).await),
        StreamErrorReason::NotFound
    );
    assert_eq!(store.create_no_id(&create("s")).await, Ok(MADE));
    // The new Stream has none of the Records of the expired one.
    let page = store.read_records(&read("s", &[])).await;
    assert_eq!(page, Ok(ReadRecordsResponse::default()));
}
