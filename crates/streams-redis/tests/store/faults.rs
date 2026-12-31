//! What the Store answers to a newer format, a lost reply, a server that isn't up yet, a wrong
//! setup, and another count of buckets.

use crate::support::{
    MADE, NoRequestId, Proxy, Redis, append, base, create, describe, free_port, keys, read, reason,
    runtime, send_raw, snapshot, standalone, store_keys,
};
use futures_util::FutureExt;
use std::{future::Future, time::Duration};
use temporalio_streams_redis::{AnyReason, RedisStoreError, StreamError, proto::StreamErrorReason};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::Instant,
};

#[tokio::test]
#[ignore = "needs Redis"]
async fn missing_acl_checks_are_an_outage_before_any_write() {
    let redis = Redis::start(&[]);
    let mut admin = redis.admin().await;
    // Redis 6.2 lacks the helper. Hide it so this check also runs on supported servers.
    let legacy = "local redis = {call = redis.call, error_reply = redis.error_reply}\n";
    let state = include_str!("../../lua/state.lua");
    let write = include_str!("../../lua/write.lua");
    for body in [
        include_str!("../../lua/create.lua"),
        include_str!("../../lua/append.lua"),
    ] {
        let script = redis::Script::new(&[legacy, state, write, body].concat());
        let error = script.invoke_async::<_, ()>(&mut admin).await.unwrap_err();
        let error = temporalio_streams_redis::AppendError::from(RedisStoreError::from(error));
        assert!(outage(error).contains("needs Redis 7.0"));
    }
    let keys: usize = redis::cmd("DBSIZE").query_async(&mut admin).await.unwrap();
    assert_eq!(keys, 0);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_newer_format_refuses_every_call() {
    let redis = Redis::start(&[]);
    let mut admin = redis.admin().await;
    let store = runtime(standalone(redis.url()));
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"x"])).await.unwrap();
    let [meta, ..] = keys("temporal-streams", "s");
    let mut newer = redis::cmd("HSET");
    let _: i64 = (newer
        .arg(&meta)
        .arg("v")
        .arg(2)
        .query_async(&mut admin)
        .await)
        .unwrap();
    let before = snapshot(&mut admin, "temporal-streams", "s").await;
    // The Stream may hold what this Store can't read, so no call answers from it.
    let refusal = StreamErrorReason::FormatTooNew;
    assert_eq!(reason(store.create_no_id(&create("s")).await), refusal);
    let appended = store.append_no_id(&append("s", &[b"y"])).await;
    assert_eq!(reason(appended), refusal);
    assert_eq!(reason(store.read_records(&read("s", &[])).await), refusal);
    assert_eq!(reason(store.describe_stream(&describe("s")).await), refusal);
    assert_eq!(snapshot(&mut admin, "temporal-streams", "s").await, before);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn an_append_to_a_stream_with_a_broken_retention_writes_nothing() {
    let redis = Redis::start(&[]);
    let mut admin = redis.admin().await;
    let store = runtime(standalone(redis.url()));
    let [meta, ..] = keys("temporal-streams", "s");
    for broken in [
        None,
        Some("seven days"),
        Some("1.5"),
        Some("0"),
        Some("1e100"),
    ] {
        let _: i64 = redis::cmd("DEL")
            .arg(&keys("temporal-streams", "s"))
            .query_async(&mut admin)
            .await
            .unwrap();
        store.create_no_id(&create("s")).await.unwrap();
        store.append_no_id(&append("s", &[b"x"])).await.unwrap();
        let mut change = match broken {
            None => redis::cmd("HDEL"),
            Some(_) => redis::cmd("HSET"),
        };
        change.arg(&meta).arg("ret").arg(broken);
        let _: i64 = change.query_async(&mut admin).await.unwrap();
        let before = snapshot(&mut admin, "temporal-streams", "s").await;
        let appended = store.append_no_id(&append("s", &[b"y"])).await;
        assert_eq!(
            reason(appended),
            StreamErrorReason::StoreCorrupt,
            "{broken:?}"
        );
        let after = snapshot(&mut admin, "temporal-streams", "s").await;
        assert_eq!(after, before, "{broken:?}");
    }
}

// A corrupt counter on one Stream must not advance the shared Store counter and break appends on
// other Streams.
#[tokio::test]
#[ignore = "needs Redis"]
async fn a_bad_try_key_fails_only_the_appends_to_its_stream() {
    let redis = Redis::start(&[]);
    let mut admin = redis.admin().await;
    let store = runtime(standalone(redis.url()));
    store.create_no_id(&create("good")).await.unwrap();
    let broken = [
        "4503599627370496",
        "9007199254740991",
        "18446744073709551615",
        "1e15",
        "0x1000000",
        "abc",
    ];
    // Run this case last because the Store keeps the higher counter for subsequent requests.
    let taken = "4503599627370495";
    for (at, key) in broken.into_iter().chain([taken]).enumerate() {
        let stream_id = format!("bad{at}");
        store.create_no_id(&create(&stream_id)).await.unwrap();
        store
            .append_no_id(&append(&stream_id, &[b"x"]))
            .await
            .unwrap();
        let [tries] = store_keys(&mut admin, "temporal-streams", &stream_id, "tries")
            .await
            .try_into()
            .unwrap();
        let mut change = redis::cmd("HSET");
        change.arg(&tries).arg("n").arg(key);
        let _: i64 = change.query_async(&mut admin).await.unwrap();
        let before = snapshot(&mut admin, "temporal-streams", &stream_id).await;
        // If Rust can't parse the number, the Store can mistake a corrupt counter for an outage
        // and retry indefinitely.
        let next = append(&stream_id, &[b"y"]);
        let appended = store.append_no_id(&next);
        let appended = tokio::time::timeout(Duration::from_secs(10), appended).await;
        let appended = appended.unwrap_or_else(|_| panic!("{key}: no answer"));
        if key == taken {
            appended.unwrap_or_else(|error| panic!("{key}: {error:?}"));
        } else {
            assert_eq!(reason(appended), StreamErrorReason::StoreCorrupt, "{key}");
            let after = snapshot(&mut admin, "temporal-streams", &stream_id).await;
            assert_eq!(after, before, "{key}");
            let mut number = redis::cmd("HGET");
            number.arg(&tries).arg("n");
            let number: String = number.query_async(&mut admin).await.unwrap();
            assert_eq!(number, key);
        }
        let new = format!("new{at}");
        store.create_no_id(&create(&new)).await.unwrap();
        for other in ["good", &new, "good", &new] {
            let appended = store.append_no_id(&append(other, &[b"z"])).await;
            appended.unwrap_or_else(|error| panic!("{key}, {other}: {error:?}"));
        }
    }
}

// Check the numeric bounds of the script directly, because other Redis clients can supply request
// numbers that Lua rounds.
#[tokio::test]
#[ignore = "needs Redis"]
async fn a_try_number_that_a_double_cannot_hold_writes_nothing() {
    let redis = Redis::start(&[]);
    let proxy = Proxy::start(redis.port).await;
    let store = runtime(standalone(proxy.url()));
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"x"])).await.unwrap();
    let call = redis::parse_redis_value(&proxy.last_script()).unwrap();
    let mut args: Vec<Vec<u8>> = redis::from_redis_value(call).unwrap();
    // `EVALSHA`, the digest and the key count precede the keys and `ARGV`. The request number is
    // `ARGV[3]` at `args[3 + keys + 2]`.
    let keys: usize = String::from_utf8_lossy(&args[2]).parse().unwrap();
    args[3 + keys + 2] = b"9007199254740992".to_vec();
    let mut call = redis::cmd("EVALSHA");
    call.arg(&args[1..]);
    let mut admin = redis.admin().await;
    let [tries] = store_keys(&mut admin, "temporal-streams", "s", "tries")
        .await
        .try_into()
        .unwrap();
    let mut number = redis::cmd("HGET");
    number.arg(&tries).arg("n");
    let newest: String = number.query_async(&mut admin).await.unwrap();
    let before = snapshot(&mut admin, "temporal-streams", "s").await;
    let reply = send_raw(redis.port, &call.get_packed_command()).await;
    let corrupt = "STREAM_ERROR_REASON_STORE_CORRUPT";
    let refused = matches!(&reply, redis::Value::ServerError(error) if error.code() == corrupt);
    assert!(refused, "{reply:?}");
    assert_eq!(snapshot(&mut admin, "temporal-streams", "s").await, before);
    let after: String = number.query_async(&mut admin).await.unwrap();
    assert_eq!(after, newest);
}

/// Returns the first answer of `call` that is no outage, as a caller that retries gets it.
pub(crate) async fn after_outage<T, R, F>(call: impl Fn() -> F) -> Result<T, StreamError<R>>
where
    R: From<AnyReason> + PartialEq,
    F: Future<Output = Result<T, StreamError<R>>>,
{
    let started = Instant::now();
    loop {
        match call().await {
            Err(error) if error.reason == R::from(AnyReason::StoreUnavailable) => {
                assert!(
                    started.elapsed() < Duration::from_secs(20),
                    "{}",
                    error.message
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            answer => return answer,
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_retry_after_a_lost_reply_writes_nothing() {
    let redis = Redis::start(&[]);
    let proxy = Proxy::start(redis.port).await;
    let store = runtime(standalone(proxy.url()));
    // Redis has each script after these calls, so the next call of one runs it at its first try.
    store.create_no_id(&create("warm")).await.unwrap();
    store.append_no_id(&append("warm", &[b"x"])).await.unwrap();

    let (request, request_id) = (create("s"), "create-1");
    proxy.lose_next_reply();
    assert_eq!(
        reason(store.create_stream(&request, request_id).await),
        StreamErrorReason::StoreUnavailable
    );
    let created = after_outage(|| store.create_stream(&request, request_id)).await;
    assert_eq!(created, Ok(MADE));

    // The Store retries with the original request key.
    let tries = proxy.scripts();
    proxy.lose_next_reply();
    let appended = store.append_no_id(&append("s", &[b"a", b"b"])).await;
    assert_eq!(proxy.scripts(), tries + 2);
    let page = store.read_records(&read("s", &[])).await.unwrap();
    assert_eq!(page.records.len(), 2);
    assert_eq!(page.records[1].offset, appended.unwrap().last_offset);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_store_that_starts_before_redis_connects_later() {
    let port = free_port();
    let store = runtime(standalone(format!("redis://127.0.0.1:{port}")));
    let unavailable = StreamErrorReason::StoreUnavailable;
    assert_eq!(reason(store.create_no_id(&create("s")).await), unavailable);
    let _redis = Redis::start_on(port, &[]);
    let created = store.create_no_id(&create("s")).await;
    assert_eq!(created, Ok(MADE));
}

/// Returns the message of an outage, or panics for an error with another reason.
fn outage<R: From<AnyReason> + PartialEq>(error: StreamError<R>) -> String {
    let unavailable = error.reason == R::from(AnyReason::StoreUnavailable);
    assert!(unavailable, "{}", error.message);
    error.message
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_wrong_setup_is_an_outage_that_says_its_cause() {
    let redis = Redis::start(&[]);
    let url = |user: &str| format!("redis://{user}@127.0.0.1:{}", redis.port);
    let mut admin = redis.admin().await;
    let _: () = redis::cmd("ACL")
        .arg("SETUSER")
        .arg("no-pexpireat")
        .arg("on")
        .arg(">pw")
        .arg("~*")
        .arg("+@all")
        .arg("-pexpireat")
        .query_async(&mut admin)
        .await
        .unwrap();
    // The server gets its password here, since the test helper asks a new server for its id.
    let mut password = redis::cmd("CONFIG");
    password.arg("SET").arg("requirepass").arg("secret");
    let _: () = password.query_async(&mut admin).await.unwrap();
    let no_password = runtime(standalone(redis.url()));
    let message = outage(no_password.create_no_id(&create("s")).await.unwrap_err());
    assert!(
        message.to_lowercase().contains("authentication"),
        "{message}"
    );

    let wrong_password = runtime(standalone(url(":wrong")));
    let message = outage(wrong_password.create_no_id(&create("s")).await.unwrap_err());
    assert!(
        message.to_lowercase().contains("authentication"),
        "{message}"
    );

    let no_pexpireat = runtime(standalone(url("no-pexpireat:pw")));
    let message = outage(no_pexpireat.create_no_id(&create("s")).await.unwrap_err());
    let message = message.to_lowercase();
    assert!(
        message.contains("user") && message.contains("command"),
        "{message}"
    );

    // A URL that points at another service, which answers in its own protocol.
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let not_redis = format!("redis://{}", http.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut client, _)) = http.accept().await {
            let mut request = [0; 1024];
            let _ = client.read(&mut request).await;
            let _ = client.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n").await;
            // A close with unread bytes would reset the connection before the Store reads.
            while let Ok(1..) = client.read(&mut request).await {}
        }
    });
    let not_redis = runtime(standalone(not_redis));
    let message = outage(not_redis.create_no_id(&create("s")).await.unwrap_err());
    assert!(message.contains("another service"), "{message}");
}

const COUNT_KEY: &str = "temporal-streams:{temporal-streams/buckets}";

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_store_keeps_a_stream_in_the_bucket_of_its_own_count() {
    let redis = Redis::start(&[]);
    let mut options = standalone(redis.url());
    options.buckets = 1000.try_into().unwrap();
    let store = runtime(options);
    // An append with another count than the create would find no Stream.
    store.create_no_id(&create("s")).await.unwrap();
    store.append_no_id(&append("s", &[b"a"])).await.unwrap();
    // `s` is in bucket 461 of 1000, and in bucket 61 of the default 64.
    let mut written: Vec<String> = redis::cmd("KEYS")
        .arg("*")
        .query_async(&mut redis.admin().await)
        .await
        .unwrap();
    written.retain(|key| !key.starts_with("temporal-streams:{temporal-streams/461}:s:"));
    assert_eq!(written, [COUNT_KEY]);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn a_store_with_another_count_of_buckets_is_an_outage() {
    let redis = Redis::start(&[]);
    let proxy = Proxy::start(redis.port).await;
    let mut admin = redis.admin().await;
    let with = |url: String, buckets: usize| {
        let mut options = standalone(url);
        options.buckets = buckets.try_into().unwrap();
        runtime(options)
    };
    // A read before the first write of the prefix finds no Stream, and records no count.
    let other = with(proxy.url(), 32);
    let read_first = other.read_records(&read("s", &[])).await;
    assert_eq!(reason(read_first), StreamErrorReason::NotFound);
    // A create alone records the count.
    let store = with(redis.url(), 64);
    store.create_no_id(&create("s")).await.unwrap();
    let before = snapshot(&mut admin, "temporal-streams", "s").await;

    // The create records no count over the first, and its answer is the first count.
    let messages = [
        outage(other.create_no_id(&create("t")).await.unwrap_err()),
        outage(other.read_records(&read("s", &[])).await.unwrap_err()),
        outage(other.describe_stream(&describe("s")).await.unwrap_err()),
    ];
    for message in messages {
        let named = message.contains(&format!("has 64 buckets at {COUNT_KEY}"));
        assert!(named && message.contains("is 32"), "{message}");
    }
    // An append waits as through any outage, and each try sends the count again.
    let sets = proxy.sets();
    let request = append("s", &[b"b"]);
    let mut appended = Box::pin(other.append_records(&request, ""));
    proxy.until_sets(sets + 2).await;
    assert!(appended.as_mut().now_or_never().is_none());
    drop(appended);
    assert_eq!(snapshot(&mut admin, "temporal-streams", "s").await, before);
    let stream = format!("{}:", base("temporal-streams", "s"));
    let all: Vec<String> = redis::cmd("KEYS")
        .arg("*")
        .query_async(&mut admin)
        .await
        .unwrap();
    let rest: Vec<_> = all.iter().filter(|key| !key.starts_with(&stream)).collect();
    assert_eq!(rest, [COUNT_KEY]);
    let recorded: String = redis::cmd("GET")
        .arg(COUNT_KEY)
        .query_async(&mut admin)
        .await
        .unwrap();
    assert_eq!(recorded, "64");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn an_unreadable_count_of_buckets_is_an_outage_until_an_operator_sets_it() {
    let redis = Redis::start(&[]);
    let proxy = Proxy::start(redis.port).await;
    let mut admin = redis.admin().await;
    runtime(standalone(redis.url()))
        .create_no_id(&create("s"))
        .await
        .unwrap();
    let unreadable = [
        (redis::Cmd::set(COUNT_KEY, 0), "0 is outside 1 to 1024"),
        (redis::Cmd::set(COUNT_KEY, "x"), "\"x\""),
        (redis::Cmd::hset(COUNT_KEY, "n", 64), "wrong kind of value"),
    ];
    // The Store never keeps an unreadable count, so its calls read it each time.
    let store = runtime(standalone(proxy.url()));
    for (value, held) in unreadable {
        let _: () = redis::Cmd::del(COUNT_KEY)
            .query_async(&mut admin)
            .await
            .unwrap();
        let _: () = value.query_async(&mut admin).await.unwrap();
        let messages = [
            outage(store.create_no_id(&create("t")).await.unwrap_err()),
            outage(store.read_records(&read("s", &[])).await.unwrap_err()),
            outage(store.describe_stream(&describe("s")).await.unwrap_err()),
        ];
        for message in messages {
            assert!(
                message.contains(COUNT_KEY) && message.contains(held),
                "{message}"
            );
        }
    }
    // An append waits as through any outage, and one `SET` of the count lets it through.
    let sets = proxy.sets();
    let request = append("s", &[b"a"]);
    let appended = store.append_no_id(&request);
    let repaired = async {
        proxy.until_sets(sets + 2).await;
        let _: () = redis::Cmd::set(COUNT_KEY, 64)
            .query_async(&mut admin)
            .await
            .unwrap();
    };
    let (appended, ()) = tokio::join!(appended, repaired);
    appended.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn rejected_writes_leave_the_stream_and_its_expiries_intact() {
    let redis = Redis::start(&[]);
    let mut admin = redis.admin().await;
    let proxy = Proxy::start(redis.port).await;
    let store = runtime(standalone(format!(
        "redis://writer:local-test@127.0.0.1:{}",
        proxy.port
    )));
    let writer = |rules: &[&str]| {
        let mut cmd = redis::cmd("ACL");
        cmd.arg("SETUSER").arg("writer").arg(rules);
        cmd
    };
    writer(&["on", ">local-test", "~*", "&*", "+@all", "-pexpireat"])
        .query_async::<()>(&mut admin)
        .await
        .unwrap();
    let before = snapshot(&mut admin, "temporal-streams", "s").await;
    outage(store.create_no_id(&create("s")).await.unwrap_err());
    assert_eq!(snapshot(&mut admin, "temporal-streams", "s").await, before);
    writer(&["+pexpireat"])
        .query_async::<()>(&mut admin)
        .await
        .unwrap();
    store.create_no_id(&create("s")).await.unwrap();
    store
        .append_no_id(&append("s", &[b"initial"]))
        .await
        .unwrap();

    for (i, (deny, grant)) in [("-hset", "+hset"), ("-pexpireat", "+pexpireat")]
        .into_iter()
        .enumerate()
    {
        let request = append("s", &[b"next", b"batch"]);
        let id = format!("batch-{i}");
        let before = snapshot(&mut admin, "temporal-streams", "s").await;
        // Grant the denied command on metadata only. Each key of the write must pass.
        let selector = format!("(~*:meta {grant})");
        writer(&[deny, &selector])
            .query_async::<()>(&mut admin)
            .await
            .unwrap();
        // The Store tries the append again until an operator fixes the setup.
        let tries = proxy.scripts();
        let appended = store.append_records(&request, &id);
        proxy.until_scripts(tries + 2).await;
        assert_eq!(snapshot(&mut admin, "temporal-streams", "s").await, before);
        writer(&["clearselectors", grant])
            .query_async::<()>(&mut admin)
            .await
            .unwrap();
        let appended = appended.await.unwrap();
        let written = snapshot(&mut admin, "temporal-streams", "s").await;
        assert_eq!(store.append_records(&request, &id).await.unwrap(), appended);
        assert_eq!(snapshot(&mut admin, "temporal-streams", "s").await, written);
        let [meta, log, producers] = keys("temporal-streams", "s");
        let (exp, log_exp, producer_exp, count): (i64, i64, i64, usize) = redis::pipe()
            .cmd("HGET")
            .arg(meta)
            .arg("exp")
            .cmd("PEXPIRETIME")
            .arg(&log)
            .cmd("PEXPIRETIME")
            .arg(producers)
            .cmd("XLEN")
            .arg(log)
            .query_async(&mut admin)
            .await
            .unwrap();
        assert_eq!((log_exp, producer_exp, count), (exp, exp, 1 + 2 * (i + 1)));
    }
}
