//! The Redis servers that the tests start, the calls of a Store, and a seeded generator.

use redis::{
    aio::{ConnectionLike, MultiplexedConnection},
    cluster_async::ClusterConnection,
};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    net::TcpStream,
    path::{Path, PathBuf},
    process::{Child, Command},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    time::{Duration, Instant},
};
use temporalio_streams_redis::{
    AppendError, CreateError, RedisServers, RedisStore, RedisStoreOptions, StreamError,
    StreamRuntime,
    proto::{
        AppendRecord, AppendRecordsRequest, AppendRecordsResponse, ClientProducer,
        CreateStreamRequest, CreateStreamResponse, DescribeStreamRequest, Payload, Producer,
        ReadRecordsRequest, StreamErrorReason, StreamIdConflictPolicy, WorkflowProducer,
        WorkflowTaskAttempt, producer::Kind,
    },
    record::StoreLimits,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::watch,
};

/// A `redis-server` process of one test. The drop stops it, also when the test panics.
pub(crate) struct Redis {
    pub(crate) port: u16,
    child: Child,
    dir: PathBuf,
}

/// Returns a port that nothing listens on. It's below the ports that a system gives to a socket
/// by itself, so no socket of a test takes it before its server starts.
pub(crate) fn free_port() -> u16 {
    static GIVEN: AtomicU32 = AtomicU32::new(0);
    loop {
        // Two test runs of one host start at their process ids, so they seldom pick one port.
        let at = std::process::id() + GIVEN.fetch_add(1, Ordering::Relaxed);
        let port = 20_000 + u16::try_from(at % 10_000).unwrap();
        // The check is a connect. A server that another test starts at that moment would inherit
        // a listener of the test, and keep the port.
        if TcpStream::connect(("127.0.0.1", port)).is_err() {
            return port;
        }
    }
}

/// Returns the last lines of what a server printed, which say why it ended.
fn last_lines(output: &Path) -> String {
    let output = std::fs::read_to_string(output).unwrap_or_default();
    let lines: Vec<&str> = output.lines().collect();
    lines[lines.len().saturating_sub(10)..].join("\n")
}

/// Returns whether the `redis-server` of the tests knows `cluster-bus-port-protected-mode`. Patch
/// releases got the option, so a plain server of the tests answers, once for a test process.
fn knows_bus_protection() -> bool {
    static KNOWN: OnceLock<bool> = OnceLock::new();
    *KNOWN.get_or_init(|| {
        let server = Redis::start(&[]);
        let client = redis::Client::open(server.url()).unwrap();
        let mut option = redis::cmd("CONFIG");
        option.arg("GET").arg("cluster-bus-port-protected-mode");
        let found: HashMap<String, String> =
            option.query(&mut client.get_connection().unwrap()).unwrap();
        !found.is_empty()
    })
}

impl Redis {
    /// Starts a server on a free port, with `args` after the test's own.
    pub(crate) fn start(args: &[&str]) -> Self {
        Self::start_on(free_port(), args)
    }

    pub(crate) fn start_on(port: u16, args: &[&str]) -> Self {
        // Other software of the host uses these ports, and a test must never talk to it.
        assert!(![6379, 6399, 7299].contains(&port));
        let dir = std::env::temp_dir().join(format!("streams-redis-{}-{port}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // A file takes the output, since a pipe that nobody reads blocks the server once it's full.
        let output = dir.join("output.log");
        let file = File::create(&output).unwrap();
        let binary = std::env::var("REDIS_SERVER").unwrap_or("redis-server".to_string());
        let child = Command::new(binary)
            .args(["--port", &port.to_string(), "--bind", "127.0.0.1"])
            .args(["--save", "", "--appendonly", "no", "--dir"])
            .arg(&dir)
            // A server waits this long for more replicas before it sends its data to the first.
            .args(["--repl-diskless-sync-delay", "0"])
            .args(args)
            .stdout(file.try_clone().unwrap())
            .stderr(file)
            .spawn()
            .expect("the tests need `redis-server` in the PATH, or its path in REDIS_SERVER");
        let mut redis = Self { port, child, dir };
        let started = Instant::now();
        let info = loop {
            if let Ok(info) = redis.info() {
                break info;
            }
            let ended = redis.child.try_wait().unwrap();
            assert!(
                ended.is_none(),
                "redis-server ended at its start: {ended:?}\n{}",
                last_lines(&output)
            );
            assert!(
                started.elapsed() < Duration::from_secs(20),
                "Redis didn't start"
            );
            std::thread::sleep(Duration::from_millis(20));
        };
        // A server of another test run can have the port, and the child then failed to bind.
        let own = format!("process_id:{}\r\n", redis.child.id());
        assert!(info.contains(&own), "another server has the port");
        redis
    }

    /// Starts a node of a cluster, with its cluster bus on the port `bus` and `args` after that.
    fn start_node(port: u16, bus: &str, args: &[&str]) -> Self {
        let mut node = vec!["--cluster-enabled", "yes", "--cluster-port", bus];
        // Redis 8.12 starts a node with no TLS only with this waiver. It asks to confirm that the
        // bus is closed to other hosts, and each node of a test listens on 127.0.0.1 only.
        if knows_bus_protection() {
            node.extend(["--cluster-bus-port-protected-mode", "no"]);
        }
        node.extend(args);
        Self::start_on(port, &node)
    }

    /// Returns the `INFO server` of the server at the port, once it takes connections.
    fn info(&self) -> Result<String, redis::RedisError> {
        let mut conn = redis::Client::open(self.url())?.get_connection()?;
        redis::cmd("INFO").arg("server").query(&mut conn)
    }

    pub(crate) fn url(&self) -> String {
        format!("redis://127.0.0.1:{}", self.port)
    }

    /// Returns a connection for the plain commands of a test.
    pub(crate) async fn admin(&self) -> MultiplexedConnection {
        admin(&self.url()).await
    }

    /// Starts a replica of this server, and returns it once the server has it online.
    pub(crate) fn start_replica(&self) -> Redis {
        let replica = Redis::start(&["--replicaof", "127.0.0.1", &self.port.to_string()]);
        self.until_replicated();
        replica
    }

    /// Waits until a replica has every write of this server. The server shows a replica as
    /// online while the replica still loads its first copy, and a write then waits for it.
    fn until_replicated(&self) {
        let mut conn = redis::Client::open(self.url())
            .unwrap()
            .get_connection()
            .unwrap();
        // A write that needs no key, so that it also runs on any node of a cluster.
        let mut probe = redis::pipe();
        probe.cmd("FUNCTION").arg("FLUSH").ignore();
        probe.cmd("WAIT").arg(1).arg(1000);
        let started = Instant::now();
        while probe.query::<(usize,)>(&mut conn).unwrap().0 < 1 {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "no replica has the writes of its server"
            );
        }
    }

    /// Stops the process without ending it, so a replica acknowledges nothing until `resume`.
    pub(crate) fn pause(&self) {
        self.signal("-STOP");
    }

    pub(crate) fn resume(&self) {
        self.signal("-CONT");
    }

    fn signal(&self, signal: &str) {
        let pid = self.child.id().to_string();
        assert!(
            Command::new("kill")
                .args([signal, &pid])
                .status()
                .unwrap()
                .success()
        );
    }
}

impl Drop for Redis {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

pub(crate) async fn admin(url: &str) -> MultiplexedConnection {
    let client = redis::Client::open(url).unwrap();
    client.get_multiplexed_async_connection().await.unwrap()
}

/// Returns the default options of a Store for the server at `url`.
pub(crate) fn standalone(url: impl AsRef<str>) -> RedisStoreOptions {
    RedisStoreOptions::new(RedisServers::Standalone(url.as_ref().parse().unwrap()))
}

/// Returns the Store of `options` behind the runtime, as every caller uses it.
pub(crate) fn runtime(options: RedisStoreOptions) -> StreamRuntime {
    let store = RedisStore::new(options).unwrap();
    StreamRuntime::new(Arc::new(store), StoreLimits::default())
}

/// A create and an append with an empty request id, so neither is a retry or a resend of another
/// call.
pub(crate) trait NoRequestId {
    async fn create_no_id(
        &self,
        request: &CreateStreamRequest,
    ) -> Result<CreateStreamResponse, CreateError>;

    async fn append_no_id(
        &self,
        request: &AppendRecordsRequest,
    ) -> Result<AppendRecordsResponse, AppendError>;
}

impl NoRequestId for StreamRuntime {
    async fn create_no_id(
        &self,
        request: &CreateStreamRequest,
    ) -> Result<CreateStreamResponse, CreateError> {
        self.create_stream(request, "").await
    }

    async fn append_no_id(
        &self,
        request: &AppendRecordsRequest,
    ) -> Result<AppendRecordsResponse, AppendError> {
        // Bound the wait because the Store retries appends indefinitely during an unexpected
        // outage.
        let appended = self.append_records(request, "");
        let appended = tokio::time::timeout(Duration::from_secs(60), appended).await;
        appended.expect("the append got no answer")
    }
}

/// Returns the bucket of a Stream for the default 64 buckets, by the formula in `docs/redis.md`.
pub(crate) fn bucket(stream_id: &str) -> u64 {
    let digest = Sha256::digest(stream_id.as_bytes());
    u64::from_be_bytes(digest[..8].try_into().unwrap()) % 64
}

/// Returns the start of each key of a Stream, `<prefix>:{<prefix>/<bucket>}:<id>`, for the default
/// 64 buckets.
pub(crate) fn base(prefix: &str, stream_id: &str) -> String {
    format!("{prefix}:{{{prefix}/{}}}:{stream_id}", bucket(stream_id))
}

/// Returns the three keys of a Stream, as `docs/redis.md` gives them.
pub(crate) fn keys(prefix: &str, stream_id: &str) -> [String; 3] {
    ["meta", "log", "producers"].map(|part| format!("{}:{part}", base(prefix, stream_id)))
}

/// The ids of two notifiers, as `docs/redis.md` gives their form.
pub(crate) const NOTIFIERS: [&str; 2] = [
    "0123456789abcdef0123456789abcdef",
    "fedcba9876543210fedcba9876543210",
];

/// Writes these notifiers into the `watched` field of a Stream. The Store doesn't register watches,
/// so a test does it.
pub(crate) async fn watch(
    admin: &mut impl ConnectionLike,
    prefix: &str,
    stream_id: &str,
    notifiers: &[&str],
) {
    let [meta, ..] = keys(prefix, stream_id);
    let mut watched = redis::cmd("HSET");
    watched.arg(meta).arg("watched").arg(notifiers.concat());
    let _: i64 = watched.query_async(admin).await.unwrap();
}

/// Returns the outbox key for the bucket of a Stream, in the layout of `docs/redis.md`.
pub(crate) fn outbox(prefix: &str, stream_id: &str) -> String {
    format!("{prefix}:{{{prefix}/{}}}:outbox", bucket(stream_id))
}

/// Returns the `tries` or `window` keys for all Stores that appended to a Stream.
pub(crate) async fn store_keys(
    admin: &mut impl ConnectionLike,
    prefix: &str,
    stream_id: &str,
    kind: &str,
) -> Vec<String> {
    let pattern = format!("{}:{kind}:*", base(prefix, stream_id));
    // On a cluster, `KEYS` asks each primary.
    let keys = redis::cmd("KEYS").arg(pattern).query_async(admin).await;
    keys.unwrap()
}

/// What the keys of a Stream hold and when they expire, so a test can show that a call changed
/// nothing. A hash is in the order of its fields, since Redis keeps no order of them.
#[derive(Debug, PartialEq)]
pub(crate) struct Snapshot {
    meta: BTreeMap<Vec<u8>, Vec<u8>>,
    producers: BTreeMap<Vec<u8>, Vec<u8>>,
    log: redis::Value,
    expiries: [i64; 3],
    /// The window of each Store and its expiry time, by key.
    windows: BTreeMap<String, (Vec<u8>, i64)>,
}

pub(crate) async fn snapshot(
    admin: &mut impl ConnectionLike,
    prefix: &str,
    stream_id: &str,
) -> Snapshot {
    let [meta, log, producers] = keys(prefix, stream_id);
    let mut pipe = redis::pipe();
    pipe.cmd("HGETALL")
        .arg(&meta)
        .cmd("HGETALL")
        .arg(&producers);
    pipe.cmd("XRANGE").arg(&log).arg("-").arg("+");
    for key in [&meta, &log, &producers] {
        pipe.cmd("PEXPIRETIME").arg(key);
    }
    let (meta, producers, log, a, b, c) = pipe.query_async(admin).await.unwrap();
    let mut windows = BTreeMap::new();
    for key in store_keys(admin, prefix, stream_id, "window").await {
        let mut pipe = redis::pipe();
        pipe.cmd("GET").arg(&key).cmd("PEXPIRETIME").arg(&key);
        windows.insert(key, pipe.query_async(admin).await.unwrap());
    }
    Snapshot {
        meta,
        producers,
        log,
        expiries: [a, b, c],
        windows,
    }
}

/// Returns the reason of a failed call, or panics for a call that succeeded.
pub(crate) fn reason<T: std::fmt::Debug, R: Into<StreamErrorReason>>(
    result: Result<T, StreamError<R>>,
) -> StreamErrorReason {
    result.map_err(|error| error.reason.into()).unwrap_err()
}

pub(crate) fn client(id: &str) -> Producer {
    Producer {
        kind: Some(Kind::Client(ClientProducer {
            namespace: "default".to_string(),
            id: id.to_string(),
        })),
    }
}

/// Builds an append of one Record at position `sequence` within a Workflow Task attempt.
pub(crate) fn workflow_append(
    started_event_id: i64,
    sequence: i64,
    data: &[u8],
) -> AppendRecordsRequest {
    AppendRecordsRequest {
        producer: Some(workflow(started_event_id)),
        sequence,
        ..append("s", &[data])
    }
}

/// Builds a Workflow Task Producer for the attempt starting at `started_event_id`.
pub(crate) fn workflow(started_event_id: i64) -> Producer {
    Producer {
        kind: Some(Kind::Workflow(WorkflowProducer {
            namespace: "default".to_string(),
            workflow_id: "w".to_string(),
            run_id: "r".to_string(),
            workflow_task_id: 2,
            attempt: Some(WorkflowTaskAttempt {
                started_event_id,
                attempt: 1,
                started_time: None,
            }),
        })),
    }
}

pub(crate) fn record(data: &[u8]) -> AppendRecord {
    AppendRecord {
        body: Some(Payload {
            data: data.to_vec(),
            ..Default::default()
        }),
    }
}

pub(crate) fn create(stream_id: &str) -> CreateStreamRequest {
    CreateStreamRequest {
        stream_id: stream_id.to_string(),
        id_conflict_policy: StreamIdConflictPolicy::Fail as i32,
    }
}

/// The answer of a create that made its Stream.
pub(crate) const MADE: CreateStreamResponse = CreateStreamResponse { created: true };

/// Returns an append of `records` by a client.
pub(crate) fn append(stream_id: &str, records: &[&[u8]]) -> AppendRecordsRequest {
    AppendRecordsRequest {
        stream_id: stream_id.to_string(),
        producer: Some(client("client:test")),
        records: records.iter().map(|data| record(data)).collect(),
        sequence: 0,
    }
}

pub(crate) fn read(stream_id: &str, after_offset: &[u8]) -> ReadRecordsRequest {
    ReadRecordsRequest {
        stream_id: stream_id.to_string(),
        after_offset: after_offset.to_vec(),
        ..Default::default()
    }
}

pub(crate) fn describe(stream_id: &str) -> DescribeStreamRequest {
    DescribeStreamRequest {
        stream_id: stream_id.to_string(),
    }
}

/// A small xorshift generator, so a seed gives the same inputs on every host.
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn new(seed: u64) -> Self {
        // The multiply spreads small seeds over the state, which must not be zero.
        Self(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)
    }

    pub(crate) fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % bound as u64) as usize
    }

    pub(crate) fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    pub(crate) fn pick<T: Clone>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())].clone()
    }

    pub(crate) fn bytes(&mut self, max: usize) -> Vec<u8> {
        (0..self.below(max + 1))
            .map(|_| self.below(256) as u8)
            .collect()
    }
}

/// Returns the seeds of a generated test, or only the one of `STREAMS_SEED`.
pub(crate) fn seeds(count: u64) -> Vec<u64> {
    match std::env::var("STREAMS_SEED") {
        Ok(seed) => vec![seed.parse().unwrap()],
        Err(_) => (1..=count).collect(),
    }
}

/// A TCP proxy between a Store and a Redis server. It can lose the reply of a script after Redis
/// runs it to simulate a connection failure after execution. It can also delay script calls or
/// reject connections to simulate an outage.
pub(crate) struct Proxy {
    pub(crate) port: u16,
    hooks: Arc<Hooks>,
    /// Bytes of the last read with a script call. A test sends them again over a new connection, so
    /// the call must fit in one read.
    last_script: Arc<parking_lot::Mutex<Vec<u8>>>,
    accept: tokio::task::JoinHandle<()>,
}

/// Controls and counters shared by the proxies in a test.
struct Hooks {
    /// Whether the next script call loses its reply.
    lose: AtomicBool,
    /// The number of script calls that reached a proxy.
    scripts: watch::Sender<usize>,
    /// The number of `SET` calls that reached a proxy.
    sets: watch::Sender<usize>,
    /// Number of script calls to forward to Redis before blocking.
    passed: watch::Sender<usize>,
    server: watch::Sender<Server>,
    /// The number of connections that a proxy closed while down.
    refused: watch::Sender<usize>,
    /// The number of relayed connections that ended.
    closed: watch::Sender<usize>,
    /// The number of reads from Redis, including the ones that a proxy discarded. One read can have
    /// several replies.
    replies: watch::Sender<usize>,
}

/// Whether the proxies forward requests or close all connections.
#[derive(Clone, Copy, PartialEq)]
enum Server {
    Up,
    Down,
}

impl Default for Hooks {
    fn default() -> Self {
        Self {
            lose: AtomicBool::new(false),
            scripts: watch::Sender::new(0),
            sets: watch::Sender::new(0),
            passed: watch::Sender::new(usize::MAX),
            server: watch::Sender::new(Server::Up),
            refused: watch::Sender::new(0),
            closed: watch::Sender::new(0),
            replies: watch::Sender::new(0),
        }
    }
}

impl Proxy {
    pub(crate) async fn start(target: u16) -> Self {
        Self::start_with(target, Arc::default()).await
    }

    async fn start_with(target: u16, hooks: Arc<Hooks>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let shared = hooks.clone();
        let last_script = Arc::<parking_lot::Mutex<Vec<u8>>>::default();
        let recorder = last_script.clone();
        let accept = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                if *shared.server.borrow() == Server::Down {
                    shared.refused.send_modify(|refused| *refused += 1);
                    continue;
                }
                tokio::spawn(relay(client, target, shared.clone(), recorder.clone()));
            }
        });
        Self {
            port,
            hooks,
            last_script,
            accept,
        }
    }

    pub(crate) fn last_script(&self) -> Vec<u8> {
        self.last_script.lock().clone()
    }

    pub(crate) fn url(&self) -> String {
        format!("redis://127.0.0.1:{}", self.port)
    }

    /// Makes the proxy close the connection of the next script call in place of its reply.
    pub(crate) fn lose_next_reply(&self) {
        self.hooks.lose.store(true, Ordering::SeqCst);
    }

    pub(crate) fn scripts(&self) -> usize {
        *self.hooks.scripts.borrow()
    }

    pub(crate) async fn until_scripts(&self, count: usize) {
        let mut scripts = self.hooks.scripts.subscribe();
        let reached = scripts.wait_for(|scripts| *scripts >= count);
        let reached = tokio::time::timeout(Duration::from_secs(20), reached).await;
        assert!(
            reached.is_ok(),
            "{} of {count} script calls came",
            self.scripts()
        );
    }

    pub(crate) fn sets(&self) -> usize {
        *self.hooks.sets.borrow()
    }

    pub(crate) async fn until_sets(&self, count: usize) {
        let mut sets = self.hooks.sets.subscribe();
        let reached = sets.wait_for(|sets| *sets >= count);
        let reached = tokio::time::timeout(Duration::from_secs(20), reached).await;
        assert!(reached.is_ok(), "{} of {count} SET calls came", self.sets());
    }

    /// Forwards the first `count` script calls since startup and blocks the rest.
    pub(crate) fn pass(&self, count: usize) {
        self.hooks.passed.send_replace(count);
    }

    /// Closes all connections until the test calls `up`.
    pub(crate) fn down(&self) {
        self.hooks.server.send_replace(Server::Down);
    }

    pub(crate) fn up(&self) {
        self.hooks.server.send_replace(Server::Up);
    }

    pub(crate) fn refused(&self) -> usize {
        *self.hooks.refused.borrow()
    }

    pub(crate) async fn until_refused(&self, count: usize) {
        let mut refused = self.hooks.refused.subscribe();
        let reached = refused.wait_for(|refused| *refused >= count);
        let reached = tokio::time::timeout(Duration::from_secs(20), reached).await;
        assert!(
            reached.is_ok(),
            "the proxy refused fewer than {count} connections"
        );
    }

    pub(crate) fn replies(&self) -> usize {
        *self.hooks.replies.borrow()
    }

    pub(crate) async fn until_replies(&self, count: usize) {
        let mut replies = self.hooks.replies.subscribe();
        let reached = replies.wait_for(|replies| *replies >= count);
        let reached = tokio::time::timeout(Duration::from_secs(20), reached).await;
        assert!(reached.is_ok(), "Redis sent fewer than {count} replies");
    }

    pub(crate) async fn until_closed(&self, count: usize) {
        let mut closed = self.hooks.closed.subscribe();
        let reached = closed.wait_for(|closed| *closed >= count);
        let reached = tokio::time::timeout(Duration::from_secs(20), reached).await;
        assert!(reached.is_ok(), "fewer than {count} relays ended");
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

/// Sends a command to Redis at `port` over a new connection and returns the reply.
pub(crate) async fn send_raw(port: u16, command: &[u8]) -> redis::Value {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    stream.write_all(command).await.unwrap();
    let (mut reply, mut chunk) = (Vec::new(), [0; 1024]);
    loop {
        let read = stream.read(&mut chunk).await.unwrap();
        assert!(read > 0, "Redis closed the connection before its reply");
        reply.extend_from_slice(&chunk[..read]);
        if let Ok(value) = redis::parse_redis_value(&reply) {
            return value;
        }
    }
}

/// A Redis command header that the proxy counts across socket reads.
struct Header {
    bytes: &'static [u8],
    tail: Vec<u8>,
}

impl Header {
    fn new(bytes: &'static [u8]) -> Self {
        Self {
            bytes,
            tail: Vec::new(),
        }
    }

    /// Returns how many times the header is in a read. A read can have several pipelined
    /// commands, and a header can start in the read before.
    fn count(&mut self, read: &[u8]) -> usize {
        let seen = [&self.tail[..], read].concat();
        // The tail is one byte short of the header, so no header counts twice.
        self.tail = seen[seen.len().saturating_sub(self.bytes.len() - 1)..].to_vec();
        let windows = seen.windows(self.bytes.len());
        windows.filter(|bytes| *bytes == self.bytes).count()
    }
}

async fn relay(
    client: tokio::net::TcpStream,
    target: u16,
    hooks: Arc<Hooks>,
    last_script: Arc<parking_lot::Mutex<Vec<u8>>>,
) {
    let Ok(server) = tokio::net::TcpStream::connect(("127.0.0.1", target)).await else {
        return;
    };
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_server, mut to_server) = server.into_split();
    // Whether this connection loses the next bytes that the server sends.
    let cut = AtomicBool::new(false);
    let requests = async {
        let mut chunk = [0; 16 * 1024];
        let (mut evalsha, mut set) = (
            Header::new(b"\r\nEVALSHA"),
            Header::new(b"\r\n$3\r\nSET\r\n"),
        );
        while let Ok(read @ 1..) = from_client.read(&mut chunk).await {
            let sets = set.count(&chunk[..read]);
            if sets > 0 {
                hooks.sets.send_modify(|count| *count += sets);
            }
            let scripts = evalsha.count(&chunk[..read]);
            if scripts > 0 {
                *last_script.lock() = chunk[..read].to_vec();
                // Read the flag before the wait below. A call that is blocked there arrived before
                // the test asked to drop a reply, so it keeps its reply.
                if hooks.lose.swap(false, Ordering::SeqCst) {
                    cut.store(true, Ordering::SeqCst);
                }
                let mut number = 0;
                hooks.scripts.send_modify(|count| {
                    *count += scripts;
                    number = *count;
                });
                let mut passed = hooks.passed.subscribe();
                let _ = passed.wait_for(|passed| *passed >= number).await;
            }
            if to_server.write_all(&chunk[..read]).await.is_err() {
                break;
            }
        }
    };
    let replies = async {
        let mut chunk = [0; 16 * 1024];
        while let Ok(read @ 1..) = from_server.read(&mut chunk).await {
            hooks.replies.send_modify(|replies| *replies += 1);
            // The reply shows that Redis ran the script. Both sockets close when this ends.
            if cut.load(Ordering::SeqCst) || to_client.write_all(&chunk[..read]).await.is_err() {
                break;
            }
        }
    };
    let mut server = hooks.server.subscribe();
    // Stop forwarding after `down` so the test can tell which requests reached Redis.
    tokio::select! {
        biased;
        _ = server.wait_for(|server| *server == Server::Down) => {}
        () = requests => {}
        () = replies => {}
    }
    hooks.closed.send_modify(|closed| *closed += 1);
}

/// A Redis Cluster of three primaries. Each node announces the port of a proxy of the test, so a
/// client reaches every node through one, and a test can lose a reply of any node.
pub(crate) struct Cluster {
    pub(crate) nodes: Vec<Redis>,
    /// One replica of each node, in the order of the nodes, or none.
    pub(crate) replicas: Vec<Redis>,
    proxies: Vec<Proxy>,
}

/// The slots of a node of the test cluster, of which the last node has two more.
const NODE_SLOTS: u16 = 5461;

impl Cluster {
    pub(crate) async fn start() -> Self {
        let hooks = Arc::<Hooks>::default();
        let mut cluster = Self {
            nodes: Vec::new(),
            replicas: Vec::new(),
            proxies: Vec::new(),
        };
        for at in 0..3 {
            let (port, bus) = (free_port(), free_port().to_string());
            let proxy = Proxy::start_with(port, hooks.clone()).await;
            let announced = proxy.port.to_string();
            // The other nodes and the clients learn these two from the node.
            let announce = ["--cluster-announce-port", &announced];
            let announce_bus = ["--cluster-announce-bus-port", bus.as_str()];
            let node = Redis::start_node(port, &bus, &[announce, announce_bus].concat());
            let first = at * NODE_SLOTS;
            let last = if at == 2 {
                16383
            } else {
                first + NODE_SLOTS - 1
            };
            let mut admin = node.admin().await;
            let mut slots = redis::cmd("CLUSTER");
            slots.arg("ADDSLOTSRANGE").arg(first).arg(last);
            let _: () = slots.query_async(&mut admin).await.unwrap();
            if let Some(known) = cluster.nodes.first() {
                let mut meet = redis::cmd("CLUSTER");
                meet.arg("MEET").arg("127.0.0.1").arg(port).arg(&bus);
                let _: () = meet.query_async(&mut known.admin().await).await.unwrap();
            }
            cluster.nodes.push(node);
            cluster.proxies.push(proxy);
        }
        let started = Instant::now();
        while !cluster.ready().await {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "the cluster didn't form"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        cluster
    }

    /// Starts the cluster, and gives each node a replica.
    pub(crate) async fn start_with_replicas() -> Self {
        let mut cluster = Self::start().await;
        for node in &cluster.nodes {
            let (port, bus) = (free_port(), free_port().to_string());
            let replica = Redis::start_node(port, &bus, &[]);
            let mut meet = redis::cmd("CLUSTER");
            meet.arg("MEET").arg("127.0.0.1").arg(port).arg(&bus);
            let _: () = meet.query_async(&mut node.admin().await).await.unwrap();
            let mut my_id = redis::cmd("CLUSTER");
            let id: String =
                (my_id.arg("MYID").query_async(&mut node.admin().await).await).unwrap();
            // The replica knows the node only once the two have met.
            let mut admin = replica.admin().await;
            let started = Instant::now();
            let mut replicate = redis::cmd("CLUSTER");
            replicate.arg("REPLICATE").arg(&id);
            while replicate.query_async::<()>(&mut admin).await.is_err() {
                assert!(
                    started.elapsed() < Duration::from_secs(60),
                    "the replica didn't join"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            node.until_replicated();
            cluster.replicas.push(replica);
        }
        cluster
    }

    /// Returns whether every node serves the whole cluster and announces the proxies.
    async fn ready(&self) -> bool {
        for node in &self.nodes {
            let mut admin = node.admin().await;
            let info: String = redis::cmd("CLUSTER")
                .arg("INFO")
                .query_async(&mut admin)
                .await
                .unwrap();
            let nodes: String = redis::cmd("CLUSTER")
                .arg("NODES")
                .query_async(&mut admin)
                .await
                .unwrap();
            let announced = |proxy: &Proxy| nodes.contains(&format!(":{}@", proxy.port));
            let whole =
                info.contains("cluster_state:ok") && info.contains("cluster_slots_ok:16384");
            if !whole || !self.proxies.iter().all(announced) {
                return false;
            }
        }
        true
    }

    /// Returns the default options of a Store for the cluster, by the URL of one node.
    pub(crate) fn options(&self) -> RedisStoreOptions {
        RedisStoreOptions::new(RedisServers::Cluster {
            first: self.proxies[0].url().parse().unwrap(),
            rest: Vec::new(),
        })
    }

    /// Returns the port of the node that a Store of the test gets as its one URL.
    pub(crate) fn seed_port(&self) -> u16 {
        self.proxies[0].port
    }

    /// Returns a connection that sends each plain command of a test to the node of its key.
    pub(crate) async fn admin(&self) -> ClusterConnection {
        let client = redis::cluster::ClusterClient::new(vec![self.proxies[0].url()]).unwrap();
        client.get_async_connection().await.unwrap()
    }

    /// Returns the node that serves a slot.
    pub(crate) fn node_of(&self, slot: u16) -> &Redis {
        &self.nodes[usize::from(slot / NODE_SLOTS).min(2)]
    }

    /// Makes the proxy of the next script call close its connection in place of the reply.
    pub(crate) fn lose_next_reply(&self) {
        self.proxies[0].lose_next_reply();
    }

    /// Returns whether a proxy lost the reply that `lose_next_reply` asked for.
    pub(crate) fn lost_the_reply(&self) -> bool {
        !self.proxies[0].hooks.lose.load(Ordering::SeqCst)
    }

    /// Returns the number of script calls that reached the proxy of any node.
    pub(crate) fn scripts(&self) -> usize {
        self.proxies[0].scripts()
    }

    pub(crate) async fn until_scripts(&self, count: usize) {
        self.proxies[0].until_scripts(count).await;
    }
}
