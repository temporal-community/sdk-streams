use crate::error::{RedisStoreError, RedisStoreResult};
use redis::{
    ConnectionAddr, ConnectionInfo, FromRedisValue, IntoConnectionInfo, ParsingError, RedisWrite,
    ToRedisArgs, ToSingleRedisArg, Value, from_redis_value,
};
use std::{
    fmt,
    num::{NonZeroU16, NonZeroUsize},
    str::FromStr,
    time::Duration,
};

/// Whether the Store refuses a write from an earlier attempt of a Producer once a later attempt of
/// it has appended to the Stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fence {
    /// The Store accepts the write. Every Record has its Producer and attempt, so a reader can
    /// still tell the attempts apart.
    Off,
    /// The Store refuses the write with `FENCED`. It forgets the request ids of the earlier
    /// attempts of a Workflow Producer, since it refuses their new batches anyway.
    On,
}

impl From<bool> for Fence {
    fn from(enabled: bool) -> Self {
        if enabled { Self::On } else { Self::Off }
    }
}

/// A Redis server, from its URL. The URL starts with `redis://` or `rediss://`, and it also sets
/// the credentials and TLS.
#[derive(Clone)]
pub struct RedisUrl(ConnectionInfo);

impl RedisUrl {
    pub(crate) fn info(&self) -> &ConnectionInfo {
        &self.0
    }
}

impl FromStr for RedisUrl {
    type Err = RedisStoreError;

    fn from_str(url: &str) -> RedisStoreResult<Self> {
        // The message leaves the URL out, since it can hold a password.
        let info = url.into_connection_info().map_err(|error| {
            let reason = error.detail().unwrap_or("it did not parse");
            RedisStoreError::Invalid(format!("A Redis URL is wrong: {reason}"))
        })?;
        Ok(Self(info))
    }
}

// The debug form has only the address, since a URL can hold a password.
impl fmt::Debug for RedisUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RedisUrl({})", self.0.addr())
    }
}

/// A node of a Redis Cluster, from its URL. The Store reaches the other nodes by a host and a
/// port, so the URL of a Unix socket is refused.
#[derive(Clone, Debug)]
pub struct ClusterNodeUrl(RedisUrl);

impl ClusterNodeUrl {
    pub(crate) fn info(&self) -> &ConnectionInfo {
        self.0.info()
    }

    /// Returns the node at `host` and `port`, with the credentials and TLS of this one. A node
    /// that Redis gives no host for is at the host of this one.
    pub(crate) fn node(&self, host: Option<String>, port: u16) -> ConnectionInfo {
        let mut addr = self.info().addr().clone();
        if let ConnectionAddr::Tcp(at, at_port)
        | ConnectionAddr::TcpTls {
            host: at,
            port: at_port,
            ..
        } = &mut addr
        {
            if let Some(host) = host {
                *at = host;
            }
            *at_port = port;
        }
        self.info().clone().set_addr(addr)
    }
}

impl TryFrom<RedisUrl> for ClusterNodeUrl {
    type Error = RedisStoreError;

    fn try_from(url: RedisUrl) -> RedisStoreResult<Self> {
        match url.info().addr() {
            ConnectionAddr::Tcp(..) | ConnectionAddr::TcpTls { .. } => Ok(Self(url)),
            _ => Err(RedisStoreError::Invalid(
                "The URL of a cluster node must have a host".to_string(),
            )),
        }
    }
}

impl FromStr for ClusterNodeUrl {
    type Err = RedisStoreError;

    fn from_str(url: &str) -> RedisStoreResult<Self> {
        url.parse::<RedisUrl>()?.try_into()
    }
}

/// Where the Redis of a Store is.
#[derive(Clone, Debug)]
pub enum RedisServers {
    /// One server.
    Standalone(RedisUrl),
    /// A Redis Cluster, by some of its nodes. The Store finds the other nodes, and it connects to
    /// every node with the credentials and TLS of the first one.
    Cluster {
        /// The first node.
        first: ClusterNodeUrl,
        /// The other nodes.
        rest: Vec<ClusterNodeUrl>,
    },
}

/// The prefix of every key of the Store, so that Streams can share a Redis with other data. It
/// has only letters, digits and the characters `-._~:`, so that a key and an ACL key pattern have
/// it as written.
#[derive(Clone, Debug)]
pub struct KeyPrefix(String);

impl KeyPrefix {
    /// The prefix used in Redis keys.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The prefix `temporal-streams`.
impl Default for KeyPrefix {
    fn default() -> Self {
        Self("temporal-streams".to_string())
    }
}

impl TryFrom<String> for KeyPrefix {
    type Error = RedisStoreError;

    fn try_from(prefix: String) -> RedisStoreResult<Self> {
        if prefix.is_empty() {
            return Err(RedisStoreError::Invalid(
                "key_prefix must not be empty".to_string(),
            ));
        }
        // A `{` would start the hash tag of a key early, a `}` would end it early, and an ACL key
        // pattern reads `*`, `?`, `[` and `\` as a glob.
        let allowed = |c: char| c.is_ascii_alphanumeric() || "-._~:".contains(c);
        if !prefix.chars().all(allowed) {
            return Err(RedisStoreError::Invalid(
                "key_prefix must have only letters, digits and the characters -._~:".to_string(),
            ));
        }
        Ok(Self(prefix))
    }
}

impl FromStr for KeyPrefix {
    type Err = RedisStoreError;

    fn from_str(prefix: &str) -> RedisStoreResult<Self> {
        Self::try_from(prefix.to_string())
    }
}

/// The count of buckets that the Streams of a key prefix are in, from 1 to 1024. A bucket is one
/// Redis Cluster hash tag, so the Streams of a bucket share a slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Buckets(NonZeroU16);

const MAX_BUCKETS: u16 = 1024;

const DEFAULT_BUCKETS: Buckets = match NonZeroU16::new(64) {
    Some(count) => Buckets(count),
    None => panic!("the default is above zero"),
};

impl Buckets {
    /// Returns the count.
    pub fn get(self) -> NonZeroU16 {
        self.0
    }
}

impl TryFrom<usize> for Buckets {
    type Error = RedisStoreError;

    fn try_from(count: usize) -> RedisStoreResult<Self> {
        match u16::try_from(count).map(NonZeroU16::new) {
            Ok(Some(count)) if count.get() <= MAX_BUCKETS => Ok(Self(count)),
            _ => Err(RedisStoreError::Invalid(format!(
                "buckets must be from 1 to {MAX_BUCKETS}, and it is {count}"
            ))),
        }
    }
}

impl fmt::Display for Buckets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl ToRedisArgs for Buckets {
    fn write_redis_args<W: ?Sized + RedisWrite>(&self, out: &mut W) {
        self.0.get().write_redis_args(out);
    }
}

impl ToSingleRedisArg for Buckets {}

impl FromRedisValue for Buckets {
    fn from_redis_value(value: Value) -> Result<Self, ParsingError> {
        let count: usize = from_redis_value(value)?;
        Self::try_from(count).map_err(|_| format!("{count} is outside 1 to {MAX_BUCKETS}").into())
    }
}

/// The replicas that a write waits for, with the Redis command `WAIT`.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct WaitForReplicas {
    /// The number of replicas that must have a write before its call succeeds.
    pub replicas: NonZeroUsize,
    /// How long a write waits for them, at least 1 ms and more than 100 ms below the
    /// `response_timeout` of the Store. Redis ends a wait at its next timer tick, which can be
    /// 100 ms after this time.
    pub timeout: Duration,
}

impl WaitForReplicas {
    /// Returns a wait for `replicas` replicas with a timeout of 1 second.
    pub fn new(replicas: NonZeroUsize) -> Self {
        Self {
            replicas,
            timeout: Duration::from_secs(1),
        }
    }
}

const DEFAULT_RESEND_WINDOW: NonZeroUsize = match NonZeroUsize::new(16) {
    Some(window) => window,
    None => panic!("the default is above zero"),
};

// Redis ends a `WAIT` at its next timer tick, so up to this much after its timeout.
const WAIT_TICK: Duration = Duration::from_millis(100);

const DEFAULT_BLOCKING_CONNECTIONS: NonZeroUsize = match NonZeroUsize::new(256) {
    Some(count) => count,
    None => panic!("the default is above zero"),
};

/// Configuration for a [`RedisStore`](crate::RedisStore).
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct RedisStoreOptions {
    /// Where the Redis is.
    pub servers: RedisServers,
    /// The prefix of every key of the Store, `temporal-streams` by default. A key has no Temporal
    /// namespace, so a Stream id is unique in one Redis and key prefix.
    pub key_prefix: KeyPrefix,
    /// The count of buckets that the Streams are in, 64 by default and 1024 at most. A bucket is
    /// one Redis Cluster hash tag, so a higher count spreads the Streams over more shards. The
    /// count is fixed for a key prefix. The first Store that creates or appends records it in
    /// Redis. A Store with another count fails its creates, reads and describes with
    /// `STORE_UNAVAILABLE`, and its appends wait.
    /// A process that waits on every bucket needs a blocking call for each, and a later release
    /// can raise the cap but not lower it.
    pub buckets: Buckets,
    /// How long a Stream stays after its create or the last append that wrote a batch, 7 days by
    /// default and at least 1 ms. The Stream then expires. A Stream keeps the Retention of the
    /// Store that created it.
    pub retention: Duration,
    /// Whether the Store fences. It doesn't by default.
    pub fence: Fence,
    /// The number of batches of each Producer of a Stream whose request id the Store remembers,
    /// 16 by default. An append of the same attempt with a remembered request id is a resend. The
    /// Store also remembers every batch of each attempt of a Workflow Producer, or of its latest
    /// attempt with [`Fence::On`], and each batch of another Producer for at least its resend time.
    pub resend_window: NonZeroUsize,
    /// How long a call waits for Redis to respond, with all its tries, 5 seconds by default and
    /// more than zero. The resend time is twice as long.
    pub response_timeout: Duration,
    /// Replicas required before a create or append succeeds. Defaults to `None`.
    /// A timeout returns `STORE_UNAVAILABLE` after the write. Retry with the same request id
    /// while the Store remembers it, to avoid another write.
    pub wait: Option<WaitForReplicas>,
    /// Maximum blocking connections, 256 by default. Reads have one pool per node.
    /// Writes that use `WAIT` have a separate pool. Extra reads poll once per second.
    /// Extra writes wait for a connection. Values above Tokio's permit limit use that limit.
    pub max_blocking_connections: NonZeroUsize,
}

impl RedisStoreOptions {
    /// Returns the default options for the Redis at `servers`.
    pub fn new(servers: RedisServers) -> Self {
        Self {
            servers,
            key_prefix: KeyPrefix::default(),
            buckets: DEFAULT_BUCKETS,
            // A producer can stop without a final write, so retention can't depend on completion.
            retention: Duration::from_secs(7 * 24 * 60 * 60),
            fence: Fence::Off,
            resend_window: DEFAULT_RESEND_WINDOW,
            response_timeout: Duration::from_secs(5),
            wait: None,
            max_blocking_connections: DEFAULT_BLOCKING_CONNECTIONS,
        }
    }
}

/// A time of 1 ms or more, in ms, as a script and `WAIT` take one.
#[derive(Clone, Copy)]
pub(crate) struct Millis(u64);

impl Millis {
    /// Maximum time that a script gets. A script adds a TTL to the time, and a Lua number holds
    /// an integer exactly only up to 2^53. A longer time counts as this one, 142,000 years.
    const MAX: u64 = 1 << 52;

    pub(crate) fn get(self) -> u64 {
        self.0
    }
}

#[derive(Debug)]
pub(crate) struct BelowOneMs;

impl TryFrom<Duration> for Millis {
    type Error = BelowOneMs;

    fn try_from(time: Duration) -> Result<Self, BelowOneMs> {
        match u64::try_from(time.as_millis()) {
            Ok(0) => Err(BelowOneMs),
            Ok(ms) => Ok(Self(ms.min(Self::MAX))),
            Err(_) => Ok(Self(Self::MAX)),
        }
    }
}

impl ToRedisArgs for Millis {
    fn write_redis_args<W: ?Sized + RedisWrite>(&self, out: &mut W) {
        self.0.write_redis_args(out);
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Wait {
    pub(crate) replicas: NonZeroUsize,
    pub(crate) timeout: Millis,
}

pub(crate) struct Settings {
    pub(crate) servers: RedisServers,
    pub(crate) key_prefix: KeyPrefix,
    pub(crate) buckets: Buckets,
    pub(crate) retention: Millis,
    pub(crate) fence: Fence,
    pub(crate) resend_window: NonZeroUsize,
    pub(crate) resend_time: Millis,
    pub(crate) response_timeout: Duration,
    pub(crate) wait: Option<Wait>,
    pub(crate) max_blocking_connections: NonZeroUsize,
}

impl TryFrom<RedisStoreOptions> for Settings {
    type Error = RedisStoreError;

    fn try_from(options: RedisStoreOptions) -> RedisStoreResult<Self> {
        let millis = |option: &str, time: Duration| {
            Millis::try_from(time).map_err(|BelowOneMs| {
                RedisStoreError::Invalid(format!("{option} must be 1 ms or more"))
            })
        };
        if options.response_timeout.is_zero() {
            return Err(RedisStoreError::Invalid(
                "response_timeout must be more than zero".to_string(),
            ));
        }
        // `WAIT` with a timeout of zero waits with no end.
        let wait = options.wait.map(|wait| {
            // A write would then time out before its answer, so the Store sends it again forever.
            if wait.timeout.saturating_add(WAIT_TICK) >= options.response_timeout {
                return Err(RedisStoreError::Invalid(
                    "The timeout of wait must be more than 100 ms below response_timeout"
                        .to_string(),
                ));
            }
            let timeout = millis("The timeout of wait", wait.timeout)?;
            Ok::<_, RedisStoreError>(Wait {
                replicas: wait.replicas,
                timeout,
            })
        });
        // A call to Redis, with all the tries of its client, ends after `response_timeout`. The
        // last try can still reach Redis after the call ended, so the Store keeps a request id
        // for at least twice as long.
        let resend_time = options.response_timeout.saturating_mul(2);
        Ok(Self {
            servers: options.servers,
            key_prefix: options.key_prefix,
            buckets: options.buckets,
            retention: millis("retention", options.retention)?,
            fence: options.fence,
            resend_window: options.resend_window,
            resend_time: millis(
                "response_timeout",
                resend_time.max(Duration::from_millis(1)),
            )?,
            response_timeout: options.response_timeout,
            wait: wait.transpose()?,
            max_blocking_connections: options.max_blocking_connections,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_debug_form_of_the_options_has_no_credentials() {
        let url = |host: &str| format!("rediss://user:p4ss@{host}:6380/0").parse().unwrap();
        let cluster = RedisServers::Cluster {
            first: url("a.example"),
            rest: vec![url("b.example")],
        };
        let debug = format!("{:?}", RedisStoreOptions::new(cluster));
        assert!(
            !debug.contains("user") && !debug.contains("p4ss"),
            "{debug}"
        );
        assert!(
            debug.contains("a.example:6380") && debug.contains("b.example:6380"),
            "{debug}"
        );
    }

    #[test]
    fn a_count_of_buckets_is_from_one_to_1024() {
        let counts = [0, 1, 64, 1000, 1024, 1025, 16384, 65536, usize::MAX];
        for count in counts {
            let invalid = count == 0 || count > 1024;
            let buckets = Buckets::try_from(count);
            assert_eq!(buckets.is_err(), invalid, "{count}");
            assert!(!invalid || matches!(buckets, Err(RedisStoreError::Invalid(_))));
            // What a Store records in Redis reads back as the same count, or fails to read.
            let recorded = Value::BulkString(count.to_string().into_bytes());
            let read = Buckets::from_redis_value(recorded);
            assert_eq!(read.ok(), buckets.ok(), "{count}");
        }
        let corrupt = Value::BulkString(b"x".to_vec());
        assert!(Buckets::from_redis_value(corrupt).is_err());
    }

    #[test]
    fn a_wait_for_replicas_ends_before_the_response_timeout() {
        let server = RedisServers::Standalone("redis://127.0.0.1".parse().unwrap());
        let mut options = RedisStoreOptions::new(server);
        let mut wait = WaitForReplicas::new(NonZeroUsize::MIN);
        let latest = options.response_timeout - WAIT_TICK;
        for (timeout, valid) in [(latest - Duration::from_millis(1), true), (latest, false)] {
            wait.timeout = timeout;
            options.wait = Some(wait);
            let settings = Settings::try_from(options.clone());
            assert_eq!(settings.is_ok(), valid, "{timeout:?}");
            assert!(valid || matches!(settings, Err(RedisStoreError::Invalid(_))));
        }
    }
}
