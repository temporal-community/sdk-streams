# Redis Store operations and format

The scripts in `lua/` define the stored format. An entry id below means Redis `<ms>-<seq>`.

## Setup

- Use Redis 7.0 or later. Reads need `EVALSHA_RO` and script flags.
- Set `maxmemory-policy noeviction`. The Store does not read this setting.
  Eviction can remove Record, resend or fencing state.
- Set retention to fit available memory. It defaults to seven days after create or the last new batch.
  With `noeviction`, memory exhaustion rejects writes across all Streams.
- Configure persistence. Without AOF or RDB, restart removes all Streams.
  AOF recovery can lose writes within the configured `appendfsync` interval.
- Keep server clocks synchronized. Expiry, entry ids and the resend time use Redis `TIME`.
  A primary with a faster clock can expire Streams early. Failover that loses metadata can reuse offsets.
- Set `maxclients` above the total connection count of all Stores. See [Connections](#connections).
- Use `rediss://` for TLS with server certificate verification.
  Set `SSL_CERT_FILE` for a private CA. Client certificates are not supported.
- Configure the access rules below. Credentials and TLS settings come from the Redis URL.

## Keys

Each Stream uses three keys, and one or two more for each Producer, in one Redis Cluster slot.
`<prefix>` is `key_prefix`. `<id>` is the Stream id with `%` escaped as `%25` and `}` as `%7D`.

| Key | Type | Content |
|---|---|---|
| `<prefix>:{<id>}:meta` | hash | Stream state |
| `<prefix>:{<id>}:log` | stream | One entry per Record |
| `<prefix>:{<id>}:producers` | hash | One field per Producer |
| `<prefix>:{<id>}:latest:<hex>` | hash | The latest attempt of a Workflow Producer |
| `<prefix>:{<id>}:recent:<hex>:<n>` | hash | A period of the resend time of another Producer |

Keys contain no Temporal namespace. Use a separate prefix or Redis deployment for each namespace.

Use a fresh `key_prefix` when replacing the namespace-based Store. Its `{namespace:id}` keys
can match a current Stream ID containing `:`. Both layouts use format version `1`, so the
Store cannot distinguish all old data. Keep the earlier Store and its prefix available for
Workflows that replay those Records. This Store does not migrate that data.

## Metadata

Values in `:meta` are text except `rid`.

| Field | Content |
|---|---|
| `v` | Format version, `1` |
| `rid` | Create request key, 16 bytes |
| `ret` | Retention in milliseconds |
| `exp` | Expiry time in milliseconds since 1970 |
| `newest` | Newest Record id, absent before the first append |
| `lost` | Newest Record id lost with the log |

The Stream retains its original `ret`, even when another Store uses different settings.
A higher `v` returns `FORMAT_TOO_NEW`.

A request key is the first 16 bytes of SHA-256. Create hashes the request id.
Append hashes the attempt key followed by the request id. An empty request id gets a random key.

## Log and offsets

One Lua script appends each batch without interleaving other commands. Records keep request order.
Redis does not roll back script errors. The Store checks permissions and known invalid state before writing.

The script assigns entry ids. It uses the greater of Redis time and the newest entry's `<ms>`.
When `<ms>` is unchanged, `<seq>` starts after the newest entry. Otherwise it starts at zero.
Ids increase while the metadata remains intact, even if the clock goes backward.

Each entry has two fields in this order.

- The first entry has `p`, the encoded `Producer`, followed by `r`, the encoded `Payload`.
- Later entries have `b`, the first entry's `<seq>`, followed by `r`, the encoded `Payload`.
  All entries in a batch share `<ms>`, so `b` identifies the batch's Producer entry.

An offset is `<ms>` followed by `<seq>`, each an unsigned 64-bit big-endian integer.
Unsigned byte order matches Record order. The Store never trims or changes entries.

## Producers and resends

Workflow Task retries share a Producer. Tasks after a completed task use another Producer.
A Local Activity keeps its Activity id and the seq of its first schedule across retries.
Each Activity or client writer is a separate Producer.
The Stream contract's `attempt::producer_key` encodes its kind and ids.
The Redis hash field contains that key unchanged.

1. The kind's proto field number, one byte.
2. Each id in proto field order. Each has a four-byte big-endian length followed by its bytes.
   Text uses UTF-8. Numeric ids use eight big-endian bytes.
   Workflow task ids include zero. Zero Activity scheduled event ids are omitted.

The value starts with the newest attempt key, 28 bytes, compared as unsigned bytes.
Remembered batches follow, newest first. Each uses 40 bytes.

| Field | Bytes |
|---|---|
| Request key | 16 |
| Entry `<ms>` | 8 |
| First `<seq>` | 8 |
| Last `<seq>` | 8 |

A Workflow Producer also has a `:latest:<hex>` hash. `<hex>` is the first 16 bytes of SHA-256
of its field in `:producers`, in hex. A hash field is a request key, and its value is the last
24 bytes of a remembered batch. The hash has each batch since the newest attempt first wrote.
A batch of a later attempt replaces what the hash holds. It keeps the key, because a slot that
migrates refuses a script that makes a key.
After one Worker replaced another, Core can send any append of the latest attempt again.
So a window isn't enough for a Workflow Producer.

Any other Producer has two hashes, `:recent:<hex>:0` and `:recent:<hex>:1`, for its resend time.
The resend time is twice `response_timeout`, 10 seconds by default.
By Redis `TIME`, each period of the resend time has the hash of its parity.
The periods of a Producer start at its own offset. The offset is the first 8 bytes of `<hex>`, as
a big-endian number, modulo the resend time in milliseconds.
A field `p` has the period. The other fields are as in the hash of a Workflow Producer.
The Store answers from the hashes of this period and the one before, so it remembers a batch for
at least one resend time and at most two. The first batch of a period replaces what its hash holds.
A client or an Activity can have many appends in flight. Past the window, the Store would forget
an early one before its own retries of it end.

An append checks expiry, then resend state, then fencing.
A remembered resend returns the original offsets even after a later attempt writes.
It adds no Records and does not extend retention.

The writing Store keeps its configured `resend_window`, which defaults to 16 batches per Producer.
A forgotten request can write again. This also applies when the Redis cluster client retries a lost response.
The stored attempt only increases, with fencing enabled or disabled.
Producer fields remain until Stream expiry. Their count is not bounded.
Each Workflow Task that writes adds producer state, even within the same run.
The hashes of a Producer expire `retention` after the last batch of that Producer.

A create checks expiry before its request key and conflict policy.
The original request returns `created = true`. Another request with `USE_EXISTING` returns false.
Another request with `FAIL` returns `ALREADY_EXISTS`.

## Memory and write cost

Measurements on Redis 8 used a namespace, two UUIDs and a short Activity id.
Actual costs depend on ids, payloads and Redis configuration.

| Data | Approximate cost |
|---|---|
| Producer with one remembered batch | 230 bytes |
| Producer with the default resend window | 900 bytes |
| Hash of a Workflow Producer with N batches | 170 + 48 × N bytes |
| Two hashes of another Producer with N batches | 340 + 48 × N bytes |
| 100-byte Record alone in a batch | 220 bytes |
| 100-byte Record in a batch of 100 | 120 bytes |

A hash with more batches than `hash-max-listpack-entries` takes about 65 bytes per batch.
That setting is 128 on Redis 7 and 512 on Redis 8.

An append rewrites its Producer value and updates key expiry.
With the default window, one 100-byte Record adds about 1,570 bytes to AOF and replication.
A batch of 100 such Records adds about 21,300 bytes.
An append of a Workflow Producer adds about 310 bytes for its hash, and of another Producer about
450 bytes for its two hashes. Another Producer keeps the batches of up to two resend times, which
is 20 seconds by default.
The first batch of a period replaces what its hash held two periods before. The script deletes up
to 1,000 fields per call, about 1 ms per 1,000 batches deleted. The offsets spread these replaces
of the Producers over the resend time.

## Reads and expiry

A read defaults to 1,000 Records and 4 MiB. Explicit limits stop the page before either is exceeded.
One oversized Record is returned alone so the reader can make progress.
The byte count includes each Record's encoded message envelope.
Lua limits bytes read from Redis. Rust then applies the exact encoded size limit.

Each Record retains its append Producer. Read again after the last Record's offset.
An empty page leaves the request's `after_offset` unchanged.
A malformed offset returns `INVALID_ARGUMENT`.
An offset above `newest` returns `OFFSET_TOO_HIGH`.

A waiting read ends at its deadline or Stream expiry. Expiry returns `EXPIRED`.
Redis supplies the remaining retention time so the client clock need not match it.

Create starts retention. Only an append that writes a new batch restarts it.
Reads, resends and creates of an existing Stream keep the expiry.
`:log` and `:producers` expire together. The hashes of a Producer never expire after them.
`:meta` remains for another 30 days.
During that period all calls, including create, return `EXPIRED`.
After metadata expires, reads return `NOT_FOUND` and create can reuse the id.
Durations above 2^52 milliseconds use that value, about 142,000 years.

## Lost or corrupt state

When `newest` is missing from `:log`, reads below that offset return `EXPIRED`.
The next append records the lost offset in `lost` and writes after it.
Reads at or above `lost` can continue.
This detects a lost log. It does not detect arbitrary entry deletion.

Loss of `:producers`, `:meta` or a hash of a Producer is not detected.
Stale attempts and duplicate batches can be accepted.
Use `noeviction` and configure persistence and replication for the required loss tolerance.

Malformed stored data returns `STORE_CORRUPT`. Retrying cannot repair the data.
Bad credentials, missing permissions and unsupported Redis commands return `STORE_UNAVAILABLE`.
Those calls can succeed after the operator corrects the setup.

## Access

Redis checks script access and each command inside the script.
Before create or a new batch, the Store checks write permissions for every affected key.
A rejected preflight leaves Records, resend state and expiry unchanged.

`tests/store/acl.rs` checks these exact command lists.

- A Producer creates and appends. Its user needs the keys `~<prefix>:*` and the commands
  `+evalsha +script|load +time +hmget +hget +hset +hkeys +hdel +pexpireat +xadd +xrange`. With
  the `wait` option it also needs `+wait`.
- A Reader reads and describes. Its user needs the keys `%R~<prefix>:*` and the commands
  `+evalsha_ro +script|load +time +hmget +xrange`. A read that waits also needs `+xread`.
- On a Redis Cluster, each user also needs `+cluster|slots +asking` on every node.

A missing permission returns `STORE_UNAVAILABLE`.
The optional `WAIT` runs after the script. A denied or failed `WAIT` can leave the batch committed.
Retry with the original request id while the Store remembers it.

Any user with write access can impersonate a Producer. Fencing is not access control.
Use separate credentials and key prefixes for applications that must not share Streams.

## Cluster migration

Every script declares all its keys. During migration, a script with only some keys present returns `TRYAGAIN`.
This includes the first append of a Stream and a read before its first Record exists.
It also includes the first append of a new Producer to a Stream with Records, since the hashes of
that Producer don't exist yet. Each Workflow Task and each Activity is a new Producer.
The Store reports `STORE_UNAVAILABLE` until migration permits the call. The rejected script writes nothing.
Keep migrations short, since no new Producer can append to a Stream of the slot until then.
A Producer whose keys all exist on one node can still append.

Waiting reads locate their primary through `CLUSTER SLOTS`. During migration they poll every 100 ms.
Reads use primaries. Replica reads, Sentinel and client TLS certificates are not supported.

## Connections

A Store retains idle connections for reuse. Plan `maxclients` for its highest concurrent load.

- Nonblocking calls share one connection, or one per primary in a cluster.
- Waiting reads use at most `max_blocking_connections` per node, 256 by default.
- Writes with `WAIT` use a separate pool with the same limit.
  Each cluster connection in that pool can connect to every primary.

Extra reads poll once per second. Extra writes wait for a connection until `response_timeout`.
A cancelled blocking call closes its connection so later calls cannot queue behind it.
A stale idle connection is retried only for a waiting read. Writes return an error for the caller to retry.
The Redis cluster client can retry writes itself, using the same request key.

## Replication

Without `wait`, Redis can acknowledge a write before its replicas receive it.
A failover can lose that write. Reads beyond the recovered newest offset return `OFFSET_TOO_HIGH`.
They can continue once new writes reach that offset.

With `wait`, create and append pipeline their script and `WAIT` on a dedicated connection.
Too few acknowledgements return `STORE_UNAVAILABLE` after the write.
A remembered resend writes `v` again so `WAIT` covers the original batch on this connection.

`WAIT` confirms replication, not disk persistence. It does not prevent every failover loss.
A reader can observe a Record before its append finishes `WAIT`.
