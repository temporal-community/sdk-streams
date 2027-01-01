# Redis Store operations and format

The scripts in `lua/` define the stored format. An entry id below means Redis `<ms>-<seq>`.

## Setup

- Use Redis 7.0 or later. Reads need `EVALSHA_RO` and script flags.
- Set `maxmemory-policy noeviction`. The Store does not read this setting.
  Eviction can remove Records or the state used to detect duplicates, fence Producers and order requests.
- Set retention to fit available memory. It defaults to seven days after create or the last new batch.
  With `noeviction`, memory exhaustion rejects writes across all Streams.
- Configure persistence. Without AOF or RDB, restart removes all Streams.
  AOF recovery can lose writes within the configured `appendfsync` interval.
- Keep server clocks synchronized. Expiry and entry ids use Redis `TIME`.
  A primary with a faster clock can expire Streams early. Failover that loses metadata can reuse offsets.
- Set `maxclients` above the total connection count of all Stores. See [Connections](#connections).
- Use `rediss://` for TLS with server certificate verification.
  Set `SSL_CERT_FILE` for a private CA. Client certificates are not supported.
- Configure the access rules below. Credentials and TLS settings come from the Redis URL.

## Keys

Each key prefix has a fixed number of buckets, set by the `buckets` option (64 by default), and each
Stream belongs to one bucket. The hash tag of a key is `<prefix>/<bucket>`. So all keys of a bucket
share one Redis Cluster slot, and two prefixes have different hash tags.

Each Stream uses three keys, plus two for each Store that appends to it. The Streams of a bucket
share one outbox. In the table below, `<prefix>` is `key_prefix`, `<id>` is the unescaped Stream id,
and `<store>` is a random id that each Store chooses when it starts.

To find `<bucket>`, hash the UTF-8 Stream id with SHA-256. Read the first 8 bytes as an unsigned
big-endian integer, and take it modulo `buckets`. With the default prefix and 64 buckets, the Stream
`s` is in bucket 61, and its meta key is `temporal-streams:{temporal-streams/61}:s:meta`.

| Key | Type | Content |
|---|---|---|
| `<prefix>:{<prefix>/<bucket>}:<id>:meta` | hash | Stream state |
| `<prefix>:{<prefix>/<bucket>}:<id>:log` | stream | One entry per Record |
| `<prefix>:{<prefix>/<bucket>}:<id>:producers` | hash | One field per Producer |
| `<prefix>:{<prefix>/<bucket>}:<id>:tries:<store>` | hash | Highest [request number](#request-order) of the Store, in field `n` |
| `<prefix>:{<prefix>/<bucket>}:<id>:window:<store>` | string | Request keys and offsets of the last batches that the Store wrote |
| `<prefix>:{<prefix>/<bucket>}:outbox` | sorted set | Streams that a notifier must check for a new Record (see [Watches](#watches)) |
| `<prefix>:{<prefix>/buckets}` | string | Bucket count for this prefix |

Keys contain no Temporal namespace. Use a separate prefix or Redis deployment for each namespace.

### Buckets

Choose `buckets`, from 1 to 1024, before the first write to a prefix. A change after that means
moving the keys of every Stream whose bucket changes. Each bucket is in one slot, so the count
limits how many shards can serve the prefix. The migration of a slot moves every Stream of its
buckets. More buckets can spread the Streams over more shards, and a migration then moves fewer
Streams together.

At each call, a Store checks the count in `<prefix>:{<prefix>/buckets}`, until the count matches its
own `buckets` value. After that it doesn't check again.

- A create or an append uses `SET` with `NX` and `GET`. If the key is missing, Redis stores the
  count of the Store. Otherwise it returns the existing value.
- A read or a describe uses `GET`. Before the first write, the key is missing and the prefix has no
  Streams. The call then goes on, and the next call checks again.

If the counts differ, create, read and describe return `STORE_UNAVAILABLE`, and the message has the
key and both counts. A key of another type, or a value that isn't a number from 1 to 1024, causes
the same error, and the message has the key and the reason. In both cases the Store retries its
appends, as in an outage.

To repair the count:

- If a Store has the wrong `buckets` value, start it again with the recorded count.
- If the value is unreadable or the key has another type, set the key to the original count with
  `SET`. The waiting appends then go through.
- If the key was lost and a Store recorded a wrong count, stop the writers, set the original count
  with `SET`, and restart the Stores that have another count. Until its restart, such a Store keeps
  using the wrong count. The Streams that it created can be in the wrong bucket.

The older, namespace-based Store has keys of the form `<prefix>:{<namespace>:<id>}:meta`. This Store
doesn't read or migrate them. Keep the older Store and its prefix available for Workflows that
replay those Records.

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
| `watched` | Ids of the notifiers that wait for the next Record (see [Watches](#watches)) |

The Stream retains its original `ret`, even when another Store uses different settings.
A higher `v` returns `FORMAT_TOO_NEW`.

A request key is the first 16 bytes of SHA-256 of the request id. An empty request id gets a random
key.

## Appends

Each Store queues appends by Stream as soon as you call `append_records`. One task per
Stream sends the queued appends in call order, even across Producers. It waits for Redis to
reply or for all callers to drop their futures before sending the next request.

Each request is one call of the append script. It has up to `resend_window` appends, so that the
[window of the Store](#the-window-of-a-store) can hold all its batches for a retry. It also has at
most 64 appends, because the script copies the window for each append. The encoded bodies of the
Records in a request have up to 4 MiB. The Store sends an append above that size in a separate
request.

The script returns a result for each append. A rejection such as `FENCED` doesn't stop
the script. If the rejection leaves a gap in a Workflow Task attempt, the script also
rejects appends that skip the missing Records.

A Redis error stops the script. Redis keeps any batches the script already wrote. For errors
other than `STORE_UNAVAILABLE`, the Store retries the appends individually and uses the
window to recover results for completed writes.

An outage is a failure that a create or a read reports as `STORE_UNAVAILABLE`, such as a lost
connection, a missing permission or a `TRYAGAIN`. During an outage, appends stay pending. The Store
retries them with the same request keys, first after 100 ms and then with a delay that doubles up to
1 s.

Before each request, the Store leaves out the appends whose callers dropped their futures. If none
remain, it sends nothing. The Redis client can still finish a request that the Store already handed
to it. In a cluster, the client can reconnect and retry for up to `response_timeout`.

### Request order

Each request of a Store has a number, the request number, and a retry gets a higher one. For each
Stream, the script keeps the highest number of each Store in the `tries:<store>` key. If request 8
reaches Redis before request 7 for the same Stream, the script rejects request 7 and writes nothing.

A Redis Cluster client can send request 8 again after a lost connection. The number is the same, so
the script accepts the request unless the key has a higher number. It returns the original offsets
of the batches that are still in the window.

A Store in a process that was restored from a snapshot has the id of the original Store, and its
counter can be behind the number in Redis. The script returns the stored number with the rejection,
and the Store retries immediately with a higher one. After two rejections in a row, the Store waits
between retries as during an outage, because two running Stores can share the id.

The script returns `STORE_CORRUPT` for a malformed counter or a request number of `2^53` or more. If
the stored number exceeds the incoming one, the Store advances its counter only to a number below
`2^52`. Otherwise the appends to that Stream fail with `STORE_CORRUPT`. Lua numbers are exact only
below `2^53`, so this limit leaves the Store `2^52` more request numbers.

The script writes the number before anything else. If Redis rejects that write with `OOM`,
`READONLY`, `MISCONF` or `NOREPLICAS`, the Stream is unchanged. This also applies to a request that
has only duplicate batches, so its callers wait until a retry succeeds.

The `tries:<store>` key expires 24 hours after the script last wrote it. This exceeds the default
TCP retransmission timeout on Linux (about 15 minutes). A request that is delayed past the expiry
can write out of order.

The counter belongs to the Store, not to the task of a Stream. So the order also holds when the
Tokio runtime of a task stops and the next append starts a new task. The appends in the queue of the
stopped task fail with `STORE_UNAVAILABLE`, including those from other runtimes. A `StreamRuntime`
reports that as `STORE_CORRUPT`, because a Store must not give up an append.

Two Stores have no order between them. A delayed request of a dropped Store can still write after
the appends of a new one.

## Watches

A watch says that a Workflow run waits for the next Record of a Stream, and a notifier wakes the run
after the next append. In this release, only the append script supports watches. The Store doesn't
register watches or run a notifier, so it can't wake a Workflow run.

The script supports them first because every process that appends runs its own copy of the script.
An append with a copy that ignores watches would wake no run.

The append script reads each notifier as 32 characters. So a Store that leaves a watch stores the
first 16 bytes of the SHA-256 of the notifier's id, as for a request key, but in lowercase
hexadecimal. Core's notifier ids are longer than 32 characters, so the raw id doesn't fit. Below, a
notifier id means this stored form.

The `watched` field of `:meta` has the ids of the notifiers that wait for the next Record of the
Stream, one after the other with no separator. Immediately before the first `XADD` of a request, the
append script does this for each id in `watched`:

1. Adds the Stream to the outbox of the bucket. The member is the notifier id followed by the Stream
   id. All members have the score 0, so a notifier can find its Streams with `ZRANGEBYLEX`.
2. Publishes the bucket number, as decimal text, on the channel `<prefix>:due:<notifier id>`.

The script then removes `watched` and writes the Records. A request with only repeated or rejected
appends leaves `watched` as it is.

If Redis refuses that first `XADD`, the outbox has a Stream with no new Record. So a notifier must
check the Stream for a new Record. If its watch still needs one, the notifier must put its id back
into `watched`, in the same script that removes the outbox entry. An append between two separate
scripts would wake no run.

The Store first calls the script without the outbox key. The outbox often doesn't exist, and Redis
refuses a script with a missing key while [its slot migrates](#cluster-migration). If the Stream has
watches, this call writes only the request number of the Store and returns the error `WATCHED`. The
Store then immediately retries with the outbox key.

## Log and offsets

Redis runs the append script without interleaving other commands, and doesn't roll back its writes
on an error. Before it writes Records, the script checks the permissions for the commands that run
after the first `XADD` of each append. It checks for known invalid state before it writes each
batch.

The script assigns entry ids. It uses the greater of Redis time and the newest entry's `<ms>`.
When `<ms>` is unchanged, `<seq>` starts after the newest entry. Otherwise it starts at zero.
Ids increase while the metadata remains intact, even if the clock goes backward.

Each entry has two fields in this order.

- The first entry has `p`, the encoded `Producer`, followed by `r`, the encoded `Payload`.
- Later entries have `b`, the first entry's `<seq>`, followed by `r`, the encoded `Payload`.
  All entries in a batch share `<ms>`, so `b` identifies the batch's Producer entry.

An offset is `<ms>` followed by `<seq>`, each an unsigned 64-bit big-endian integer.
Unsigned byte order matches Record order. The Store never trims or changes entries.

## The window of a Store

The window lists the last batches that one Store wrote to the Stream, newest first. It has up to
`resend_window` entries, 16 by default, of 32 bytes each.

| Field | Bytes |
|---|---|
| Request key | 16 |
| Entry `<ms>` | 8 |
| Last `<seq>` | 8 |

If the Store or the Redis Cluster client retries an append after a lost response, the script checks
the request key against this window before fencing. A match returns the original offset, even if a
newer attempt has written Records. It adds no Records and doesn't extend retention.

Each Store has a separate window for each Stream. It expires 24 hours after the last batch that the
Store wrote to the Stream, or the Stream's `retention` after it if that is longer. A batch of
another Store extends the lifetime of the Stream, but not of this window.

Retrying a client or Activity append on another Store can duplicate its Records. The Store's own
retry can duplicate them only after its window expires, while the Stream still exists. For example,
Redis writes a batch and the Store loses the reply. Then the Store can't reach Redis for more than
24 hours, while another Store keeps the Stream from expiring. With a `retention` above 24 hours,
that takes an outage longer than the `retention`.

The script recognizes a Workflow append without the window, by its positions within the Workflow
Task attempt.

## Producers

Workflow Task retries share a Producer. Tasks after a completed task use another Producer.
A Local Activity keeps its Activity id and the seq of its first schedule across retries.
Each Activity or client writer is a separate Producer.
The Stream contract's `attempt::producer_key` encodes its kind and ids.
The Redis hash field contains that key unchanged.

1. The kind's proto field number, one byte.
2. Each id in proto field order. Each has a four-byte big-endian length followed by its bytes.
   Text uses UTF-8. Numeric ids use eight big-endian bytes.
   Workflow task ids include zero. Zero Activity scheduled event ids are omitted.

The first 28 bytes encode the newest attempt key. The script compares keys as unsigned
bytes. A client or Activity Producer stores only this key.

A Workflow Producer stores 60 bytes per attempt that wrote Records, newest first. With
fencing enabled the Store rejects older attempts and keeps only the newest attempt.
Use the same `fence` setting for all Stores that append to a Stream. A Store with fencing
disabled can duplicate Records once another Store discards the older attempts.

| Field | Bytes |
|---|---|
| Attempt key | 28 |
| First written position | 8 |
| Last written position | 8 |
| Entry `<ms>` of the Record at the last position | 8 |
| Entry `<seq>` of that Record | 8 |

The Records that one Workflow Task attempt appends to a Stream have the positions 1, 2, 3 and so
on. The `sequence` of an append is the position of its first Record.

On replay, Core can send the same Records again in different batches, also from another Worker. So
the script checks the positions of an append whose request key isn't in the window. For example, the
script already wrote Records 1 to 3 of an attempt, and then receives one of these appends:

| The append has | The script |
|---|---|
| Records 4 to 5 | Writes both. |
| Records 2 to 5 | Writes only 4 and 5. |
| Records 2 to 3 | Writes nothing, and returns success with the offset of Record 3. |
| Records 1 to 2 | Writes nothing, and returns success with no offset. |
| Records 5 to 6 | Returns `OUT_OF_SEQUENCE`, because Record 4 is missing. |

The first Record that the script writes for an attempt can have a position above 1, for example
after a Workflow reset. An append that starts before that Record gets `OUT_OF_SEQUENCE`.

The script checks expiry, the request key in the window, fencing and `sequence` in that order.
The stored attempt only increases, with fencing enabled or disabled.
Producer fields remain until Stream expiry. Their count is not bounded.
Each Workflow Task that writes adds producer state, even within the same run.

A create checks expiry before its request key and conflict policy.
The original request returns `created = true`. Another request with `USE_EXISTING` returns false.
Another request with `FAIL` returns `ALREADY_EXISTS`.

## Memory and write cost

Measurements on Redis 8 used a namespace, two UUIDs and a short Activity id.
Actual costs depend on ids, payloads and Redis configuration.

| Data | Approximate cost |
|---|---|
| Workflow Producer with one attempt | 210 bytes |
| Each further attempt of a Workflow Producer | 64 bytes |
| Any other Producer | 175 bytes |
| Window of a Store with 16 batches | 750 bytes |
| Request number of a Store | 120 bytes |
| 100-byte Record alone in a batch | 220 bytes |
| 100-byte Record in a batch of 100 | 120 bytes |

The window and the request number of a Store stay for at least 24 hours after its last write to a
Stream, even if the Stream's `retention` is shorter. Include them in the memory that you plan for
many short Streams.

An append rewrites the value of its Producer and the window of its Store, and updates key expiry.
With the default window, one 100-byte Record adds about 2,040 bytes to AOF and replication.
A batch of 100 such Records adds about 23,800 bytes.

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
`:log` and `:producers` expire together. The window of a Store expires with them or sooner, unless
`retention` is below 24 hours. Then it can expire after them. The request number of a Store expires
24 hours after its last request, which can also be after them.
`:meta` remains for another 30 days.
During that period all calls, including create, return `EXPIRED`.
After metadata expires, reads return `NOT_FOUND` and create can reuse the id.
Durations above 2^52 milliseconds use that value, about 142,000 years.

## Lost or corrupt state

When `newest` is missing from `:log`, reads below that offset return `EXPIRED`.
The next append records the lost offset in `lost` and writes after it.
Reads at or above `lost` can continue.
This detects a lost log. It does not detect arbitrary entry deletion.

If Redis loses `:producers`, `:meta` or a Store's window, the Store can accept stale
attempts or duplicate batches without detecting the loss.
It doesn't detect the loss of an outbox or of `<prefix>:{<prefix>/buckets}` either.
If an outbox is lost, a notifier can't find the Streams that were in it.
If the bucket count is lost, a Store with a different `buckets` value can record its own count and
look for Streams in the wrong buckets. See [Buckets](#buckets) for the repair.
Use `noeviction` and configure persistence and replication for the required loss tolerance.

Malformed Stream data causes `STORE_CORRUPT`. Retrying can't repair it.
Bad credentials, missing permissions, unsupported Redis commands and a mismatched or unreadable
bucket count cause `STORE_UNAVAILABLE` on create, read and describe.
Those calls can succeed after the operator corrects the setup. Appends stay pending until then.

## Access

Redis checks script access and each command inside the script.
The append script checks permissions for commands after the first `XADD` before writing
Records. The create script checks its expiry commands before writing. If a check fails,
only the Store's request number and its expiry can change.

`tests/store/acl.rs` checks these exact command lists.

- A Producer creates and appends. Its user needs the keys `~<prefix>:*`, the channels `&<prefix>:*`
  and the commands `+evalsha +script|load +time +hmget +hget +hset +hdel +get +set +pexpireat +xadd
  +xrange +zadd +publish`. With the `wait` option it also needs `+wait`. The append script checks
  `+hdel`, `+zadd`, `+publish` and channel access even on Streams without watches.
- A Reader reads and describes. Its user needs the keys `%R~<prefix>:*` and the commands
  `+evalsha_ro +script|load +time +hmget +xrange +get`. A read that waits also needs `+xread`.
- On a Redis Cluster, each user also needs `+cluster|slots +asking` on every node.

With a missing permission, a create, a read or a describe returns `STORE_UNAVAILABLE`. An append
stays pending until the user has it.
The optional `WAIT` runs after the script. A denied or failed `WAIT` can leave the batch committed.
Retry a create with its original request id while the Store remembers it. The Store retries
appends automatically.

Any user with write access can impersonate a Producer. Fencing is not access control.
Use separate credentials and key prefixes for applications that must not share Streams.

## Cluster migration

Every script declares all its keys. During migration, a script with only some keys present returns `TRYAGAIN`.
This includes a read before the first Record exists, and the first append of a Store to a Stream.
The key of the request number expires after 24 hours without a request, so the next append of that
Store is rejected too.

A rejected script writes nothing. A read returns `STORE_UNAVAILABLE` until the migration permits it.
The Store retries the append, and the other appends to the same Stream wait behind it.
Keep migrations short. A new Store can't append to a Stream of the slot until its migration ends.
An existing Store can append if all required keys are on the same node. For a Stream with
[watches](#watches), that includes the outbox of its bucket.

Until a Store has confirmed the bucket count, each of its calls first reads or writes
`<prefix>:{<prefix>/buckets}`. If the shard with that key is down, a new Store can't serve any
Stream, even on another shard.

Waiting reads locate their primary through `CLUSTER SLOTS`. During migration they poll every 100 ms.
Reads use primaries. Replica reads, Sentinel and client TLS certificates are not supported.

## Connections

A Store retains idle connections for reuse. Plan `maxclients` for its highest concurrent load.

- Nonblocking calls share one connection, or one per primary in a cluster.
- Waiting reads use at most `max_blocking_connections` per node, 256 by default.
- Writes with `WAIT` use a separate pool with the same limit.
  Each cluster connection in that pool can connect to every primary.

Extra reads poll once per second. Extra writes wait for a connection until `response_timeout`.
Cancelling a waiting read or a create with `WAIT` closes its connection to avoid blocking
other calls. An append in progress keeps its connection until Redis replies or the request
fails, even if the caller drops its future.

After a stale connection fails, the Store retries a waiting read. Callers must retry a
create. The Store retries appends automatically. A Redis Cluster client can also retry writes
with the same request key and request number.

## Replication

Without `wait`, Redis can acknowledge a write before its replicas receive it.
A failover can lose that write. Reads beyond the recovered newest offset return `OFFSET_TOO_HIGH`.
They can continue once new writes reach that offset.

With `wait`, create and append pipeline their script and `WAIT` on a dedicated connection.
With too few acknowledgements a create returns `STORE_UNAVAILABLE` after the write.
The Store retries appends until enough replicas acknowledge the write. On a duplicate
create the script rewrites `v`. On each append the script writes the request number.
`WAIT` covers only the writes of its connection, so these writes let a retry on another connection
confirm the replication of the original write.

The Store doesn't issue `WAIT` for the bucket count. `WAIT` applies to writes on the same
connection, and `SET NX` writes nothing if the key exists. On a standalone server Redis
replicates the count before the first Stream write. A successful `WAIT` for that write also
confirms replication of the count. In a cluster, the count can be on a different shard.
Failover on that shard soon after the first write can lose the count.

`WAIT` confirms replication, not disk persistence. It does not prevent every failover loss.
A reader can observe a Record before its append finishes `WAIT`.
