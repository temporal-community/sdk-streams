# Redis Store operations and format

The scripts in `lua/` define the stored format. An entry id below means Redis `<ms>-<seq>`.

## Setup

- Use Redis 7.0 or later. Reads need `EVALSHA_RO` and script flags.
- Set `maxmemory-policy noeviction`. The Store does not read this setting.
  Eviction can remove Record, resend or fencing state, or the try numbers of the Stores.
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

The Streams of a key prefix are in a fixed number of buckets, the `buckets` option, 64 by default.
The hash tag of a key holds its prefix and bucket, so the keys of a bucket share one Redis Cluster
slot, and each prefix has its own hash tags. Each Stream uses three keys, and two more for each
Store that appends to it, all in its bucket. The Streams of a bucket share its outbox. `<prefix>`
is `key_prefix`. `<id>` is the Stream id as it is. `<store>` is a random id that each Store takes
when it starts.

`<bucket>` is the first 8 bytes of SHA-256 of the UTF-8 Stream id, as a big-endian number, modulo
`buckets`. With the default prefix and 64 buckets, the Stream `s` is in bucket 61, and its meta key
is `temporal-streams:{temporal-streams/61}:s:meta`.

| Key | Type | Content |
|---|---|---|
| `<prefix>:{<prefix>/<bucket>}:<id>:meta` | hash | Stream state |
| `<prefix>:{<prefix>/<bucket>}:<id>:log` | stream | One entry per Record |
| `<prefix>:{<prefix>/<bucket>}:<id>:producers` | hash | One field per Producer |
| `<prefix>:{<prefix>/<bucket>}:<id>:tries:<store>` | hash | The newest try number, in field `n` |
| `<prefix>:{<prefix>/<bucket>}:<id>:window:<store>` | string | The newest batches of a Store |
| `<prefix>:{<prefix>/<bucket>}:outbox` | sorted set | The Streams with a new Record for a [watch](#watches) |
| `<prefix>:{<prefix>/buckets}` | string | The count of buckets of the prefix |

Keys contain no Temporal namespace. Use a separate prefix or Redis deployment for each namespace.

### Buckets

`buckets` is from 1 to 1024. Each bucket is in one slot, so the count bounds how many shards of a
cluster share the Streams of a prefix. A slot that migrates moves every Stream of its bucket. A
higher count spreads the Streams over more shards and makes each migration smaller. The count keeps
the hash tags of a prefix fixed and known from configuration. Pick it before the first Store of a
prefix writes. It can't change for a prefix without moving every key.

A create or an append sends the count of its Store with `SET`, `NX` and `GET`. Redis records the
count when the prefix has none, and otherwise answers the count that it has. A read or a describe
gets the count with `GET`. A Store whose `buckets` differs from the recorded count fails each
create, read and describe with `STORE_UNAVAILABLE`, and the message has both counts and the key. Its
appends wait, as through any outage. A read before the first write of a prefix finds no count, and
no Stream either, so it goes on and checks again at its next call. Once a Store has found its count
in Redis, it doesn't check again. A value that isn't a count from 1 to 1024, or a key of another
type, fails the same calls with `STORE_UNAVAILABLE` too, and the message has the key and what it
holds. One `SET` of the count by an operator repairs the prefix, and the appends that wait then go
through.

The keys of the namespace-based Store have the form `<prefix>:{<namespace>:<id>}:meta`. This Store
doesn't read or migrate them. Keep the earlier Store and its prefix available for Workflows that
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
| `watched` | The notifiers with a [watch](#watches) that no append followed yet |

The Stream retains its original `ret`, even when another Store uses different settings.
A higher `v` returns `FORMAT_TOO_NEW`.

A request key is the first 16 bytes of SHA-256 of the request id. An empty request id gets a random
key.

## Appends

The Store takes an append at the call, before the caller awaits it, and puts it in the queue of its
Stream. One task per Stream sends the appends that wait in one call of the append script. It sends
the next request after Redis answered the one before, or once no caller of that one is left. Then
the try numbers below keep a late try of it from writing after the next request. So the Records of a
Stream keep the order of the calls, also across Producers. A request is one script call, not a
pipeline with a call for each append. In a pipeline, a `TRYAGAIN`, `NOSCRIPT` or out-of-memory error
of one call doesn't stop the later calls, so they would be written first.

A request has at least one append, and at most `resend_window` appends, 64 appends and 4 MiB of
Records, unless its first append alone has more. So when the Store sends a whole request again,
each append of it is still in the [window of the Store](#the-window-of-a-store). The script copies
the window for each append, so its time grows with the appends times the window. The cap of 64 keeps
a script short.

The script writes the batches of a request in order and answers each append. A refused append,
such as a `FENCED` one, fails no other append of its request, with one exception. The refused append
can have Records after the last written one of its Workflow Task attempt. A later append of that
attempt that starts after them leaves a gap, so the script refuses it too. A Redis error ends the
script, and the batches before it stay written. If that error is no outage, the Store sends each
append of the request alone, and the written ones get their answers from the window.

An outage is a failure that a create or a read reports as `STORE_UNAVAILABLE`, such as a lost
connection, a missing permission or a `TRYAGAIN`. Through it the Store keeps the appends and sends
them again with the same request keys. The pause between two tries starts at 100 ms and doubles
up to 1 s. The caller's future stays pending until Redis answers.

Each try sends only the appends whose callers are still there, and a request with no caller left
ends immediately, also during an outage. So the Store writes a dropped append only when a try that
held it ran. A try counts as sent once the Store hands it to the Redis client, also while that
client connects again. In a cluster, that's the client's own retry time, up to `response_timeout`.

Each try of a Store has a number that only grows. The script keeps the newest number of each Store
in a key of the Stream, and reads it first. A try whose number is lower writes nothing, so a try
that lands after a later one can't write its appends after later appends. The refusal has the newest
number, and the Store tries again immediately with a higher one, so no caller sees it. A Store from
a restored snapshot, with the id of a Store that went on, loses one try. After a second refusal in a
row the Store pauses as through an outage, so two running Stores with one id don't spin. A key that
holds anything but a number below 2^53 fails the appends to its Stream with `STORE_CORRUPT`, and
only those. A number of 2^52 or more above the try fails them too. The Store takes only a number
below 2^52, so it keeps 2^52 tries below the limit of a Lua number. A Store from a restored snapshot
gets `STORE_CORRUPT` on each Stream whose key a Store with its id moved past 2^52. The cluster
client sends the same try again after a lost connection, and that copy keeps its number and finds
its batches as resends.

The script then writes the number, before any other write. So `OOM`, `READONLY`, `MISCONF` and
`NOREPLICAS` refuse a try with nothing written. Every try writes, so under `OOM` even a try of only
resends is refused, and its callers wait as through any outage. The key expires an hour after the
last try of its Store. TCP stops sending a held try long before that, and Linux gives up after about
15 minutes by default. A try that lands more than an hour after a later try of its Store could break
the order.

The number belongs to the Store, not to the task of a Stream. So it also orders the tries of a task
that stopped with its runtime. Such a task fails the appends that wait in its queue, also those of
callers on other runtimes. The Store returns `STORE_UNAVAILABLE` for them, and a `StreamRuntime`
reports that as `STORE_CORRUPT`, because a Store must not give up an append. Two Stores keep no
order between them: a late try of a dropped Store can still write after the appends of a new one.

## Watches

A Workflow run that waits for a Record leaves a watch on the Stream, and a notifier wakes the run
after the next append. This release has only the part of the append. Every process that appends has
a copy of the append script, so a process without this part would wake no run.

A notifier id has 32 lowercase hexadecimal characters. `watched` in `:meta` has the ids of the
notifiers with a watch that no append followed yet, one after the other with no separator. Right
before the first `XADD` of a request, the append script does this for each id in `watched`:

1. It adds the Stream to the outbox of the bucket. The member is the notifier id and then the Stream
   id. Every score is 0, so a notifier gets its members with `ZRANGEBYLEX`.
2. It publishes the number of the bucket, as decimal text, on the channel
   `<prefix>:due:<notifier id>`.

Then it removes `watched`. An append that writes no Record, such as a repeated one, leaves `watched`
as it is. If Redis refuses that first `XADD`, the outbox has a Stream with no new Record. So a
notifier that takes a Stream out of the outbox writes its id into `watched` again if it still has a
watch there. It does both in one script, because an append between the two would wake no run.

The first try of an append doesn't have the outbox among its keys, because Redis refuses a script
with a key that doesn't exist while [its slot migrates](#cluster-migration). If the Stream has
watches, that try writes only its number and gets the error `WATCHED`. The Store then tries again
immediately with the outbox.

## Log and offsets

The append script writes without interleaving other commands. Redis does not roll back script
errors. Before it writes the Stream, the script checks the access of each command that runs after
the first `XADD` of an append. It checks known invalid state before writing each batch.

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

The window has the newest batches that one Store wrote to the Stream, the newest first. It has
`resend_window` batches at most, 16 by default. Each uses 32 bytes.

| Field | Bytes |
|---|---|
| Request key | 16 |
| Entry `<ms>` | 8 |
| Last `<seq>` | 8 |

When the Store or the Redis cluster client sends a request again after a lost response, the script
finds its batches there. An append with a request key of the window gets the first answer, also
after a later attempt wrote. It adds no Records and does not extend retention.

Each Store has a separate window, so the script doesn't find a batch that another Store wrote. If
another Store sends that batch again, the script still knows the Records of a Workflow by their
positions. It writes an append of a client or an Activity a second time.

The window expires `retention` after the last batch of its Store. A Store that sends one request
again for longer than that can write an append of a client or an Activity twice.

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

The value starts with the newest attempt key, 28 bytes, compared as unsigned bytes. For a client or
an Activity, that's the whole value.

The value of a Workflow Producer has 60 bytes for each attempt that wrote, the newest attempt first.
With `fence` it has only the newest attempt, because the Store refuses the earlier ones. So give
each Store that appends to a Stream the same `fence` setting. After a Store that fences wrote, a
Store that doesn't can write an append of an earlier attempt again.

| Field | Bytes |
|---|---|
| Attempt key | 28 |
| First written position | 8 |
| Last written position | 8 |
| Entry `<ms>` of the Record at the last position | 8 |
| Entry `<seq>` of that Record | 8 |

The Records that one Workflow Task attempt appends to a Stream have the positions 1, 2, 3 and so
on. The `sequence` of an append is the position of its first Record.

Core sends Records again when it replays a Workflow, also long after the first try and from another
Worker, and it can group them in other appends. So the script checks the positions of an append that
isn't in the window. For example, the script wrote Records 1 to 3 of an attempt. Then it gets one of
these appends.

| The append has | The script |
|---|---|
| Records 4 to 5 | Writes both. |
| Records 2 to 5 | Writes only 4 and 5. |
| Records 2 to 3 | Writes nothing, and returns success with the offset of Record 3. |
| Records 1 to 2 | Writes nothing, and returns success with no offset. |
| Records 5 to 6 | Returns `OUT_OF_SEQUENCE`, because Record 4 is missing. |

The first Record that the script writes for an attempt can have a position above 1, for example
after a Workflow reset. An append that starts before that Record gets `OUT_OF_SEQUENCE`.

An append checks expiry, then the window, then fencing, then the `sequence`.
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
| 100-byte Record alone in a batch | 220 bytes |
| 100-byte Record in a batch of 100 | 120 bytes |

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
`:log` and `:producers` expire together. The window of a Store never expires after them.
`:meta` remains for another 30 days.
During that period all calls, including create, return `EXPIRED`.
After metadata expires, reads return `NOT_FOUND` and create can reuse the id.
Durations above 2^52 milliseconds use that value, about 142,000 years.

## Lost or corrupt state

When `newest` is missing from `:log`, reads below that offset return `EXPIRED`.
The next append records the lost offset in `lost` and writes after it.
Reads at or above `lost` can continue.
This detects a lost log. It does not detect arbitrary entry deletion.

Loss of `:producers`, `:meta`, the window of a Store, an outbox or `<prefix>:{<prefix>/buckets}` is
not detected.
After the loss of an outbox, no append wakes the runs whose Streams it had.
Without the count, a Store with another `buckets` can record its own and look for each Stream in
another bucket.
Stale attempts and duplicate batches can be accepted.
Use `noeviction` and configure persistence and replication for the required loss tolerance.

Malformed stored data of a Stream returns `STORE_CORRUPT`. Retrying cannot repair the data.
Bad credentials, missing permissions, unsupported Redis commands and a count of buckets that
differs or is unreadable return `STORE_UNAVAILABLE`.
Those calls can succeed after the operator corrects the setup. An append waits for that, as
through any outage.

## Access

Redis checks script access and each command inside the script.
Before an append writes Records, the script checks the commands after the first `XADD` of each
append, and a create checks its expiry commands first. A refused check leaves Records, resend state
and expiry unchanged. Only the try key of the Store has its new number and expiry.

`tests/store/acl.rs` checks these exact command lists.

- A Producer creates and appends. Its user needs the keys `~<prefix>:*`, the channels `&<prefix>:*`
  and the commands `+evalsha +script|load +time +hmget +hget +hset +hdel +get +set +pexpireat +xadd
  +xrange +zadd +publish`. With the `wait` option it also needs `+wait`. An append checks the rights
  for `+hdel`, `+zadd`, `+publish` and the channels also when the Stream has no watch.
- A Reader reads and describes. Its user needs the keys `%R~<prefix>:*` and the commands
  `+evalsha_ro +script|load +time +hmget +xrange +get`. A read that waits also needs `+xread`.
- On a Redis Cluster, each user also needs `+cluster|slots +asking` on every node.

A missing permission returns `STORE_UNAVAILABLE`, and an append waits until the user has it.
The optional `WAIT` runs after the script. A denied or failed `WAIT` can leave the batch committed.
Retry a create with its original request id while the Store remembers it. The Store sends an
append again itself.

Any user with write access can impersonate a Producer. Fencing is not access control.
Use separate credentials and key prefixes for applications that must not share Streams.

## Cluster migration

Every script declares all its keys. During migration, a script with only some keys present returns `TRYAGAIN`.
This includes the first append of a Stream and a read before its first Record exists.
It also includes the first append of a Store to a Stream, or its first one after an idle hour, since
the key of its try number doesn't exist yet.
A read returns `STORE_UNAVAILABLE` until migration permits it. An append waits, and the later
appends to its Stream wait behind it. The rejected script writes nothing.
Keep migrations short, since no new Store can append to a Stream of the bucket until then.
A Store whose keys all exist on one node can still append. An append to a Stream with
[watches](#watches) also needs the outbox of the bucket.
Until a Store has found the count of buckets, each of its calls first reads or writes
`<prefix>:{<prefix>/buckets}`. While the shard of that key is down, a new Store can't serve a
Stream on any shard.

Waiting reads locate their primary through `CLUSTER SLOTS`. During migration they poll every 100 ms.
Reads use primaries. Replica reads, Sentinel and client TLS certificates are not supported.

## Connections

A Store retains idle connections for reuse. Plan `maxclients` for its highest concurrent load.

- Nonblocking calls share one connection, or one per primary in a cluster.
- Waiting reads use at most `max_blocking_connections` per node, 256 by default.
- Writes with `WAIT` use a separate pool with the same limit.
  Each cluster connection in that pool can connect to every primary.

Extra reads poll once per second. Extra writes wait for a connection until `response_timeout`.
A cancelled waiting read or create with `WAIT` closes its connection so later calls cannot queue
behind it.
A try of an append doesn't end with its call, so it keeps its connection until Redis answers or
the try fails.
A stale idle connection is retried only for a waiting read. A create returns an error for the
caller to retry, and the Store sends an append again itself.
The Redis cluster client can retry writes itself, using the same request key and try number.

## Replication

Without `wait`, Redis can acknowledge a write before its replicas receive it.
A failover can lose that write. Reads beyond the recovered newest offset return `OFFSET_TOO_HIGH`.
They can continue once new writes reach that offset.

With `wait`, create and append pipeline their script and `WAIT` on a dedicated connection.
Too few acknowledgements return `STORE_UNAVAILABLE` after the write. For an append, the Store
sends the request again until the replicas have it.
A remembered create writes `v` again, and each try of an append writes its number. So `WAIT` covers
the original batch on this connection.

The `SET` of the count of buckets gets no `WAIT`. A `WAIT` covers what its own connection wrote,
and the `SET` of a Store that finds the count writes nothing. On one server, Redis replicates the
count before the first Stream, so the `WAIT` of a create or an append covers it too. On a Redis
Cluster the count can be on another shard, and a failover of that shard soon after the first write
of a prefix can lose it.

`WAIT` confirms replication, not disk persistence. It does not prevent every failover loss.
A reader can observe a Record before its append finishes `WAIT`.
