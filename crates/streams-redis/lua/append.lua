-- Appends the batches of one request in call order. Each call of `append_records` has one batch of
-- one Producer.
--
-- KEYS: the meta key, the log, the Producers, the request number of the Store, the window of the
-- Store.
-- On a retry after `WATCHED`, `KEYS[6]` is the bucket outbox.
-- ARGV:
-- 1. `1` when the Store fences
-- 2. The maximum number of batches in the window of the Store
-- 3. The request number. The Store increases it for each request, retries included.
-- Then for each call:
-- 1. The field of the Producer
-- 2. The attempt key of the batch (28 bytes)
-- 3. The request key of the batch (16 bytes)
-- 4. The `sequence` of the batch. For a Workflow Producer, it's the position of the first Record
--    among those that the Workflow Task attempt appends to the Stream, from 1. Other Producers
--    use 0.
-- 5. The encoded Producer
-- 6. The number of Records, 1 or more
-- 7. The encoded body of each Record, one argument each
--
-- Returns one result per call, in call order. It's the `<ms>` and the `<seq>` of the last Record,
-- or `nil` if the batch already exists and its offset is unknown. A rejected call has its error as
-- the result, and the script goes on with the next call. If the Stream has watches and `KEYS` has
-- no outbox, the script returns the error `WATCHED` and writes no Record.
local meta, log, producers, tries, window = KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5]
local outbox = KEYS[6]
local prefix, tag, bucket, stream_id = string.match(meta, '^(.-):({.-/(%d+)}):(.*):meta$')
local fence, window_size, try = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3])
-- Each window entry stores a 16-byte request key followed by two 8-byte offset components.
local REQUEST, BATCH = 16, 32
-- The size of one attempt in the state of a Workflow Producer. It has the attempt key, the first
-- and the last written position, and the `<ms>` and the `<seq>` of the Record at the last position.
local WRITTEN = ATTEMPT + 32
-- The length of a notifier id.
local NOTIFIER = 32
-- How long Redis keeps the request number of a Store after a request, and the minimum time that it
-- keeps the window after a write. The Store retries an append until an outage ends, and the retry
-- must find the batch that it repeats. So this is longer than most outages. It's also longer than
-- the usual TCP retransmission timeout. A request that is delayed past the expiry can write out of
-- order.
local TRY_KEPT = 24 * 60 * 60 * 1000

-- Reject a delayed request if Redis already processed a higher number from this Store. Return the
-- stored number so the Store can advance its counter.
local now = now_ms()
local newest = redis.call('HGET', tries, 'n') or '0'
local stored = string.match(newest, '^%d+$') and tonumber(newest)
-- Lua numbers are exact below `2^53`. A Store advances its counter only to a number below `2^52`.
-- So it has room for `2^52` more requests, and a corrupt counter fails only the appends to its
-- Stream.
if not (stored and try < 2 ^ 53) or (try < stored and stored >= 2 ^ 52) then
  return refuse('STORE_CORRUPT', 'Invalid try number')
end
if try < stored then
  local late = ' is a later try of this Store that reached Redis first'
  return redis.error_reply('LATE_TRY ' .. newest .. late)
end
-- Write the number first so `OOM` or `READONLY` leaves the Stream unchanged. Even a duplicate
-- request needs a write for `WAIT` to confirm replication on this connection.
redis.call('HSET', tries, 'n', ARGV[3])
redis.call('PEXPIREAT', tries, now + TRY_KEPT)

-- Parse all the calls before checking the Stream, so that a Stream error returns one result per
-- call.
local calls = {}
local arg = 4
while arg <= #ARGV do
  local records = tonumber(ARGV[arg + 5])
  calls[#calls + 1] = {
    field = ARGV[arg],
    attempt = ARGV[arg + 1],
    request = ARGV[arg + 2],
    sequence = tonumber(ARGV[arg + 3]),
    producer = ARGV[arg + 4],
    first_record = arg + 6,
    last_record = arg + 5 + records,
  }
  arg = arg + 6 + records
end

local function each(answer)
  local answers = {}
  for at = 1, #calls do
    answers[at] = answer
  end
  return answers
end

local stream, refused = live(meta, now)
if refused then
  return each(refused)
end
-- The Store writes a positive whole number of milliseconds up to 2^52. Reject damaged
-- metadata before passing the expiry to PEXPIREAT, which accepts only integers.
local retention = tonumber(stream.ret)
if not retention or retention < 1 or retention > 2^52 or retention ~= math.floor(retention) then
  return each(refuse('STORE_CORRUPT', 'Invalid Stream retention'))
end
local expires = now + retention
-- Redis doesn't roll back a script that fails, so check the permissions for the commands after the
-- first `XADD` before writing any Records.
local keys = {log, producers}
require_write('HSET', producers, 'f', '')
require_write('SET', window, '')
require_write('PEXPIREAT', window, expires)
check_expiry(meta, keys, expires)
local function channel(notifier)
  return prefix .. ':due:' .. notifier
end
-- Check these permissions even without watches. A missing one then shows at the first append,
-- before any Workflow run waits for a Record.
require_write('HDEL', meta, 'watched')
require_write('ZADD', prefix .. ':' .. tag .. ':outbox', 0, '')
require_write('PUBLISH', channel(''), bucket)
-- The outbox often doesn't exist, and Redis refuses a script with a missing key while its slot
-- migrates. So the Store passes the outbox only for a Stream with watches.
if stream.watched and not outbox then
  return redis.error_reply('WATCHED The Stream has watches, so the append needs the outbox')
end
local batches = redis.call('GET', window) or ''

-- Adds the Stream to the outbox and publishes the bucket number, for each notifier with a watch.
local function mark()
  if not stream.watched then
    return
  end
  for at = 1, #stream.watched, NOTIFIER do
    local notifier = string.sub(stream.watched, at, at + NOTIFIER - 1)
    redis.call('ZADD', outbox, 0, notifier .. stream_id)
    redis.call('PUBLISH', channel(notifier), bucket)
  end
  redis.call('HDEL', meta, 'watched')
  stream.watched = nil
end

-- Returns the result for one append. Each write advances `stream.newest` for the next append.
local function append(call)
  local attempt, request, sequence = call.attempt, call.request, call.sequence
  -- Check the window before fencing so a retry can recover its offset even after a newer attempt
  -- writes.
  for at = 1, #batches, BATCH do
    if string.sub(batches, at, at + REQUEST - 1) == request then
      local batch_ms, batch_seq = struct.unpack('>I8I8', batches, at + REQUEST)
      return {batch_ms, batch_seq}
    end
  end
  -- The newest attempt comes first in the state of a Producer.
  local state = redis.call('HGET', producers, call.field) or ''
  local older = below(attempt, string.sub(state, 1, ATTEMPT))
  if older and fence == '1' then
    return refuse('FENCED', 'A later attempt of the Producer already wrote to the Stream')
  end
  local first_record = call.first_record
  local first, last, others = sequence, sequence + call.last_record - first_record, state
  if sequence > 0 then
    for at = 1, #state, WRITTEN do
      if string.sub(state, at, at + ATTEMPT - 1) == attempt then
        local lowest, highest, ms, seq = struct.unpack('>I8I8I8I8', state, at + ATTEMPT)
        if sequence < lowest or sequence > highest + 1 then
          local range = 'The append has the Records %.0f to %.0f of its Workflow Task attempt, and '
            .. 'the Store wrote %.0f to %.0f'
          return refuse('OUT_OF_SEQUENCE', string.format(range, sequence, last, lowest, highest))
        elseif last == highest then
          return {ms, seq}
        elseif last < highest then
          -- Redis encodes `false` as `nil`. A Lua `nil` would truncate the list of results.
          return false
        end
        -- A replay can send written Records and new ones in one call, so skip the written ones.
        first_record = first_record + highest + 1 - sequence
        first, others = lowest, string.sub(state, 1, at - 1) .. string.sub(state, at + WRITTEN)
        break
      end
    end
  end

  local lost = lost_mark(stream, log)
  -- The ids of a batch have one `<ms>`. They start after `newest`, so they never go down when
  -- the clock steps back or the log is lost.
  local ms, seq = id_parts(stream.newest)
  if now > ms then
    ms, seq = now, 0
  else
    seq = seq + 1
  end
  local function id(entry_seq)
    return string.format('%.0f-%.0f', ms, entry_seq)
  end
  local first_seq, last_seq = seq, seq + (call.last_record - first_record)
  -- Above this range Lua can round two consecutive ids to the same number.
  if ms > 2^53 - 1 or last_seq > 2^53 - 1 then
    return refuse('STORE_CORRUPT', 'Stream entry id exceeds the supported range')
  end
  local offsets = struct.pack('>I8I8', ms, last_seq)
  if sequence > 0 then
    local written = attempt .. struct.pack('>I8I8', first, last) .. offsets
    -- Fencing rejects older attempts, so only the newest attempt needs position data.
    if fence == '1' then
      others = ''
    end
    state = older and others .. written or written .. others
  elseif not older then
    state = attempt
  end
  local first_body = ARGV[first_record]
  -- Update the outbox before writing Records. If the outbox update failed after a write, a retry
  -- could find the batch in the window of the Store and skip the notification.
  mark()
  -- The first XADD can still reject a wrong-type log or a stale id. Do it before
  -- updating the metadata, including the mark of a previously lost log.
  redis.call('XADD', log, id(first_seq), 'p', call.producer, 'r', first_body)
  for at = first_record + 1, call.last_record do
    seq = seq + 1
    redis.call('XADD', log, id(seq), 'b', first_seq, 'r', ARGV[at])
  end
  if lost and lost ~= stream.lost then
    redis.call('HSET', meta, 'lost', lost)
  end
  stream.newest, stream.lost = id(last_seq), lost
  redis.call('HSET', meta, 'newest', stream.newest)
  redis.call('HSET', producers, call.field, state)
  batches = request .. offsets .. string.sub(batches, 1, (window_size - 1) * BATCH)
  redis.call('SET', window, batches)
  -- A resend writes no batch, so only this path starts the Retention again.
  expire_at(meta, keys, expires)
  -- An outage of this Store can last longer than a short retention, while another Store keeps the
  -- Stream from expiring. The retry after the outage still has to find its batch.
  redis.call('PEXPIREAT', window, math.max(expires, now + TRY_KEPT))
  return {ms, seq}
end

-- Redis keeps successful writes when a script fails. A retry can recover their offsets from the
-- window.
local answers = {}
for at, call in ipairs(calls) do
  answers[at] = append(call)
end
return answers
