-- Appends one batch of one Producer.
--
-- KEYS: the meta key, the log, the Producers, then for a Workflow Producer the hash of its latest
-- attempt, or for any other Producer the two hashes of its resend time.
-- ARGV:
-- 1. The field of the Producer
-- 2. The attempt key of the batch (28 bytes)
-- 3. The request key of the batch (16 bytes)
-- 4. `1` when the Store fences
-- 5. The number of batches that the Store remembers for a Producer
-- 6. `1` when a `WAIT` comes after the script
-- 7. The encoded Producer
-- 8. The resend time in ms
-- 9. Where the periods of the Producer start within the resend time, in ms
-- 10. The encoded body of each Record, one argument each. A batch has one Record or more.
--
-- Returns the `<ms>` of the batch's Records, and the `<seq>` of the first one and of the last one.
local meta, log, producers = KEYS[1], KEYS[2], KEYS[3]
local field, attempt, request = ARGV[1], ARGV[2], ARGV[3]
local fence, window, wait, producer = ARGV[4], tonumber(ARGV[5]), ARGV[6], ARGV[7]
local resend_time, period_offset = tonumber(ARGV[8]), tonumber(ARGV[9])
local FIRST_RECORD = 10
-- A remembered batch is its request key and the three numbers of its answer, 8 bytes each.
local REQUEST, BATCH = 16, 40

-- Makes a hash hold `fields`, a list of names and values, and nothing else. It keeps the key,
-- since a slot that migrates refuses a script that makes a key.
local function replace(key, fields)
  local old = redis.call('HKEYS', key)
  redis.call('HSET', key, unpack(fields))
  local kept, gone = {}, {}
  for at = 1, #fields, 2 do
    kept[fields[at]] = true
  end
  for _, name in ipairs(old) do
    if not kept[name] then
      gone[#gone + 1] = name
    end
  end
  -- Lua passes a few thousand arguments to a call at most.
  for at = 1, #gone, 1000 do
    redis.call('HDEL', key, unpack(gone, at, math.min(at + 999, #gone)))
  end
end

local now = now_ms()
local stream, refused = live(meta, now)
if refused then
  return refused
end
-- The Store writes a positive whole number of milliseconds up to 2^52. Reject damaged
-- metadata before passing the expiry to PEXPIREAT, which accepts only integers.
local retention = tonumber(stream.ret)
if not retention or retention < 1 or retention > 2^52 or retention ~= math.floor(retention) then
  return refuse('STORE_CORRUPT', 'Invalid Stream retention')
end
local expires = now + retention
-- Each period of the resend time has a hash, at the key of its parity, with the period in `p`.
-- The Store answers from it for the rest of its period and the whole next one.
local latest, current, previous
local period = math.floor((now + period_offset) / resend_time)
if #KEYS == 4 then
  latest = KEYS[4]
else
  current, previous = KEYS[4 + period % 2], KEYS[5 - period % 2]
end
-- Returns the answer of the request in the hash of period `at`, or nil when it's another period.
local function in_period(key, at)
  local held = redis.call('HMGET', key, 'p', request)
  if tonumber(held[1]) == at then
    return held[2]
  end
end
local state = redis.call('HGET', producers, field) or ''
local newest_attempt, batches = string.sub(state, 1, ATTEMPT), string.sub(state, ATTEMPT + 1)
-- A resend comes before the fence, so that a retry gets its answer after a later attempt wrote.
local answer
for at = 1, #batches, BATCH do
  if string.sub(batches, at, at + REQUEST - 1) == request then
    answer = string.sub(batches, at + REQUEST, at + BATCH - 1)
    break
  end
end
answer = answer or (latest and redis.call('HGET', latest, request))
answer = answer or (current and (in_period(current, period) or in_period(previous, period - 1)))
if answer then
  local batch_ms, first_seq, last_seq = struct.unpack('>I8I8I8', answer)
  touch(meta, wait)
  return {batch_ms, first_seq, last_seq}
end
if fence == '1' and below(attempt, newest_attempt) then
  return refuse('FENCED', 'A later attempt of the Producer already wrote to the Stream')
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
local first_seq, last_seq = seq, seq + (#ARGV - FIRST_RECORD)
-- Above this range Lua can round two consecutive ids to the same number.
if ms > 2^53 - 1 or last_seq > 2^53 - 1 then
  return refuse('STORE_CORRUPT', 'Stream entry id exceeds the supported range')
end
local later = below(newest_attempt, attempt)
if later then
  newest_attempt = attempt
end
local offsets = struct.pack('>I8I8I8', ms, first_seq, last_seq)
local batch = request .. offsets
local remembered = newest_attempt .. batch .. string.sub(batches, 1, (window - 1) * BATCH)
local keys = {log, producers, latest or current, previous}
check_expiry(meta, keys, expires)
require_write('XADD', log, id(first_seq), 'p', producer, 'r', ARGV[FIRST_RECORD])
require_write('HSET', producers, field, remembered)
-- Checked on each write, so that a missing permission shows at the first append of a Producer,
-- and not only when its hash has to be replaced.
require_write('HKEYS', latest or current)
require_write('HSET', latest or current, request, offsets)
require_write('HDEL', latest or current, request)
if previous then
  require_write('HSET', previous, 'p', period - 1)
end
-- The first XADD can still reject a wrong-type log or a stale id. Do it before
-- updating the metadata, including the mark of a previously lost log.
redis.call('XADD', log, id(first_seq), 'p', producer, 'r', ARGV[FIRST_RECORD])
for i = FIRST_RECORD + 1, #ARGV do
  seq = seq + 1
  redis.call('XADD', log, id(seq), 'b', first_seq, 'r', ARGV[i])
end
if lost and lost ~= stream.lost then
  redis.call('HSET', meta, 'lost', lost)
end
redis.call('HSET', meta, 'newest', id(last_seq))
redis.call('HSET', producers, field, remembered)
if latest and later then
  replace(latest, {request, offsets})
elseif latest then
  redis.call('HSET', latest, request, offsets)
elseif tonumber(redis.call('HGET', current, 'p')) ~= period then
  replace(current, {'p', period, request, offsets})
else
  redis.call('HSET', current, request, offsets)
end
-- A slot that migrates refuses a script whose keys are only in part on one node.
if previous and not redis.call('HGET', previous, 'p') then
  redis.call('HSET', previous, 'p', period - 1)
end
-- A resend writes no batch, so only this path starts the Retention again.
expire_at(meta, keys, expires)
return {ms, first_seq, seq}
