-- Appends the batches of the calls of one request, in the order of the calls. Each call has one
-- batch of one Producer.
--
-- KEYS: the meta key, the log, the Producers, the newest try of the Store, then the hashes of each
-- call in that order. A Workflow Producer has the hash of its request keys, and any other Producer
-- has the two hashes of its resend time.
-- ARGV:
-- 1. `1` when the Store fences
-- 2. The number of batches that the Store remembers for a Producer
-- 3. The resend time in ms
-- 4. The number of this try, which is above the number of each earlier try of the Store
-- Then for each call:
-- 1. The field of the Producer
-- 2. The attempt key of the batch (28 bytes)
-- 3. The request key of the batch (16 bytes)
-- 4. The encoded Producer
-- 5. Where the periods of the Producer start within the resend time, in ms
-- 6. The number of hashes of the call in KEYS, 1 or 2
-- 7. The number of Records, 1 or more
-- 8. The encoded body of each Record, one argument each
--
-- Returns one answer for each call, in the order of the calls. It's the `<ms>` of the batch's
-- Records and the `<seq>` of the last one, or the refusal of that call alone.
local meta, log, producers, tries = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local fence, window = ARGV[1], tonumber(ARGV[2])
local resend_time, try = tonumber(ARGV[3]), tonumber(ARGV[4])
-- A remembered batch is its request key and the two numbers of its answer, 8 bytes each.
local REQUEST, BATCH = 16, 32
-- TCP gives up on a held try long before an hour. A try that lands later than that could break
-- the order.
local TRY_KEPT = 60 * 60 * 1000

-- A try that lands after a later try of its Store writes nothing, so a call that the Store
-- dropped can't come after a later call. The reply has the newest number, for a Store to pass it.
local now = now_ms()
local newest = redis.call('HGET', tries, 'n') or '0'
local stored = string.match(newest, '^%d+$') and tonumber(newest)
-- Lua numbers are exact below 2^53. A Store takes a newer number only below 2^52, so its next 2^52
-- tries stay exact, and a bad key fails only the appends to its Stream.
if not (stored and try < 2 ^ 53) or (try < stored and stored >= 2 ^ 52) then
  return refuse('STORE_CORRUPT', 'Invalid try number')
end
if try < stored then
  local late = ' is a later try of this Store that reached Redis first'
  return redis.error_reply('LATE_TRY ' .. newest .. late)
end
-- Written first, so Redis refuses `OOM` or `READONLY` with nothing written. A `WAIT` after a
-- resend then covers the batch that an earlier try wrote.
redis.call('HSET', tries, 'n', ARGV[4])
redis.call('PEXPIREAT', tries, now + TRY_KEPT)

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

-- Reads every call first, so that a refusal of the whole Stream answers each of them.
local calls = {}
local arg, key = 5, 5
while arg <= #ARGV do
  local hashes, records = tonumber(ARGV[arg + 5]), tonumber(ARGV[arg + 6])
  local call = {
    field = ARGV[arg],
    attempt = ARGV[arg + 1],
    request = ARGV[arg + 2],
    producer = ARGV[arg + 3],
    period_offset = tonumber(ARGV[arg + 4]),
    first_record = arg + 7,
    last_record = arg + 6 + records,
  }
  if hashes == 1 then
    call.requests = KEYS[key]
  else
    call.recent = {KEYS[key], KEYS[key + 1]}
  end
  calls[#calls + 1] = call
  arg, key = arg + 7 + records, key + hashes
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
-- A refused command keeps the writes before it, so each call checks the commands that run after
-- its first `XADD`, also those that only a new period or attempt runs.
require_access('HSET', producers, 'f', '')
local expiring, checked = {log, producers}, {}
for _, call in ipairs(calls) do
  for _, hash in ipairs(call.recent or {call.requests}) do
    if not checked[hash] then
      checked[hash], expiring[#expiring + 1] = true, hash
      require_access('HGET', hash, 'p')
      require_access('HKEYS', hash)
      require_access('HSET', hash, 'p', 0)
      require_access('HDEL', hash, 'p')
    end
  end
end
check_expiry(meta, expiring, expires)

-- Returns the answer of one call. A write moves `stream.newest`, so the next call writes after it.
local function append(call)
  local field, attempt, request = call.field, call.attempt, call.request
  -- Each period of the resend time has a hash, at the key of its parity, with the period in `p`.
  -- The Store answers from it for the rest of its period and the whole next one.
  local requests, current, previous = call.requests, nil, nil
  local period = math.floor((now + call.period_offset) / resend_time)
  if call.recent then
    current, previous = call.recent[1 + period % 2], call.recent[2 - period % 2]
  end
  -- Returns the answer of the request in the hash of period `at`, or nil when it's another period.
  local function in_period(hash, at)
    local held = redis.call('HMGET', hash, 'p', request)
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
  answer = answer or (requests and redis.call('HGET', requests, request))
  answer = answer or (current and (in_period(current, period) or in_period(previous, period - 1)))
  if answer then
    local batch_ms, last_seq = struct.unpack('>I8I8', answer)
    return {batch_ms, last_seq}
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
  local first_seq, last_seq = seq, seq + (call.last_record - call.first_record)
  -- Above this range Lua can round two consecutive ids to the same number.
  if ms > 2^53 - 1 or last_seq > 2^53 - 1 then
    return refuse('STORE_CORRUPT', 'Stream entry id exceeds the supported range')
  end
  local later = below(newest_attempt, attempt)
  if later then
    newest_attempt = attempt
  end
  local offsets = struct.pack('>I8I8', ms, last_seq)
  local batch = request .. offsets
  local remembered = newest_attempt .. batch .. string.sub(batches, 1, (window - 1) * BATCH)
  local keys = {log, producers, requests or current, previous}
  local first_body = ARGV[call.first_record]
  -- The first XADD can still reject a wrong-type log or a stale id. Do it before
  -- updating the metadata, including the mark of a previously lost log.
  redis.call('XADD', log, id(first_seq), 'p', call.producer, 'r', first_body)
  for at = call.first_record + 1, call.last_record do
    seq = seq + 1
    redis.call('XADD', log, id(seq), 'b', first_seq, 'r', ARGV[at])
  end
  if lost and lost ~= stream.lost then
    redis.call('HSET', meta, 'lost', lost)
  end
  stream.newest, stream.lost = id(last_seq), lost
  redis.call('HSET', meta, 'newest', stream.newest)
  redis.call('HSET', producers, field, remembered)
  -- Core can resend any append of any attempt after a Worker takeover. Only a Store that fences
  -- forgets the older attempts, because it refuses their new batches anyway.
  if requests and later and fence == '1' then
    replace(requests, {request, offsets})
  elseif requests then
    redis.call('HSET', requests, request, offsets)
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
  return {ms, seq}
end

-- An error of Redis ends the script, and the calls before it stay written. The Store sends the
-- request again, and their resends find their answers.
local answers = {}
for at, call in ipairs(calls) do
  answers[at] = append(call)
end
return answers
