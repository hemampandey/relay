-- Atomically take 1 request and N tokens from a provider's two token buckets
-- (requests per minute and tokens per minute), or neither.
--
-- Redis runs a script start-to-finish without running any other command in
-- between, so "check the buckets, then subtract" cannot be interleaved with
-- another worker's check. That is what makes the limit hold across workers.
--
-- KEYS[1]  request bucket   (hash: level, ts)
-- KEYS[2]  token bucket     (hash: level, ts)
-- KEYS[3]  adaptive state   (hash: factor)  -- see feedback.lua
-- ARGV[1]  requests per minute (0 = unlimited)
-- ARGV[2]  tokens per minute   (0 = unlimited)
-- ARGV[3]  tokens this request needs
-- ARGV[4]  burst window in ms: each bucket holds this long's worth of rate
--
-- Returns {1, 0} if allowed, or {0, wait_ms} with how long until it would be.

-- Use Redis's clock, not each worker's: every worker then agrees on "now".
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local burst_ms = tonumber(ARGV[4])
local factor = tonumber(redis.call('HGET', KEYS[3], 'factor')) or 1

-- refill returns the bucket's level after topping it up for the time that
-- passed since it was last touched, plus its capacity and rate per ms.
local function refill(key, per_minute)
  local rate = per_minute * factor / 60000
  local cap = rate * burst_ms
  local state = redis.call('HMGET', key, 'level', 'ts')
  local level, ts = tonumber(state[1]), tonumber(state[2])
  if level == nil then
    level, ts = cap, now -- a new bucket starts full
  end
  return math.min(cap, level + (now - ts) * rate), cap, rate
end

-- wait_for returns how many ms until the bucket can cover `need`. A request
-- bigger than the whole bucket is let through once the bucket is full and
-- leaves it in debt; otherwise it could never run at all.
local function wait_for(level, cap, rate, need)
  local want = math.min(need, cap)
  if level >= want then return 0 end
  return (want - level) / rate
end

local buckets = {
  {key = KEYS[1], per_minute = tonumber(ARGV[1]), need = 1},
  {key = KEYS[2], per_minute = tonumber(ARGV[2]), need = tonumber(ARGV[3])},
}

local wait = 0
for _, b in ipairs(buckets) do
  if b.per_minute > 0 then
    b.level, b.cap, b.rate = refill(b.key, b.per_minute)
    wait = math.max(wait, wait_for(b.level, b.cap, b.rate, b.need))
  end
end

local allowed = (wait == 0)
for _, b in ipairs(buckets) do
  if b.per_minute > 0 then
    if allowed then b.level = b.level - b.need end
    redis.call('HSET', b.key, 'level', b.level, 'ts', now)
    -- An idle bucket is just a full bucket, so let Redis forget it.
    redis.call('PEXPIRE', b.key, 300000)
  end
end

if allowed then return {1, 0} end
-- Lua numbers are floats; Redis truncates a returned float to an integer,
-- so round up to avoid returning 0 for "wait 0.4 ms".
return {0, math.ceil(wait)}
