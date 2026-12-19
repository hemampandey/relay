-- Adaptive rate control: AIMD (additive increase, multiplicative decrease).
--
-- Each provider has a "factor" between min_factor and 1. take.lua multiplies
-- the configured limits by it, so factor 0.5 means "use half the limit".
--
--   decrease (on HTTP 429): factor = factor * 0.5   -- back off hard, fast
--   increase (on success):  factor = factor + step  -- recover slowly
--
-- Many workers can hit the same 429 burst at once. Without a cooldown each
-- of them would halve the factor, turning one overload into a collapse to
-- min_factor. So a decrease only applies if the last one was at least
-- cooldown_ms ago.
--
-- KEYS[1]  adaptive state (hash: factor, decreased_at)
-- ARGV[1]  "decrease" or "increase"
-- ARGV[2]  step (additive increase)
-- ARGV[3]  min_factor
-- ARGV[4]  cooldown_ms
--
-- Returns the new factor as a string. (A Lua number returned to Redis is
-- truncated to an integer, which would turn 0.5 into 0.)

local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local factor = tonumber(redis.call('HGET', KEYS[1], 'factor')) or 1

if ARGV[1] == 'decrease' then
  local last = tonumber(redis.call('HGET', KEYS[1], 'decreased_at')) or 0
  if now - last >= tonumber(ARGV[4]) then
    factor = math.max(tonumber(ARGV[3]), factor * 0.5)
    redis.call('HSET', KEYS[1], 'factor', factor, 'decreased_at', now)
  end
elseif factor < 1 then
  factor = math.min(1, factor + tonumber(ARGV[2]))
  redis.call('HSET', KEYS[1], 'factor', factor)
end

return tostring(factor)
