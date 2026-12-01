-- u6g/state/scripts/cooldown_check.lua  (cooldown and reversal hold; guide Section 7.4)
-- KEYS[1] = u6g:<domain>:<instance>:last:<action>:<target>
-- ARGV: now_ms, shortest interval ms, reversal hold ms, direction (-1, 0 or 1), record (0|1), value,
--       generation
-- Allowed: {1, now}. Refused: {0, the time from which an execution is allowed}.
local now, interval, hold, direction = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
local last = redis.call('HGET', KEYS[1], 'time')
if last then
  last = tonumber(last)
  local from = last + interval
  local previous = tonumber(redis.call('HGET', KEYS[1], 'direction') or '0')
  if previous ~= 0 and direction ~= 0 and previous ~= direction then
    from = math.max(from, last + hold)                       -- a reversing execution waits for the hold
  end
  if now < from then return {0, from} end
end
if ARGV[5] == '1' then
  redis.call('HSET', KEYS[1], 'time', ARGV[1], 'value', ARGV[6], 'direction', ARGV[4], 'generation', ARGV[7])
end
return {1, now}
