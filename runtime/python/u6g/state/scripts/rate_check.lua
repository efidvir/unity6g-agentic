-- u6g/state/scripts/rate_check.lua  (rate limit per action and target, sliding window; guide Section 7.4)
-- KEYS[1] = u6g:<domain>:<instance>:rate:<action>:<target>
-- ARGV: now_ms, window_ms, max_executions, reserve (0|1), member (unique per reservation)
-- The member is unique, so that two reservations in the same millisecond count twice.
local now, window, largest = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
local n = redis.call('ZCARD', KEYS[1])
if n >= largest then return {0, n} end                      -- refuse: limit reached
if ARGV[4] == '1' then redis.call('ZADD', KEYS[1], now, ARGV[5]) end
redis.call('PEXPIRE', KEYS[1], window)
return {1, n}
