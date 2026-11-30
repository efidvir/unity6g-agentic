-- u6g/state/scripts/budget_take.lua  (budget of re-decisions per objective; guide Section 7.7)
-- KEYS[1] = u6g:<domain>:<instance>:redecide:<objective>
-- ARGV: now_ms, window_ms, largest number, member (unique per decision)
local now, window, largest = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
local n = redis.call('ZCARD', KEYS[1])
if n >= largest then return {0, n} end                      -- exhausted
redis.call('ZADD', KEYS[1], now, ARGV[4])
redis.call('PEXPIRE', KEYS[1], window)
return {1, n + 1}                                           -- taken, with the count it reached
