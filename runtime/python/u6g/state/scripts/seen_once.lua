-- u6g/state/scripts/seen_once.lua  (at-least-once delivery: a repeated message runs once; guide Annex F.8)
-- KEYS[1] = u6g:<domain>:<instance>:seen:<binding>:<message-id>    ARGV[1] = duplicate window, ms
if redis.call('SET', KEYS[1], '1', 'NX', 'PX', ARGV[1]) then return 1 end   -- first delivery
return 0                                                                     -- a repeat
