-- u6g/state/scripts/logic_put.lua  (the logic's own state, written at the version it read; Annex F.1)
-- KEYS[1] = u6g:<domain>:<instance>:logic:<capability>:<key>   ARGV: value, expected version
-- The key holds the value and its version; a write at another version than the stored one is a conflict.
local version = tonumber(redis.call('HGET', KEYS[1], 'version') or '0')
if version ~= tonumber(ARGV[2]) then return {0, version} end
redis.call('HSET', KEYS[1], 'value', ARGV[1], 'version', version + 1)
return {1, version + 1}
