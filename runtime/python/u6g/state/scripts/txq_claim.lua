-- u6g/state/scripts/txq_claim.lua  (one transaction at a time for each target; specification Sections 12.4, 13.2)
-- KEYS[1] = u6g:<domain>:<instance>:txq:<target>   KEYS[2] = …:txq:<target>:open   KEYS[3] = …:txn:<transaction>
-- ARGV[1] = transaction identity
-- The claim records the transaction with the claimed intent in the same step, so a restart finds what the
-- transaction holding the target was doing.
local open = redis.call('GET', KEYS[2])
if open then return {0, open} end                           -- the target is busy
local head = redis.call('XRANGE', KEYS[1], '-', '+', 'COUNT', 1)
if #head == 0 then return {0, false} end                    -- nothing queued
redis.call('SET', KEYS[2], ARGV[1])                         -- released at closure
redis.call('XDEL', KEYS[1], head[1][1])
local fields = head[1][2]
for i = 1, #fields, 2 do
  if fields[i] == 'intent' then
    redis.call('HSET', KEYS[3], 'intent', fields[i + 1], 'step', 'claimed')
  end
end
return {1, fields}
