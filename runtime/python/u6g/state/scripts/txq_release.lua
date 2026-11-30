-- u6g/state/scripts/txq_release.lua  (the closure of a transaction releases its target)
-- KEYS[1] = u6g:<domain>:<instance>:txq:<target>:open   ARGV[1] = transaction identity
-- Only the transaction that holds the target releases it.
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('DEL', KEYS[1])
  return 1
end
return 0
