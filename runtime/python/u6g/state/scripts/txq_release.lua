-- u6g/state/scripts/txq_release.lua  (the closure of a transaction releases its target)
-- KEYS[1] = u6g:<domain>:<instance>:txq:<target>:open   KEYS[2] = …:txn:<transaction>
-- ARGV[1] = transaction identity
-- Only the transaction that holds the target releases it, and its record goes with it.
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('DEL', KEYS[1], KEYS[2])
  return 1
end
return 0
