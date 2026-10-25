-- chat_unlock.lua —— 单飞锁释放（比较 token，防误删他人锁）
-- KEYS[1] = lock key    ARGV[1] = token
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
