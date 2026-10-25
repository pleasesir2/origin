-- chat_block_write.lua v2 —— 黑名单写后缓存维护（docs/refactor/49 §4.12 / D13）
-- KEYS[1] = chat:{u:owner}:blk
-- ARGV[1] = newVer（Mongo findOneAndUpdate 返回的权威 v）
-- ARGV[2] = target roleId（clear 传 '0'）
-- ARGV[3] = op: 'add' | 'remove' | 'clear'
-- ARGV[4] = ttlMs
-- 返回 'incr'（增量/重建成功）| 'tomb'（打墓碑，读侧回源）| 'stale'（忽略迟到旧写）| 'noop'
local key, newVer, target, op, ttl = KEYS[1], tonumber(ARGV[1]), ARGV[2], ARGV[3], ARGV[4]
local cur = redis.call('HGET', key, 'v')
local curVer = -1
if cur then curVer = tonumber(cur) end

-- ① 统一版本裁决（改造前 clear 分支直接 DEL+HSET 不比较版本 ⇒ 迟到 clear 会把新版缓存
--    清成旧的空集合，产生错误放行且不回源，最长持续到 TTL —— 本段就是修复点）
if curVer > newVer then
    redis.call('PEXPIRE', key, ttl)
    return 'stale'
end
if curVer == newVer then
    redis.call('PEXPIRE', key, ttl)          -- 该版本已应用（重复 sync）
    return 'noop'
end

-- ② clear：重建为「空且完整」的缓存（版本对齐、无墓碑 ⇒ 判定可直接命中）
if op == 'clear' then
    redis.call('DEL', key)
    redis.call('HSET', key, 'v', newVer)
    redis.call('PEXPIRE', key, ttl)
    return 'incr'
end

-- ③ add / remove：仅当「已加载 + 非墓碑 + 版本连续」时做增量维护
local partial = redis.call('HGET', key, 'p')
if cur and partial ~= '1' and curVer == newVer - 1 then
    if op == 'add' then
        redis.call('HSET', key, 'm:' .. target, '1')
    else
        redis.call('HDEL', key, 'm:' .. target)
    end
    redis.call('HSET', key, 'v', newVer)
    redis.call('PEXPIRE', key, ttl)
    return 'incr'
end

-- ④ 版本不连续 / 未加载 / 已是墓碑 ⇒ 打墓碑（读侧必回源）
redis.call('HSET', key, 'v', newVer)
redis.call('HSET', key, 'p', '1')
redis.call('PEXPIRE', key, ttl)
return 'tomb'
