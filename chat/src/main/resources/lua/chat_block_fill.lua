-- 黑名单缓存回填（doc/refactor/45 §5.3.3）
-- KEYS[1] = chat:blk:{ownerRoleId}
-- ARGV[1] = 快照版本 snapVer（来自 Mongo 文档 v；文档不存在传 0）
-- ARGV[2] = TTL 毫秒
-- ARGV[3..] = 成员 roleId 列表（可为空）
-- 返回：1 = 已重建 / 0 = 放弃（缓存版本更新，仅续期）
local key, snapVer, ttl = KEYS[1], tonumber(ARGV[1]), ARGV[2]
local cur = redis.call('HGET', key, 'v')
local partial = redis.call('HGET', key, 'p')

if cur then
    local curVer = tonumber(cur)
    -- 缓存版本更高 ⇒ 快照过旧，绝不覆盖
    if curVer > snapVer then
        redis.call('PEXPIRE', key, ttl)
        return 0
    end
    -- 版本相同且非墓碑 ⇒ 已是完整缓存，无需重建
    if curVer == snapVer and partial ~= '1' then
        redis.call('PEXPIRE', key, ttl)
        return 0
    end
end

redis.call('DEL', key)
redis.call('HSET', key, 'v', snapVer)
for i = 3, #ARGV do
    redis.call('HSET', key, 'm:' .. ARGV[i], '1')
end
redis.call('PEXPIRE', key, ttl)
return 1
