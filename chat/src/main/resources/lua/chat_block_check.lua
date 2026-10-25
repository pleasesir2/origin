-- 私聊黑名单判定（doc/refactor/45 §5.3.1）
-- KEYS[1] = chat:blk:{blockerRoleId}
-- ARGV[1] = 候选（发送者 roleId）
-- ARGV[2] = TTL 毫秒（0 = 不续期）
-- 返回： 1 = 已拉黑（拦截） / 0 = 未拉黑（放行） / -1 = 缓存不可用（调用方回源 Mongo）
local key = KEYS[1]
local ver = redis.call('HGET', key, 'v')
if not ver then
    return -1                          -- 未加载
end
if redis.call('HGET', key, 'p') == '1' then
    return -1                          -- 墓碑：内容不可信
end
if ARGV[2] ~= '0' then
    redis.call('PEXPIRE', key, ARGV[2])
end
if redis.call('HEXISTS', key, 'm:' .. ARGV[1]) == 1 then
    return 1
end
return 0
