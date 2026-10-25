-- chat_plist_touch.lua —— 私聊会话列表刷新（docs/refactor/49 §4.8）
-- KEYS[1] = chat:{u:R}:plist
-- ARGV[1] = score(lts)   ARGV[2] = member(ck)   ARGV[3] = maxSessions(0=不裁剪)   ARGV[4] = ttlMs
-- 返回 被裁剪条数
redis.call('ZADD', KEYS[1], ARGV[1], ARGV[2])
local trimmed = 0
local maxN = tonumber(ARGV[3])
if maxN > 0 then
    local size = redis.call('ZCARD', KEYS[1])
    if size > maxN then
        -- score 升序 ⇒ rank 0 最旧；删掉多出来的最旧 (size - maxN) 个
        trimmed = redis.call('ZREMRANGEBYRANK', KEYS[1], 0, size - maxN - 1)
    end
end
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[4]))
return trimmed
