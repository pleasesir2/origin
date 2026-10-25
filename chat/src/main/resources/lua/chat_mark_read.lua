-- chat_mark_read.lua —— 已读水位（docs/refactor/49 §4.10）
-- 公式：newRead = max(oldRead, max(0, min(requestRead, latestMid)))
-- KEYS[1] = meta
-- ARGV[1] = roleId    ARGV[2] = requestRead    ARGV[3] = metaTtlMs
-- 返回 {newRead, unread, clampReason}
local mid = tonumber(redis.call('HGET', KEYS[1], 'mid') or '0')
local field = 'read:' .. ARGV[1]
local cur = tonumber(redis.call('HGET', KEYS[1], field) or '0')
local req = tonumber(ARGV[2])
local reason = 'none'

if req < 0 then
    req = 0
    reason = 'negative'
end
if req > mid then
    req = mid
    reason = 'above_latest'
end
local newRead = cur
if req > cur then
    newRead = req
elseif req < cur then
    reason = 'regress'                    -- 单调保护：旧请求乱序到达不得回退水位
end

redis.call('HSET', KEYS[1], field, newRead)
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[3]))
local unread = mid - newRead
if unread < 0 then unread = 0 end
return {newRead, unread, reason}
