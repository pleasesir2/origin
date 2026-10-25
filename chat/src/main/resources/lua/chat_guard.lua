-- chat_guard.lua —— 兜底禁言 + 限流（docs/refactor/49 §4.6，仅 preValidated=false 路径）
-- ⚠️ 单 slot：两个 KEYS 都带 {u:<roleId>} tag
-- KEYS[1] = chat:{u:R}:rate:<kindCode>      KEYS[2] = chat:{u:R}:mute
-- ARGV[1] = now(ms)                          ARGV[2] = rateIntervalMs（0=跳过限流）
-- 返回 {1,0,'OK'} / {-1,0,'MUTED'} / {-2,remainMs,'RATE_LIMITED'}
--   ⚠️ remainMs 是真实 PTTL —— 改造前恒返回 0，客户端拿不到冷却剩余（B1）
local now = tonumber(ARGV[1])

local mute = redis.call('GET', KEYS[2])
if mute and tonumber(mute) > now then
    return {-1, 0, 'MUTED'}
end

local interval = tonumber(ARGV[2])
if interval > 0 then
    if redis.call('SET', KEYS[1], '1', 'NX', 'PX', interval) == false then
        local pttl = redis.call('PTTL', KEYS[1])
        if pttl < 0 then pttl = 0 end
        return {-2, pttl, 'RATE_LIMITED'}
    end
end
return {1, 0, 'OK'}
