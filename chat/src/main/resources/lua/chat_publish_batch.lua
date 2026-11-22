-- chat_publish_batch.lua —— 同一频道的多条发言一次 RTT
-- 单 slot：KEYS 全部带同一 cell hash tag {cN}。
--
-- KEYS[1] = meta
-- KEYS[2] = stream
-- KEYS[3] = arch
-- KEYS[4] = fence   chat:{cN}:fence
-- KEYS[5..4+N] = 每条消息的幂等 key
--
-- ARGV[1]  = N
-- ARGV[2]  = now(ms)          ARGV[3]  = hotSize
-- ARGV[4]  = metaTtlMs        ARGV[5]  = idemTtlMs
-- ARGV[6]  = ck               ARGV[7]  = archiveFlag
-- ARGV[8]  = archMaxLen       ARGV[9]  = isPrivate
-- ARGV[10] = fenceToken（空 = 不校验围栏）
-- 其后每条 9 个参数：roleId, content, msgType, extra, uid, side, name, portrait, frame
--
-- 整批失败：{-3} 围栏不符；{-4} meta 缺 mid（调用方重建后重试）
-- 成功：每条 3 个数 {status, mid, archived}
--   status 1=写入 0=幂等命中
--   archived 1=已投递 0=未投递 2=背压跳过

local n = tonumber(ARGV[1])
local fence = ARGV[10]
if fence ~= '' then
    local cur = redis.call('GET', KEYS[4])
    if cur ~= fence then
        return {-3}
    end
end
if redis.call('HEXISTS', KEYS[1], 'mid') == 0 then
    return {-4}
end

local now = ARGV[2]
local hotSize = ARGV[3]
local metaTtl = tonumber(ARGV[4])
local idemTtl = tonumber(ARGV[5])
local ck = ARGV[6]
local archiveFlag = ARGV[7]
local archMax = tonumber(ARGV[8])
local isPrivate = ARGV[9]

local skipArchive = false
if archiveFlag == '1' and isPrivate ~= '1' and archMax > 0 then
    if redis.call('XLEN', KEYS[3]) > archMax then
        skipArchive = true
    end
end

local epoch = tonumber(redis.call('HGET', KEYS[1], 'epoch') or '1')
local out = {}
local stride = 9
local base = 10
for i = 1, n do
    local o = base + (i - 1) * stride
    local idemKey = KEYS[4 + i]
    local dup = redis.call('GET', idemKey)
    if dup then
        out[#out + 1] = 0
        out[#out + 1] = tonumber(dup)
        out[#out + 1] = 0
    else
        local roleId = ARGV[o + 1]
        local content = ARGV[o + 2]
        local msgType = ARGV[o + 3]
        local extra = ARGV[o + 4]
        local uid = ARGV[o + 5]
        local side = tonumber(ARGV[o + 6])
        local name = ARGV[o + 7]
        local portrait = ARGV[o + 8]
        local frame = ARGV[o + 9]
        local mid = redis.call('HINCRBY', KEYS[1], 'mid', 1)
        redis.call('HSET', KEYS[1], 'lts', now, 'lc', string.sub(content, 1, 40))
        redis.call('HSETNX', KEYS[1], 'cts', now)
        if side > 0 then
            local s = tostring(side)
            redis.call('HSET', KEYS[1], 'n' .. s, name, 'p' .. s, portrait, 'f' .. s, frame)
        end
        redis.call('XADD', KEYS[2], 'MAXLEN', '~', hotSize, '*',
                'mid', mid, 'r', roleId, 'rn', name, 'c', content, 't', msgType,
                'e', extra, 'ts', now, 'u', uid, 'ep', epoch)
        local archived = 0
        if archiveFlag == '1' then
            if skipArchive then
                archived = 2
            else
                redis.call('XADD', KEYS[3], '*', 'ck', ck, 'mid', mid, 'u', uid,
                        'r', roleId, 'rn', name, 'c', content, 't', msgType,
                        'ts', now, 'e', extra, 'ep', epoch)
                archived = 1
            end
        end
        redis.call('SET', idemKey, mid, 'PX', idemTtl)
        out[#out + 1] = 1
        out[#out + 1] = mid
        out[#out + 1] = archived
    end
end
redis.call('PEXPIRE', KEYS[1], metaTtl)
redis.call('PEXPIRE', KEYS[2], metaTtl)
return out
