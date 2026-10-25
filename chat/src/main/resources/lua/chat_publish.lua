-- chat_publish.lua v2 —— 写路径（docs/refactor/49 §4.5/§4.6/§4.7）
-- ⚠️ 单 slot 契约：KEYS 全部带同一 cell hash tag {cN}（ChatKeys 保证）；
--    兜底禁言/限流已移出到 chat_guard.lua（role slot），本脚本不再触达 role 域 key。
--
-- KEYS[1] = meta    chat:{cN}:ch:<ck>:m
-- KEYS[2] = stream  chat:{cN}:ch:<ck>:s
-- KEYS[3] = idem    chat:{cN}:idem:<roleId>:<clientMsgId | u+uid>
-- KEYS[4] = arch    chat:{cN}:arch
--
-- ARGV[1]  = now(ms)        ARGV[2]  = hotSize(XADD MAXLEN ~)
-- ARGV[3]  = metaTtlMs      ARGV[4]  = roleId
-- ARGV[5]  = content        ARGV[6]  = msgType
-- ARGV[7]  = extraJson      ARGV[8]  = idemTtlMs
-- ARGV[9]  = ck(canonical)  ARGV[10] = uid(snowflake)
-- ARGV[11] = side(私聊 1/2；0=非私聊)
-- ARGV[12] = senderName     ARGV[13] = portrait     ARGV[14] = frame
-- ARGV[15] = archiveFlag('1'=投递；'0'=跳过：不归档频道 或 生产开关关)
-- ARGV[16] = archMaxLen(0=不限；生产侧背压上限)
-- ARGV[17] = isPrivate('1'=私聊，永不因背压跳过归档)
-- ARGV[18] = leaseToken('' = 无租约，默认逐条模式)
-- ARGV[19] = presetMid(租约模式的本地预扣号)
--
-- 返回 {status, mid, tag, epoch, archived}
--   { 1, mid,    'OK',           epoch, '1'|'0'|'skip' }  成功
--   { 0, oldMid, 'DUP',          epoch, '0' }             幂等命中（重投）
--   {-3, 0,      'FENCED',       0,     '0' }             租约 fencing 失败
--   {-4, 0,      'NEED_REBUILD', 0,     '0' }             meta 缺失 ⇒ 调用方重建后重试

local now = tonumber(ARGV[1])

-- ① 幂等（客户端重投可能落到任意 chat 实例，不可省）
local dup = redis.call('GET', KEYS[3])
if dup then
    local ep = tonumber(redis.call('HGET', KEYS[1], 'epoch') or '0')
    return {0, tonumber(dup), 'DUP', ep, '0'}
end

-- ② meta 存在性（mid 恢复闭环）：mid 缺失（TTL 过期/驱逐/主从切换/新频道）
--    ⇒ 交由 ChatMidRepairService 以「checkpoint / stream / cold 三源取 max + gap」重建后重试；
--      绝不在此裸 HINCRBY（那会让 mid 从 1 重新编号）
if redis.call('HEXISTS', KEYS[1], 'mid') == 0 then
    return {-4, 0, 'NEED_REBUILD', 0, '0'}
end

-- ③ 定序（唯一定序点，房间内严格单调）
local mid
if ARGV[18] ~= '' then
    if redis.call('HGET', KEYS[1], 'lease') ~= ARGV[18] then
        return {-3, 0, 'FENCED', 0, '0'}
    end
    mid = tonumber(ARGV[19])
    if mid <= tonumber(redis.call('HGET', KEYS[1], 'mid')) then
        return {-3, 0, 'FENCED', 0, '0'}      -- 预扣号已被超越：拒写（水位只进不退）
    end
    redis.call('HSET', KEYS[1], 'mid', mid)
else
    mid = redis.call('HINCRBY', KEYS[1], 'mid', 1)
end
local epoch = tonumber(redis.call('HGET', KEYS[1], 'epoch') or '1')

-- ④ meta 摘要 / 首次创建时间 / 私聊双方昵称快照 / TTL
redis.call('HSET', KEYS[1], 'lts', now, 'lc', string.sub(ARGV[5], 1, 40))
redis.call('HSETNX', KEYS[1], 'cts', now)
if tonumber(ARGV[11]) > 0 then
    local s = ARGV[11]
    redis.call('HSET', KEYS[1], 'n' .. s, ARGV[12], 'p' .. s, ARGV[13], 'f' .. s, ARGV[14])
end
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[3]))

-- ⑤ 热态 Stream（近似裁剪 O(1)）；ep 随消息落盘，便于事后分辨重编号区间
redis.call('XADD', KEYS[2], 'MAXLEN', '~', ARGV[2], '*',
        'mid', mid, 'r', ARGV[4], 'rn', ARGV[12], 'c', ARGV[5], 't', ARGV[6],
        'e', ARGV[7], 'ts', ARGV[1], 'u', ARGV[10], 'ep', epoch)
redis.call('PEXPIRE', KEYS[2], tonumber(ARGV[3]))

-- ⑥ 归档投递（至少一次）+ 生产侧背压
--    archiveFlag='0'：不归档频道（SYSTEM）或生产总开关关闭（D5）
--    背压：非私聊在 XLEN > archMaxLen 时跳过（私聊永不丢，R8）
local archived = '0'
if ARGV[15] == '1' then
    local skip = false
    local maxLen = tonumber(ARGV[16])
    if maxLen > 0 and ARGV[17] ~= '1' then
        if redis.call('XLEN', KEYS[4]) > maxLen then
            skip = true
        end
    end
    if skip then
        archived = 'skip'
    else
        redis.call('XADD', KEYS[4], '*', 'ck', ARGV[9], 'mid', mid, 'u', ARGV[10],
                'r', ARGV[4], 'rn', ARGV[12], 'c', ARGV[5], 't', ARGV[6],
                'ts', ARGV[1], 'e', ARGV[7], 'ep', epoch)
        archived = '1'
    end
end

-- ⑦ 幂等占位
redis.call('SET', KEYS[3], mid, 'PX', tonumber(ARGV[8]))
return {1, mid, 'OK', epoch, archived}
