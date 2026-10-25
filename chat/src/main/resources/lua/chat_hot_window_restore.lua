-- chat_hot_window_restore.lua —— 热窗口原子回填（doc/50 §10.3）
-- Redis 全空/Stream 丢失后的按需恢复：Mongo 查询发生在持锁网络阶段，期间可能有新消息
-- publish 先进入 Stream；为避免「新消息先入 Stream、旧消息用 XADD * 追加到尾部」破坏
-- 顺序，条件检查与批量写必须在 Redis 单线程内原子完成。
--
-- ⚠️ 单 slot 契约：KEYS 均带同一 cell hash tag {cN}（ChatKeys 保证）。
--
-- KEYS[1] = stream    chat:{cN}:ch:<ck>:s
-- KEYS[2] = lock      chat:{cN}:hotrebuild:<ck>
--
-- ARGV[1]  = lock token（GET 校验锁所有权，非持有者 ABORT_NOT_OWNER）
-- ARGV[2]  = stream TTL 毫秒（与 meta 同语义：频道保留期）
-- ARGV[3]  = XTRIM MAXLEN 上限（ChannelKind.hotSize，封顶防超发）
-- ARGV[4]  = 条目数 N
-- ARGV[5..] = 每条 9 个字段连续排布：mid, u, r, rn, c, t, e, ts, ep
--             （与 chat_publish.lua 的 XADD 字段完全一致；调用方按 mid 升序传入）
--
-- 返回（整数）：
--   >= 1        = restoredCount（成功回填条数；调用方解锁）
--    0          = SKIP_NON_EMPTY（Stream 已非空——等待期间有新消息 publish；调用方解锁）
--   -1          = ABORT_NOT_OWNER（锁已过期/被接管；调用方不得再触碰 Stream）
--
-- 不做：不写 archive Stream（历史已归档过）、不创建 idem key、不降 meta.mid（doc/50 §10.2）。

-- ① 锁所有权（持锁者才允许回填；TTL 过期被他者接管时立即放弃）
if redis.call('GET', KEYS[2]) ~= ARGV[1] then
    return -1
end

-- ② 空流判定：Stream 非空（新消息已进）则不回填——旧窗口用 XADD * 追加会污染顺序
if redis.call('XLEN', KEYS[1]) ~= 0 then
    return 0
end

-- ③ 按 mid 升序 XADD（ARGV 每条 9 字段；XADD * 顺序入队 = 升序）
local n = tonumber(ARGV[4])
for i = 0, n - 1 do
    local base = 5 + i * 9
    redis.call('XADD', KEYS[1], '*',
            'mid', ARGV[base], 'u', ARGV[base + 1],
            'r', ARGV[base + 2], 'rn', ARGV[base + 3],
            'c', ARGV[base + 4], 't', ARGV[base + 5],
            'e', ARGV[base + 6], 'ts', ARGV[base + 7],
            'ep', ARGV[base + 8])
end

-- ④ 封顶裁剪 + TTL（与 publish 路径同语义）
if n > 0 then
    redis.call('XTRIM', KEYS[1], 'MAXLEN', '~', tonumber(ARGV[3]))
    redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))
end
return n
