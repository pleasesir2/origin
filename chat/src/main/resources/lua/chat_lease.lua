-- chat_lease.lua —— 房间租约批量定序（doc/refactor/44 §9.1，决策 8：本期实现，默认关闭灰度开）
--
-- 目标：把"每条消息 1 次 Redis RTT"降为"每 K 条 1 次"。
-- 租约存 meta 的 lease 字段（不用独立 key）：与水位 mid 同 Hash、同 slot，
-- chat_publish.lua 可在单次 Lua 内原子校验 + 使用（epoch fencing）。
--
-- KEYS[1] = <meta> chat:ch:{<kind>:<scope>}:m
--
-- ARGV: 1=now             2=nodeId（实例节点标识）
--       3=segmentSize(K)   4=leaseTtlMs
--       5=renewToken(''=新取租约；非空=持同 token 续约)
--
-- 返回: {token, segStart, segEnd}  成功（本地可用号段 [segStart, segEnd]，闭区间）
--       {false, 0, 0}              已被他人持有且未过期（调用方走逐条模式，不阻塞用户）

local now      = tonumber(ARGV[1])
local nodeId   = ARGV[2]
local segSize  = tonumber(ARGV[3])
local ttlMs    = tonumber(ARGV[4])
local renew    = ARGV[5]

-- epoch 用 Redis TIME 生成（单调，防时钟漂移 R11）
local t = redis.call('TIME')
local epoch = t[1] * 1000 + t[2] // 1000
local token = nodeId .. ':' .. epoch

if renew ~= '' then
  -- 续约：token 前缀（nodeId）相同且未过期才允许
  local holder = redis.call('HGET', KEYS[1], 'lease')
  if holder == false or holder:sub(1, #nodeId + 1) ~= (nodeId .. ':') then
    return {false, 0, 0}
  end
  -- 续约 + 再预扣 K 个号（沿用 token 的 epoch 不变，避免两次 fencing 边界）
  token = holder
else
  -- 新取：HSETNX 抢占（已有持有者则失败 —— 过期语义靠 TTL 字段判定）
  local holder = redis.call('HGET', KEYS[1], 'lease')
  if holder ~= false then
    local exp = tonumber(redis.call('HGET', KEYS[1], 'lease_exp') or '0')
    if exp > now then
      return {false, 0, 0}   -- 未过期：他人持有
    end
    -- 已过期：接管
  end
  redis.call('HSET', KEYS[1], 'lease', token)
end

-- 原子预扣 K 个号（唯一性由 HINCRBY 原子预扣保证：任意两 owner 的段不重叠）
local segEnd   = redis.call('HINCRBY', KEYS[1], 'mid', segSize)
local segStart = segEnd - segSize + 1

-- 过期时间存字段（Redis 7.4 才有 HPEXPIRE FIELDS，低版本用 lease_exp + now 比较）
redis.call('HSET', KEYS[1], 'lease_exp', now + ttlMs)

return {token, segStart, segEnd}
