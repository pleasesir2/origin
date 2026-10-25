-- chat_mid_rebuild.lua —— 频道水位重建（docs/refactor/49 §4.7）
-- KEYS[1] = meta     ARGV[1] = baseline mid     ARGV[2] = metaTtlMs
-- 返回 {created(1=本次重建/0=已存在), mid, epoch}
-- ⚠️ 必须 HSETNX：并发重建下水位只进不退（他人已重建则本次不覆盖）
local created = redis.call('HSETNX', KEYS[1], 'mid', ARGV[1])
if created == 1 then
    redis.call('HINCRBY', KEYS[1], 'epoch', 1)        -- 不存在时从 0 起 ⇒ 首个世代 = 1
    redis.call('HSET', KEYS[1], 'bmid', ARGV[1], 'brt', redis.call('TIME')[1])
end
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))
return {created,
        tonumber(redis.call('HGET', KEYS[1], 'mid')),
        tonumber(redis.call('HGET', KEYS[1], 'epoch') or '1')}
