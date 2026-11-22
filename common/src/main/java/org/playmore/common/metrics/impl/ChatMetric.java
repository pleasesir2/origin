package org.playmore.common.metrics.impl;

import org.playmore.common.metrics.Metric;

/**
 * 聊天域指标（doc/refactor/44 §17.3 —— chat 无状态化观测清单）。
 * <p>
 * 覆盖四条观测主线：发言链路（publish / rejected / duration）、定序（lua / lease）、
 * 扩散（fanout）、game 转发保护（forward duration / timeout —— 任何超时都告警，
 * PlayerActor 是虚拟线程但时间片仍是硬约束，R16）。
 *
 * @author playmore
 */
public enum ChatMetric implements Metric {

    /** 发言处理耗时（tag: kind, result）—— P99 > 30ms 告警 */
    PUBLISH_DURATION("chat.publish.duration"),

    /** 发言量（tag: kind, result） */
    PUBLISH_COUNT("chat.publish.count"),

    /** 发言被拒次数（tag: reason, side=game/chat）—— 拒绝率 > 5% 告警 */
    PUBLISH_REJECTED("chat.publish.rejected"),

    /** 定序耗时（tag: mode=lua/lease）—— P99 > 3ms 告警 */
    SEQUENCE_DURATION("chat.sequence.duration"),

    /** 租约获取结果（tag: result=acquired/fenced/failed）—— fenced 突增告警 */
    LEASE_ACQUIRE("chat.lease.acquire"),

    /** 扩散耗时（tag: mode=broadcast/broadcast_all/unicast_pair）—— P99 > 10ms 告警 */
    FANOUT_DURATION("chat.fanout.duration"),

    /** 扩散目标数（tag: mode）—— 每消息 gRPC 调用数应 ≈ 网关数 */
    FANOUT_TARGETS("chat.fanout.targets"),

    /** 历史拉取耗时（tag: source=local/stream/mongo）—— mongo 占比 > 10% 告警 */
    HISTORY_DURATION("chat.history.duration"),

    /** 本地只读缓存命中（tag: layer=local）—— 命中率 < 50% 告警 */
    CACHE_HIT("chat.cache.hit"),

    /** 归档积压条数（gauge，XLEN chat:arch）—— > 10000 告警 */
    ARCHIVE_LAG("chat.archive.lag"),

    /** 归档降级丢弃（tag: kind）——积压超限时公共频道丢弃条数（私聊永不丢，§7.4-R8） */
    ARCHIVE_DROPPED("chat.archive.dropped"),

    /** 扇出 Lane 队列深度（game 侧有界 Lane 的积压观测，告警阈值见监控配置） */
    FANOUT_QUEUE_DEPTH("chat.fanout.queue.depth"),

    /** 扇出排队等待时延（入队 → 消费开始的耗时） */
    FANOUT_QUEUE_WAIT("chat.fanout.queue.wait"),

    /** 扇出拒绝数（Lane 队列满丢弃——背压保护触发） */
    FANOUT_REJECTED("chat.fanout.rejected"),

    /** 批量合并每批消息数（doc/refactor/46 drain 聚合——P50=1 且 P99 小为无积压；压测时上移即合并生效） */
    FANOUT_BATCH_SIZE("chat.fanout.batch.size"),

    /** game 转发耗时（tag: kind, result）—— P99 > 50ms 告警（保护 PlayerActor） */
    FORWARD_DURATION("chat.game.forward.duration"),

    /** game 转发超时计数 —— 任何非零即告警（R16） */
    FORWARD_TIMEOUT("chat.game.forward.timeout"),

    /** 网关订阅表规模（gauge，tag: ck —— 高基数需采样） */
    SUBSCRIPTION_SIZE("chat.gateway.subscription.size"),

    /** Redis 操作异常（tag: op）—— 任何非零告警 */
    REDIS_ERROR("chat.redis.error"),

    /** 黑名单操作（tag: op=1/2/3/check, result=ok/limit/not_found/bad_param/error/fail_open, side=player/gm/chat） */
    BLOCK_OP("chat.block.op"),

    /** 黑名单判定耗时（tag: source=redis/mongo）—— P99 > 5ms 告警 */
    BLOCK_CHECK_DURATION("chat.block.check.duration"),

    /** 黑名单缓存未命中（tag: owner_bucket）—— 稳态命中率应 > 99%，突增说明 Redis 被驱逐 */
    BLOCK_CACHE_MISS("chat.block.cache.miss"),

    /** 黑名单回源判定结果（tag: result=current/retry/failed；doc/50 §9.5.6/§9.5.9）—— retry/failed 持续非零说明并发写冲突或 Redis 墓碑抖动 */
    BLOCK_CACHE_RELOAD("chat.block.cache.reload"),

    /** Mongo 操作异常（tag: op）—— 任何非零告警 */
    MONGO_ERROR("chat.mongo.error"),

    /** 扇出 Hint 下发数（tag: reason=merged/reorder_timeout）—— 持续非零说明扇出容量不足（doc/49 D1） */
    FANOUT_HINT_SENT("chat.fanout.hint.sent"),

    /** 停机强停丢弃量（tag: kind=queue/reorder/hint；值=条数）—— 每次 stop 与 drain 超时一一对应（doc/50 §7.5） */
    FANOUT_DRAIN_DROPPED("chat.fanout.drain.dropped"),

    /** 热窗口恢复结果（tag: result=owner_restored/wait_hit/skip_non_empty/empty/failed/rejected；doc/50 §10.7）—— owner_restored 突增说明 Redis 全空恢复风暴 */
    HOT_REBUILD_TOTAL("chat.hot.rebuild.total"),

    /** 热窗口恢复耗时（doc/50 §10.7） */
    HOT_REBUILD_DURATION("chat.hot.rebuild.duration"),

    /** 热窗口恢复回填条数 summary（doc/50 §10.7） */
    HOT_REBUILD_ENTRIES("chat.hot.rebuild.entries"),

    /** 热窗口恢复在途规模 gauge（每实例 Mongo 热恢复并发观测，doc/50 §10.7） */
    HOT_REBUILD_INFLIGHT("chat.hot.rebuild.inflight"),

    /** 重排缓冲中的消息数（gauge）—— 稳态应接近 0（doc/49 D2） */
    FANOUT_REORDER_BUFFERED("chat.fanout.reorder.buffered"),

    /** 重排超时（tag: cause=window/overflow）—— 持续非零说明乱序严重或窗口过小（doc/49 D2） */
    FANOUT_REORDER_TIMEOUT("chat.fanout.reorder.timeout"),

    /** 消息在重排缓冲的停留时长 —— P99 应 < reorder.window-ms × 2（doc/49 D2） */
    FANOUT_REORDER_DELAY("chat.fanout.reorder.delay"),

    /** 迟到重复 mid 丢弃数 —— 突增说明上游重投（doc/49 D2） */
    FANOUT_DUPLICATE("chat.fanout.duplicate"),

    /** 停机排空超时次数 —— 非零即复查 lane 容量与 gateway 健康（doc/49 D16） */
    FANOUT_DRAIN_TIMEOUT("chat.fanout.drain.timeout"),

    /** 存活 Lane 线程数（gauge）—— 应恒等于 chat.fanout.lanes（doc/49 D16） */
    FANOUT_LANE_ALIVE("chat.fanout.lane.alive"),

    /** 网关离线清理的索引条目数（doc/49 D3） */
    FANOUT_GATEWAY_CLEANED("chat.fanout.gateway.cleaned"),

    /** 本地水位缓存未命中（tag: layer=local）（doc/49 D9） */
    CACHE_MISS("chat.cache.miss"),

    /** 本地水位缓存条目数（gauge）—— 应 ≤ chat.local-cache.max-size（doc/49 D9） */
    CACHE_LOCAL_SIZE("chat.cache.local.size"),

    /** 频道 mid 重建（tag: result=locked/noop/waited/failed）—— failed 非零即告警（doc/49 D7） */
    MID_REBUILD("chat.mid.rebuild"),

    /** mid 重建耗时 —— P99 > 200ms 说明三源查询过慢（doc/49 D7） */
    MID_REBUILD_DURATION("chat.mid.rebuild.duration"),

    /** 单 cell 归档积压最大值（gauge）—— 暴露热点 cell（doc/49 D6） */
    ARCHIVE_LAG_MAX("chat.archive.lag.max"),

    /** 归档 XACK/XDEL 失败（tag: op）—— 非零即告警（lag 不降的唯一解释）（doc/49 D4） */
    ARCHIVE_ACK_FAILED("chat.archive.ack.failed"),

    /** 归档水位 checkpoint 失败 —— 影响重建精度（有兜底，非致命）（doc/49 D7） */
    ARCHIVE_CHECKPOINT_FAILED("chat.archive.checkpoint.failed"),

    /** 生产侧背压跳过归档（tag: kind）—— 私聊永不出现（doc/49 D5/D15） */
    ARCHIVE_PRODUCE_SKIPPED("chat.archive.produce.skipped"),

    /** 归档重投条数（XAUTOCLAIM 接管）—— 持续非零说明 ACK 链路异常（doc/49 D4） */
    ARCHIVE_REDELIVER("chat.archive.redeliver"),

    /** 会话列表裁剪条数（doc/49 D8） */
    SESSION_TRIMMED("chat.session.trimmed"),

    /** 会话索引 Mongo 重建条数（评审#6：ZSET 丢失后从 chat_msg.pr 反查重建） */
    SESSION_REBUILT("chat.session.rebuilt"),

    /** 归档 poison Entry 隔离数（评审 P2：数字字段损坏等单条隔离为脏数据，不炸整批） */
    ARCHIVE_POISON("chat.archive.poison"),

    /** 已读水位被钳制（tag: reason=negative/above_latest/regress）（doc/49 D10） */
    READ_CLAMPED("chat.read.clamped"),

    /** 黑名单条件更新竞态重试（tag: op）（doc/49 D12） */
    BLOCK_WRITE_CONFLICT("chat.block.write.conflict"),

    /** 黑名单缓存拒绝迟到旧写（tag: op）—— 证明版本裁决在生效（doc/49 D13） */
    BLOCK_CACHE_STALE("chat.block.cache.stale"),

    /** 发言或热历史被转到 cell 主节点（tag: op=publish/history） */
    CELL_FORWARD("chat.cell.forward"),

    /** 本节点当前持有的 cell 数 */
    CELL_OWNED("chat.cell.owned"),

    ;

    private final String metricName;

    ChatMetric(String metricName) {
        this.metricName = metricName;
    }

    @Override
    public String metricName() {
        return metricName;
    }
}
