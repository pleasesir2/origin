package org.playmore.common.transport.util;

/**
 * 全项目定时器 Span 名称与追踪策略定义（统一枚举，禁止散落字符串）。
 * <p>
 * 所有经 {@link TracedTimer} 注册的定时任务必须使用本枚举：
 * <ul>
 *   <li><b>Span 策略</b>（{@link TraceMode}，Span 预算治理，见
 *       doc/refactor/opentelemetry-tracing-unification-plan.md §10.1）：
 *     <ul>
 *       <li>{@link TraceMode#ROOT_SPAN}：低频关键任务（备份、热更对账、熔断广播等），
 *           每次触发创建 root Span；</li>
 *       <li>{@link TraceMode#METRICS_ONLY}：高频 tick / 刷盘类（玩家存档、
 *           微批 flush 等），默认<b>不建 Span</b>（Span 量与触发次数同阶，会吃光预算；
 *           耗时与频次走 Micrometer 指标观测）。</li>
 *     </ul>
 *   </li>
 *   <li><b>Span 名稳定化</b>（文档 §10.2）：枚举名产出固定低基数名
 *       {@code timer.player_flush_db}；动态 ID（roleId/shardIndex）<b>只进
 *       {@code timer.instance_id} 属性</b>，绝不拼入 Span 名（高基数名会撑爆后端）；</li>
 *   <li>新增定时任务必须先在此登记枚举值并标注策略，再调用 {@code TracedTimer}。</li>
 * </ul>
 *
 * @author playmore
 */
public enum TimerDefine {

    /**
     * 玩家内存数据周期落盘指标（PlayerMemoryMetrics，高频）
     */
    PlayerMemoryFlush(TraceMode.METRICS_ONLY),
    /**
     * 玩家脏数据周期存档（PlayerActor，高频，按 roleId 区分）
     */
    PlayerFlushDb(TraceMode.METRICS_ONLY),
    /**
     * 全量数据备份 tick（DataBackupComponent，低频关键）
     */
    DataBackupTick(TraceMode.ROOT_SPAN),
    /**
     * RPC 健康状态机半开窗扫描（HealthChecker，高频）
     */
    RpcHealthHalfOpen(TraceMode.METRICS_ONLY),
    /**
     * Token 池周期补充（TokenPoolComponent，高频）
     */
    TokenRefill(TraceMode.METRICS_ONLY),
    /**
     * 熔断状态周期广播（CircuitSyncComponent，关键事件）
     */
    CircuitSyncBroadcast(TraceMode.ROOT_SPAN),
    /**
     * Java 热更补丁对账循环（HotfixReconcilerComponent，低频关键）
     */
    HotfixReconcile(TraceMode.ROOT_SPAN),
    /**
     * Disruptor 定时事件调度器（TimerThread，高频，按调度器名区分）
     */
    DisruptorTimer(TraceMode.METRICS_ONLY),
    /**
     * Mongo 高频存档微批周期 flush（MongoDbActor，高频，按分片区分）
     */
    MongoBulkFlush(TraceMode.METRICS_ONLY),
    /**
     * Chat 数据周期 flush（旧 ChatDataActor 刷盘；随无状态化退役，保留枚举值防历史 Span 名漂移）
     */
    ChatDataFlush(TraceMode.METRICS_ONLY),
    /**
     * Chat 归档消费主循环（ChatArchiveActor：chat:arch Stream XREADGROUP 微批，高频，
     * docs/refactor/44 §7.4）
     */
    ChatArchiveConsume(TraceMode.METRICS_ONLY),
    /**
     * RPC Failback 异步重试（ClusterInvoker，关键重试事件）
     */
    RpcFailbackRetry(TraceMode.ROOT_SPAN),
    /**
     * WebSocket 连接确认消息超时检查（VertxWebSocketServerComponent，高频）
     */
    WsConnectConfirm(TraceMode.METRICS_ONLY),
    /**
     * WebSocket 心跳空闲超时检查（VertxWebSocketServerComponent，高频）
     */
    WsIdleCheck(TraceMode.METRICS_ONLY),
    /**
     * 网关离线分片下线通知（GatewayOfflineNotifier，doc/refactor/49 D3：分片限流单次定时器）
     */
    GatewayOfflineNotify(TraceMode.METRICS_ONLY),
    /**
     * 锁 header 传播缓存周期清扫（高频、无业务语义，不建 Span 也不记入口指标）
     */
    LockHeaderSweep(TraceMode.NONE),
    /**
     * 玩家未确认增量回写 Mongo（DataBackupComponent，数秒一次，不建 Span）
     */
    BackupReplay(TraceMode.METRICS_ONLY),
    ;

    /**
     * 定时器追踪策略
     *
     * @see TracedTimer
     */
    public enum TraceMode {
        /**
         * 低频关键任务：每次触发创建 root Span（回调内出站调用继承链路）
         */
        ROOT_SPAN,
        /**
         * 高频 tick / 刷盘类：不建 Span，仅指标观测（Span 预算治理默认策略）
         */
        METRICS_ONLY,
        /**
         * 无 Span、无入口级追踪（PermitInbox sweep 等纯维护 tick）
         */
        NONE,
    }

    /**
     * 实例 ID 属性键（roleId/shardIndex 等动态后缀统一记入此属性，不拼 Span 名）
     */
    public static final String INSTANCE_ID_ATTRIBUTE = "timer.instance_id";

    private final TraceMode traceMode;

    TimerDefine(TraceMode traceMode) {
        this.traceMode = traceMode;
    }

    TimerDefine() {
        this(TraceMode.ROOT_SPAN);
    }

    /**
     * 追踪策略（ROOT_SPAN 建链路；METRICS_ONLY 只走指标）
     */
    public TraceMode traceMode() {
        return traceMode;
    }

    /**
     * Span 名称：枚举名 PascalCase → snake_case，产出稳定低基数名
     * {@code timer.player_flush_db}（动态实例 ID 记 {@code timer.instance_id} 属性）。
     *
     * @return span 名称
     */
    @Override
    public String toString() {
        return "timer." + name().replaceAll("([a-z0-9])([A-Z])", "$1_$2").toLowerCase();
    }
}
