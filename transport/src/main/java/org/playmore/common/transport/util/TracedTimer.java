package org.playmore.common.transport.util;

import io.vertx.core.Handler;
import org.playmore.common.transport.grpc.tracing.OTelInitializer;
import org.playmore.common.transport.util.TimerDefine.TraceMode;
import org.playmore.common.util.VertxHolder;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 带链路追踪的 Vert.x 定时器统一入口。
 * <p>
 * 所有定时任务（周期 {@code setPeriodic} / 一次性 {@code setDelay}）必须经本类注册，
 * 禁止直接调用 {@code vertx.setPeriodic} / {@code vertx.setTimer}。
 * <p>
 * Vert.x 实例统一取自 {@link VertxHolder#vertx}（部署期必定初始化），调用方无需传入。
 * <p>
 * <b>追踪策略</b>由 {@link TimerDefine} 逐任务声明（Span 预算治理，见文档 §10.1）：
 * <ul>
 *   <li>{@link TraceMode#ROOT_SPAN}（低频关键任务）：每次触发开启 root trace
 *       （OTel 启用时创建 root Span 并同步真实 traceId/spanId 到 MDC），回调内的
 *       出站调用（gRPC 拦截器 / EventBus headers）自动继承该链路；回调结束恢复 MDC，
 *       防止 Vert.x 复用回调线程时上下文串扰；</li>
 *   <li>{@link TraceMode#METRICS_ONLY}（高频 tick / 刷盘类）：不建 Span（Span 量与
 *       触发次数同阶会吃光预算），直接执行回调；未启用 OTel 时所有策略均无链路、
 *       不生成伪 traceId（见文档 §5.3）。</li>
 * </ul>
 * Span 名称统一由 {@link TimerDefine} 提供（{@code timer.world_view.tick} 稳定低基数名），
 * 动态实例 ID（sceneId/roleId）记入 {@code timer.instance_id} 属性，绝不拼入 Span 名。
 * 调用点只需一行：
 * <pre>{@code
 * // 周期（首次延迟 = 间隔）
 * timerId = TracedTimer.setPeriodic(intervalMs, TimerDefine.DataBackupTick, id -> doWork());
 * // 周期（首次延迟 ≠ 间隔：5s 后首次，之后每 60s）
 * timerId = TracedTimer.setPeriodic(5_000, 60_000, TimerDefine.DataBackupTick, id -> doWork());
 * // 带实例 ID（Span 名固定 timer.world_view.tick，sceneId 记入 timer.instance_id 属性）
 * timerId = TracedTimer.setPeriodic(intervalMs, TimerDefine.PlayerFlushDb, roleId, id -> flush());
 * // 一次性延迟
 * timerId = TracedTimer.setDelay(delayMs, TimerDefine.RpcFailbackRetry, id -> retry());
 * // 取消（兼容首次延迟≠间隔场景的 handoff 切换）
 * TracedTimer.cancel(timerId);
 * }</pre>
 *
 * @author playmore
 */
public final class TracedTimer {

    private TracedTimer() {
    }

    /**
     * 「首次延迟≠间隔」周期定时器的切换跟踪表。
     * <p>
     * key = 首次 setTimer 返回的 id；value = 首次回调内注册的 setPeriodic id。
     * 首次触发前表无条目（取消直接取消首次 timerId）；首次触发后写入，{@link #cancel(long)}
     * 据此切换取消真正的周期 id。回调与 cancel 通常在同一 event loop，无竞态。
     */
    private static final ConcurrentHashMap<Long, Long> PERIODIC_HANDOFF = new ConcurrentHashMap<>();

    // ==================== 周期定时器（首次延迟 = 间隔，枚举入口） ====================

    /**
     * 注册带追踪的周期定时器（首次延迟等于间隔）。
     *
     * @param intervalMs 触发间隔（毫秒，首次延迟同此）
     * @param define    Span 枚举（{@link TimerDefine}，含追踪策略）
     * @param handler   周期回调
     * @return 定时器 ID（可用 {@link #cancel(long)} 取消）
     */
    public static long setPeriodic(long intervalMs, TimerDefine define, Handler<Long> handler) {
        return setPeriodic(intervalMs, define, null, handler);
    }

    /**
     * 注册带追踪的周期定时器，动态实例 ID 记入 {@code timer.instance_id} 属性。
     *
     * @param intervalMs 触发间隔（毫秒，首次延迟同此）
     * @param define    Span 枚举（含追踪策略）
     * @param suffix     动态实例 ID（sceneId、roleId、shardIndex 等），null 表示无
     * @param handler   周期回调
     * @return 定时器 ID
     */
    public static long setPeriodic(long intervalMs, TimerDefine define, Object suffix, Handler<Long> handler) {
        return VertxHolder.vertx.setPeriodic(intervalMs, id -> runTraced(define, suffix, id, handler));
    }

    // ==================== 周期定时器（首次延迟 ≠ 间隔，枚举入口） ====================

    /**
     * 注册带追踪的周期定时器，首次延迟与重复间隔分离。
     * <p>
     * Vert.x 原生 {@code setPeriodic(delay, h)} 的 delay 同时充当首次延迟与间隔；本重载用
     * 「setTimer(initialDelay) 首发触发 → 回调内 setPeriodic(interval) 接力」实现两者分离。
     * 首次触发与后续每次触发都各自按 {@link TimerDefine} 策略开启链路。
     *
     * @param initialDelayMs 首次触发延迟（毫秒）
     * @param intervalMs     重复触发间隔（毫秒）
     * @param define         Span 枚举（含追踪策略）
     * @param handler        首次及后续每次触发的回调
     * @return 定时器 ID（首次 setTimer 的 id；请用 {@link #cancel(long)} 取消以兼容 handoff 切换）
     */
    public static long setPeriodic(long initialDelayMs, long intervalMs, TimerDefine define,
                                   Handler<Long> handler) {
        return setPeriodic(initialDelayMs, intervalMs, define, null, handler);
    }

    /**
     * 注册带追踪的周期定时器（首次延迟 ≠ 间隔），动态实例 ID 记入 {@code timer.instance_id} 属性。
     *
     * @param initialDelayMs 首次触发延迟（毫秒）
     * @param intervalMs     重复触发间隔（毫秒）
     * @param define         Span 枚举（含追踪策略）
     * @param suffix         动态实例 ID（sceneId、roleId 等）
     * @param handler        首次及后续每次触发的回调
     * @return 定时器 ID（请用 {@link #cancel(long)} 取消）
     */
    public static long setPeriodic(long initialDelayMs, long intervalMs, TimerDefine define, Object suffix,
                                   Handler<Long> handler) {
        return VertxHolder.vertx.setTimer(initialDelayMs, firstTimerId -> {
            runTraced(define, suffix, firstTimerId, handler);
            long periodicId = VertxHolder.vertx.setPeriodic(intervalMs, id ->
                    runTraced(define, suffix, id, handler));
            PERIODIC_HANDOFF.put(firstTimerId, periodicId);
        });
    }

    // ==================== 一次性延迟定时器（枚举入口） ====================

    /**
     * 注册带追踪的一次性延迟定时器。
     *
     * @param delayMs 延迟（毫秒）
     * @param define  Span 枚举（含追踪策略）
     * @param handler 触发回调
     * @return 定时器 ID
     */
    public static long setDelay(long delayMs, TimerDefine define, Handler<Long> handler) {
        return setDelay(delayMs, define, null, handler);
    }

    /**
     * 注册带追踪的一次性延迟定时器，动态实例 ID 记入 {@code timer.instance_id} 属性。
     *
     * @param delayMs 延迟（毫秒）
     * @param define  Span 枚举（含追踪策略）
     * @param suffix  动态实例 ID
     * @param handler 触发回调
     * @return 定时器 ID
     */
    public static long setDelay(long delayMs, TimerDefine define, Object suffix, Handler<Long> handler) {
        return VertxHolder.vertx.setTimer(delayMs, id -> runTraced(define, suffix, id, handler));
    }

    // ==================== 取消（兼容首次延迟≠间隔的 handoff 切换） ====================

    /**
     * 取消定时器。兼容「首次延迟≠间隔」场景的 id 切换：
     * 首次触发前取消首次 setTimer id；首次触发后自动切换取消真正的 setPeriodic id。
     * 对普通 setPeriodic / setDelay / 裸 setTimer id 同样适用。
     *
     * @param timerId 定时器 ID
     * @return true 表示取消成功（id 有效且已取消）
     */
    public static boolean cancel(long timerId) {
        Long periodicId = PERIODIC_HANDOFF.remove(timerId);
        return VertxHolder.vertx.cancelTimer(Objects.requireNonNullElse(periodicId, timerId));
    }

    // ==================== 策略执行核心 ====================

    /**
     * 按 {@link TimerDefine} 追踪策略执行回调：
     * <ul>
     *   <li>{@link TraceMode#ROOT_SPAN}：开 root trace（实例 ID 记入属性）后执行；</li>
     *   <li>{@link TraceMode#METRICS_ONLY}：直接执行（不建 Span）。</li>
     * </ul>
     */
    private static void runTraced(TimerDefine define, Object suffix, Long id, Handler<Long> handler) {
        if (define.traceMode() == TraceMode.ROOT_SPAN) {
            try (OTelInitializer.TraceScope ignored = OTelInitializer.beginRootTrace(
                    define.toString(), TimerDefine.INSTANCE_ID_ATTRIBUTE, suffix)) {
                handler.handle(id);
            }
        } else {
            handler.handle(id);
        }
    }
}
