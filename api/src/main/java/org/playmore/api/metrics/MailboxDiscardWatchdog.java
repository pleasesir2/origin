package org.playmore.api.metrics;

import io.vertx.core.Vertx;
import lombok.extern.log4j.Log4j2;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ActorMetric;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * EventBus 消费者邮箱溢出丢弃看门狗 —— 把 Vert.x 内核的「静默丢弃」变成「有声告警」。
 * <p>
 * <b>背景</b>：{@code BaseVerticle} 为每个消费者设置了 {@code maxBufferedMessages}
 * （Vert.x 官方背压）。Actor 单线程处理不过来时，超出缓冲上限的新消息会被 Vert.x
 * <b>直接丢弃且不提供任何回调</b>（丢弃点在 vertx-core 的 Inbox 内部）。
 * <p>
 * <b>可观测性来源</b>：vertx-micrometer-metrics 在 4.5.x 提供了 {@code vertx.eventbus.discarded}
 * 计数器（Inbox 丢弃时内核自动递增，无业务埋点成本）。本看门狗周期采样该计数器：
 * <ul>
 *   <li>增量 &gt; 0 → 立即 {@code log.error}（含增量与累计值）+ 记录
 *       {@link ActorMetric#MAILBOX_DISCARDED}（供 Prometheus 告警规则订阅）；</li>
 *   <li>首次采样只建立基线，不告警（避免进程启动时基线噪音）；</li>
 *   <li>指标未启用（metrics.enabled=false）或计数器尚未注册（首个 handler 注册前）时静默空转。</li>
 * </ul>
 * <b>定位丢弃源</b>：配合 {@code VertxMetricsBootstrap} 启用的 {@code Label.EB_ADDRESS}
 * （经 Match 别名收敛基数），{@code vertx.eventbus.discarded{address=...}} 可直接定位
 * 到丢弃发生的归并入口（player_event / map_event / view_event / db_event 等）。
 * <p>
 * <b>处置建议</b>（人工）：邮箱溢出 = Actor 处理速率持续低于投递速率 → 先看
 * {@code actor.message.slow} 定位慢消息，再评估调大 {@code vertx.mailbox.<Verticle>}
 * 或削峰（降级/合并）上游投递。
 * <p>
 * <b>线程模型</b>：周期任务跑在 Vert.x 内部计时线程上，仅做注册中心读取与计数，微秒级。
 *
 * @author playmore
 */
@Log4j2
public final class MailboxDiscardWatchdog {

    /** vertx-micrometer-metrics 官方内核指标名（Inbox 溢出丢弃计数，side 标签区分 local/remote）。 */
    static final String VERTX_EB_DISCARDED = "vertx.eventbus.discarded";

    /** 采样周期（毫秒）。 */
    private static final long DEFAULT_INTERVAL_MS = 5_000L;

    /** 上次采样的累计丢弃数（-1 表示尚未建立基线）。 */
    private static volatile long lastTotal = -1L;

    private MailboxDiscardWatchdog() {
    }

    /**
     * 启动看门狗（幂等：重复调用只启动一个周期任务）。
     * <p>必须在 Vert.x 实例创建后调用（ServerBootstrap Step 4 之后）。
     *
     * @param vertx Vert.x 实例
     * @return 定时器 ID
     */
    public static synchronized long start(Vertx vertx) {
        long intervalMs = Math.max(1_000L, AppConfig.getLong("metrics.mailbox-watchdog.interval-ms", DEFAULT_INTERVAL_MS));
        long timerId = vertx.setPeriodic(intervalMs, id -> {
            try {
                sample();
            } catch (Throwable t) {
                // 看门狗自身故障绝不允许外抛（跑在计时线程上会污染其他周期任务）
                log.debug("邮箱丢弃采样异常: {}", t.getMessage());
            }
        });
        log.info("MailboxDiscardWatchdog 已启动, intervalMs={}, metric={}", intervalMs, VERTX_EB_DISCARDED);
        return timerId;
    }

    /**
     * 采样一次（包私有供单测直接驱动，不依赖真实计时器）。
     */
    static void sample() {
        long total = sumDiscarded(MetricsManager.globalRegistry());
        if (total < 0) {
            // 计数器尚未注册（还没有任何 EventBus handler / 指标未启用）——保持/建立基线后返回
            lastTotal = -1L;
            return;
        }
        if (lastTotal < 0) {
            lastTotal = total;
            return;
        }
        long delta = total - lastTotal;
        if (delta > 0) {
            lastTotal = total;
            MetricsManager.increment(ActorMetric.MAILBOX_DISCARDED, delta);
            log.error("⚠️ EventBus 消费者邮箱溢出丢弃消息: interval内丢弃 {} 条, 累计 {} 条。"
                            + "丢弃发生在 Actor 处理速率低于投递速率时（Vert.x Inbox 静默丢弃），"
                            + "定位: vertx.eventbus.discarded{address=...} 按地址归因；"
                            + "处置: 检查 actor.message.slow 慢消息 / 调整 vertx.mailbox.* 容量 / 上游削峰",
                    delta, total);
        } else {
            lastTotal = total;
        }
    }

    /**
     * 汇总注册中心内所有 {@code vertx.eventbus.discarded} 计数器（可能因 side 标签存在多条）。
     *
     * @return 累计丢弃总数；计数器不存在时返回 -1
     */
    private static long sumDiscarded(MeterRegistry registry) {
        if (registry == null) {
            return -1L;
        }
        long total = 0L;
        boolean found = false;
        for (Counter counter : registry.find(VERTX_EB_DISCARDED).counters()) {
            total += (long) counter.count();
            found = true;
        }
        return found ? total : -1L;
    }
}
