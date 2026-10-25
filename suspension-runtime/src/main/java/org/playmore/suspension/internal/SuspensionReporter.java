package org.playmore.suspension.internal;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.suspension.api.SuspensionDetector;
import org.playmore.suspension.api.SuspensionSummary;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 异步汇总上报器（§19.9 / FR-009 / FR-013）。
 * <p>
 * 作用域关闭后由业务线程 {@code offer} 摘要，消费守护线程统一做指标与限频日志。
 * 队列有界：已满时丢弃诊断数据并计数（{@code virtual_thread.suspension.scope.dropped.total}），
 * 绝不反向阻塞业务虚拟线程。
 * <p>
 * <b>自动降级（FR-013）</b>：消费端（指标/日志系统）连续异常超过阈值时，
 * 自动关闭检测（{@code SuspensionDetector.disable}），不影响业务。
 *
 * @author playmore
 */
public final class SuspensionReporter {

    private static final Logger log = LogManager.getLogger(SuspensionReporter.class);

    /**
     * 违规告警无挂起点堆栈时的说明：避免读日志的人误以为“漏打了”。
     */
    private static final String NO_STACK_HINT =
            ", suspendStack=无（monitor 竞争/Object.wait 经 carrier 侧卸载无法采集，或 violation-stack-enabled=false）";

    private static final AtomicBoolean STARTED = new AtomicBoolean();
    private static final AtomicInteger metricsErrors = new AtomicInteger();

    private static volatile BlockingQueue<Object> queue;
    private static volatile Thread worker;
    private static volatile boolean running;
    private static volatile SuspensionConfig config;
    private static volatile RateLimitedLogger violationLogger;
    private static volatile RateLimitedLogger pinnedLogger;

    private SuspensionReporter() {
    }

    /**
     * 启动消费线程（幂等）。
     */
    public static synchronized void start(SuspensionConfig cfg) {
        if (!STARTED.compareAndSet(false, true)) {
            return;
        }
        config = cfg;
        queue = new ArrayBlockingQueue<>(Math.max(64, cfg.reporterQueueCapacity()));
        violationLogger = new RateLimitedLogger(SuspensionReporter.class,
                cfg.nonSuspendingViolationLogIntervalSeconds());
        pinnedLogger = new RateLimitedLogger(JfrPinnedMonitor.class, 60);
        running = true;
        worker = new Thread(SuspensionReporter::consumeLoop, "suspension-reporter");
        worker.setDaemon(true);
        worker.start();
    }

    /**
     * 停止消费线程（测试与关闭流程使用）。
     */
    public static synchronized void shutdown() {
        running = false;
        Thread t = worker;
        if (t != null) {
            t.interrupt();
            worker = null;
        }
        STARTED.set(false);
    }

    /**
     * 发布作用域摘要（业务线程调用，必须足够轻：一次过滤 + 一次 offer）。
     * 未挂起且非 @NonSuspending 作用域直接丢弃，不创建对象之外的任何开销。
     */
    public static void publish(SuspensionSummary summary) {
        if (summary == null) {
            return;
        }
        if (!summary.hasSuspended() && !summary.nonSuspending()) {
            return;
        }
        offer(summary);
    }

    /**
     * 发布 JFR pinning 事件（JFR 回调线程调用，禁止慢速 IO）。
     */
    public static void publishPinned(PinnedEvent event) {
        offer(event);
    }

    private static void offer(Object item) {
        BlockingQueue<Object> q = queue;
        if (q == null) {
            return;
        }
        if (!q.offer(item)) {
            SuspensionMetrics.recordDropped("queue_full");
        }
    }

    // ==================== 消费循环 ====================

    private static void consumeLoop() {
        BlockingQueue<Object> q = queue;
        while (running) {
            try {
                Object item = q.poll(1, TimeUnit.SECONDS);
                if (item == null) {
                    continue;
                }
                dispatch(item);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Throwable t) {
                onConsumerError(t);
            }
        }
    }

    private static void dispatch(Object item) {
        if (item instanceof SuspensionSummary summary) {
            SuspensionMetrics.recordScope(summary);
            if (summary.isViolation()) {
                handleViolation(summary);
            }
        } else if (item instanceof PinnedEvent(String serviceName, String threadName, long durationNanos)) {
            SuspensionMetrics.recordPinned(serviceName);
            pinnedLogger.warn("virtual_thread.pinned", () ->
                    "检测到 VirtualThreadPinned: service=" + serviceName
                            + ", durationMs=" + durationNanos / 1_000_000
                            + ", thread=" + threadName);
        }
    }

    /**
     * @NonSuspending 违规：指标 + 限频告警（FR-007 / §19.5）。
     */
    private static void handleViolation(SuspensionSummary summary) {
        SuspensionConfig cfg = config;
        if (cfg == null) {
            return;
        }
        if (cfg.nonSuspendingViolationMetricEnabled()) {
            SuspensionMetrics.recordViolation(summary);
        }
        if (cfg.nonSuspendingViolationLogEnabled()) {
            String logic = summary.logicName() == null ? "unknown" : summary.logicName();
            // 挂起点堆栈在挂起瞬间由虚拟线程自身采集；本线程是 reporter 守护线程，
            // 绝不能在此处现采（只会得到 reporter 自己的栈）
            Throwable suspendStack = summary.suspendStack();
            violationLogger.warn(logic, () ->
                    "NonSuspending 逻辑发生虚拟线程挂起: logic=" + logic
                            + ", suspendTypes=" + summary.suspendTypes()
                            + ", suspendCount=" + summary.suspendCount()
                            + (suspendStack == null ? NO_STACK_HINT : ""), suspendStack);
        }
    }

    // ==================== 错误处理与自动降级 ====================

    /**
     * 指标系统异常（§10：指标不可用不得影响检测逻辑）。
     */
    static void onMetricsError(Throwable t) {
        int errors = metricsErrors.incrementAndGet();
        SuspensionConfig cfg = config;
        int threshold = cfg == null ? 32 : cfg.maxReporterErrors();
        if (errors == threshold) {
            log.error("检测指标系统连续异常 {} 次，触发自动降级（FR-013），关闭检测", errors, t);
            SuspensionDetector.disable("metrics系统连续异常");
        }
    }

    private static void onConsumerError(Throwable t) {
        int errors = metricsErrors.incrementAndGet();
        SuspensionConfig cfg = config;
        int threshold = cfg == null ? 32 : cfg.maxReporterErrors();
        if (errors >= threshold) {
            log.error("检测上报消费端连续异常 {} 次，触发自动降级（FR-013），关闭检测", errors, t);
            SuspensionDetector.disable("上报消费端连续异常");
        } else {
            log.warn("检测上报消费异常（已忽略，不影响业务）: {}", t.toString());
        }
    }

    /**
     * 测试用：当前队列积压量
     */
    static int backlog() {
        BlockingQueue<Object> q = queue;
        return q == null ? 0 : q.size();
    }

    /**
     * JFR pinning 事件载体（最小字段，JFR 回调内构造后入队）。
     */
    public record PinnedEvent(String serviceName, String threadName, long durationNanos) {
    }
}
