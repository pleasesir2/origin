package org.playmore.suspension.internal;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Metrics;
import org.playmore.suspension.api.SuspendType;
import org.playmore.suspension.api.SuspensionSummary;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 检测指标（FR-010）。
 * <p>
 * 直写 Micrometer {@code globalRegistry}（与 common 模块 MetricsManager 同一注册表）。
 * 指标句柄按有界逻辑名缓存：消费路径只做 Map 查询 + Counter.increment，
 * 不会为每个事件重复创建 Counter.Builder / Tags / Meter.Id。
 * <p>
 * 队列满的 dropped 指标使用预注册 Counter，业务线程降级路径为无分配增量，
 * 避免诊断队列过载时因指标注册进一步放大压力。
 * <p>
 * <b>标签约束</b>：禁止 roleId / traceId / Java 线程 ID / 请求 ID / 完整异常消息；
 * {@code logic} 必须是有界基数的代码常量。
 *
 * @author playmore
 */
public final class SuspensionMetrics {

    public static final String SCOPE_TOTAL = "virtual_thread.suspension.scope.total";
    public static final String EVENT_TOTAL = "virtual_thread.suspension.event.total";
    public static final String AGENT_COMPATIBLE = "virtual_thread.suspension.agent.compatible";
    public static final String SCOPE_DROPPED_TOTAL = "virtual_thread.suspension.scope.dropped.total";
    public static final String PINNED_TOTAL = "virtual_thread.pinned.total";
    public static final String NON_SUSPENDING_VIOLATION = "virtual_thread.non_suspending.violation";

    private static final String UNKNOWN_TAG = "unknown";
    private static final int MAX_LOGIC_METERS = 4096;
    private static final SuspendType[] SUSPEND_TYPES = SuspendType.values();

    private static final ConcurrentMap<String, LogicMeters> LOGIC_METERS = new ConcurrentHashMap<>();
    private static final ConcurrentMap<String, Counter> PINNED_METERS = new ConcurrentHashMap<>();

    /** 业务线程可能调用：必须预注册、无动态标签/Builder 分配 */
    private static final Counter DROPPED_QUEUE_FULL =
            counter(SCOPE_DROPPED_TOTAL, "reason", "queue_full");
    private static final Counter DROPPED_DEGRADED =
            counter(SCOPE_DROPPED_TOTAL, "reason", "degraded");
    private static final Counter DROPPED_OTHER =
            counter(SCOPE_DROPPED_TOTAL, "reason", "other");

    private SuspensionMetrics() {
    }

    /**
     * 记录一次作用域结果。result 取值：suspended / clean / violation（有界）。
     */
    public static void recordScope(SuspensionSummary summary) {
        try {
            LogicMeters meters = meters(logicTag(summary));
            if (summary.isViolation()) {
                meters.violation.increment();
            } else if (summary.hasSuspended()) {
                meters.suspended.increment();
            } else {
                meters.clean.increment();
            }

            if (summary.hasSuspended()) {
                int bits = summary.suspendTypeBits();
                for (SuspendType type : SUSPEND_TYPES) {
                    if ((bits & type.bit()) != 0) {
                        meters.eventByType[type.ordinal()].increment();
                    }
                }
            }
        } catch (Throwable t) {
            SuspensionReporter.onMetricsError(t);
        }
    }

    /**
     * @NonSuspending 违规指标（FR-007）。
     */
    public static void recordViolation(SuspensionSummary summary) {
        try {
            meters(logicTag(summary)).nonSuspendingViolation.increment();
        } catch (Throwable t) {
            SuspensionReporter.onMetricsError(t);
        }
    }

    /**
     * 诊断数据被丢弃。已知 reason 走预注册句柄，过载路径无分配。
     */
    public static void recordDropped(String reason) {
        try {
            Counter meter = switch (reason) {
                case "queue_full" -> DROPPED_QUEUE_FULL;
                case "degraded" -> DROPPED_DEGRADED;
                default -> DROPPED_OTHER;
            };
            meter.increment();
        } catch (Throwable t) {
            SuspensionReporter.onMetricsError(t);
        }
    }

    /**
     * JFR VirtualThreadPinned 事件计数（service 基数受配置约束并缓存）。
     */
    public static void recordPinned(String serviceName) {
        try {
            String service = sanitize(serviceName);
            PINNED_METERS.computeIfAbsent(service,
                    key -> counter(PINNED_TOTAL, "service", key)).increment();
        } catch (Throwable t) {
            SuspensionReporter.onMetricsError(t);
        }
    }

    /**
     * 注册 Agent 兼容性 Gauge（0/1），注册一次。
     */
    public static void registerAgentCompatibleGauge(AtomicInteger holder) {
        try {
            Gauge.builder(AGENT_COMPATIBLE, holder, AtomicInteger::get)
                    .description("virtual thread suspension agent compatibility (1=compatible)")
                    .register(Metrics.globalRegistry);
        } catch (Throwable t) {
            SuspensionReporter.onMetricsError(t);
        }
    }

    private static LogicMeters meters(String logic) {
        if (LOGIC_METERS.size() >= MAX_LOGIC_METERS && !LOGIC_METERS.containsKey(logic)) {
            logic = UNKNOWN_TAG;
        }
        return LOGIC_METERS.computeIfAbsent(logic, LogicMeters::new);
    }

    private static Counter counter(String name, String... tags) {
        return Counter.builder(name).tags(tags).register(Metrics.globalRegistry);
    }

    private static String logicTag(SuspensionSummary summary) {
        return sanitize(summary.logicName());
    }

    private static String sanitize(String value) {
        return value == null || value.isBlank() ? UNKNOWN_TAG : value;
    }

    /**
     * 单逻辑名的全部 Counter 句柄；仅首次出现该逻辑时构建一次。
     */
    private static final class LogicMeters {
        final Counter clean;
        final Counter suspended;
        final Counter violation;
        final Counter nonSuspendingViolation;
        final Counter[] eventByType;

        LogicMeters(String logic) {
            this.clean = counter(SCOPE_TOTAL, "logic", logic, "result", "clean");
            this.suspended = counter(SCOPE_TOTAL, "logic", logic, "result", "suspended");
            this.violation = counter(SCOPE_TOTAL, "logic", logic, "result", "violation");
            this.nonSuspendingViolation = counter(NON_SUSPENDING_VIOLATION, "logic", logic);
            this.eventByType = new Counter[SUSPEND_TYPES.length];
            for (SuspendType type : SUSPEND_TYPES) {
                eventByType[type.ordinal()] = counter(
                        EVENT_TOTAL, "logic", logic, "type", type.name());
            }
        }
    }
}
