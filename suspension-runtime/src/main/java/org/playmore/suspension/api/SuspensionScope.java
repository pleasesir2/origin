package org.playmore.suspension.api;

import lombok.Getter;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.suspension.bootstrap.ScopeRegistry;
import org.playmore.suspension.bootstrap.ScopeState;
import org.playmore.suspension.internal.SuspensionReporter;

import java.util.Set;

/**
 * 检测业务作用域（FR-003/FR-004/FR-005）。
 * <p>
 * 由目标方法进入到退出形成执行区间，与当前虚拟线程绑定，支持嵌套。
 * 推荐使用 try-with-resources 保证可靠清理：
 * <pre>
 * try (SuspensionScope scope = SuspensionScope.open("PlayerActor.handleCommand")) {
 *     return executeCommand(command);
 * } finally 语义由 close() 保证：嵌套传播、线程本地清理、异步汇总
 * </pre>
 * <p>
 * <b>性能约束</b>：
 * <ul>
 *   <li>检测关闭或未采样时返回 NOOP 单例，不创建作用域对象、不写线程本地状态（FR-008/NFR-PERF-001）；</li>
 *   <li>存在活动父作用域时子作用域直接继承采样决策（FR-008）；</li>
 *   <li>结果字段读取（hasSuspended 等）只是原始字段访问，可同步调用。</li>
 * </ul>
 * <b>使用约束</b>：结果仅用于诊断与约束验证，不得驱动核心业务分支（§5）。
 *
 * @author playmore
 */
public final class SuspensionScope implements AutoCloseable {

    private static final Logger log = LogManager.getLogger(SuspensionScope.class);

    /**
     * 未采样/已禁用时的共享空作用域（避免每次调用分配）
     */
    private static final SuspensionScope NOOP = new SuspensionScope();

    private ScopeState state;
    private final String logicName;
    /**
     * -- GETTER --
     *  是否为 @NonSuspending 约束作用域
     */
    @Getter
    private final boolean nonSuspending;
    /**
     * true 时 close() 在完成传播/清理/上报后，若本次执行发生过挂起，
     * 抛出 {@link SuspensionViolationException}（框架内置 fail-fast）
     */
    private final boolean failFast;
    /**
     * false 表示只读视图（来自 current()），close() 不生效
     */
    private final boolean owned;
    private boolean closed;

    /**
     * NOOP 单例
     */
    private SuspensionScope() {
        this.state = null;
        this.logicName = null;
        this.nonSuspending = false;
        this.failFast = false;
        this.owned = false;
    }

    private SuspensionScope(ScopeState state, String logicName, boolean nonSuspending, boolean owned) {
        this(state, logicName, nonSuspending, false, owned);
    }

    private SuspensionScope(ScopeState state, String logicName, boolean nonSuspending,
                            boolean failFast, boolean owned) {
        this.state = state;
        this.logicName = logicName;
        this.nonSuspending = nonSuspending;
        this.failFast = failFast;
        this.owned = owned;
    }

    // ==================== 开启作用域 ====================

    /**
     * 开启检测作用域（按配置采样）。
     *
     * @param logicName 逻辑名称（有界基数常量，如 "PlayerActor.handleCommand"）
     */
    public static SuspensionScope open(String logicName) {
        return open(logicName, -1, false);
    }

    /**
     * 开启检测作用域（显式采样率，&lt;0 走配置链）。注解接入层使用。
     */
    public static SuspensionScope open(String logicName, double explicitSampleRate) {
        return open(logicName, explicitSampleRate, false);
    }

    /**
     * 开启 @NonSuspending 约束作用域（默认全量采样，可配置）。
     * 实际发生挂起时输出采样告警和指标（FR-007）。
     */
    public static SuspensionScope openNonSuspending(String logicName) {
        return open(logicName, -1, true);
    }

    /**
     * 开启严格模式约束作用域（框架内置 fail-fast）。
     * <p>
     * 与 {@link #openNonSuspending(String)} 相同的采样与违规上报语义，
     * 区别是 {@link #close()} 在完成传播/清理/上报后，若本次执行发生过挂起，
     * 自动抛出 {@link SuspensionViolationException} 中止业务逻辑——
     * 业务无需手写 {@code throwIfSuspended()}：
     * <pre>
     * try (SuspensionScope scope = SuspensionScope.openStrict("PlayerActor.update")) {
     *     doWork();
     * }   // 挂起则 close() 自动抛 SuspensionViolationException
     * </pre>
     * 业务自身抛出的异常优先：若 doWork() 已抛出异常，
     * 违规异常只会作为 suppressed 附加，不会掩盖业务异常。
     * 未采样/已禁用的 NOOP 作用域永远不会抛出。
     */
    public static SuspensionScope openStrict(String logicName) {
        if (!SuspensionDetector.isDetectionActive()) {
            return NOOP;
        }
        ScopeState parent = ScopeRegistry.current();
        if (parent == null
                && !SuspensionDetector.sampler().shouldSample(
                        logicName, SuspensionDetector.nonSuspendingSampleRate())) {
            return NOOP;
        }
        ScopeState state = new ScopeState(parent);
        enableStackCaptureIfConfigured(state);
        ScopeRegistry.set(state);
        return new SuspensionScope(state, logicName, true, true, true);
    }

    /**
     * 测试专用：绕过采样与开关直接开启作用域（需 Agent 已激活才能观测到挂起）。
     */
    public static SuspensionScope openForTest(String logicName) {
        ScopeState parent = ScopeRegistry.current();
        ScopeState state = new ScopeState(parent);
        ScopeRegistry.set(state);
        return new SuspensionScope(state, logicName, false, true);
    }

    /**
     * 测试专用：绕过采样与开关直接开启严格模式作用域。
     */
    public static SuspensionScope openStrictForTest(String logicName) {
        ScopeState parent = ScopeRegistry.current();
        ScopeState state = new ScopeState(parent);
        state.captureStack = true;
        ScopeRegistry.set(state);
        return new SuspensionScope(state, logicName, true, true, true);
    }

    private static SuspensionScope open(String logicName, double explicitRate, boolean nonSuspending) {
        if (!SuspensionDetector.isDetectionActive()) {
            return NOOP;
        }
        ScopeState parent = ScopeRegistry.current();
        if (parent == null) {
            double rate = explicitRate;
            if (nonSuspending && rate < 0) {
                rate = SuspensionDetector.nonSuspendingSampleRate();
            }
            if (!SuspensionDetector.sampler().shouldSample(logicName, rate)) {
                return NOOP;
            }
        }
        // 父作用域存在 → 继承采样决策（FR-008 一致性）
        ScopeState state = new ScopeState(parent);
        if (nonSuspending) {
            enableStackCaptureIfConfigured(state);
        }
        ScopeRegistry.set(state);
        return new SuspensionScope(state, logicName, nonSuspending, true);
    }

    /**
     * 违规作用域的挂起点堆栈开关（受配置 {@code violation-stack-enabled} 控制，默认开）。
     * 普通检测作用域不调用本方法。父作用域已开启时保持继承。
     */
    private static void enableStackCaptureIfConfigured(ScopeState state) {
        state.captureStack = (state.parent != null && state.parent.captureStack)
                || SuspensionDetector.nonSuspendingStackEnabled();
    }

    /**
     * 查询当前线程最内层活动作用域（只读视图，close 无效）（FR-003）。
     */
    public static SuspensionScope current() {
        ScopeState state = ScopeRegistry.current();
        return state == null ? NOOP : new SuspensionScope(state, null, false, false);
    }

    // ==================== 同步结果查询（FR-004） ====================

    /**
     * 本次执行是否发生过虚拟线程挂起
     */
    public boolean hasSuspended() {
        ScopeState s = state;
        return s != null && s.suspended;
    }

    /**
     * 挂起次数（饱和计数）
     */
    public int suspendCount() {
        ScopeState s = state;
        return s == null ? 0 : s.suspendCount;
    }

    /**
     * 挂起类型位图
     */
    public int suspendTypeBits() {
        ScopeState s = state;
        return s == null ? 0 : s.suspendTypeBits;
    }

    /**
     * 挂起类型集合视图（非热路径，允许分配）
     */
    public Set<SuspendType> suspendTypes() {
        return SuspendType.fromBits(suspendTypeBits());
    }

    /**
     * 首次挂起的 System.nanoTime()，0 表示未发生
     */
    public long firstSuspendNanos() {
        ScopeState s = state;
        return s == null ? 0 : s.firstSuspendNanos;
    }

    /**
     * 逻辑名称
     */
    public String logicName() {
        return logicName;
    }

    /**
     * 当前是否为未采样/已禁用的空作用域
     */
    public boolean isNoop() {
        return state == null;
    }

    /**
     * fail-fast：若本次执行发生过虚拟线程挂起，抛出 {@link SuspensionViolationException}
     * 中止业务逻辑（异常沿正常业务栈传播，不影响 JDK 虚拟线程状态机）。
     * <p>
     * 典型用法（@NonSuspending 语义的运行时硬约束）：
     * <pre>
     * try (SuspensionScope scope = SuspensionScope.openNonSuspending("PlayerActor.update")) {
     *     doWork();
     *     scope.throwIfSuspended();   // 挂起则中止本次指令，由调用方决定重试/拒绝/告警
     * }
     * </pre>
     * 未采样/已禁用的 NOOP 作用域永远不会抛出。
     */
    public void throwIfSuspended() {
        if (hasSuspended()) {
            throw new SuspensionViolationException(result());
        }
    }

    /**
     * 读取当前结果快照（同步，FR-004；不依赖 JFR 异步回调）。
     */
    public SuspensionSummary result() {
        ScopeState s = state;
        if (s == null) {
            return new SuspensionSummary(logicName, false, 0, 0, 0, nonSuspending);
        }
        return new SuspensionSummary(logicName, s.suspended, s.suspendCount,
                s.suspendTypeBits, s.firstSuspendNanos, nonSuspending, s.suspendStack);
    }

    // ==================== 关闭（FR-005 嵌套传播与清理） ====================

    /**
     * 关闭作用域：挂起结果向父传播；最外层关闭后彻底清理线程本地状态；
     * 摘要异步汇总（有界队列，满则丢弃）。
     * <p>
     * 严格模式（{@link #openStrict(String)} / {@code @NonSuspending(failFast=true)}）：
     * 上述清理与上报全部完成后，若本次执行发生过挂起，抛出
     * {@link SuspensionViolationException}。上报先于抛出，违规指标/日志不丢失；
     * try-with-resources 场景下业务异常优先，本异常仅作为 suppressed 附加。
     */
    @Override
    public void close() {
        ScopeState s = state;
        if (!owned || s == null || closed) {
            return;
        }
        closed = true;
        state = null;
        try {
            unlink(s);
            propagate(s);
        } catch (Throwable t) {
            // §10：检测模块异常不得导致业务请求失败
            log.warn("关闭检测作用域异常（已忽略）: {}", t.toString());
        }
        if (!s.suspended && !nonSuspending && !failFast) {
            // 普通 @DetectSuspension 干净执行不需要上报，避免纯浪费的 Summary 分配
            return;
        }
        SuspensionSummary summary = new SuspensionSummary(
                logicName, s.suspended, s.suspendCount, s.suspendTypeBits,
                s.firstSuspendNanos, nonSuspending, s.suspendStack);
        SuspensionReporter.publish(summary);
        if (failFast && s.suspended) {
            throw new SuspensionViolationException(summary);
        }
    }

    /**
     * 将作用域从当前线程的作用域链上摘除。
     * 正常路径：当前最内层即本作用域，直接弹出；
     * 防御路径（业务乱序关闭）：沿链查找并摘除，保证不泄漏、不污染后续请求（FR-005）。
     */
    private static void unlink(ScopeState s) {
        ScopeState current = ScopeRegistry.current();
        if (current == s) {
            ScopeRegistry.set(s.parent);
            return;
        }
        ScopeState cursor = current;
        while (cursor != null && cursor.parent != s) {
            cursor = cursor.parent;
        }
        if (cursor != null) {
            cursor.parent = s.parent;
            log.warn("检测到作用域乱序关闭，已防御性摘除: logic={}", "see-chain");
        }
        // 未找到说明已被摘除，无需处理
    }

    /**
     * 内层挂起结果向外层传播（FR-005）。
     */
    private static void propagate(ScopeState s) {
        ScopeState parent = s.parent;
        if (parent == null || !s.suspended) {
            return;
        }
        parent.suspended = true;
        parent.suspendCount = saturatingAdd(parent.suspendCount, s.suspendCount);
        parent.suspendTypeBits |= s.suspendTypeBits;
        if (parent.firstSuspendNanos == 0L) {
            parent.firstSuspendNanos = s.firstSuspendNanos;
        }
        if (parent.suspendStack == null) {
            parent.suspendStack = s.suspendStack;
        }
    }

    private static int saturatingAdd(int a, int b) {
        int r = a + b;
        return r < 0 ? Integer.MAX_VALUE : r;
    }
}
