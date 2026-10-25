package org.playmore.suspension.bootstrap;

/**
 * 虚拟线程挂起钩子：由 suspension-agent 插入到经过验证的 Java 25
 * {@code java.lang.VirtualThread} 挂起路径中（目标方法见 Agent 侧
 * {@code VirtualThreadTransformer}）。
 * <p>
 * <b>热路径约束（§8）：</b>本类方法只允许：
 * <ol>
 *   <li>读取全局 enabled 标志（静态字段，JIT 可内联/消除）；</li>
 *   <li>一次线程本地读取（{@link ScopeRegistry#current()}）；</li>
 *   <li>空值判断；</li>
 *   <li>布尔值、整数计数、位图等原始类型写入。</li>
 * </ol>
 * 禁止：日志、调用栈采集、对象创建、字符串拼接、全局锁、全局 Map、IO、JFR 事件。
 * <p>
 * <b>唯一受控例外：</b>{@link #captureSuspendPoint}——仅 {@code @NonSuspending}/严格模式作用域
 * （挂起即违规）在“首次可采集的挂起”时构造一个 {@link SuspendPoint} 带出挂起点堆栈，
 * 每个作用域至多一次；普通作用域与未挂起路径不受影响。
 * <p>
 * <b>可靠性（§10）：</b>所有方法不得抛出任何异常；计数采用饱和策略；
 * 所有钩子均为栈平衡插入（不需要重算字节码栈帧）。
 * <p>
 * <b>分类语义（已针对 Temurin 25.0.3+9 核实字节码）：</b>
 * <ul>
 *   <li>{@code park()/parkNanos(long)/sleepNanos(long)} 入口压入类型、出口弹出；</li>
 *   <li>{@code yieldContinuation()} 内 {@code Continuation.yield} 返回 true 时
 *       （虚拟线程真实经历“卸载 -> 恢复”）提交一次挂起事件，分类取类型栈栈底（外层优先，
 *       因为 sleepNanos 内部会嵌套调用 parkNanos）；</li>
 *   <li>{@code parkOnCarrierThread(boolean,long)} 入口提交 pinning/carrier 阻塞事件。</li>
 * </ul>
 *
 * @author playmore
 */
public final class SuspensionHook {

    /**
     * 全局检测开关（FR-013 动态降级 / NFR-PERF-001 关闭态）。
     * <p>
     * false 时所有钩子在一次静态字段读取后直接返回，不产生任何线程本地写入。
     * 默认 true：Agent 完成插桩即生效；运行时模块可通过 {@link #setEnabled(boolean)} 降级关闭。
     */
    private static volatile boolean enabled = true;

    private SuspensionHook() {
    }

    public static boolean isEnabled() {
        return enabled;
    }

    public static void setEnabled(boolean value) {
        enabled = value;
    }

    // ==================== 等待类型栈（park/parkNanos/sleepNanos 入口/出口） ====================

    /**
     * 进入等待路径：压入挂起类型。
     *
     * @param typeBit {@link SuspendTypes} 中的位值（PARK / TIMED_PARK / SLEEP）
     */
    public static void enterWait(int typeBit) {
        if (!enabled) {
            return;
        }
        ScopeState state = ScopeRegistry.current();
        if (state == null) {
            return;
        }
        state.pendingTypeStack = (state.pendingTypeStack << 4) | typeBit;
    }

    /**
     * 退出等待路径：弹出类型，与 {@link #enterWait(int)} 严格配对。
     */
    public static void exitWait() {
        if (!enabled) {
            return;
        }
        ScopeState state = ScopeRegistry.current();
        if (state == null) {
            return;
        }
        state.pendingTypeStack >>>= 4;
    }

    // ==================== 挂起事件提交 ====================

    /**
     * {@code Continuation.yield(VTHREAD_SCOPE)} 返回后调用。
     * <p>
     * 返回 true 表示当前虚拟线程真实经历了“卸载 -> 恢复”完整周期
     * （线程终止路径不经过此处；pinned 时 yield 返回 false，不会误报）。
     *
     * @param resumed Continuation.yield 的返回值
     */
    public static void onYieldResume(boolean resumed) {
        if (!resumed || !enabled) {
            return;
        }
        ScopeState state = ScopeRegistry.current();
        if (state == null) {
            return;
        }
        int type = bottomType(state.pendingTypeStack);
        markSuspended(state, type);
        captureSuspendPoint(state, type);
    }

    /**
     * {@code parkOnCarrierThread(boolean,long)} 入口调用：
     * 虚拟线程无法从 carrier 卸载（pinned），转为占用 carrier 阻塞（FR-006）。
     */
    public static void onCarrierBlock() {
        if (!enabled) {
            return;
        }
        ScopeState state = ScopeRegistry.current();
        if (state == null) {
            return;
        }
        markSuspended(state, SuspendTypes.PINNED_OR_CARRIER_BLOCK);
        captureSuspendPoint(state, SuspendTypes.PINNED_OR_CARRIER_BLOCK);
    }

    /**
     * {@code VirtualThread.afterYield()} 正常出口调用（monitor enter / Object.wait 专用）。
     * <p>
     * 插桩代码传入 afterYield 入口读取并保存在局部变量中的原始 state：
     * BLOCKING(12) / WAITING(15) / TIMED_WAITING(17)。不读取 JDK 私有字段，
     * 也不受后续 notify/unblock 状态迁移竞态影响。park/sleep/yield 状态直接跳过。
     * <p>
     * 快速路径：开关检查 → 整数状态分发 → 活动作用域 CHM O(1) 查询。
     *
     * @param vthread   刚卸载并完成状态迁移的虚拟线程
     * @param stateCode afterYield 入口保存的原始 VirtualThread.state
     */
    public static void onAfterYield(Thread vthread, int stateCode) {
        if (!enabled) {
            return;
        }
        int typeBit = switch (stateCode) {
            case 12, 15 -> SuspendTypes.PARK;
            case 17 -> SuspendTypes.TIMED_PARK;
            default -> 0;
        };
        if (typeBit == 0) {
            return;
        }
        try {
            ScopeState state = ScopeRegistry.activeScope(vthread);
            if (state != null) {
                markSuspended(state, typeBit);
            }
        } catch (Throwable ignored) {
            // carrier 调度路径禁止传播检测异常
        }
    }

    /**
     * 读取类型栈栈底（外层等待优先）。栈为空的调用方负责传 UNKNOWN。
     */
    private static int bottomType(int stack) {
        if (stack == 0) {
            return SuspendTypes.UNKNOWN;
        }
        int type = stack & 0xF;
        while ((stack >>>= 4) != 0) {
            type = stack & 0xF;
        }
        return type;
    }

    /**
     * 在挂起的虚拟线程自身上采集挂起点堆栈（热路径“禁止采集调用栈”的唯一受控例外）。
     * <p>
     * 只在以下条件<b>同时</b>满足时分配一次对象，其余路径仅一次 boolean 读取：
     * <ol>
     *   <li>作用域开启了采集（仅 {@code @NonSuspending}/严格模式，即“挂起即违规”的作用域）；</li>
     *   <li>该作用域尚未采到堆栈（每个作用域至多采一次）。</li>
     * </ol>
     * 只能在虚拟线程自身上下文调用（{@link #onYieldResume}/{@link #onCarrierBlock}）；
     * {@link #onAfterYield} 运行在 carrier 上、虚拟线程栈已冻结，采到的只会是调度器栈，故不采。
     * 采集失败（如 OOM）静默忽略，保持“钩子不得抛出”的约束。
     */
    private static void captureSuspendPoint(ScopeState state, int typeBit) {
        if (!state.captureStack || state.suspendStack != null) {
            return;
        }
        try {
            state.suspendStack = new SuspendPoint(typeBit);
        } catch (Throwable ignored) {
            // 诊断信息丢失可接受；禁止传播到 VirtualThread 调度路径
        }
    }

    /**
     * 热路径唯一的状态更新逻辑：布尔 + 饱和计数 + 位图 + 首次时间戳。
     */
    private static void markSuspended(ScopeState state, int typeBit) {
        state.suspended = true;
        int count = state.suspendCount;
        state.suspendCount = count == Integer.MAX_VALUE ? count : count + 1;
        state.suspendTypeBits |= typeBit;
        if (state.firstSuspendNanos == 0L) {
            state.firstSuspendNanos = System.nanoTime();
        }
    }
}
