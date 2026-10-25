package org.playmore.suspension.api;

import org.playmore.suspension.bootstrap.SuspendTypes;

import java.util.Set;

/**
 * 单次作用域执行的挂起检测结果（FR-004 同步结果 / §19.9 异步汇总载体）。
 * <p>
 * 不可变对象，仅在作用域关闭或业务显式调用 {@code SuspensionScope.result()} 时创建，
 * 挂起热路径不创建本对象。
 * <p>
 * <b>使用约束</b>：结果仅用于诊断与约束验证，不得作为事务提交、
 * 并发控制或核心业务分支依据（§5 非目标）。
 *
 * @author playmore
 */
public final class SuspensionSummary {

    private final String logicName;
    private final boolean suspended;
    private final int suspendCount;
    private final int suspendTypeBits;
    private final long firstSuspendNanos;
    private final boolean nonSuspending;
    private final Throwable suspendStack;

    public SuspensionSummary(String logicName, boolean suspended, int suspendCount,
                             int suspendTypeBits, long firstSuspendNanos, boolean nonSuspending) {
        this(logicName, suspended, suspendCount, suspendTypeBits, firstSuspendNanos, nonSuspending, null);
    }

    public SuspensionSummary(String logicName, boolean suspended, int suspendCount,
                             int suspendTypeBits, long firstSuspendNanos, boolean nonSuspending,
                             Throwable suspendStack) {
        this.logicName = logicName;
        this.suspended = suspended;
        this.suspendCount = suspendCount;
        this.suspendTypeBits = suspendTypeBits;
        this.firstSuspendNanos = firstSuspendNanos;
        this.nonSuspending = nonSuspending;
        this.suspendStack = suspendStack;
    }

    /** 逻辑名称（可能为 null，表示匿名作用域） */
    public String logicName() {
        return logicName;
    }

    /** 本次执行是否发生过虚拟线程挂起 */
    public boolean hasSuspended() {
        return suspended;
    }

    /** 挂起次数（饱和计数） */
    public int suspendCount() {
        return suspendCount;
    }

    /** 挂起类型位图 */
    public int suspendTypeBits() {
        return suspendTypeBits;
    }

    /** 挂起类型集合视图 */
    public Set<SuspendType> suspendTypes() {
        return SuspendType.fromBits(suspendTypeBits);
    }

    /** 首次挂起的 System.nanoTime()，0 表示未发生 */
    public long firstSuspendNanos() {
        return firstSuspendNanos;
    }

    /** 是否为 @NonSuspending 约束作用域 */
    public boolean nonSuspending() {
        return nonSuspending;
    }

    /**
     * 首个可采集的挂起点堆栈（仅用于打印/作为 cause，不代表错误）。
     * <p>
     * 为 null 的情形：作用域不是 @NonSuspending/严格模式、堆栈采集开关关闭、
     * 或挂起走 carrier 侧卸载路径（monitor 竞争 / Object.wait，虚拟线程栈已冻结无法采集）。
     */
    public Throwable suspendStack() {
        return suspendStack;
    }

    /** 是否违反 @NonSuspending 约束（标记禁止挂起但实际发生） */
    public boolean isViolation() {
        return nonSuspending && suspended;
    }

    @Override
    public String toString() {
        return "SuspensionSummary{logic=" + logicName
                + ", suspended=" + suspended
                + ", count=" + suspendCount
                + ", types=" + SuspendTypes.toString(suspendTypeBits)
                + ", nonSuspending=" + nonSuspending + '}';
    }
}
