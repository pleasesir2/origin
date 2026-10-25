package org.playmore.suspension.bootstrap;

/**
 * 挂起类型位图常量（FR-006）。
 * <p>
 * 同时作为 {@link ScopeState#pendingType} 的取值：0 表示未设置。
 * 位图分类保持粗粒度，Future / 锁 / I/O 的细分交由诊断模式或 JFR 完成。
 *
 * @author playmore
 */
public final class SuspendTypes {

    /** 无限期 park（Future 等待、锁、同步器、阻塞 I/O 等最终路径） */
    public static final int PARK = 1;

    /** 定时 park（LockSupport.parkNanos / parkUntil 等） */
    public static final int TIMED_PARK = 1 << 1;

    /** Thread.sleep */
    public static final int SLEEP = 1 << 2;

    /** 无法从 carrier 卸载而转为 carrier 阻塞（pinning） */
    public static final int PINNED_OR_CARRIER_BLOCK = 1 << 3;

    /** 无法低成本归类的挂起（如 Thread.yield 调度让出） */
    public static final int UNKNOWN = 1 << 4;

    private SuspendTypes() {
    }

    /**
     * 将位图转换为可读字符串，仅允许在作用域结束后的汇总路径调用（禁止热路径调用）。
     */
    public static String toString(int bits) {
        if (bits == 0) {
            return "NONE";
        }
        StringBuilder sb = new StringBuilder(64);
        append(sb, bits, PARK, "PARK");
        append(sb, bits, TIMED_PARK, "TIMED_PARK");
        append(sb, bits, SLEEP, "SLEEP");
        append(sb, bits, PINNED_OR_CARRIER_BLOCK, "PINNED_OR_CARRIER_BLOCK");
        append(sb, bits, UNKNOWN, "UNKNOWN");
        return sb.toString();
    }

    private static void append(StringBuilder sb, int bits, int bit, String name) {
        if ((bits & bit) == 0) {
            return;
        }
        if (!sb.isEmpty()) {
            sb.append('|');
        }
        sb.append(name);
    }
}
