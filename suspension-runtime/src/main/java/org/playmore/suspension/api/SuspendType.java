package org.playmore.suspension.api;

import org.playmore.suspension.bootstrap.SuspendTypes;

import java.util.EnumSet;
import java.util.Set;

/**
 * 挂起类型（FR-006），与 bootstrap 位图一一对应。
 *
 * @author playmore
 */
public enum SuspendType {

    /** 无限期 park（Future 等待、锁、同步器、阻塞 I/O 等最终路径） */
    PARK(SuspendTypes.PARK),

    /** 定时 park（LockSupport.parkNanos / parkUntil 等） */
    TIMED_PARK(SuspendTypes.TIMED_PARK),

    /** Thread.sleep */
    SLEEP(SuspendTypes.SLEEP),

    /** 无法卸载而转为 carrier 阻塞（pinning） */
    PINNED_OR_CARRIER_BLOCK(SuspendTypes.PINNED_OR_CARRIER_BLOCK),

    /** 无法低成本归类的挂起（如 Thread.yield） */
    UNKNOWN(SuspendTypes.UNKNOWN);

    private final int bit;

    SuspendType(int bit) {
        this.bit = bit;
    }

    public int bit() {
        return bit;
    }

    /**
     * 位图 -> 类型集合视图（非热路径，允许分配）。
     */
    public static Set<SuspendType> fromBits(int bits) {
        EnumSet<SuspendType> result = EnumSet.noneOf(SuspendType.class);
        for (SuspendType type : values()) {
            if ((bits & type.bit) != 0) {
                result.add(type);
            }
        }
        return result;
    }
}
