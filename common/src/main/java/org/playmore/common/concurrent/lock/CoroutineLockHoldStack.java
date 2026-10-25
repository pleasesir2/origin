package org.playmore.common.concurrent.lock;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * per-lineage hold 栈（docs/refactor/53 §3.4，doc/54 §5.4 改造）：
 * 存储真实 {@link AbstractCoroutineLockHold} 引用，承担升级检测 / 泄漏兜底 / 死锁诊断。
 * <p>
 * 任务边界语义（doc/54 §5.4）：进入时 {@link #mark()} 记水位，结束时
 * {@link #forceCloseFrom(int, AbstractCoroutineLockHold.CloseCause)} 只清扫本任务新增的
 * {@code OPEN} Hold；{@code SUSPENDED}（升级挂起读层）由升级句柄统一接管恢复，
 * 外层任务资产不被误伤。
 */
public final class CoroutineLockHoldStack {

    private static final int INITIAL = 8;

    private AbstractCoroutineLockHold[] holds = new AbstractCoroutineLockHold[INITIAL];
    private StackTraceElement[][] acquireSites;
    private int size;
    private final AtomicInteger nonLifoCloses = new AtomicInteger();

    public int size() {
        return size;
    }

    public boolean isEmpty() {
        return size == 0;
    }

    /** 任务边界水位：本任务开始前的栈深（doc/54 §5.4）。 */
    public int mark() {
        return size;
    }

    void push(AbstractCoroutineLockHold hold, boolean captureStack) {
        if (size == holds.length) {
            grow();
        }
        holds[size] = hold;
        if (captureStack) {
            if (acquireSites == null) {
                acquireSites = new StackTraceElement[holds.length][];
            }
            acquireSites[size] = Thread.currentThread().getStackTrace();
        }
        size++;
    }

    /** 正常 close 释放：从栈中移除该 Hold。 */
    void remove(AbstractCoroutineLockHold hold) {
        for (int i = size - 1; i >= 0; i--) {
            if (holds[i] == hold) {
                removeAt(i);
                return;
            }
        }
    }

    /** 降级转移：旧写 Hold（已 TRANSFERRED）原位替换为新读 Hold。 */
    void replace(AbstractCoroutineLockHold oldHold, AbstractCoroutineLockHold newHold) {
        for (int i = size - 1; i >= 0; i--) {
            if (holds[i] == oldHold) {
                if (acquireSites != null && acquireSites[i] != null && i < holds.length) {
                    acquireSites[i] = null;
                }
                holds[i] = newHold;
                return;
            }
        }
    }

    /**
     * 升级：挂起 {@code entry} 的 {@code layers} 个真实读 Hold——从栈中移除并置
     * {@code SUSPENDED}。返回按原栈内相对顺序（栈底 → 栈顶）排列的被挂起数组。
     */
    AbstractCoroutineLockHold[] suspendReadsOf(LockEntry entry, int layers) {
        AbstractCoroutineLockHold[] suspended = new AbstractCoroutineLockHold[layers];
        int found = 0;
        for (int i = size - 1; i >= 0 && found < layers; i--) {
            AbstractCoroutineLockHold hold = holds[i];
            if (hold.boundEntry() == entry && !hold.mode().isWrite()) {
                hold.suspendForUpgrade();
                suspended[layers - 1 - found] = hold;
                removeAt(i);
                found++;
            }
        }
        return suspended;
    }

    /**
     * 升级句柄释放：移除升级句柄，把挂起读层恢复 {@code OPEN} 并按原相对顺序压回。
     */
    void resumeUpgraded(UpgradedHold hold) {
        remove(hold);
        for (AbstractCoroutineLockHold read : hold.bundle.suspendedReads) {
            read.resumeFromUpgrade();
            push(read, false);
        }
    }

    /**
     * 任务边界兜底（doc/54 §5.4）：逆序强制关闭水位之上的全部 {@code OPEN} Hold；
     * 升级句柄被强制关闭时其内部恢复的读层由本循环继续逆序处理。
     *
     * @return 实际强制关闭的层数
     */
    public int forceCloseFrom(int mark) {
        int forced = 0;
        while (size > mark) {
            AbstractCoroutineLockHold hold = holds[size - 1];
            boolean closed;
            try {
                closed = hold.forceClose(AbstractCoroutineLockHold.CloseCause.TASK_END);
            } catch (RuntimeException e) {
                closed = false;
            }
            if (!closed) {
                // 非 OPEN（SUSPENDED 残留 / 释放异常）：直接弹出防卡死，计数已由锁侧尽力纠正
                removeAt(size - 1);
                continue;
            }
            forced++;
        }
        return forced;
    }

    public LockEntry[] snapshotEntries() {
        LockEntry[] entries = new LockEntry[size];
        for (int i = 0; i < size; i++) {
            entries[i] = holds[i].boundEntry();
        }
        return entries;
    }

    public int nonLifoCloseCount() {
        return nonLifoCloses.get();
    }

    private void removeAt(int i) {
        if (i != size - 1) {
            nonLifoCloses.incrementAndGet();
        }
        int last = size - 1;
        System.arraycopy(holds, i + 1, holds, i, last - i);
        if (acquireSites != null) {
            System.arraycopy(acquireSites, i + 1, acquireSites, i, last - i);
            acquireSites[last] = null;
        }
        holds[last] = null;
        size--;
    }

    private void grow() {
        int n = holds.length * 2;
        holds = Arrays.copyOf(holds, n);
        if (acquireSites != null) {
            acquireSites = Arrays.copyOf(acquireSites, n);
        }
    }
}
