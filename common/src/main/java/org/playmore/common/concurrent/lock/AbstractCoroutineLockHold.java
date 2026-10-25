package org.playmore.common.concurrent.lock;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/**
 * {@link CoroutineLockHold} 统一释放状态机（doc/54 §5.1）：每个 Hold 的释放路径唯一经由
 * {@link #close()}，状态机仲裁保证 {@code releaseOnce} 至多执行一次，
 * 消除「计数与句柄生命周期」双真相源。
 * <p>
 * 状态语义：
 * <ul>
 *   <li>{@code OPEN} —— 活跃持有，唯一可释放状态；</li>
 *   <li>{@code CLOSED} —— 业务正常 close 释放；</li>
 *   <li>{@code FORCED} —— 任务边界（{@code CoroutineLockTaskBoundary}）兜底强制释放；</li>
 *   <li>{@code TRANSFERRED} —— 降级转移，所有权已移交给新句柄，不执行释放；</li>
 *   <li>{@code SUSPENDED} —— 升级期间被升级句柄合并代表的读 Hold，
 *       随升级句柄释放而恢复，或随其强制关闭一并强制关闭。</li>
 * </ul>
 * 不变式（doc/54 INV54-1）：每个 {@code OPEN}/{@code SUSPENDED} Hold 在且仅在所属
 * lineage 的 {@code HoldStack} 中出现一次。
 */
abstract class AbstractCoroutineLockHold implements CoroutineLockHold {

    static final int OPEN = 0;
    static final int CLOSED = 1;
    static final int FORCED = 2;
    static final int TRANSFERRED = 3;
    static final int SUSPENDED = 4;

    private volatile int state = OPEN;

    private static final VarHandle STATE;

    static {
        try {
            STATE = MethodHandles.lookup().findVarHandle(AbstractCoroutineLockHold.class, "state", int.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    /** 关闭原因（指标 / 日志区分正常释放与任务边界兜底）。 */
    enum CloseCause {
        /** 业务 try-with-resources 正常 close。 */
        NORMAL,
        /** 任务边界兜底强制释放（泄漏 Hold）。 */
        TASK_END
    }

    final long acquiredNanos = System.nanoTime();
    /** Hold 创建时缓存的 fence token；生产恒 0（doc/54 D54-3），测试 fence 域另行注入。 */
    final long cachedFence;

    AbstractCoroutineLockHold(long cachedFence) {
        this.cachedFence = cachedFence;
    }

    @Override
    public final void close() {
        if (STATE.compareAndSet(this, OPEN, CLOSED)) {
            releaseOnce(CloseCause.NORMAL);
        } else {
            noteDuplicateOrTransferredClose();
        }
    }

    /** 任务边界兜底：仅 {@code OPEN} 可强制关闭；{@code SUSPENDED} 由升级句柄统一接管。 */
    final boolean forceClose(CloseCause cause) {
        if (STATE.compareAndSet(this, OPEN, FORCED)) {
            releaseOnce(cause);
            return true;
        }
        return false;
    }

    /** 降级转移：所有权移交给新句柄（仅锁内 guard 下调用）。 */
    final void markTransferred() {
        STATE.setVolatile(this, TRANSFERRED);
    }

    /** 升级挂起：读层所有权合并给升级句柄（仅锁内 guard 下调用）。 */
    final void suspendForUpgrade() {
        STATE.compareAndSet(this, OPEN, SUSPENDED);
    }

    /** 升级句柄释放后恢复读层。 */
    final void resumeFromUpgrade() {
        STATE.compareAndSet(this, SUSPENDED, OPEN);
    }

    /** 升级句柄被强制关闭时，挂起读层一并强制关闭（不再恢复）。 */
    final void forceCloseSuspended() {
        STATE.compareAndSet(this, SUSPENDED, FORCED);
    }

    @Override
    public final boolean isHeld() {
        int s = (int) STATE.getVolatile(this);
        return s == OPEN || s == SUSPENDED;
    }

    final int holdState() {
        return (int) STATE.getVolatile(this);
    }

    @Override
    public final long fencingToken() {
        return cachedFence;
    }

    /** 释放锁状态；由状态机仲裁保证至多执行一次。 */
    abstract void releaseOnce(CloseCause cause);

    /** 该 Hold 绑定的锁条目（{@code HoldStack} 查询用；包私有）。 */
    abstract LockEntry boundEntry();

    /** 重复 close / 已转移句柄 close 的旁路记录（指标 + 日志），不抛异常不释放。 */
    void noteDuplicateOrTransferredClose() {
        // 默认静默；锁内实现覆盖为指标上报
    }
}
