package org.playmore.common.concurrent.lock;

import java.time.Duration;
import java.util.Objects;

/**
 * 锁获取等待预算（doc/54 §4.2）：绝对单调时钟 deadline，由业务在调用点显式构造。
 * <ul>
 *   <li>嵌套调用不会每层重新获得完整 timeout；</li>
 *   <li>重试可共享同一业务预算；</li>
 *   <li>不受系统墙钟回拨影响；</li>
 *   <li>本地 waiter timer 直接计算剩余时间（T54-DL-01/02）。</li>
 * </ul>
 * D54-5：锁等待超时由业务外部逐次设置，{@code lock.conf} / namespace 默认值 /
 * {@code CoroutineLockOptions} 中不再存在 queue timeout。
 */
public record LockAcquireDeadline(long deadlineNanos) {

    /** 不限等待预算（内部框架路径；业务调用应显式给出预算）。 */
    public static final LockAcquireDeadline UNBOUNDED = new LockAcquireDeadline(Long.MAX_VALUE);

    public static LockAcquireDeadline after(Duration duration) {
        Objects.requireNonNull(duration, "duration");
        long nanos = Math.max(0L, duration.toNanos());
        long now = System.nanoTime();
        long deadline = nanos >= Long.MAX_VALUE - now ? Long.MAX_VALUE : now + nanos;
        return new LockAcquireDeadline(deadline);
    }

    public long remainingNanos() {
        if (deadlineNanos == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        return Math.max(0L, deadlineNanos - System.nanoTime());
    }

    public boolean expired() {
        return remainingNanos() == 0L;
    }
}
