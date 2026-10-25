package org.playmore.common.concurrent.lock;

import io.vertx.core.Future;

/**
 * 单一模式的锁视图。用法：
 * <pre>{@code
 * try (CoroutineLockHold h = PmFuture.await(rw.writeLock().lockAsync(deadline))) {
 *     Result r = PmFuture.await(remoteCall());
 *     apply(r);
 * }
 * }</pre>
 * <p>
 * 等待预算由 {@link LockAcquireDeadline} 显式传入（doc/54 §4.2/D54-5），
 * 选项中不再存在 queue timeout。
 */
public interface CoroutineLockView {

    CoroutineLockHold lock();

    CoroutineLockHold lock(CoroutineLockOptions options);

    /** 显式等待预算：排队至多到 deadline，超时抛 {@code QUEUE_TIMEOUT}（doc/54 §4.3）。 */
    CoroutineLockHold lock(LockAcquireDeadline deadline);

    /** 立即尝试；不可得返回 {@code null}。不会抛 BUSY。 */
    CoroutineLockHold tryLock();

    /** 限时尝试（显式预算）；超时返回 {@code null}。 */
    CoroutineLockHold tryLock(LockAcquireDeadline deadline);

    Future<CoroutineLockHold> lockAsync();

    Future<CoroutineLockHold> lockAsync(CoroutineLockOptions options);

    /** 显式等待预算的异步获取（doc/54 §4.3：禁止对锁 Future 外挂 timeout）。 */
    Future<CoroutineLockHold> lockAsync(LockAcquireDeadline deadline);

    boolean isHeldByCurrentLineage();

    int holdCount();

    CoroutineLockMode mode();
}
