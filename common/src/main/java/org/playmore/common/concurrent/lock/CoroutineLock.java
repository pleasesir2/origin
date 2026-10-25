package org.playmore.common.concurrent.lock;

import io.vertx.core.Future;

/**
 * per-key 协程可重入读写锁的注册表门面（docs/refactor/53 §4.1，doc/54 §4.3 deadline 契约）。
 * <p>
 * 形似 JDK {@link java.util.concurrent.locks.ReentrantReadWriteLock}，但重入身份是
 * {@link org.playmore.common.lock.CoroutineLineage}，{@code lock()} 是协程挂起。
 *
 * @param <K> 键类型（推荐 {@link CoroutineLockKey}）
 */
public interface CoroutineLock<K> extends AutoCloseable {

    CoroutineReadWriteLock rwLock(K key);

    CoroutineReadWriteLock rwLock(LockNamespace ns, long identity);

    CoroutineReadWriteLock rwLock(LockNamespace ns, String identity);

    CoroutineLockHold lockWrite(K key);

    CoroutineLockHold lockWrite(K key, CoroutineLockOptions options);

    /** 显式等待预算：排队至多到 deadline，超时抛 {@code QUEUE_TIMEOUT}（doc/54 §4.3）。 */
    CoroutineLockHold lockWrite(K key, LockAcquireDeadline deadline);

    CoroutineLockHold lockWrite(LockNamespace ns, long identity);

    /** 显式等待预算：排队至多到 deadline，超时抛 {@code QUEUE_TIMEOUT}（doc/54 §4.3）。 */
    CoroutineLockHold lockWrite(LockNamespace ns, long identity, LockAcquireDeadline deadline);

    CoroutineLockHold lockWrite(LockNamespace ns, long identity, CoroutineLockOptions options);

    CoroutineLockHold lockWrite(LockNamespace ns, String identity);

    /** 显式等待预算：排队至多到 deadline，超时抛 {@code QUEUE_TIMEOUT}（doc/54 §4.3）。 */
    CoroutineLockHold lockWrite(LockNamespace ns, String identity, LockAcquireDeadline deadline);

    CoroutineLockHold lockRead(K key);

    CoroutineLockHold lockRead(K key, CoroutineLockOptions options);

    /** 显式等待预算：排队至多到 deadline，超时抛 {@code QUEUE_TIMEOUT}（doc/54 §4.3）。 */
    CoroutineLockHold lockRead(K key, LockAcquireDeadline deadline);

    CoroutineLockHold lockRead(LockNamespace ns, long identity);

    /** 显式等待预算：排队至多到 deadline，超时抛 {@code QUEUE_TIMEOUT}（doc/54 §4.3）。 */
    CoroutineLockHold lockRead(LockNamespace ns, long identity, LockAcquireDeadline deadline);

    CoroutineLockHold lockRead(LockNamespace ns, long identity, CoroutineLockOptions options);

    CoroutineLockHold lockRead(LockNamespace ns, String identity);

    CoroutineLockHold tryLockWrite(K key);

    CoroutineLockHold tryLockRead(K key);

    CoroutineLockHold tryLockWrite(LockNamespace ns, long identity);

    CoroutineLockHold tryLockRead(LockNamespace ns, long identity);

    CoroutineLockHold tryLockWrite(LockNamespace ns, String identity);

    /** 显式等待预算：排队至多到 deadline，超时返回 null（doc/54 §4.3）。 */
    CoroutineLockHold tryLockWrite(K key, LockAcquireDeadline deadline);

    /** 显式等待预算：排队至多到 deadline，超时返回 null（doc/54 §4.3）。 */
    CoroutineLockHold tryLockRead(K key, LockAcquireDeadline deadline);

    Future<CoroutineLockHold> lockWriteAsync(K key);

    Future<CoroutineLockHold> lockWriteAsync(K key, CoroutineLockOptions options);

    Future<CoroutineLockHold> lockWriteAsync(LockNamespace ns, long identity);

    Future<CoroutineLockHold> lockWriteAsync(LockNamespace ns, long identity, CoroutineLockOptions options);

    Future<CoroutineLockHold> lockWriteAsync(LockNamespace ns, String identity);

    Future<CoroutineLockHold> lockWriteAsync(LockNamespace ns, String identity, CoroutineLockOptions options);

    /** 显式等待预算的异步获取（doc/54 §4.3：禁止对锁 Future 外挂 timeout，超时进锁状态机）。 */
    Future<CoroutineLockHold> lockWriteAsync(K key, LockAcquireDeadline deadline);

    Future<CoroutineLockHold> lockReadAsync(K key);

    Future<CoroutineLockHold> lockReadAsync(K key, CoroutineLockOptions options);

    Future<CoroutineLockHold> lockReadAsync(LockNamespace ns, long identity);

    Future<CoroutineLockHold> lockReadAsync(LockNamespace ns, long identity, CoroutineLockOptions options);

    /** 显式等待预算的异步获取（doc/54 §4.3）。 */
    Future<CoroutineLockHold> lockReadAsync(K key, LockAcquireDeadline deadline);

    boolean isWriteLocked(K key);

    boolean isWriteLocked(LockNamespace ns, long identity);

    int readHoldCount(K key);

    int readHoldCount(LockNamespace ns, long identity);

    int holdCount(K key);

    int holdCount(LockNamespace ns, long identity);

    int activeKeyCount();

    int pendingCount();

    int armedTimerCount();

    CoroutineLockDiagnostics diagnostics(int topN);

    Future<Void> closeAsync();

    /**
     * 带停机预算的 graceful close（doc/54 §8.3）：失败全部 waiter 后轮询等待
     * 活跃 Hold 归零；预算耗尽返回 {@code drained=false} 与残留现场。
     */
    Future<LockCloseResult> closeAsync(LockAcquireDeadline deadline);

    @Override
    default void close() {
        closeAsync();
    }
}
