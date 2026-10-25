package org.playmore.common.concurrent.lock;

/** 形似 ReentrantReadWriteLock 的双视图。 */
public interface CoroutineReadWriteLock {

    CoroutineLockView readLock();

    CoroutineLockView writeLock();

    CoroutineLockStateView state();
}
