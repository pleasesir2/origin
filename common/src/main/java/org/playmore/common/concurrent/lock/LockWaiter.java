package org.playmore.common.concurrent.lock;

import io.vertx.core.Context;
import io.vertx.core.Promise;
import org.playmore.common.lock.CoroutineLineage;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * 侵入式双向链表等待者。state 是防双重完成的唯一屏障。
 */
final class LockWaiter {

    static final int WAITING = 0;
    static final int GRANTED = 1;
    static final int TIMEOUT = 2;
    static final int CANCELLED = 3;

    LockWaiter prev;
    LockWaiter next;
    final CoroutineLineage lineage;
    final CoroutineLockMode mode;
    final CoroutineLockLane lane;
    final Promise<CoroutineLockHold> promise;
    final Context submitContext;
    final long enqueueNanos;
    long deadlineTimerId = -1L;
    final AtomicInteger state = new AtomicInteger(WAITING);
    LockEntry entry;

    LockWaiter(CoroutineLineage lineage, CoroutineLockMode mode, CoroutineLockLane lane,
               Promise<CoroutineLockHold> promise, Context submitContext) {
        this.lineage = lineage;
        this.mode = mode;
        this.lane = lane;
        this.promise = promise;
        this.submitContext = submitContext;
        this.enqueueNanos = System.nanoTime();
    }

    boolean tryTransition(int from, int to) {
        return state.compareAndSet(from, to);
    }

    boolean isWaiting() {
        return state.get() == WAITING;
    }
}
