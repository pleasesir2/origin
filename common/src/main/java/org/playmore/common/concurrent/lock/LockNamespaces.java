package org.playmore.common.concurrent.lock;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * {@link LockNamespace#index()} 稠密序号分配器。
 */
public final class LockNamespaces {

    private static final AtomicInteger NEXT = new AtomicInteger();

    private LockNamespaces() {
    }

    public static int nextIndex() {
        return NEXT.getAndIncrement();
    }
}
