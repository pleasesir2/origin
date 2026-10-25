package org.playmore.api.lock;

/**
 * Scope 内写许可序号（Owner 单线程，无 CAS）。
 */
public final class LockPermitSequencer {

    private long next = 1L;

    public long next() {
        return next++;
    }

    public long peek() {
        return next;
    }
}
