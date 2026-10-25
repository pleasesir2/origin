package org.playmore.common.lock;

import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.LockMetric;

import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 远端许可去重收件箱：同 permit 只执行一次；同一 scope 1 个写 slot + N 个读 slot
 * （docs/refactor/53 §14.2）。
 */
public final class PermitInbox {

    public static final PermitInbox INSTANCE = new PermitInbox();
    public static final int DEFAULT_MAX_SHARED = 16;

    private final ConcurrentHashMap<LockPermitId, Slot> seen = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<LockScopeId, ScopeSlots> byScope = new ConcurrentHashMap<>();
    private volatile int maxSharedPermits = DEFAULT_MAX_SHARED;

    public PermitInbox() {
        this(DEFAULT_MAX_SHARED);
    }

    public PermitInbox(int maxSharedPermits) {
        this.maxSharedPermits = Math.max(1, maxSharedPermits);
    }

    public void setMaxSharedPermits(int maxSharedPermits) {
        this.maxSharedPermits = Math.max(1, maxSharedPermits);
    }

    public int maxSharedPermits() {
        return maxSharedPermits;
    }

    /**
     * 兼容旧调用：只做 permitId 去重，按独占解释、不限 scope slot。
     */
    public boolean tryAccept(LockPermitId permitId, long validUntilMillis) {
        return tryAccept(permitId, validUntilMillis, LockPermitMode.EXCLUSIVE, null) == AcceptResult.ACCEPTED;
    }

    public AcceptResult tryAccept(LockPermitId permitId, long validUntilMillis,
                                  LockPermitMode mode, LockScopeId scopeId) {
        LockPermitMode resolved = LockPermitMode.orExclusive(mode);
        Slot incoming = new Slot(validUntilMillis, resolved, scopeId);
        Slot prev = seen.putIfAbsent(permitId, incoming);
        if (prev != null) {
            MetricsManager.increment(LockMetric.PERMIT_DUPLICATE_TOTAL);
            return AcceptResult.DUPLICATE;
        }
        if (scopeId == null) {
            return AcceptResult.ACCEPTED;
        }
        ScopeSlots slots = byScope.computeIfAbsent(scopeId, id -> new ScopeSlots());
        synchronized (slots) {
            if (resolved.isWrite()) {
                if (slots.write != null || !slots.reads.isEmpty()) {
                    seen.remove(permitId, incoming);
                    return AcceptResult.SLOT_FULL;
                }
                slots.write = permitId;
            } else {
                if (slots.write != null || slots.reads.size() >= maxSharedPermits) {
                    seen.remove(permitId, incoming);
                    return AcceptResult.SLOT_FULL;
                }
                slots.reads.add(permitId);
            }
        }
        return AcceptResult.ACCEPTED;
    }

    public boolean contains(LockPermitId permitId) {
        return seen.containsKey(permitId);
    }

    public void sweep(long nowMillis) {
        Iterator<Map.Entry<LockPermitId, Slot>> it = seen.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<LockPermitId, Slot> e = it.next();
            if (e.getValue().validUntilMillis <= nowMillis) {
                releaseSlot(e.getKey(), e.getValue());
                it.remove();
            }
        }
    }

    public int size() {
        return seen.size();
    }

    public void clear() {
        seen.clear();
        byScope.clear();
    }

    private void releaseSlot(LockPermitId permitId, Slot slot) {
        if (slot.scopeId == null) {
            return;
        }
        ScopeSlots slots = byScope.get(slot.scopeId);
        if (slots == null) {
            return;
        }
        synchronized (slots) {
            if (slot.mode.isWrite() && permitId.equals(slots.write)) {
                slots.write = null;
            } else {
                slots.reads.remove(permitId);
            }
            if (slots.write == null && slots.reads.isEmpty()) {
                byScope.remove(slot.scopeId, slots);
            }
        }
    }

    public enum AcceptResult {
        ACCEPTED,
        DUPLICATE,
        SLOT_FULL
    }

    private record Slot(long validUntilMillis, LockPermitMode mode, LockScopeId scopeId) {
    }

    private static final class ScopeSlots {
        private LockPermitId write;
        private final Set<LockPermitId> reads = ConcurrentHashMap.newKeySet();
    }
}
