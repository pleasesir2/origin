package org.playmore.common.concurrent.lock;

import org.playmore.common.lock.CoroutineLineage;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 一把 (namespace, identity) 锁的完整状态（docs/refactor/53 §3.2）。
 */
public final class LockEntry {

    static final int INLINE_READERS = 8;

    final int nsIndex;
    final long longIdentity;
    final String strIdentity;
    final LockNamespace namespace;

    CoroutineLineage writeOwner;
    int writeHolds;
    long writeFence;

    final CoroutineLineage[] readerLineages = new CoroutineLineage[INLINE_READERS];
    final int[] readerHolds = new int[INLINE_READERS];
    int readerSlots;
    Map<CoroutineLineage, int[]> readerOverflow;
    int totalReadHolds;

    LockWaiter normalHead;
    LockWaiter normalTail;
    LockWaiter highHead;
    LockWaiter highTail;
    int pending;
    int pendingWriters;

    /** 0 = 当前计入 heldKeys；-1 = 从未计入；&gt;0 = 空闲起始 nanoTime。 */
    long freeSinceNanos = -1L;
    int version;
    long holdStartedNanos;
    long readBatchWindowUntilNanos;

    volatile HolderSnap holderSnap = HolderSnap.EMPTY;

    LockEntry(LockNamespace namespace, long longIdentity, String strIdentity) {
        this.namespace = namespace;
        this.nsIndex = namespace.index();
        this.longIdentity = longIdentity;
        this.strIdentity = strIdentity;
    }

    boolean isLongKey() {
        return strIdentity == null;
    }

    String digest() {
        // 复用 CoroutineLockKey 的摘要真相源：此前本方法漏了 fmix32 后两步，
        // 与 key.digest() 不一致（诊断输出/permit 匹配摘要对不上），已收口
        return CoroutineLockKey.digestOf(nsIndex * 31
                + (strIdentity == null ? Long.hashCode(longIdentity) : strIdentity.hashCode()));
    }

    boolean isIdle() {
        return writeOwner == null && totalReadHolds == 0 && pending == 0;
    }

    int readHoldsOf(CoroutineLineage lineage) {
        if (lineage == null) {
            return 0;
        }
        for (int i = 0; i < readerSlots; i++) {
            if (lineage.equals(readerLineages[i])) {
                return readerHolds[i];
            }
        }
        if (readerOverflow != null) {
            int[] box = readerOverflow.get(lineage);
            return box == null ? 0 : box[0];
        }
        return 0;
    }

    /**
     * 自身或祖先读者持有的读层数。后代取写锁视为升级（docs/53 T-SEM-07）。
     */
    int upgradeReadHolds(CoroutineLineage lineage) {
        if (lineage == null) {
            return 0;
        }
        int n = 0;
        for (int i = 0; i < readerSlots; i++) {
            CoroutineLineage holder = readerLineages[i];
            if (lineage.isSelfOrDescendantOf(holder)) {
                n += readerHolds[i];
            }
        }
        if (readerOverflow != null) {
            for (Map.Entry<CoroutineLineage, int[]> e : readerOverflow.entrySet()) {
                if (lineage.isSelfOrDescendantOf(e.getKey())) {
                    n += e.getValue()[0];
                }
            }
        }
        return n;
    }

    int readerCount() {
        int n = 0;
        for (int i = 0; i < readerSlots; i++) {
            if (readerLineages[i] != null) {
                n++;
            }
        }
        if (readerOverflow != null) {
            n += readerOverflow.size();
        }
        return n;
    }

    void incReadHolds(CoroutineLineage lineage) {
        for (int i = 0; i < readerSlots; i++) {
            if (lineage.equals(readerLineages[i])) {
                readerHolds[i]++;
                totalReadHolds++;
                publishHolders();
                return;
            }
        }
        if (readerOverflow != null) {
            int[] box = readerOverflow.get(lineage);
            if (box != null) {
                box[0]++;
                totalReadHolds++;
                publishHolders();
                return;
            }
        }
        if (readerSlots < INLINE_READERS) {
            readerLineages[readerSlots] = lineage;
            readerHolds[readerSlots] = 1;
            readerSlots++;
            totalReadHolds++;
            publishHolders();
            return;
        }
        if (readerOverflow == null) {
            readerOverflow = new HashMap<>();
        }
        readerOverflow.put(lineage, new int[]{1});
        totalReadHolds++;
        publishHolders();
    }

    void decReadHolds(CoroutineLineage lineage) {
        for (int i = 0; i < readerSlots; i++) {
            if (lineage.equals(readerLineages[i])) {
                readerHolds[i]--;
                totalReadHolds--;
                if (readerHolds[i] == 0) {
                    compactInline(i);
                }
                publishHolders();
                return;
            }
        }
        if (readerOverflow != null) {
            int[] box = readerOverflow.get(lineage);
            if (box != null) {
                box[0]--;
                totalReadHolds--;
                if (box[0] == 0) {
                    readerOverflow.remove(lineage);
                    if (readerOverflow.isEmpty()) {
                        readerOverflow = null;
                    }
                }
                publishHolders();
            }
        }
    }

    void clearReadHolds(CoroutineLineage lineage) {
        int n = readHoldsOf(lineage);
        if (n == 0) {
            return;
        }
        for (int i = 0; i < n; i++) {
            decReadHolds(lineage);
        }
    }

    List<CoroutineLineage> allHolders() {
        List<CoroutineLineage> list = new ArrayList<>(readerCount() + 1);
        if (writeOwner != null) {
            list.add(writeOwner);
        }
        for (int i = 0; i < readerSlots; i++) {
            if (readerLineages[i] != null) {
                list.add(readerLineages[i]);
            }
        }
        if (readerOverflow != null) {
            list.addAll(readerOverflow.keySet());
        }
        return list;
    }

    void enqueue(LockWaiter waiter) {
        waiter.entry = this;
        append(waiter, waiter.lane == CoroutineLockLane.HIGH);
        pending++;
        if (waiter.mode.isWrite()) {
            pendingWriters++;
        }
    }

    void dequeue(LockWaiter waiter) {
        unlink(waiter);
        if (pending > 0) {
            pending--;
        }
        if (waiter.mode.isWrite() && pendingWriters > 0) {
            pendingWriters--;
        }
        waiter.prev = null;
        waiter.next = null;
        waiter.entry = null;
    }

    LockWaiter peekHead() {
        if (highHead != null) {
            return highHead;
        }
        return normalHead;
    }

    boolean inReadBatchWindow(long nowNanos) {
        return readBatchWindowUntilNanos > 0 && nowNanos < readBatchWindowUntilNanos;
    }

    void publishHolders() {
        // 释放到空闲的常态路径复用 EMPTY（§21.1 预算：无竞争 get+close 零 HolderSnap 分配）。
        // 判据与下方 readerCount() 严格一致（writeOwner + 读者条目数），
        // 保证该短路是纯性能优化、对 holderSnap 的可观测语义零影响。
        int n = readerCount();
        if (writeOwner == null && n == 0) {
            holderSnap = HolderSnap.EMPTY;
            return;
        }
        CoroutineLineage[] readers = null;
        if (n > 0) {
            readers = new CoroutineLineage[n];
            int i = 0;
            for (int s = 0; s < readerSlots; s++) {
                if (readerLineages[s] != null) {
                    readers[i++] = readerLineages[s];
                }
            }
            if (readerOverflow != null) {
                for (CoroutineLineage lin : readerOverflow.keySet()) {
                    readers[i++] = lin;
                }
            }
        }
        holderSnap = new HolderSnap(writeOwner, readers);
    }

    void assertInvariants() {
        if (writeOwner != null && writeHolds < 1) {
            throw new AssertionError("INV-1 writeHolds");
        }
        int sum = 0;
        for (int i = 0; i < readerSlots; i++) {
            sum += readerHolds[i];
        }
        if (readerOverflow != null) {
            for (int[] box : readerOverflow.values()) {
                sum += box[0];
            }
        }
        if (sum != totalReadHolds) {
            throw new AssertionError("INV-3 totalReadHolds " + totalReadHolds + " != " + sum);
        }
        int writers = 0;
        for (LockWaiter w = highHead; w != null; w = w.next) {
            if (w.mode.isWrite()) {
                writers++;
            }
        }
        for (LockWaiter w = normalHead; w != null; w = w.next) {
            if (w.mode.isWrite()) {
                writers++;
            }
        }
        if (writers != pendingWriters) {
            throw new AssertionError("INV-6 pendingWriters");
        }
    }

    /**
     * doc/54 §7.4 不变式断言（诊断/测试路径，收集不抛）：INV-1/3/6 复用
     * {@link #assertInvariants()}，此处补 INV54-3/4/5/8。
     * 必须在持有本 entry 的 stripe guard 下调用。
     */
    void checkInvariants(java.util.List<String> out, String key) {
        try {
            assertInvariants();
        } catch (AssertionError e) {
            out.add("INV54[" + key + "]: " + e.getMessage());
        }
        int normalLen = 0;
        int highLen = 0;
        int writers = 0;
        int nonWaiting = 0;
        for (LockWaiter w = normalHead; w != null; w = w.next) {
            normalLen++;
            if (w.mode.isWrite()) {
                writers++;
            }
            if (!w.isWaiting()) {
                nonWaiting++;
            }
        }
        for (LockWaiter w = highHead; w != null; w = w.next) {
            highLen++;
            if (w.mode.isWrite()) {
                writers++;
            }
            if (!w.isWaiting()) {
                nonWaiting++;
            }
        }
        if (pending != normalLen + highLen) {
            out.add("INV54-3[" + key + "]: pending=" + pending
                    + " != normal(" + normalLen + ")+high(" + highLen + ")");
        }
        if (pendingWriters != writers) {
            out.add("INV54-4[" + key + "]: pendingWriters=" + pendingWriters + " != " + writers);
        }
        if (nonWaiting > 0) {
            out.add("INV54-5[" + key + "]: 队列中存在非 WAITING waiter " + nonWaiting + " 个");
        }
        if (isIdle() && (normalHead != null || highHead != null)) {
            out.add("INV54-8[" + key + "]: entry idle 但等待队列非空");
        }
    }

    private void compactInline(int i) {
        int last = readerSlots - 1;
        if (i != last) {
            readerLineages[i] = readerLineages[last];
            readerHolds[i] = readerHolds[last];
        }
        readerLineages[last] = null;
        readerHolds[last] = 0;
        readerSlots--;
    }

    private void append(LockWaiter waiter, boolean high) {
        if (high) {
            if (highTail == null) {
                highHead = highTail = waiter;
            } else {
                waiter.prev = highTail;
                highTail.next = waiter;
                highTail = waiter;
            }
        } else {
            if (normalTail == null) {
                normalHead = normalTail = waiter;
            } else {
                waiter.prev = normalTail;
                normalTail.next = waiter;
                normalTail = waiter;
            }
        }
    }

    private void unlink(LockWaiter waiter) {
        if (waiter.prev != null) {
            waiter.prev.next = waiter.next;
        }
        if (waiter.next != null) {
            waiter.next.prev = waiter.prev;
        }
        if (highHead == waiter) {
            highHead = waiter.next;
        }
        if (highTail == waiter) {
            highTail = waiter.prev;
        }
        if (normalHead == waiter) {
            normalHead = waiter.next;
        }
        if (normalTail == waiter) {
            normalTail = waiter.prev;
        }
    }

    record HolderSnap(CoroutineLineage write, CoroutineLineage[] readers) {
        static final HolderSnap EMPTY = new HolderSnap(null, null);
    }
}
