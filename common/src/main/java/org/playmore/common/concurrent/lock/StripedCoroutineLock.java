package org.playmore.common.concurrent.lock;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.vertx.core.Context;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import org.playmore.common.lock.CoroutineLineage;
import org.playmore.common.lock.CoroutineLineages;
import org.playmore.common.lock.LockFailureCode;
import org.playmore.common.lock.LockFailureException;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.LockMetric;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 进程级条带化协程可重入读写锁（docs/refactor/53 §6，唯一实现）。
 */
public final class StripedCoroutineLock implements CoroutineLock<CoroutineLockKey> {

    private static final long MIX = 0x9E3779B97F4A7C15L;
    /** close drain 轮询粒度（doc/54 §8.2）。 */
    private static final long DRAIN_POLL_MILLIS = 50L;

    private final Vertx vertx;
    private final CoroutineLockLimits limits;
    private final LockFenceIssuer fenceIssuer;
    private final int stripeMask;
    private final AtomicInteger pendingGlobal = new AtomicInteger();
    private final AtomicInteger heldKeys = new AtomicInteger();
    private final AtomicInteger armedTimers = new AtomicInteger();
    private final Map<CoroutineLineage, LockEntry> waitingOn = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Integer, NamespaceSlot> slots = new ConcurrentHashMap<>();
    private volatile boolean closed;
    private long sweepTimerId = -1L;

    public StripedCoroutineLock(Vertx vertx) {
        this(vertx, CoroutineLockLimits.DEFAULT);
    }

    public StripedCoroutineLock(Vertx vertx, CoroutineLockLimits limits) {
        this(vertx, limits, LockFenceIssuer.NO_FENCE);
    }

    /**
     * @param fenceIssuer fence 签发 SPI（doc/54 D54-3）；生产装配为 {@link LockFenceIssuer#NO_FENCE}
     *                    （token 恒 0），未来启用必须满足 D54-4（稳定单调签发 + 副作用端强制校验）
     */
    public StripedCoroutineLock(Vertx vertx, CoroutineLockLimits limits, LockFenceIssuer fenceIssuer) {
        this.vertx = Objects.requireNonNull(vertx, "vertx");
        this.limits = limits == null ? CoroutineLockLimits.DEFAULT : limits;
        this.fenceIssuer = fenceIssuer == null ? LockFenceIssuer.NO_FENCE : fenceIssuer;
        int stripes = this.limits.resolvedStripeCount();
        this.stripeMask = stripes - 1;
        if (this.limits.entrySweepIntervalMs() > 0) {
            sweepTimerId = this.vertx.setPeriodic(this.limits.entrySweepIntervalMs(), id -> sweepIdle());
        }
    }

    @Override
    public CoroutineReadWriteLock rwLock(CoroutineLockKey key) {
        KeyRef ref = KeyRef.of(key);
        return new RwView(ref);
    }

    @Override
    public CoroutineReadWriteLock rwLock(LockNamespace ns, long identity) {
        return new RwView(KeyRef.of(ns, identity));
    }

    @Override
    public CoroutineReadWriteLock rwLock(LockNamespace ns, String identity) {
        return new RwView(KeyRef.of(ns, identity));
    }

    @Override
    public CoroutineLockHold lockWrite(CoroutineLockKey key) {
        return lock(KeyRef.of(key), CoroutineLockMode.EXCLUSIVE, optionsOf(key), LockAcquireDeadline.UNBOUNDED, false, true);
    }

    @Override
    public CoroutineLockHold lockWrite(CoroutineLockKey key, CoroutineLockOptions options) {
        return lock(KeyRef.of(key), CoroutineLockMode.EXCLUSIVE, options, LockAcquireDeadline.UNBOUNDED, false, true);
    }

    @Override
    public CoroutineLockHold lockWrite(CoroutineLockKey key, LockAcquireDeadline deadline) {
        return lock(KeyRef.of(key), CoroutineLockMode.EXCLUSIVE, optionsOf(key), deadline, false, true);
    }

    @Override
    public CoroutineLockHold lockWrite(LockNamespace ns, long identity) {
        return lock(KeyRef.of(ns, identity), CoroutineLockMode.EXCLUSIVE, optionsOf(ns), LockAcquireDeadline.UNBOUNDED, false, true);
    }

    @Override
    public CoroutineLockHold lockWrite(LockNamespace ns, long identity, LockAcquireDeadline deadline) {
        return lock(KeyRef.of(ns, identity), CoroutineLockMode.EXCLUSIVE, optionsOf(ns), deadline, false, true);
    }

    @Override
    public CoroutineLockHold lockWrite(LockNamespace ns, long identity, CoroutineLockOptions options) {
        return lock(KeyRef.of(ns, identity), CoroutineLockMode.EXCLUSIVE, options, LockAcquireDeadline.UNBOUNDED, false, true);
    }

    @Override
    public CoroutineLockHold lockWrite(LockNamespace ns, String identity) {
        return lock(KeyRef.of(ns, identity), CoroutineLockMode.EXCLUSIVE, optionsOf(ns), LockAcquireDeadline.UNBOUNDED, false, true);
    }

    @Override
    public CoroutineLockHold lockWrite(LockNamespace ns, String identity, LockAcquireDeadline deadline) {
        return lock(KeyRef.of(ns, identity), CoroutineLockMode.EXCLUSIVE, optionsOf(ns), deadline, false, true);
    }

    @Override
    public CoroutineLockHold lockRead(CoroutineLockKey key) {
        return lock(KeyRef.of(key), CoroutineLockMode.SHARED, optionsOf(key), LockAcquireDeadline.UNBOUNDED, false, true);
    }

    @Override
    public CoroutineLockHold lockRead(CoroutineLockKey key, CoroutineLockOptions options) {
        return lock(KeyRef.of(key), CoroutineLockMode.SHARED, options, LockAcquireDeadline.UNBOUNDED, false, true);
    }

    @Override
    public CoroutineLockHold lockRead(CoroutineLockKey key, LockAcquireDeadline deadline) {
        return lock(KeyRef.of(key), CoroutineLockMode.SHARED, optionsOf(key), deadline, false, true);
    }

    @Override
    public CoroutineLockHold lockRead(LockNamespace ns, long identity) {
        return lock(KeyRef.of(ns, identity), CoroutineLockMode.SHARED, optionsOf(ns), LockAcquireDeadline.UNBOUNDED, false, true);
    }

    @Override
    public CoroutineLockHold lockRead(LockNamespace ns, long identity, LockAcquireDeadline deadline) {
        return lock(KeyRef.of(ns, identity), CoroutineLockMode.SHARED, optionsOf(ns), deadline, false, true);
    }

    @Override
    public CoroutineLockHold lockRead(LockNamespace ns, long identity, CoroutineLockOptions options) {
        return lock(KeyRef.of(ns, identity), CoroutineLockMode.SHARED, options, LockAcquireDeadline.UNBOUNDED, false, true);
    }

    @Override
    public CoroutineLockHold lockRead(LockNamespace ns, String identity) {
        return lock(KeyRef.of(ns, identity), CoroutineLockMode.SHARED, optionsOf(ns), LockAcquireDeadline.UNBOUNDED, false, true);
    }

    @Override
    public CoroutineLockHold tryLockWrite(CoroutineLockKey key) {
        return lock(KeyRef.of(key), CoroutineLockMode.EXCLUSIVE, optionsOf(key), null, true, false);
    }

    @Override
    public CoroutineLockHold tryLockRead(CoroutineLockKey key) {
        return lock(KeyRef.of(key), CoroutineLockMode.SHARED, optionsOf(key), null, true, false);
    }

    @Override
    public CoroutineLockHold tryLockWrite(LockNamespace ns, long identity) {
        return lock(KeyRef.of(ns, identity), CoroutineLockMode.EXCLUSIVE, optionsOf(ns), null, true, false);
    }

    @Override
    public CoroutineLockHold tryLockRead(LockNamespace ns, long identity) {
        return lock(KeyRef.of(ns, identity), CoroutineLockMode.SHARED, optionsOf(ns), null, true, false);
    }

    @Override
    public CoroutineLockHold tryLockWrite(LockNamespace ns, String identity) {
        return lock(KeyRef.of(ns, identity), CoroutineLockMode.EXCLUSIVE, optionsOf(ns), null, true, false);
    }

    @Override
    public CoroutineLockHold tryLockWrite(CoroutineLockKey key, LockAcquireDeadline deadline) {
        return tryTimed(KeyRef.of(key), CoroutineLockMode.EXCLUSIVE, optionsOf(key), deadline);
    }

    @Override
    public CoroutineLockHold tryLockRead(CoroutineLockKey key, LockAcquireDeadline deadline) {
        return tryTimed(KeyRef.of(key), CoroutineLockMode.SHARED, optionsOf(key), deadline);
    }

    @Override
    public Future<CoroutineLockHold> lockWriteAsync(CoroutineLockKey key) {
        return lockAsync(KeyRef.of(key), CoroutineLockMode.EXCLUSIVE, optionsOf(key), LockAcquireDeadline.UNBOUNDED);
    }

    @Override
    public Future<CoroutineLockHold> lockWriteAsync(CoroutineLockKey key, LockAcquireDeadline deadline) {
        return lockAsync(KeyRef.of(key), CoroutineLockMode.EXCLUSIVE, optionsOf(key), deadline);
    }

    @Override
    public Future<CoroutineLockHold> lockWriteAsync(CoroutineLockKey key, CoroutineLockOptions options) {
        return lockAsync(KeyRef.of(key), CoroutineLockMode.EXCLUSIVE, options, LockAcquireDeadline.UNBOUNDED);
    }

    @Override
    public Future<CoroutineLockHold> lockWriteAsync(LockNamespace ns, long identity) {
        return lockAsync(KeyRef.of(ns, identity), CoroutineLockMode.EXCLUSIVE, optionsOf(ns), LockAcquireDeadline.UNBOUNDED);
    }

    @Override
    public Future<CoroutineLockHold> lockWriteAsync(LockNamespace ns, long identity, CoroutineLockOptions options) {
        return lockAsync(KeyRef.of(ns, identity), CoroutineLockMode.EXCLUSIVE, options, LockAcquireDeadline.UNBOUNDED);
    }

    @Override
    public Future<CoroutineLockHold> lockWriteAsync(LockNamespace ns, String identity) {
        return lockAsync(KeyRef.of(ns, identity), CoroutineLockMode.EXCLUSIVE, optionsOf(ns), LockAcquireDeadline.UNBOUNDED);
    }

    @Override
    public Future<CoroutineLockHold> lockWriteAsync(LockNamespace ns, String identity, CoroutineLockOptions options) {
        return lockAsync(KeyRef.of(ns, identity), CoroutineLockMode.EXCLUSIVE, options, LockAcquireDeadline.UNBOUNDED);
    }

    @Override
    public Future<CoroutineLockHold> lockReadAsync(CoroutineLockKey key) {
        return lockAsync(KeyRef.of(key), CoroutineLockMode.SHARED, optionsOf(key), LockAcquireDeadline.UNBOUNDED);
    }

    @Override
    public Future<CoroutineLockHold> lockReadAsync(CoroutineLockKey key, LockAcquireDeadline deadline) {
        return lockAsync(KeyRef.of(key), CoroutineLockMode.SHARED, optionsOf(key), deadline);
    }

    @Override
    public Future<CoroutineLockHold> lockReadAsync(CoroutineLockKey key, CoroutineLockOptions options) {
        return lockAsync(KeyRef.of(key), CoroutineLockMode.SHARED, options, LockAcquireDeadline.UNBOUNDED);
    }

    @Override
    public Future<CoroutineLockHold> lockReadAsync(LockNamespace ns, long identity) {
        return lockAsync(KeyRef.of(ns, identity), CoroutineLockMode.SHARED, optionsOf(ns), LockAcquireDeadline.UNBOUNDED);
    }

    @Override
    public Future<CoroutineLockHold> lockReadAsync(LockNamespace ns, long identity, CoroutineLockOptions options) {
        return lockAsync(KeyRef.of(ns, identity), CoroutineLockMode.SHARED, options, LockAcquireDeadline.UNBOUNDED);
    }

    @Override
    public boolean isWriteLocked(CoroutineLockKey key) {
        return isWriteLocked(KeyRef.of(key));
    }

    @Override
    public boolean isWriteLocked(LockNamespace ns, long identity) {
        return isWriteLocked(KeyRef.of(ns, identity));
    }

    @Override
    public int readHoldCount(CoroutineLockKey key) {
        return readHoldCount(KeyRef.of(key));
    }

    @Override
    public int readHoldCount(LockNamespace ns, long identity) {
        return readHoldCount(KeyRef.of(ns, identity));
    }

    @Override
    public int holdCount(CoroutineLockKey key) {
        return holdCount(KeyRef.of(key));
    }

    @Override
    public int holdCount(LockNamespace ns, long identity) {
        return holdCount(KeyRef.of(ns, identity));
    }

    @Override
    public int activeKeyCount() {
        return heldKeys.get();
    }

    @Override
    public int pendingCount() {
        return pendingGlobal.get();
    }

    @Override
    public int armedTimerCount() {
        return armedTimers.get();
    }

    @Override
    public CoroutineLockDiagnostics diagnostics(int topN) {
        int n = Math.max(1, topN);
        List<CoroutineLockDiagnostics.WaiterStat> waiters = new ArrayList<>();
        List<CoroutineLockDiagnostics.HoldStat> holds = new ArrayList<>();
        List<CoroutineLockDiagnostics.EntryStat> queues = new ArrayList<>();
        long now = System.nanoTime();
        forEachEntry((slot, entry) -> {
            String ns = entry.namespace.id();
            String digest = entry.digest();
            if (entry.writeOwner != null) {
                long holdMs = entry.holdStartedNanos == 0 ? 0 : (now - entry.holdStartedNanos) / 1_000_000L;
                holds.add(new CoroutineLockDiagnostics.HoldStat(ns, digest, "write", holdMs,
                        entry.writeOwner.toLogString()));
            }
            queues.add(new CoroutineLockDiagnostics.EntryStat(ns, digest, entry.pending, entry.readerCount(),
                    entry.writeOwner != null));
            for (LockWaiter w = entry.peekHead(); w != null; w = w.next) {
                waiters.add(new CoroutineLockDiagnostics.WaiterStat(ns, digest, w.mode.metricTag(),
                        (now - w.enqueueNanos) / 1_000_000L, w.lineage.toLogString()));
            }
        });
        waiters.sort((a, b) -> Long.compare(b.waitMillis(), a.waitMillis()));
        holds.sort((a, b) -> Long.compare(b.holdMillis(), a.holdMillis()));
        queues.sort((a, b) -> Integer.compare(b.queueDepth(), a.queueDepth()));
        return new CoroutineLockDiagnostics(
                heldKeys.get(), pendingGlobal.get(), armedTimers.get(),
                trim(waiters, n), trim(holds, n), trim(queues, n),
                waitForGraphText());
    }

    @Override
    public Future<Void> closeAsync() {
        return closeAsync(LockAcquireDeadline.after(
                        java.time.Duration.ofMillis(Math.max(1L, limits.closeDrainMs()))))
                .mapEmpty();
    }

    /**
     * graceful close（doc/54 §8.2/§8.3）：失败全部 waiter 后**轮询等待活跃 Hold 归零**——
     * 旧实现只等 waiter future（promise 已同步 fail，等价立即返回），从不等待 holder，
     * 停机时持锁写库流程可能被随后单例解绑截断。drain 轮询 50ms 粒度，预算耗尽返回
     * {@code drained=false} 与残留计数/现场。
     */
    @Override
    public Future<LockCloseResult> closeAsync(LockAcquireDeadline deadline) {
        closed = true;
        if (sweepTimerId >= 0) {
            vertx.cancelTimer(sweepTimerId);
            sweepTimerId = -1;
        }
        List<Future<CoroutineLockHold>> pendingFutures = new ArrayList<>();
        forEachEntry((slot, entry) -> {
            slot.stripeOf(entry).guard.lock();
            try {
                failQueue(entry, CoroutineLockRejectedException.closed(), pendingFutures);
            } finally {
                slot.stripeOf(entry).guard.unlock();
            }
        });
        if (!pendingFutures.isEmpty()) {
            // waiter promise 已在 failQueue 同步 fail，join 仅为形式完备（无等待）
            Future.join(pendingFutures);
        }
        return pollDrain(deadline);
    }

    private Future<LockCloseResult> pollDrain(LockAcquireDeadline deadline) {
        LockCloseResult snapshot = closeStateSnapshot(true);
        if (snapshot.isIdle()) {
            return Future.succeededFuture(snapshot);
        }
        if (deadline.expired()) {
            return Future.succeededFuture(new LockCloseResult(false,
                    snapshot.activeHolds(), snapshot.pendingAcquires(), diagnostics(5)));
        }
        long pollMs = Math.min(DRAIN_POLL_MILLIS,
                Math.max(1L, TimeUnit.NANOSECONDS.toMillis(deadline.remainingNanos())));
        Promise<LockCloseResult> next = Promise.promise();
        vertx.setTimer(pollMs, id -> pollDrain(deadline).onComplete(next));
        return next.future();
    }

    /** 停机统计（stripe guard 内读取）：Σ(writeHolds + totalReadHolds) 与 Σpending。 */
    private LockCloseResult closeStateSnapshot(boolean drained) {
        long[] acc = new long[2];
        forEachEntry((slot, entry) -> {
            slot.stripeOf(entry).guard.lock();
            try {
                acc[0] += entry.writeHolds + entry.totalReadHolds;
                acc[1] += entry.pending;
            } finally {
                slot.stripeOf(entry).guard.unlock();
            }
        });
        return new LockCloseResult(drained, (int) acc[0], (int) acc[1], null);
    }

    /**
     * doc/54 §7.4 不变式断言（诊断/测试路径，生产零成本）：INV54-3/4/5/6/8。
     * INV54-1/7 的 HoldStack↔entry 跨包对账与 INV54-9（fencingToken 恒 0）留待后续。
     */
    List<String> invariantViolations() {
        List<String> out = new ArrayList<>();
        long[] pendingSum = new long[1];
        forEachEntry((slot, entry) -> {
            slot.stripeOf(entry).guard.lock();
            try {
                entry.checkInvariants(out, entry.digest());
                pendingSum[0] += entry.pending;
            } finally {
                slot.stripeOf(entry).guard.unlock();
            }
        });
        if ((int) pendingSum[0] != pendingGlobal.get()) {
            out.add("INV54-6: pendingGlobal=" + pendingGlobal.get()
                    + " != Σentry.pending=" + pendingSum[0]);
        }
        return out;
    }

    void noteDuplicateClose() {
        MetricsManager.increment(LockMetric.DUPLICATE_CLOSE);
    }

    /** {@link FirstHold#releaseOnce} 唯一入口（doc/54 §5.1）。 */
    void releaseFirst(FirstHold hold) {
        releaseHoldInternal(hold, hold.entry, hold.mode, hold.lineage, hold.stack);
    }

    /** {@link ReentrantHold#releaseOnce} 唯一入口（doc/54 §5.1）。 */
    void releaseReentrant(ReentrantHold hold) {
        releaseHoldInternal(hold, hold.entry, hold.mode, hold.lineage, hold.stack);
    }

    private void releaseHoldInternal(AbstractCoroutineLockHold hold, LockEntry entry,
                                     CoroutineLockMode mode, CoroutineLineage lineage,
                                     CoroutineLockHoldStack stack) {
        NamespaceSlot slot = slotOf(entry.namespace);
        Stripe stripe = slot.stripeOf(entry);
        // 惰性 grants：无等待者（快路径常态）零分配，有等待者才建（§21.1 预算）
        List<Grant> grants = null;
        stripe.guard.lock();
        try {
            stack.remove(hold);
            if (mode.isWrite()) {
                entry.writeHolds--;
                if (entry.writeHolds == 0) {
                    entry.writeOwner = null;
                    entry.writeFence = 0;
                }
            } else {
                entry.decReadHolds(lineage);
            }
            recordHoldDuration(slot, entry, mode, optionsOf(entry.namespace).holdWarnMillis());
            if (entry.pending > 0) {
                grants = new ArrayList<>(4);
            }
            // afterRelease 内部：有等待者则授予（grants 已按需分配），无等待者两分支
            // 都在 peekHead()==null 处空转；noteIdle 必须无条件执行（heldKeys 记账）
            afterRelease(entry, mode, grants, optionsOf(entry.namespace));
            entry.version++;
            entry.publishHolders();
        } finally {
            stripe.guard.unlock();
        }
        completeGrants(grants);
    }

    /** {@link UpgradedHold#releaseOnce} 唯一入口：恢复 bundle 内挂起读层（doc/54 §5.2/§5.3）。 */
    void releaseUpgrade(UpgradedHold hold) {
        NamespaceSlot slot = slotOf(hold.entry.namespace);
        Stripe stripe = slot.stripeOf(hold.entry);
        List<Grant> grants = null;
        stripe.guard.lock();
        try {
            hold.entry.writeHolds = 0;
            hold.entry.writeOwner = null;
            hold.entry.writeFence = 0;
            for (int i = 0; i < hold.bundle.readLayers(); i++) {
                hold.entry.incReadHolds(hold.lineage);
            }
            hold.stack.resumeUpgraded(hold);
            if (hold.entry.pending > 0) {
                grants = new ArrayList<>(4);
            }
            grantReadersOnly(hold.entry, grants, optionsOf(hold.entry.namespace).readBatchMax());
            noteHeld(hold.entry);
            noteIdle(hold.entry);
            hold.entry.version++;
            hold.entry.publishHolders();
        } finally {
            stripe.guard.unlock();
        }
        completeGrants(grants);
    }

    CoroutineLockHold downgrade(FirstHold hold) {
        if (!hold.isHeld() || !hold.mode.isWrite()) {
            throw CoroutineLockRejectedException.illegalState("downgrade 仅可用于未释放的写句柄");
        }
        NamespaceSlot slot = slotOf(hold.entry.namespace);
        Stripe stripe = slot.stripeOf(hold.entry);
        List<Grant> grants = new ArrayList<>(4);
        FirstHold readHold;
        stripe.guard.lock();
        try {
            if (hold.entry.writeHolds != 1 || hold.entry.writeOwner == null) {
                throw CoroutineLockRejectedException.illegalState("写重入层未退完不可降级");
            }
            hold.markTransferred();
            hold.entry.incReadHolds(hold.lineage);
            hold.entry.writeOwner = null;
            hold.entry.writeHolds = 0;
            hold.entry.writeFence = 0;
            grantReadersOnly(hold.entry, grants, optionsOf(hold.entry.namespace).readBatchMax());
            hold.entry.version++;
            hold.entry.publishHolders();
            readHold = new FirstHold(this, hold.entry, CoroutineLockMode.SHARED, hold.lineage, hold.stack, 0L);
            hold.stack.replace(hold, readHold);
            MetricsManager.increment(LockMetric.DOWNGRADE_TOTAL, "namespace", hold.entry.namespace.id());
        } finally {
            stripe.guard.unlock();
        }
        completeGrants(grants);
        return readHold;
    }

    private CoroutineLockHold lock(KeyRef ref, CoroutineLockMode mode, CoroutineLockOptions options,
                                   LockAcquireDeadline deadline, boolean tryOnly, boolean blockingApi) {
        CoroutineLockOptions opts = options == null ? optionsOf(ref.ns) : options;
        if (blockingApi) {
            assertBlockingAllowed(opts);
        }
        CoroutineLockHold guarded = remoteGuardOrNull(ref, mode);
        if (guarded != null) {
            return guarded;
        }
        Outcome o = acquire(ref, mode, opts, tryOnly, deadline);
        if (o.hold != null) {
            return o.hold;
        }
        if (o.future == null) {
            if (tryOnly) {
                // tryLock 立即语义：未命中返回 null（旧行为保持）
                return null;
            }
            // T54-DL-01：等待型显式预算已耗尽，不入队直接失败
            throw CoroutineLockRejectedException.queueTimeout(
                    "lock deadline exhausted key=" + ref.ns.id() + ":"
                            + (ref.isLong() ? ref.longId : ref.strId));
        }
        return joinHold(o.future);
    }

    private CoroutineLockHold tryTimed(KeyRef ref, CoroutineLockMode mode, CoroutineLockOptions base,
                                       LockAcquireDeadline deadline) {
        assertBlockingAllowed(base);
        CoroutineLockHold guarded = remoteGuardOrNull(ref, mode);
        if (guarded != null) {
            return guarded;
        }
        Outcome o = acquire(ref, mode, base, false, deadline);
        if (o.hold != null) {
            return o.hold;
        }
        if (o.future == null) {
            return null;
        }
        try {
            return joinHold(o.future);
        } catch (CoroutineLockRejectedException e) {
            if (e.reason() == CoroutineLockRejectedException.Reason.QUEUE_TIMEOUT) {
                return null;
            }
            throw e;
        }
    }

    private Future<CoroutineLockHold> lockAsync(KeyRef ref, CoroutineLockMode mode, CoroutineLockOptions options,
                                                LockAcquireDeadline deadline) {
        CoroutineLockOptions opts = options == null ? optionsOf(ref.ns) : options;
        CoroutineLockHold guarded;
        try {
            guarded = remoteGuardOrNull(ref, mode);
        } catch (LockFailureException e) {
            return Future.failedFuture(e); // async 契约：纪律错误走 Future 不走 throw
        }
        if (guarded != null) {
            return Future.succeededFuture(guarded);
        }
        Outcome o = acquire(ref, mode, opts, false, deadline);
        if (o.hold != null) {
            return Future.succeededFuture(o.hold);
        }
        if (o.future != null) {
            return o.future;
        }
        return Future.failedFuture(CoroutineLockRejectedException.queueTimeout(
                "lock deadline exhausted key=" + ref.ns.id() + ":"
                        + (ref.isLong() ? ref.longId : ref.strId)));
    }

    private Outcome acquire(KeyRef ref, CoroutineLockMode mode, CoroutineLockOptions opts, boolean tryOnly,
                            LockAcquireDeadline deadline) {
        if (closed) {
            throw CoroutineLockRejectedException.closed();
        }
        CoroutineLineage lineage = CoroutineLineages.current();
        CoroutineLockHoldStack stack = CoroutineLineages.holdStack();
        if (stack.size() >= opts.maxHoldDepth()) {
            throw CoroutineLockRejectedException.holdDepth(opts.maxHoldDepth());
        }
        NamespaceSlot slot = slotOf(ref.ns);
        Stripe stripe = slot.stripe(ref);
        Outcome outcome;
        stripe.guard.lock();
        try {
            if (closed) {
                throw CoroutineLockRejectedException.closed();
            }
            LockEntry entry = slot.getOrCreate(stripe, ref, limits.maxEntriesPerNamespace());
            outcome = mode.isWrite()
                    ? acquireWrite(slot, entry, lineage, stack, opts, tryOnly, deadline)
                    : acquireRead(slot, entry, lineage, stack, opts, tryOnly, deadline);
        } finally {
            stripe.guard.unlock();
        }
        return outcome;
    }

    // ==================== key 归属裁决（docs/refactor/53 §14.3 → doc/54 §3.1 简化） ====================

    /**
     * 归属裁决（doc/54 D54-1/D54-2）：协程锁是<b>进程内</b>互斥工具——
     * 唯一 owner 由业务路由/激活系统保证，锁核心不再做远端 owner fail-fast。
     * 保留的唯一分支是 permit 重入（§14.3.1 第 1 行）：当前 LockContext 持匹配活跃
     * permit 时返回 {@code PermitReentryHold} 本地重入（授权传播的合法形态，锁的移动由持有方授予）。
     */
    private CoroutineLockHold remoteGuardOrNull(KeyRef ref, CoroutineLockMode mode) {
        if (closed) {
            return null;
        }
        return permitReentryOrNull(ref, mode);
    }

    /**
     * §14.3.1 第 1 行匹配：当前 LockContext 持活跃 permit，且 namespace + key 摘要
     * + mode 足够（写请求须 WRITE_AUTHORITY）。permit 过期/epoch 失配由
     * {@code hasActivePermit()} 内部判定（§14.2）。
     */
    private CoroutineLockHold permitReentryOrNull(KeyRef ref, CoroutineLockMode mode) {
        org.playmore.common.lock.LockPropagation propagation = org.playmore.common.lock.LockContexts.current();
        if (propagation == null || !propagation.hasActivePermit()) {
            return null;
        }
        org.playmore.common.lock.LockScopeSnapshot scope = propagation.scope();
        if (!ref.ns.id().equals(scope.namespaceId())) {
            return null;
        }
        // keyDigest 可为 null（hintFromCurrentLineage 合成的 HINT_ONLY 快照无 key 信息）
        org.playmore.common.lock.LockKeyDigest digest = scope.keyDigest();
        if (digest == null || !keyDigestHex(ref).equals(digest.hex())) {
            return null;
        }
        if (mode.isWrite() && !propagation.hasWriteAuthority()) {
            return null; // 读 permit 不足以写重入（§14.3.1 第 2 行 → 远端 acquire）
        }
        return new PermitReentryHold(mode);
    }

    /** 复用 {@link CoroutineLockKey#digestOf} 单一真相源——不得复制公式。 */
    private static String keyDigestHex(KeyRef ref) {
        return CoroutineLockKey.digestOf(ref.isLong()
                ? CoroutineLockKey.hashOf(ref.ns(), ref.longId())
                : CoroutineLockKey.hashOf(ref.ns(), ref.strId()));
    }

    private Outcome acquireWrite(NamespaceSlot slot, LockEntry entry, CoroutineLineage lineage,
                                 CoroutineLockHoldStack stack, CoroutineLockOptions opts, boolean tryOnly,
                                 LockAcquireDeadline deadline) {
        int familyReads = entry.upgradeReadHolds(lineage);
        int selfReads = entry.readHoldsOf(lineage);
        if (familyReads > 0) {
            if (selfReads > 0
                    && opts.upgradePolicy() == UpgradePolicy.INSTANT_ONLY
                    && familyReads == entry.totalReadHolds
                    && entry.writeOwner == null
                    && entry.pendingWriters == 0) {
                entry.clearReadHolds(lineage);
                entry.writeOwner = lineage;
                entry.writeHolds = 1;
                entry.writeFence = nextFence(entry);
                noteHeld(entry);
                // doc/54 §5.2：挂起 n 个真实读 Hold 进 UpgradeBundle，写句柄合并代表
                AbstractCoroutineLockHold[] suspended = stack.suspendReadsOf(entry, selfReads);
                UpgradedHold upgraded = new UpgradedHold(this, entry, lineage, stack, new UpgradeBundle(suspended));
                stack.push(upgraded, false);
                entry.holdStartedNanos = System.nanoTime();
                entry.publishHolders();
                MetricsManager.increment(LockMetric.UPGRADE_INSTANT, "namespace", entry.namespace.id());
                return Outcome.hold(upgraded);
            }
            MetricsManager.increment(LockMetric.UPGRADE_REJECTED, "namespace", entry.namespace.id());
            throw CoroutineLockRejectedException.upgradeForbidden(entry.namespace, entry.digest(), lineage, familyReads);
        }
        if (lineage.isSelfOrDescendantOf(entry.writeOwner)) {
            if (org.playmore.common.lock.CoroutineLineages.isInboundHint()) {
                throw CoroutineLockRejectedException.forgedLineage();
            }
            entry.writeHolds++;
            ReentrantHold hold = new ReentrantHold(this, entry, CoroutineLockMode.EXCLUSIVE, lineage, stack);
            stack.push(hold, opts.captureStack());
            slot.reentWrite.increment();
            return Outcome.hold(hold);
        }
        if (entry.writeOwner == null && entry.totalReadHolds == 0 && entry.pending == 0) {
            entry.writeOwner = lineage;
            entry.writeHolds = 1;
            entry.writeFence = nextFence(entry);
            entry.holdStartedNanos = System.nanoTime();
            noteHeld(entry);
            FirstHold hold = new FirstHold(this, entry, CoroutineLockMode.EXCLUSIVE, lineage, stack, entry.writeFence);
            stack.push(hold, opts.captureStack());
            entry.publishHolders();
            slot.fastWrite.increment();
            return Outcome.hold(hold);
        }
        return enqueue(entry, lineage, stack, CoroutineLockMode.EXCLUSIVE, opts, tryOnly, deadline);
    }

    private Outcome acquireRead(NamespaceSlot slot, LockEntry entry, CoroutineLineage lineage,
                                CoroutineLockHoldStack stack, CoroutineLockOptions opts, boolean tryOnly,
                                LockAcquireDeadline deadline) {
        if (entry.readHoldsOf(lineage) > 0) {
            if (entry.readerCount() >= opts.maxReadHolders() && entry.readHoldsOf(lineage) == 0) {
                throw CoroutineLockRejectedException.overflow("max-read-holders");
            }
            entry.incReadHolds(lineage);
            ReentrantHold hold = new ReentrantHold(this, entry, CoroutineLockMode.SHARED, lineage, stack);
            stack.push(hold, opts.captureStack());
            slot.reentRead.increment();
            return Outcome.hold(hold);
        }
        if (entry.writeOwner != null) {
            if (lineage.isSelfOrDescendantOf(entry.writeOwner)) {
                entry.incReadHolds(lineage);
                ReentrantHold hold = new ReentrantHold(this, entry, CoroutineLockMode.SHARED, lineage, stack);
                stack.push(hold, opts.captureStack());
                slot.reentRead.increment();
                return Outcome.hold(hold);
            }
            return enqueue(entry, lineage, stack, CoroutineLockMode.SHARED, opts, tryOnly, deadline);
        }
        if (entry.pendingWriters > 0 && !entry.inReadBatchWindow(System.nanoTime())) {
            return enqueue(entry, lineage, stack, CoroutineLockMode.SHARED, opts, tryOnly, deadline);
        }
        if (entry.readerCount() >= opts.maxReadHolders() && entry.readHoldsOf(lineage) == 0) {
            throw CoroutineLockRejectedException.overflow("max-read-holders=" + opts.maxReadHolders());
        }
        entry.incReadHolds(lineage);
        if (entry.holdStartedNanos == 0) {
            entry.holdStartedNanos = System.nanoTime();
        }
        noteHeld(entry);
        FirstHold hold = new FirstHold(this, entry, CoroutineLockMode.SHARED, lineage, stack, 0L);
        stack.push(hold, opts.captureStack());
        slot.fastRead.increment();
        return Outcome.hold(hold);
    }

    private Outcome enqueue(LockEntry entry, CoroutineLineage lineage, CoroutineLockHoldStack stack,
                            CoroutineLockMode mode, CoroutineLockOptions opts, boolean tryOnly,
                            LockAcquireDeadline deadline) {
        if (tryOnly) {
            MetricsManager.increment(LockMetric.ACQUIRE_RESULT, "namespace", entry.namespace.id(),
                    "mode", mode.metricTag(), "result", "busy");
            return Outcome.busy();
        }
        LockAcquireDeadline budget = deadline == null ? LockAcquireDeadline.UNBOUNDED : deadline;
        if (budget.expired()) {
            // T54-DL-01：预算耗尽不入队，立即失败（等待型抛 QUEUE_TIMEOUT / tryTimed 返回 null）
            MetricsManager.increment(LockMetric.ACQUIRE_RESULT, "namespace", entry.namespace.id(),
                    "mode", mode.metricTag(), "result", "timeout");
            return Outcome.busy();
        }
        int maxPending = Math.min(opts.maxPendingPerKey(), limits.maxPendingPerKey());
        if (entry.pending >= maxPending || pendingGlobal.get() >= limits.maxPendingGlobal()) {
            MetricsManager.increment(LockMetric.ACQUIRE_RESULT, "namespace", entry.namespace.id(),
                    "mode", mode.metricTag(), "result", "overflow");
            throw CoroutineLockRejectedException.overflow("pending overflow key=" + entry.digest());
        }
        if (opts.deadlockDetect()) {
            deadlockPathCheck(lineage, entry, stack, opts.maxDeadlockProbeDepth());
        }
        Promise<CoroutineLockHold> promise = Promise.promise();
        LockWaiter waiter = new LockWaiter(lineage, mode, opts.lane(), promise, Vertx.currentContext());
        entry.enqueue(waiter);
        pendingGlobal.incrementAndGet();
        waitingOn.put(lineage, entry);
        if (budget.deadlineNanos() != Long.MAX_VALUE) {
            // waiter 超时收口到锁状态机：到期由 timer 摘队（stripe guard 内），杜绝幽灵 Hold
            long remainingMillis = TimeUnit.NANOSECONDS.toMillis(budget.remainingNanos());
            waiter.deadlineTimerId = vertx.setTimer(Math.max(1L, remainingMillis),
                    id -> onTimeout(entry, waiter));
            armedTimers.incrementAndGet();
        }
        MetricsManager.increment(LockMetric.ACQUIRE_RESULT, "namespace", entry.namespace.id(),
                "mode", mode.metricTag(), "result", "queued");
        return Outcome.queued(promise.future());
    }

    private void deadlockPathCheck(CoroutineLineage requester, LockEntry target,
                                   CoroutineLockHoldStack stack, int maxDepth) {
        LockEntry[] held = stack.snapshotEntries();
        if (held.length == 0) {
            return;
        }
        List<LockDeadlockReporter.Hop> hops = new ArrayList<>();
        LockEntry entry = target;
        int depth = 0;
        boolean sibling = false;
        while (entry != null && depth++ < maxDepth) {
            LockEntry.HolderSnap snap = entry.holderSnap;
            List<CoroutineLineage> holders = new ArrayList<>();
            if (snap.write() != null) {
                holders.add(snap.write());
            }
            if (snap.readers() != null) {
                holders.addAll(List.of(snap.readers()));
            }
            LockEntry next = null;
            for (CoroutineLineage h : holders) {
                if (requester.isSelfOrDescendantOf(h)) {
                    continue;
                }
                if (requester.sameRoot(h) && requester.isSiblingOf(h)) {
                    sibling = true;
                }
                LockEntry wait = waitingOn.get(h);
                if (wait == null) {
                    continue;
                }
                hops.add(new LockDeadlockReporter.Hop(h,
                        entry.namespace.id(), entry.digest(), entry.writeOwner != null ? "W" : "R",
                        wait.namespace.id(), wait.digest(), "W"));
                for (LockEntry already : held) {
                    if (wait == already) {
                        MetricsManager.increment(LockMetric.DEADLOCK_DETECTED, "namespace", target.namespace.id());
                        String text = LockDeadlockReporter.render(hops, sibling);
                        throw new CoroutineLockRejectedException(
                                sibling ? CoroutineLockRejectedException.Reason.SIBLING_DEADLOCK
                                        : CoroutineLockRejectedException.Reason.DEADLOCK,
                                text);
                    }
                }
                next = wait;
            }
            entry = next;
        }
    }

    private void onTimeout(LockEntry entry, LockWaiter waiter) {
        NamespaceSlot slot = slotOf(entry.namespace);
        Stripe stripe = slot.stripeOf(entry);
        List<Grant> grants = new ArrayList<>(2);
        stripe.guard.lock();
        try {
            if (!waiter.tryTransition(LockWaiter.WAITING, LockWaiter.TIMEOUT)) {
                return;
            }
            if (waiter.entry != null) {
                entry.dequeue(waiter);
                pendingGlobal.decrementAndGet();
            }
            cancelTimerLocked(waiter);
            waitingOn.remove(waiter.lineage);
            MetricsManager.increment(LockMetric.ACQUIRE_RESULT, "namespace", entry.namespace.id(),
                    "mode", waiter.mode.metricTag(), "result", "timeout");
            if (entry.isIdle()) {
                grantNext(entry, grants, optionsOf(entry.namespace));
            }
        } finally {
            stripe.guard.unlock();
        }
        waiter.promise.fail(CoroutineLockRejectedException.queueTimeout(
                "lock deadline exhausted key=" + entry.digest() + " lineage=" + waiter.lineage.toLogString()));
        completeGrants(grants);
    }

    private void afterRelease(LockEntry entry, CoroutineLockMode mode, List<Grant> grants,
                              CoroutineLockOptions opts) {
        if (entry.writeOwner == null && entry.totalReadHolds == 0) {
            grantNext(entry, grants, opts);
        } else if (entry.writeOwner == null && mode.isWrite()) {
            grantReadersOnly(entry, grants, opts.readBatchMax());
        }
        noteIdle(entry);
    }

    private void grantNext(LockEntry entry, List<Grant> grants, CoroutineLockOptions opts) {
        LockWaiter w = entry.peekHead();
        if (w == null) {
            return;
        }
        if (w.mode.isWrite()) {
            grantWriter(entry, w, grants);
        } else {
            grantReaderBatch(entry, grants, opts.readBatchMax());
            if (opts.readBatchWindowMillis() > 0) {
                entry.readBatchWindowUntilNanos = System.nanoTime()
                        + TimeUnit.MILLISECONDS.toNanos(opts.readBatchWindowMillis());
            }
        }
    }

    private void grantWriter(LockEntry entry, LockWaiter w, List<Grant> grants) {
        entry.dequeue(w);
        pendingGlobal.decrementAndGet();
        if (!w.tryTransition(LockWaiter.WAITING, LockWaiter.GRANTED)) {
            grantNext(entry, grants, optionsOf(entry.namespace));
            return;
        }
        cancelTimerLocked(w);
        waitingOn.remove(w.lineage);
        entry.writeOwner = w.lineage;
        entry.writeHolds = 1;
        entry.writeFence = nextFence(entry);
        entry.holdStartedNanos = System.nanoTime();
        noteHeld(entry);
        CoroutineLockHoldStack stack = CoroutineLineages.holdStackOf(w.lineage);
        FirstHold hold = new FirstHold(this, entry, CoroutineLockMode.EXCLUSIVE, w.lineage, stack, entry.writeFence);
        stack.push(hold, false);
        entry.publishHolders();
        grants.add(new Grant(w, hold));
    }

    private void grantReaderBatch(LockEntry entry, List<Grant> grants, int batchMax) {
        grantReadersOnly(entry, grants, batchMax);
    }

    private void grantReadersOnly(LockEntry entry, List<Grant> grants, int batchMax) {
        int granted = 0;
        while (granted < batchMax) {
            LockWaiter w = entry.peekHead();
            if (w == null || w.mode.isWrite()) {
                break;
            }
            entry.dequeue(w);
            pendingGlobal.decrementAndGet();
            if (!w.tryTransition(LockWaiter.WAITING, LockWaiter.GRANTED)) {
                continue;
            }
            cancelTimerLocked(w);
            waitingOn.remove(w.lineage);
            entry.incReadHolds(w.lineage);
            if (entry.holdStartedNanos == 0) {
                entry.holdStartedNanos = System.nanoTime();
            }
            noteHeld(entry);
            CoroutineLockHoldStack stack = CoroutineLineages.holdStackOf(w.lineage);
            FirstHold hold = new FirstHold(this, entry, CoroutineLockMode.SHARED, w.lineage, stack, 0L);
            stack.push(hold, false);
            grants.add(new Grant(w, hold));
            granted++;
        }
    }

    private void failQueue(LockEntry entry, Throwable error, List<Future<CoroutineLockHold>> sink) {
        LockWaiter w;
        while ((w = entry.peekHead()) != null) {
            entry.dequeue(w);
            pendingGlobal.decrementAndGet();
            cancelTimerLocked(w);
            waitingOn.remove(w.lineage);
            if (w.tryTransition(LockWaiter.WAITING, LockWaiter.CANCELLED)) {
                w.promise.fail(error);
                sink.add(w.promise.future());
            }
        }
    }

    private void cancelTimerLocked(LockWaiter waiter) {
        if (waiter.deadlineTimerId >= 0) {
            vertx.cancelTimer(waiter.deadlineTimerId);
            waiter.deadlineTimerId = -1;
            armedTimers.decrementAndGet();
        }
    }

    private void completeGrants(List<Grant> grants) {
        if (grants == null || grants.isEmpty()) {
            return;
        }
        for (Grant g : grants) {
            completeOnOwner(g.waiter, g.hold);
        }
    }

    private void completeOnOwner(LockWaiter waiter, CoroutineLockHold hold) {
        Context ctx = waiter.submitContext;
        Runnable complete = () -> waiter.promise.complete(hold);
        if (ctx == null) {
            complete.run();
            return;
        }
        ctx.runOnContext(v -> complete.run());
    }

    private void noteHeld(LockEntry entry) {
        if (entry.freeSinceNanos != 0L) {
            entry.freeSinceNanos = 0L;
            heldKeys.incrementAndGet();
        }
    }

    private void noteIdle(LockEntry entry) {
        if (entry.writeOwner == null && entry.totalReadHolds == 0 && entry.freeSinceNanos == 0L) {
            entry.freeSinceNanos = System.nanoTime();
            heldKeys.decrementAndGet();
        }
    }

    /**
     * fence 经 {@link LockFenceIssuer} SPI 签发（doc/54 D54-3/D54-4）；
     * 生产装配为 {@link LockFenceIssuer#NO_FENCE}（恒 0）。
     * 禁止再用可回收 {@code LockEntry.version} 生成 token。
     */
    private long nextFence(LockEntry entry) {
        return entry.isLongKey()
                ? fenceIssuer.issue(entry.namespace, entry.longIdentity, null)
                : fenceIssuer.issue(entry.namespace, 0L, entry.strIdentity);
    }

    /**
     * {@code -Dplaymore.lock.holdMetricsAll=true} 恢复 HOLD_DURATION 全量记录
     * （默认慢持有直方图：仅 ≥ hold-warn-ms 的持有进 Timer，docs/53 §20.1/§21.1——
     * 快路径预算与全量直方图的取舍开关，计数器 FASTPATH/REENTRANT 始终全量）。
     */
    private static final boolean HOLD_METRICS_ALL =
            Boolean.getBoolean("playmore.lock.holdMetricsAll");

    private void recordHoldDuration(NamespaceSlot slot, LockEntry entry,
                                    CoroutineLockMode mode, long holdWarnMillis) {
        if (entry.holdStartedNanos <= 0) {
            return;
        }
        long dur = System.nanoTime() - entry.holdStartedNanos;
        if (HOLD_METRICS_ALL
                || dur >= TimeUnit.MILLISECONDS.toNanos(Math.max(1L, holdWarnMillis))) {
            (mode.isWrite() ? slot.holdWrite : slot.holdRead).record(dur, TimeUnit.NANOSECONDS);
        }
    }

    private void sweepIdle() {
        long ttl = TimeUnit.MILLISECONDS.toNanos(limits.entryIdleTtlMs());
        long now = System.nanoTime();
        int budget = limits.sweepBatch();
        for (NamespaceSlot slot : slots.values()) {
            if (budget <= 0) {
                return;
            }
            budget -= slot.sweep(now, ttl, budget);
        }
    }

    private void assertBlockingAllowed(CoroutineLockOptions opts) {
        if (!opts.blockingAllowed()) {
            throw CoroutineLockRejectedException.blockingNotAllowed(
                    "namespace blocking-allowed=false，请使用 lockAsync()");
        }
        Context ctx = Vertx.currentContext();
        if (ctx != null && ctx.isEventLoopContext()) {
            throw CoroutineLockRejectedException.blockingNotAllowed(
                    "EVENT_LOOP 上禁止 lock()/tryLock(timeout)，请使用 lockAsync()");
        }
    }

    private boolean isWriteLocked(KeyRef ref) {
        NamespaceSlot slot = slots.get(ref.ns.index());
        if (slot == null) {
            return false;
        }
        Stripe stripe = slot.stripe(ref);
        stripe.guard.lock();
        try {
            LockEntry e = slot.peek(stripe, ref);
            return e != null && e.writeOwner != null;
        } finally {
            stripe.guard.unlock();
        }
    }

    private int readHoldCount(KeyRef ref) {
        NamespaceSlot slot = slots.get(ref.ns.index());
        if (slot == null) {
            return 0;
        }
        Stripe stripe = slot.stripe(ref);
        stripe.guard.lock();
        try {
            LockEntry e = slot.peek(stripe, ref);
            return e == null ? 0 : e.totalReadHolds;
        } finally {
            stripe.guard.unlock();
        }
    }

    private int holdCount(KeyRef ref) {
        CoroutineLineage lin = CoroutineLineages.currentOrNull();
        if (lin == null) {
            return 0;
        }
        NamespaceSlot slot = slots.get(ref.ns.index());
        if (slot == null) {
            return 0;
        }
        Stripe stripe = slot.stripe(ref);
        stripe.guard.lock();
        try {
            LockEntry e = slot.peek(stripe, ref);
            if (e == null) {
                return 0;
            }
            int n = e.readHoldsOf(lin);
            if (e.writeOwner != null && lin.isSelfOrDescendantOf(e.writeOwner)) {
                n += e.writeHolds;
            }
            return n;
        } finally {
            stripe.guard.unlock();
        }
    }

    private NamespaceSlot slotOf(LockNamespace ns) {
        return slots.computeIfAbsent(ns.index(),
                i -> new NamespaceSlot(ns, stripeMask + 1));
    }

    private void forEachEntry(EntryConsumer consumer) {
        for (NamespaceSlot slot : slots.values()) {
            slot.forEach(consumer);
        }
    }

    private String waitForGraphText() {
        StringBuilder sb = new StringBuilder();
        waitingOn.forEach((lin, entry) -> sb.append(lin.toLogString())
                .append(" -> ").append(entry.namespace.id()).append('/').append(entry.digest())
                .append('\n'));
        return sb.toString();
    }

    private static CoroutineLockOptions optionsOf(LockNamespace ns) {
        return ns == null ? CoroutineLockOptions.DEFAULT : ns.coroutineOptions();
    }

    private static CoroutineLockOptions optionsOf(CoroutineLockKey key) {
        return key == null ? CoroutineLockOptions.DEFAULT : optionsOf(key.namespace());
    }

    private static CoroutineLockHold joinHold(Future<CoroutineLockHold> future) {
        if (future.isComplete()) {
            if (future.succeeded()) {
                return future.result();
            }
            throw wrap(future.cause());
        }
        try {
            if (Thread.currentThread().isVirtual()) {
                return PmFuture.await(future);
            }
            return future.toCompletionStage().toCompletableFuture().join();
        } catch (CompletionException e) {
            throw wrap(e.getCause() == null ? e : e.getCause());
        }
    }

    private static RuntimeException wrap(Throwable t) {
        if (t instanceof RuntimeException re) {
            return re;
        }
        if (t instanceof Error err) {
            throw err;
        }
        return new CoroutineLockRejectedException(CoroutineLockRejectedException.Reason.ILLEGAL_STATE,
                t == null ? "lock failed" : t.getMessage());
    }

    private static <T> List<T> trim(List<T> list, int n) {
        return list.size() <= n ? list : new ArrayList<>(list.subList(0, n));
    }

    static long mix64(long z) {
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        return z ^ (z >>> 31);
    }

    record Grant(LockWaiter waiter, CoroutineLockHold hold) {
    }

    record Outcome(CoroutineLockHold hold, Future<CoroutineLockHold> future) {
        static Outcome hold(CoroutineLockHold h) {
            return new Outcome(h, null);
        }

        static Outcome queued(Future<CoroutineLockHold> f) {
            return new Outcome(null, f);
        }

        static Outcome busy() {
            return new Outcome(null, null);
        }
    }

    record KeyRef(LockNamespace ns, long longId, String strId) {
        static KeyRef of(LockNamespace ns, long id) {
            return new KeyRef(Objects.requireNonNull(ns, "ns"), id, null);
        }

        static KeyRef of(LockNamespace ns, String id) {
            return new KeyRef(Objects.requireNonNull(ns, "ns"), 0L, Objects.requireNonNull(id, "identity"));
        }

        static KeyRef of(CoroutineLockKey key) {
            Objects.requireNonNull(key, "key");
            if (key instanceof CoroutineLockKey.LongKey lk) {
                return of(lk.namespace(), lk.identity());
            }
            return of(key.namespace(), ((CoroutineLockKey.StringKey) key).identity());
        }

        boolean isLong() {
            return strId == null;
        }
    }

    final class NamespaceSlot {
        final LockNamespace ns;
        final Stripe[] stripes;
        final AtomicInteger entries = new AtomicInteger();
        // 预解析指标句柄（docs/53 §21.1 快路径预算）：每 namespace 一次解析，
        // 快路径 increment/record 零字符串构建零分配；名称与 tag 组合仍来自
        // LockMetric 枚举（AGENTS.md §2 合规）。慢路径（enqueue/timeout/upgrade 等）
        // 频次低，仍走 MetricsManager 门面。
        final Counter fastWrite;
        final Counter fastRead;
        final Counter reentWrite;
        final Counter reentRead;
        final Timer holdWrite;
        final Timer holdRead;

        NamespaceSlot(LockNamespace ns, int stripeCount) {
            this.ns = ns;
            this.stripes = new Stripe[stripeCount];
            for (int i = 0; i < stripeCount; i++) {
                stripes[i] = new Stripe(this);
            }
            this.fastWrite = MetricsManager.counter(LockMetric.FASTPATH_TOTAL,
                    "namespace", ns.id(), "mode", "write");
            this.fastRead = MetricsManager.counter(LockMetric.FASTPATH_TOTAL,
                    "namespace", ns.id(), "mode", "read");
            this.reentWrite = MetricsManager.counter(LockMetric.REENTRANT_TOTAL,
                    "namespace", ns.id(), "mode", "write");
            this.reentRead = MetricsManager.counter(LockMetric.REENTRANT_TOTAL,
                    "namespace", ns.id(), "mode", "read");
            this.holdWrite = MetricsManager.cachedTimer(LockMetric.HOLD_DURATION,
                    "namespace", ns.id(), "mode", "write");
            this.holdRead = MetricsManager.cachedTimer(LockMetric.HOLD_DURATION,
                    "namespace", ns.id(), "mode", "read");
        }

        Stripe stripe(KeyRef ref) {
            long id = ref.isLong() ? ref.longId : MIX * ref.strId.hashCode();
            return stripes[(int) (mix64(id) & stripeMask)];
        }

        Stripe stripeOf(LockEntry entry) {
            long id = entry.strIdentity == null ? entry.longIdentity : MIX * entry.strIdentity.hashCode();
            return stripes[(int) (mix64(id) & stripeMask)];
        }

        LockEntry peek(Stripe stripe, KeyRef ref) {
            return ref.isLong() ? stripe.longTable.get(ref.longId)
                    : stripe.strTable == null ? null : stripe.strTable.get(ref.strId);
        }

        LockEntry getOrCreate(Stripe stripe, KeyRef ref, int maxEntries) {
            LockEntry existing = peek(stripe, ref);
            if (existing != null) {
                return existing;
            }
            if (entries.get() >= maxEntries) {
                stripe.sweep(System.nanoTime(), TimeUnit.MILLISECONDS.toNanos(limits.entryIdleTtlMs()), 64);
                if (entries.get() >= maxEntries) {
                    throw CoroutineLockRejectedException.overflow(
                            "max-entries-per-namespace=" + maxEntries + " ns=" + ns.id());
                }
            }
            LockEntry created = new LockEntry(ns, ref.longId, ref.strId);
            if (ref.isLong()) {
                stripe.longTable.put(ref.longId, created);
            } else {
                if (stripe.strTable == null) {
                    stripe.strTable = new ConcurrentHashMap<>();
                }
                stripe.strTable.put(ref.strId, created);
            }
            entries.incrementAndGet();
            return created;
        }

        int sweep(long now, long ttl, int budget) {
            int removed = 0;
            for (Stripe stripe : stripes) {
                if (removed >= budget) {
                    break;
                }
                stripe.guard.lock();
                try {
                    removed += stripe.sweep(now, ttl, budget - removed);
                } finally {
                    stripe.guard.unlock();
                }
            }
            return removed;
        }

        void forEach(EntryConsumer consumer) {
            for (Stripe stripe : stripes) {
                stripe.guard.lock();
                try {
                    stripe.longTable.forEach((k, e) -> consumer.accept(this, e));
                    if (stripe.strTable != null) {
                        stripe.strTable.forEach((k, e) -> consumer.accept(this, e));
                    }
                } finally {
                    stripe.guard.unlock();
                }
            }
        }
    }

    final class Stripe {
        final NamespaceSlot owner;
        final ReentrantLock guard = new ReentrantLock();
        final LongOpenTable longTable = new LongOpenTable();
        Map<String, LockEntry> strTable;

        Stripe(NamespaceSlot owner) {
            this.owner = owner;
        }

        int sweep(long now, long ttl, int budget) {
            List<Long> longDead = new ArrayList<>();
            longTable.forEach((k, e) -> {
                if (longDead.size() < budget && e.isIdle() && e.freeSinceNanos > 0
                        && now - e.freeSinceNanos >= ttl) {
                    longDead.add(k);
                }
            });
            for (Long k : longDead) {
                longTable.remove(k);
                owner.entries.decrementAndGet();
            }
            int removed = longDead.size();
            if (strTable != null) {
                int remain = budget - removed;
                List<String> strDead = new ArrayList<>();
                strTable.forEach((k, e) -> {
                    if (strDead.size() < remain && e.isIdle() && e.freeSinceNanos > 0
                            && now - e.freeSinceNanos >= ttl) {
                        strDead.add(k);
                    }
                });
                for (String k : strDead) {
                    strTable.remove(k);
                    owner.entries.decrementAndGet();
                }
                removed += strDead.size();
            }
            return removed;
        }
    }

    @FunctionalInterface
    interface EntryConsumer {
        void accept(NamespaceSlot slot, LockEntry entry);
    }

    final class RwView implements CoroutineReadWriteLock {
        private final KeyRef ref;
        private final View read = new View(CoroutineLockMode.SHARED);
        private final View write = new View(CoroutineLockMode.EXCLUSIVE);

        RwView(KeyRef ref) {
            this.ref = ref;
        }

        @Override
        public CoroutineLockView readLock() {
            return read;
        }

        @Override
        public CoroutineLockView writeLock() {
            return write;
        }

        @Override
        public CoroutineLockStateView state() {
            NamespaceSlot slot = slots.get(ref.ns.index());
            if (slot == null) {
                return new CoroutineLockStateView(false, 0, 0, 0, 0, 0);
            }
            Stripe stripe = slot.stripe(ref);
            stripe.guard.lock();
            try {
                LockEntry e = slot.peek(stripe, ref);
                if (e == null) {
                    return new CoroutineLockStateView(false, 0, 0, 0, 0, 0);
                }
                return new CoroutineLockStateView(e.writeOwner != null, e.totalReadHolds, e.pending,
                        e.pendingWriters, holdCount(ref), e.version);
            } finally {
                stripe.guard.unlock();
            }
        }

        final class View implements CoroutineLockView {
            private final CoroutineLockMode mode;

            View(CoroutineLockMode mode) {
                this.mode = mode;
            }

            @Override
            public CoroutineLockHold lock() {
                return StripedCoroutineLock.this.lock(ref, mode, optionsOf(ref.ns),
                        LockAcquireDeadline.UNBOUNDED, false, true);
            }

            @Override
            public CoroutineLockHold lock(CoroutineLockOptions options) {
                return StripedCoroutineLock.this.lock(ref, mode, options,
                        LockAcquireDeadline.UNBOUNDED, false, true);
            }

            @Override
            public CoroutineLockHold lock(LockAcquireDeadline deadline) {
                return StripedCoroutineLock.this.lock(ref, mode, optionsOf(ref.ns), deadline, false, true);
            }

            @Override
            public CoroutineLockHold tryLock() {
                return StripedCoroutineLock.this.lock(ref, mode, optionsOf(ref.ns), null, true, false);
            }

            @Override
            public CoroutineLockHold tryLock(LockAcquireDeadline deadline) {
                return tryTimed(ref, mode, optionsOf(ref.ns), deadline);
            }

            @Override
            public Future<CoroutineLockHold> lockAsync() {
                return StripedCoroutineLock.this.lockAsync(ref, mode, optionsOf(ref.ns),
                        LockAcquireDeadline.UNBOUNDED);
            }

            @Override
            public Future<CoroutineLockHold> lockAsync(CoroutineLockOptions options) {
                return StripedCoroutineLock.this.lockAsync(ref, mode, options, LockAcquireDeadline.UNBOUNDED);
            }

            @Override
            public Future<CoroutineLockHold> lockAsync(LockAcquireDeadline deadline) {
                return StripedCoroutineLock.this.lockAsync(ref, mode, optionsOf(ref.ns), deadline);
            }

            @Override
            public boolean isHeldByCurrentLineage() {
                return StripedCoroutineLock.this.holdCount(ref) > 0;
            }

            @Override
            public int holdCount() {
                return StripedCoroutineLock.this.holdCount(ref);
            }

            @Override
            public CoroutineLockMode mode() {
                return mode;
            }
        }
    }
}
