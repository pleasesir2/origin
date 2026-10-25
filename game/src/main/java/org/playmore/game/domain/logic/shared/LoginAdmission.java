package org.playmore.game.domain.logic.shared;

import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.PlayerMetric;
import org.playmore.common.util.PmFuture;
import org.playmore.common.util.VertxHolder;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 单服登录准入：在线上限 + 有界 FIFO 排队。
 * <p>
 * 未满时一次 CAS 占槽。已在线重连和同一角色的重复登录不占新槽。
 * 满了才进队列，用 {@link PmFuture#await} 等待；队列也满或等待超时直接拒绝。
 * 下线把空出来的槽转给队首，不拿锁。
 */
public final class LoginAdmission {

    private static final Logger log = LogManager.getLogger(LoginAdmission.class);

    private final int maxOnline;
    private final int maxQueued;
    private final long waitMs;
    /** 剩余可发槽。转给排队者时不增减，避免和入队交错丢唤醒。 */
    private final AtomicInteger available;
    private final AtomicInteger queuedCount = new AtomicInteger();
    private final Set<Long> reserved = ConcurrentHashMap.newKeySet();
    private final ConcurrentLinkedQueue<Waiter> queue = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean closed = new AtomicBoolean();

    public LoginAdmission(int maxOnline, int maxQueued, long waitMs) {
        this.maxOnline = Math.max(1, maxOnline);
        this.maxQueued = Math.max(0, maxQueued);
        this.waitMs = Math.max(0L, waitMs);
        this.available = new AtomicInteger(this.maxOnline);
        try {
            MetricsManager.gauge(PlayerMetric.LOGIN_QUEUED, this, LoginAdmission::queued);
        } catch (Throwable t) {
            log.debug("登录排队 Gauge 注册失败（不影响准入）: {}", t.toString());
        }
    }

    public int occupied() {
        return maxOnline - available.get();
    }

    public int queued() {
        return queuedCount.get();
    }

    /**
     * @param alreadyOnline 已在在线集合里（重连），不占新槽
     * @return null = 拒绝（停服、队列满或等待超时）
     */
    public Permit admit(long roleId, boolean alreadyOnline) {
        if (closed.get()) {
            reject("stopping");
            return null;
        }
        if (alreadyOnline || reserved.contains(roleId)) {
            return Permit.shared();
        }
        Reserve first = tryReserve(roleId);
        if (first == Reserve.OK) {
            return Permit.fresh(this, roleId);
        }
        if (first == Reserve.DUPLICATE) {
            return Permit.shared();
        }
        if (maxQueued == 0) {
            reject("full");
            return null;
        }
        Waiter waiter = new Waiter();
        if (queuedCount.incrementAndGet() > maxQueued || closed.get()) {
            queuedCount.decrementAndGet();
            reject(closed.get() ? "stopping" : "queue");
            return null;
        }
        queue.offer(waiter);
        Reserve raced = tryReserve(roleId);
        if (raced == Reserve.OK || raced == Reserve.DUPLICATE) {
            boolean cancelled = waiter.cancel();
            if (queue.remove(waiter)) {
                queuedCount.decrementAndGet();
            }
            if (!cancelled) {
                releaseOne();
            }
            if (closed.get()) {
                if (raced == Reserve.OK) {
                    reserved.remove(roleId);
                    releaseOne();
                }
                reject("stopping");
                return null;
            }
            return raced == Reserve.OK ? Permit.fresh(this, roleId) : Permit.shared();
        }
        if (!waiter.await(waitMs) && !waiter.signaled()) {
            waiter.cancel();
            if (queue.remove(waiter)) {
                queuedCount.decrementAndGet();
            }
            reject(closed.get() ? "stopping" : "timeout");
            return null;
        }
        if (closed.get() || !reserved.add(roleId)) {
            releaseOne();
            if (closed.get()) {
                reject("stopping");
                return null;
            }
            return Permit.shared();
        }
        return Permit.fresh(this, roleId);
    }

    /** 进入在线集合。预约转正不重复计数；没有预约则补占一个槽。 */
    public void onOnline(long roleId) {
        if (reserved.remove(roleId)) {
            return;
        }
        if (!take()) {
            available.decrementAndGet();
        }
    }

    /** 离开在线集合，把槽交给队列或归还。 */
    public void onOffline() {
        releaseOne();
    }

    /** 登录失败或断线发生在进入在线集合之前。 */
    public void cancelReservation(long roleId) {
        if (reserved.remove(roleId)) {
            releaseOne();
        }
    }

    /** 停服：唤醒全部排队者并拒绝后续准入。 */
    public void close() {
        closed.set(true);
        Waiter waiter;
        while ((waiter = queue.poll()) != null) {
            queuedCount.decrementAndGet();
            waiter.cancel();
        }
    }

    private Reserve tryReserve(long roleId) {
        if (!take()) {
            return Reserve.FULL;
        }
        if (reserved.add(roleId)) {
            return Reserve.OK;
        }
        releaseOne();
        return Reserve.DUPLICATE;
    }

    private boolean take() {
        while (true) {
            int now = available.get();
            if (now <= 0) {
                return false;
            }
            if (available.compareAndSet(now, now - 1)) {
                return true;
            }
        }
    }

    private void releaseOne() {
        Waiter waiter = queue.poll();
        if (waiter != null) {
            queuedCount.decrementAndGet();
            if (waiter.signal()) {
                return;
            }
        }
        available.incrementAndGet();
        Waiter late = queue.poll();
        if (late != null) {
            queuedCount.decrementAndGet();
            if (late.signal()) {
                available.decrementAndGet();
            }
        }
    }

    private static void reject(String reason) {
        try {
            MetricsManager.increment(PlayerMetric.LOGIN_REJECTED, "reason", reason);
        } catch (Throwable ignored) {
            // 指标不可用不得影响拒绝结果
        }
    }

    private enum Reserve {
        OK, FULL, DUPLICATE
    }

    /**
     * 一次登录占槽。{@link #commit()} 之后 {@link #close()} 不再归还，槽一直留到下线。
     */
    public static final class Permit {
        private final LoginAdmission gate;
        private final long roleId;
        private final boolean reserved;
        private final AtomicBoolean finished = new AtomicBoolean();
        private volatile boolean committed;

        private Permit(LoginAdmission gate, long roleId, boolean reserved) {
            this.gate = gate;
            this.roleId = roleId;
            this.reserved = reserved;
        }

        private static Permit shared() {
            return new Permit(null, 0L, false);
        }

        private static Permit fresh(LoginAdmission gate, long roleId) {
            return new Permit(gate, roleId, true);
        }

        public void commit() {
            committed = true;
        }

        public void close() {
            if (!reserved || committed || gate == null) {
                return;
            }
            if (finished.compareAndSet(false, true)) {
                gate.cancelReservation(roleId);
            }
        }
    }

    /** 0 = 排队中，1 = 已领到槽，2 = 已取消。 */
    private static final class Waiter {
        private static final int QUEUED = 0;
        private static final int SIGNALED = 1;
        private static final int CANCELLED = 2;

        private final AtomicInteger state = new AtomicInteger(QUEUED);
        private final Promise<Boolean> done = Promise.promise();

        boolean signal() {
            if (!state.compareAndSet(QUEUED, SIGNALED)) {
                return false;
            }
            done.tryComplete(true);
            return true;
        }

        boolean cancel() {
            if (!state.compareAndSet(QUEUED, CANCELLED)) {
                return false;
            }
            done.tryComplete(false);
            return true;
        }

        boolean signaled() {
            return state.get() == SIGNALED;
        }

        boolean await(long waitMs) {
            Vertx vertx = VertxHolder.vertx;
            long timerId = -1;
            if (waitMs > 0 && vertx != null) {
                timerId = vertx.setTimer(waitMs, id -> cancel());
            }
            try {
                return Boolean.TRUE.equals(PmFuture.await(done.future()));
            } catch (Exception e) {
                return signaled();
            } finally {
                if (timerId >= 0) {
                    vertx.cancelTimer(timerId);
                }
            }
        }
    }
}
