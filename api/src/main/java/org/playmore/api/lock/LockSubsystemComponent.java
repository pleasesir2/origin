package org.playmore.api.lock;

import com.google.inject.Singleton;
import io.vertx.core.Vertx;
import jakarta.inject.Inject;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.NotNull;
import org.playmore.api.lock.config.LockConfig;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.concurrent.lock.CoroutineLockLimits;
import org.playmore.common.concurrent.lock.CoroutineLocks;
import org.playmore.common.concurrent.lock.LockAcquireDeadline;
import org.playmore.common.concurrent.lock.LockCloseResult;
import org.playmore.common.concurrent.lock.StripedCoroutineLock;
import org.playmore.common.lock.PermitInbox;
import org.playmore.common.util.VertxHolder;

/**
 * 进程级锁子系统装配（docs/refactor/53 §28.2 → doc/54 §10.2 精简）。
 * <p>
 * 只装配本地互斥：{@code CoroutineLocks.bindProcess(striped)}，不装
 * player/shard epoch resolver（fence/owner 域已随 doc/54 D54-2/D54-3 删除，
 * {@code fencingToken()} 生产恒 0）。limits 完整对应 core config。
 */
@Singleton
public class LockSubsystemComponent implements ComponentLifecycle {

    private static final Logger log = LogManager.getLogger(LockSubsystemComponent.class);

    public LockSubsystemComponent() {
    }

    @Override
    public String name() {
        return "lock-subsystem";
    }

    @Override
    public void start() {
        LockConfig config = LockConfig.get();
        if (!config.enabled()) {
            log.info("[start] 协程锁子系统跳过（lock.enabled=false）");
            return;
        }
        LockConfig.LocalSettings local = config.local();
        CoroutineLockLimits limits = getCoroutineLockLimits(local, config);
        StripedCoroutineLock striped = CoroutineLocks.create(VertxHolder.vertx, limits);
        CoroutineLocks.bindProcess(striped);
        PermitInbox.INSTANCE.setMaxSharedPermits(config.defaultsSettings().maxSharedPermits());
        log.info("[start] ==================== 协程锁子系统启动完成（进程内互斥，fence=NONE/owner=业务路由保证，"
                + "striped={} pendingPerKey={} ====================",
                limits.resolvedStripeCount(), local.maxPendingPerKey());
    }

    @NotNull
    private CoroutineLockLimits getCoroutineLockLimits(LockConfig.LocalSettings local, LockConfig config) {
        CoroutineLockLimits dft = CoroutineLockLimits.DEFAULT;
        return new CoroutineLockLimits(
                local.maxPendingPerKey(),
                local.maxPendingGlobal(),
                local.maxActiveKeys(),
                local.holdWarnMillis(),
                dft.maxReadHolders(),
                dft.maxHoldDepth(),
                dft.maxBranchDepth(),
                config.defaultsSettings().stripeCount(),
                dft.maxDeadlockProbeDepth(),
                dft.entrySweepIntervalMs(),
                dft.entryIdleTtlMs(),
                dft.sweepBatch(),
                dft.closeDrainMs());
    }

    @Override
    public void stop() {
        if (CoroutineLocks.isBound()) {
            // doc/54 §8.4：await graceful close 并消费 LockCloseResult——
            // 区分「drain 干净」与「超时残留」（旧 Future<Void> 黑盒无法观测后者）
            long budgetMillis = Math.max(1_000L, CoroutineLockLimits.DEFAULT.closeDrainMs());
            try {
                LockCloseResult result = CoroutineLocks.requireProcess()
                        .closeAsync(LockAcquireDeadline.after(
                                java.time.Duration.ofMillis(budgetMillis)))
                        .toCompletionStage().toCompletableFuture()
                        .get(budgetMillis / 1000 + 5, java.util.concurrent.TimeUnit.SECONDS);
                if (result.drained()) {
                    log.info("[stop] 协程锁 drain 完成：{}", result);
                } else {
                    log.warn("[stop] 协程锁 drain 超时残留：{} —— 活跃 Hold={}，排队={}，"
                                    + "top 持有/等待见 diagnostics（可能存在泄漏 Hold）",
                            result, result.activeHolds(), result.pendingAcquires());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("[stop] 协程锁 drain 被中断");
            } catch (Exception e) {
                log.warn("[stop] 协程锁 drain 未在时限内完成: {}", e.getMessage());
            }
            CoroutineLocks.unbind();
            log.info("[stop] ==================== 协程锁子系统停止完成====================");
        }
    }
}
