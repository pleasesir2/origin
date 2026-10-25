package org.playmore.game.domain.logic.playerservice;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.util.JvmMemoryEstimator;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 玩家内存指标采样器（共享单例，线程安全）。
 */
public final class PlayerMemoryMetrics {

    private static final Logger log = LogManager.getLogger(PlayerMemoryMetrics.class);

    public static final String PLAYER_MEMORY_TOTAL = "player.memory.total";
    public static final String PLAYER_MEMORY_AVG = "player.memory.avg";
    public static final String PLAYER_MEMORY_MAX = "player.memory.max";

    private static volatile PlayerMemoryMetrics INSTANCE;

    private final AtomicInteger windowCount = new AtomicInteger(0);
    private final AtomicLong windowTotalBytes = new AtomicLong(0);
    private final AtomicLong windowMaxBytes = new AtomicLong(0);

    private final AtomicLong gaugeTotal = new AtomicLong(0);
    private final AtomicLong gaugeAvg = new AtomicLong(0);
    private final AtomicLong gaugeMax = new AtomicLong(0);

    private PlayerMemoryMetrics() {
    }

    public static PlayerMemoryMetrics getInstance() {
        return INSTANCE;
    }

    public static void register(io.micrometer.core.instrument.MeterRegistry registry) {
        PlayerMemoryMetrics metrics = new PlayerMemoryMetrics();
        INSTANCE = metrics;

        MetricsManager.gauge(PLAYER_MEMORY_TOTAL, metrics.gaugeTotal, AtomicLong::doubleValue);
        MetricsManager.gauge(PLAYER_MEMORY_AVG, metrics.gaugeAvg, AtomicLong::doubleValue);
        MetricsManager.gauge(PLAYER_MEMORY_MAX, metrics.gaugeMax, AtomicLong::doubleValue);

        io.micrometer.core.instrument.Gauge.builder("player.db.dirty.count",
                        (java.util.function.Supplier<Number>) PlayerActor::dbDirtyPlayerCount)
                .description("存在未落盘脏数据的在线玩家数")
                .register(registry);

        org.playmore.common.transport.util.TracedTimer.setPeriodic(30_000,
                org.playmore.common.transport.util.TimerDefine.PlayerMemoryFlush,
                _ -> metrics.flushWindow());

        log.info("PlayerMemoryMetrics 注册完成");
    }

    public void report(PlayerActor actor) {
        long playerBytes = actor.estimateMemoryBytes();
        windowCount.incrementAndGet();
        windowTotalBytes.addAndGet(playerBytes);
        windowMaxBytes.updateAndGet(current -> Math.max(current, playerBytes));
    }

    private void flushWindow() {
        int count = windowCount.getAndSet(0);
        long total = windowTotalBytes.getAndSet(0);
        long max = windowMaxBytes.getAndSet(0);

        gaugeTotal.set(total);
        gaugeAvg.set(count > 0 ? total / count : 0);
        gaugeMax.set(max);

        if (count > 0 && log.isDebugEnabled()) {
            log.debug("玩家内存窗口刷新: {} 人, 总计 {}, 平均 {}, 最大 {}",
                    count,
                    JvmMemoryEstimator.humanReadable(total),
                    JvmMemoryEstimator.humanReadable(total / count),
                    JvmMemoryEstimator.humanReadable(max));
        }
    }
}
