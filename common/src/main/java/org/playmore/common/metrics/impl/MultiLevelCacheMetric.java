package org.playmore.common.metrics.impl;

import org.playmore.common.metrics.Metric;

/**
 * 多级缓存（{@code org.playmore.api.cache.multilevel.MultiLevelCache}）域指标。
 * <p>
 * tags 约定：{@code cache} = 缓存实例名（如 {@code player}），{@code tier} = 层名
 * （如 {@code pinned} / {@code weighted} / {@code lru}），{@code cause} = 淘汰原因
 * （{@code CAPACITY} / {@code EXPIRED}）。
 *
 * @author playmore
 */
public enum MultiLevelCacheMetric implements Metric {

    /** 本层命中次数（getIfPresent / getAsync 快速路径，tag: cache） */
    HIT_COUNT("mlcache.hit.count"),

    /** 全层未命中次数（tag: cache） */
    MISS_COUNT("mlcache.miss.count"),

    /** 异步加载成功次数（tag: cache） */
    LOAD_SUCCESS("mlcache.load.success"),

    /** 异步加载失败次数（loader 异常；超时单列 {@link #LOAD_TIMEOUT}，tag: cache） */
    LOAD_FAILURE("mlcache.load.failure"),

    /** 异步加载逻辑超时次数（loadTimeout 到期，doc/50 §9 语义，tag: cache） */
    LOAD_TIMEOUT("mlcache.load.timeout"),

    /**
     * 退役卸载超过告警时限的次数（tag: cache）。
     * 只告警，屏障继续等到卸载成功，不会因为到点放行。
     */
    RETIRE_TIMEOUT("mlcache.retire.timeout"),

    /**
     * 退役卸载快重试耗尽、转入低频后台重试的次数（tag: cache）。
     * 进入该状态时 +1，后续后台失败不再累加。告警可看增量，持续未解开看 {@link #RETIRE_UNRESOLVED_OPEN}。
     */
    RETIRE_UNRESOLVED("mlcache.retire.unresolved"),

    /**
     * 当前仍未解开的退役屏障数（gauge，tag: cache）。
     * 告警条件：值 &gt; 0。快重试耗尽后保持到后台重试成功。
     */
    RETIRE_UNRESOLVED_OPEN("mlcache.retire.unresolved.open"),

    /** 加载占位后 double-check 命中已缓存值的零 IO 短路次数（tag: cache） */
    SHORT_CIRCUIT("mlcache.short.circuit"),

    /** 真淘汰次数（容量/空闲过期，最后一次真淘汰才计，降级不计，tag: cache/tier/cause） */
    EVICT_COUNT("mlcache.evict.count"),

    /** 逐级降级次数（上层牺牲者移入下一可淘汰层，tag: cache/from/to） */
    DEMOTE_COUNT("mlcache.demote.count"),

    /** 回升次数（promoteOnAccess：被读取的节点移回目标层，tag: cache/from/to） */
    PROMOTE_COUNT("mlcache.promote.count"),

    /** 读记录缓冲丢弃数 gauge（有损设计，仅降低排序精度；结构性写入永不丢弃，tag: cache） */
    BUFFER_DROPPED("mlcache.buffer.dropped"),

    /** 在途异步加载数 gauge（tag: cache） */
    INFLIGHT_SIZE("mlcache.inflight.size"),

    /** 各层容量占用 gauge（按策略 weigh 记账，默认条数，tag: cache/tier） */
    TIER_SIZE("mlcache.tier.size"),

    ;

    private final String metricName;

    MultiLevelCacheMetric(String metricName) {
        this.metricName = metricName;
    }

    @Override
    public String metricName() {
        return metricName;
    }
}
