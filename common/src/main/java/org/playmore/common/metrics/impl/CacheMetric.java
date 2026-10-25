package org.playmore.common.metrics.impl;

import org.playmore.common.metrics.Metric;

/**
 * 异步加载缓存域指标（tag: cache=缓存名）。
 * <p>
 * 对应通用设施 {@code org.playmore.api.cache.AsyncLoadCache}（doc/refactor/43 §9）：
 * 命中/未命中/加载成败与耗时/在途规模/短路次数统一经 {@code MetricsManager} 记录，
 * {@code cache} tag 区分多实例（登录缓存 {@code login.account_role}、文档缓存 {@code doc.<collection>} 等）。
 *
 * @author playmore
 */
public enum CacheMetric implements Metric {

    /** 正缓存命中次数（快速路径 getIfPresent 命中） */
    HIT_COUNT("cache.hit.count"),

    /** 正缓存未命中次数（快速路径 getIfPresent 未命中，不含 get() 内 double-check） */
    MISS_COUNT("cache.miss.count"),

    /** 加载成功次数（loader 正常完成，含短路以外的全部路径） */
    LOAD_SUCCESS("cache.load.success"),

    /** 加载失败次数（loader 失败 / 同步异常；超时单列 {@link #LOAD_TIMEOUT}，doc/50 §9.4） */
    LOAD_FAILURE("cache.load.failure"),

    /** 加载逻辑超时次数（loadTimeout 到期按失败完成；持续非零应先修底层超时与连接池，doc/50 §9.4） */
    LOAD_TIMEOUT("cache.load.timeout"),

    /** 加载耗时分布（从发起 loader 到完成/失败/超时） */
    LOAD_DURATION("cache.load.duration"),

    /** 在途加载条目规模 gauge（当前正在查库的 key 数，瞬时值） */
    INFLIGHT_SIZE("cache.inflight.size"),

    /** 占位后 double-check 命中正缓存、经 reviver 零 IO 短路的次数（竞态窗口观测） */
    SHORT_CIRCUIT("cache.short.circuit"),

    ;

    private final String metricName;

    CacheMetric(String metricName) {
        this.metricName = metricName;
    }

    @Override
    public String metricName() {
        return metricName;
    }
}
