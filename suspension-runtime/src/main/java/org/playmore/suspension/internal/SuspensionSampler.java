package org.playmore.suspension.internal;

import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 采样决策（FR-008 / NFR-PERF-004）。
 * <p>
 * 优先级：注解显式采样率 &gt; {@code logic-overrides} 按逻辑名覆盖 &gt; 全局默认采样率。
 * 嵌套作用域的一致决策由 {@code SuspensionScope} 保证（存在活动父作用域时直接继承，
 * 不再重复计算随机数）。
 *
 * @author playmore
 */
public final class SuspensionSampler {

    private final double globalRate;
    private final Map<String, Double> overrides;

    public SuspensionSampler(SuspensionConfig config) {
        this.globalRate = config.defaultSampleRate();
        this.overrides = config.logicOverrides();
    }

    /** 测试专用 */
    public SuspensionSampler(double globalRate, Map<String, Double> overrides) {
        this.globalRate = globalRate;
        this.overrides = overrides == null ? Map.of() : overrides;
    }

    /**
     * @param logicName    逻辑名称
     * @param explicitRate 显式采样率（&lt;0 表示未指定，走配置链）
     */
    public boolean shouldSample(String logicName, double explicitRate) {
        double rate = explicitRate >= 0
                ? explicitRate
                : (logicName != null ? overrides.getOrDefault(logicName, globalRate) : globalRate);
        if (rate <= 0) {
            return false;
        }
        if (rate >= 1) {
            return true;
        }
        return ThreadLocalRandom.current().nextDouble() < rate;
    }

    public double effectiveRate(String logicName, double explicitRate) {
        if (explicitRate >= 0) {
            return explicitRate;
        }
        return logicName != null ? overrides.getOrDefault(logicName, globalRate) : globalRate;
    }
}
