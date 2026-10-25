package org.playmore.api.security.detector;

import org.playmore.api.security.CheatDetector;
import org.playmore.api.security.CheatEvent;
import org.playmore.common.config.AppConfig;

import java.util.concurrent.ConcurrentHashMap;

/**
 * 操作频率检测器 —— 检测玩家在短时间内发送过多相同类型的操作。
 * <p>
 * <b>检测逻辑</b>：
 * <ul>
 *   <li>使用滑动窗口计数器（固定窗口简化版）</li>
 *   <li>每个玩家 + cmdId 维度独立计数</li>
 *   <li>窗口内操作次数超过阈值则触发告警</li>
 * </ul>
 * <p>
 * <b>配置</b>：
 * <ul>
 *   <li>{@code security.frequency.window-ms}：窗口大小（毫秒），默认 1000</li>
 *   <li>{@code security.frequency.max-ops}：窗口内最大操作数，默认 30</li>
 *   <li>{@code security.frequency.severity}：触发时的严重程度，默认 5</li>
 * </ul>
 * <p>
 * <b>线程模型</b>：每个 PlayerActor 持有独立的检测器实例（或通过 DetectContext 区分），
 * 但本实现使用 ConcurrentHashMap 支持多线程安全访问（兼容 Gateway 层调用）。
 *
 * @author playmore
 */
public final class FrequencyDetector implements CheatDetector {

    private final long windowMs;
    private final int maxOps;
    private final int severity;

    /** 计数器：key = roleId:cmdId, value = WindowCounter */
    private final ConcurrentHashMap<String, WindowCounter> counters = new ConcurrentHashMap<>();

    public FrequencyDetector() {
        this.windowMs = AppConfig.getLong("security.frequency.window-ms", 1000);
        this.maxOps = AppConfig.getInt("security.frequency.max-ops", 30);
        this.severity = AppConfig.getInt("security.frequency.severity", 5);
    }

    @Override
    public String name() {
        return "FrequencyDetector";
    }

    @Override
    public CheatEvent check(DetectContext context) {
        String key = context.roleId() + ":" + context.cmdId();
        WindowCounter counter = counters.computeIfAbsent(key, k -> new WindowCounter());

        int count = counter.increment(context.timestamp(), windowMs);
        if (count > maxOps) {
            return CheatEvent.of(
                    context.roleId(),
                    name(),
                    CheatEvent.CAT_OP_FREQUENCY,
                    severity,
                    String.format("操作频率超限: cmdId=%d, count=%d/%d in %dms",
                            context.cmdId(), count, maxOps, windowMs),
                    String.format("cmdId=%d,count=%d,window=%dms", context.cmdId(), count, windowMs)
            );
        }
        return null;
    }

    @Override
    public boolean isEnabled() {
        return AppConfig.getBoolean("security.frequency.enabled", true);
    }

    /**
     * 清理过期计数器（定期调用，防止内存泄漏）。
     *
     * @param expireMs 超过此时间未更新的计数器将被清理
     */
    public void cleanup(long expireMs) {
        long now = System.currentTimeMillis();
        counters.entrySet().removeIf(entry ->
                now - entry.getValue().lastUpdateTime > expireMs);
    }

    /**
     * 固定窗口计数器。
     * <p>
     * 简化版滑动窗口：窗口过期后重置计数。
     * 对于反外挂场景足够精确（不需要精确到毫秒级的滑动窗口）。
     */
    private static final class WindowCounter {
        long windowStart;
        int count;
        long lastUpdateTime;

        int increment(long nowMs, long windowMs) {
            lastUpdateTime = nowMs;
            if (nowMs - windowStart >= windowMs) {
                // 窗口过期，重置
                windowStart = nowMs;
                count = 1;
            } else {
                count++;
            }
            return count;
        }
    }
}
