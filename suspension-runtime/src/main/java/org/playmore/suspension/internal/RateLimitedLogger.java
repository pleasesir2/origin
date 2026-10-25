package org.playmore.suspension.internal;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * 按 key 限频的日志器（FR-009 / §14 告警频率限制）。
 * <p>
 * 仅用于作用域关闭后的汇总路径与 JFR 事件消费，禁止用于挂起热路径。
 * key 数量设防御上限，避免逻辑名误用导致内存增长。
 *
 * @author playmore
 */
public final class RateLimitedLogger {

    private static final int MAX_KEYS = 4096;

    private final Logger logger;
    private final long intervalNanos;
    private final Map<String, Long> lastLogNanos = new ConcurrentHashMap<>();

    public RateLimitedLogger(Class<?> category, long intervalSeconds) {
        this.logger = LogManager.getLogger(category);
        this.intervalNanos = TimeUnit.SECONDS.toNanos(Math.max(1, intervalSeconds));
    }

    /**
     * 同一 key 在间隔内只输出一次 WARN。
     *
     * @return true 表示本次实际输出了日志
     */
    public boolean warn(String key, Supplier<String> message) {
        return warn(key, message, null);
    }

    /**
     * 同一 key 在间隔内只输出一次 WARN，并附带异常堆栈（{@code thrown} 为 null 时等同无堆栈版本）。
     *
     * @return true 表示本次实际输出了日志
     */
    public boolean warn(String key, Supplier<String> message, Throwable thrown) {
        if (!allow(key)) {
            return false;
        }
        if (thrown == null) {
            logger.warn(message.get());
        } else {
            logger.warn(message.get(), thrown);
        }
        return true;
    }

    private boolean allow(String key) {
        if (lastLogNanos.size() > MAX_KEYS) {
            lastLogNanos.clear();
        }
        long now = System.nanoTime();
        Long last = lastLogNanos.get(key);
        if (last != null && now - last < intervalNanos) {
            return false;
        }
        lastLogNanos.put(key, now);
        return true;
    }
}
