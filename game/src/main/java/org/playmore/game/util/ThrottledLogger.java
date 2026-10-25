package org.playmore.game.util;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 限频日志器——按 key 对重复日志做时间窗口限频，防止异常/风暴路径刷爆日志文件。
 * <p>
 * <b>时间源</b>：使用 {@link System#nanoTime()}（任务约束：间隔/期限一律 nanoTime，业务时间才用 currentTimeMillis）。
 * <p>
 * <b>key 约定</b>：调用方传入少量固定字符串（如 {@code "scene.push.stale"}），
 * 内部以 ConcurrentHashMap 缓存每个 key 的最近放行时间，key 有界不会无限增长。
 * <p>
 * <b>线程安全</b>：窗口判定与刷新使用 CAS，并发下同一窗口最多一个线程放行；
 * 本项目调用点均在 Verticle 单线程上下文，实际无竞争。
 *
 * @author playmore
 */
public final class ThrottledLogger {

    /**
     * 默认限频窗口（毫秒）
     */
    public static final long DEFAULT_INTERVAL_MS = 10_000;

    private final Logger log;
    private final long intervalNanos;
    private final ConcurrentHashMap<String, AtomicLong> lastLogNanosByKey = new ConcurrentHashMap<>();

    private ThrottledLogger(Logger log, long intervalMs) {
        this.log = log;
        this.intervalNanos = intervalMs * 1_000_000L;
    }

    /**
     * 以默认窗口（10s）创建限频日志器。
     *
     * @param clazz 日志归属类
     * @return 限频日志器
     */
    public static ThrottledLogger of(Class<?> clazz) {
        return new ThrottledLogger(LogManager.getLogger(clazz), DEFAULT_INTERVAL_MS);
    }

    /**
     * 以自定义窗口创建限频日志器。
     *
     * @param clazz      日志归属类
     * @param intervalMs 限频窗口（毫秒）
     * @return 限频日志器
     */
    public static ThrottledLogger of(Class<?> clazz, long intervalMs) {
        return new ThrottledLogger(LogManager.getLogger(clazz), intervalMs);
    }

    /**
     * 判断该 key 当前是否放行（放行则刷新窗口起点）。
     *
     * @param key 限频 key（固定字符串）
     * @return true 表示本次应输出日志
     */
    public boolean allow(String key) {
        long now = System.nanoTime();
        AtomicLong last = lastLogNanosByKey.computeIfAbsent(key, k -> new AtomicLong(Long.MIN_VALUE));
        while (true) {
            long prev = last.get();
            // 注意：prev 为 Long.MIN_VALUE（首次）时禁止做减法，避免溢出
            if (prev != Long.MIN_VALUE && now - prev < intervalNanos) {
                return false;
            }
            if (last.compareAndSet(prev, now)) {
                return true;
            }
        }
    }

    /**
     * 限频 warn 日志。
     *
     * @param key    限频 key
     * @param format 日志格式（log4j2 {} 占位符）
     * @param args   参数（最后一个为 Throwable 时按异常打印）
     */
    public void warn(String key, String format, Object... args) {
        if (allow(key)) {
            log.warn(format, args);
        }
    }

    /**
     * 限频 info 日志。
     *
     * @param key    限频 key
     * @param format 日志格式
     * @param args   参数
     */
    public void info(String key, String format, Object... args) {
        if (allow(key)) {
            log.info(format, args);
        }
    }
}
