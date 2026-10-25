package org.playmore.suspension.internal;

import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedThread;
import jdk.jfr.consumer.RecordingStream;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.suspension.internal.SuspensionReporter.PinnedEvent;

import java.time.Duration;

/**
 * JFR pinning 辅助监控（FR-012 / §19.11）。
 * <p>
 * 生产环境常驻：仅开启低频、长阈值的 {@code jdk.VirtualThreadPinned}。
 * JFR 事件异步交付，不参与业务作用域同步结果计算；
 * 回调中不做慢速 IO，仅转换为 {@link PinnedEvent} 投入有界队列。
 *
 * @author playmore
 */
public final class JfrPinnedMonitor implements AutoCloseable {

    private static final Logger log = LogManager.getLogger(JfrPinnedMonitor.class);

    private final RecordingStream stream;

    private JfrPinnedMonitor(RecordingStream stream) {
        this.stream = stream;
    }

    /**
     * 按配置启动 pinning 监控；未启用或启动失败返回 null（fail-open）。
     */
    public static JfrPinnedMonitor start(SuspensionConfig config) {
        if (!config.jfrPinnedEnabled()) {
            return null;
        }
        try {
            RecordingStream rs = new RecordingStream();
            rs.enable("jdk.VirtualThreadPinned")
                    .withThreshold(Duration.ofMillis(config.jfrPinnedThresholdMs()))
                    .withStackTrace();
            rs.onEvent("jdk.VirtualThreadPinned",
                    event -> onPinned(event, config.serviceName()));
            rs.startAsync();
            log.info("JFR VirtualThreadPinned 监控已启动, threshold={}ms", config.jfrPinnedThresholdMs());
            return new JfrPinnedMonitor(rs);
        } catch (Throwable t) {
            log.warn("JFR VirtualThreadPinned 监控启动失败（已忽略，不影响检测）: {}", t.toString());
            return null;
        }
    }

    private static void onPinned(RecordedEvent event, String serviceName) {
        try {
            RecordedThread thread = event.getThread("eventThread");
            String threadName = thread == null ? "unknown" : thread.getJavaName();
            long durationNanos = event.getDuration() == null ? 0 : event.getDuration().toNanos();
            SuspensionReporter.publishPinned(new PinnedEvent(serviceName, threadName, durationNanos));
        } catch (Throwable t) {
            // JFR 回调禁止抛异常与慢速 IO
            SuspensionReporter.onMetricsError(t);
        }
    }

    @Override
    public void close() {
        try {
            stream.close();
        } catch (Throwable ignored) {
            // 关闭失败无影响
        }
    }
}
