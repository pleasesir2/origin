package org.playmore.suspension.internal;

import jdk.jfr.consumer.RecordingStream;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * JFR 详细诊断会话（FR-012 / §19.11）。
 * <p>
 * 问题诊断期间临时开启详细事件（ThreadPark / Monitor / Socket / File），
 * 带启用时长与自动关闭机制，避免长时间全量采集调用栈。
 * 事件仅做低频计数与限频采样日志，不参与业务作用域同步结果计算。
 *
 * @author playmore
 */
public final class JfrDiagnosticSession implements AutoCloseable {

    private static final Logger log = LogManager.getLogger(JfrDiagnosticSession.class);

    private static final String[] EVENTS = {
            "jdk.ThreadPark",
            "jdk.JavaMonitorEnter",
            "jdk.SocketRead",
            "jdk.SocketWrite",
            "jdk.FileRead",
            "jdk.FileWrite",
    };

    private final RecordingStream stream;
    private final ScheduledExecutorService scheduler;
    private final Map<String, AtomicLong> eventCounts = new ConcurrentHashMap<>();
    private final RateLimitedLogger sampleLogger;
    private final String serviceName;

    private JfrDiagnosticSession(RecordingStream stream, ScheduledExecutorService scheduler,
                                 String serviceName) {
        this.stream = stream;
        this.scheduler = scheduler;
        this.serviceName = serviceName;
        this.sampleLogger = new RateLimitedLogger(JfrDiagnosticSession.class, 30);
    }

    /**
     * 开启限时诊断会话，到期自动关闭（FR-012）。
     *
     * @param maxDuration 最长启用时长（必须显式指定，防止忘记关闭）
     */
    public static JfrDiagnosticSession start(Duration maxDuration, String serviceName) {
        try {
            RecordingStream rs = new RecordingStream();
            for (String event : EVENTS) {
                rs.enable(event).withStackTrace().withThreshold(Duration.ofMillis(1));
            }
            JfrDiagnosticSession[] holder = new JfrDiagnosticSession[1];
            ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "suspension-jfr-diagnose");
                t.setDaemon(true);
                return t;
            });
            JfrDiagnosticSession session = new JfrDiagnosticSession(rs, scheduler, serviceName);
            holder[0] = session;
            for (String event : EVENTS) {
                rs.onEvent(event, session::onEvent);
            }
            rs.startAsync();

            long millis = Math.max(1_000, maxDuration.toMillis());
            scheduler.schedule(() -> {
                log.warn("JFR 详细诊断会话到期自动关闭（最长 {} 分钟）", maxDuration.toMinutes());
                session.close();
            }, millis, TimeUnit.MILLISECONDS);

            log.warn("JFR 详细诊断会话已开启（事件: {}, 自动关闭: {} 分钟）——仅限问题诊断期间使用",
                    String.join(",", EVENTS), maxDuration.toMinutes());
            return session;
        } catch (Throwable t) {
            log.warn("JFR 详细诊断会话启动失败（已忽略）: {}", t.toString());
            return null;
        }
    }

    private void onEvent(jdk.jfr.consumer.RecordedEvent event) {
        try {
            eventCounts.computeIfAbsent(event.getEventType().getName(), k -> new AtomicLong())
                    .incrementAndGet();
            sampleLogger.warn(event.getEventType().getName(), () ->
                    "JFR 诊断事件: " + event.getEventType().getName()
                            + ", durationMs=" + (event.getDuration() == null ? 0 : event.getDuration().toMillis())
                            + ", service=" + serviceName);
        } catch (Throwable ignored) {
            // 诊断路径不抛异常
        }
    }

    /**
     * 各事件类型的累计次数（诊断结束后用于汇总分析）。
     */
    public Map<String, AtomicLong> eventCounts() {
        return eventCounts;
    }

    @Override
    public void close() {
        try {
            stream.close();
        } catch (Throwable ignored) {
            // 忽略
        }
        scheduler.shutdownNow();
        log.info("JFR 详细诊断会话已关闭, 事件统计: {}", eventCounts);
    }
}
