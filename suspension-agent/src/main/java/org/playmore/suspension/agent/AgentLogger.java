package org.playmore.suspension.agent;

import java.text.SimpleDateFormat;
import java.util.Date;

/**
 * Agent 极简日志器（启动期专用）。
 * <p>
 * premain 阶段业务的日志框架尚未初始化，Agent 不依赖任何日志实现，
 * 直接输出到 stdout/stderr。禁止输出敏感参数、令牌或完整 JVM 环境变量（FR-001）。
 *
 * @author playmore
 */
final class AgentLogger {

    private static final String PREFIX = "[suspension-agent] ";
    private static final ThreadLocal<SimpleDateFormat> TS =
            ThreadLocal.withInitial(() -> new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS"));

    private AgentLogger() {
    }

    static void info(String message) {
        System.out.println(stamp() + "INFO  " + PREFIX + message);
    }

    static void warn(String message) {
        System.err.println(stamp() + "WARN  " + PREFIX + message);
    }

    static void error(String message, Throwable t) {
        System.err.println(stamp() + "ERROR " + PREFIX + message);
        if (t != null) {
            t.printStackTrace(System.err);
        }
    }

    private static String stamp() {
        return TS.get().format(new Date()) + " ";
    }
}
