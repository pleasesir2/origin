package org.playmore.suspension.api;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.suspension.bootstrap.ScopeRegistry;
import org.playmore.suspension.bootstrap.SuspensionHook;
import org.playmore.suspension.internal.JfrDiagnosticSession;
import org.playmore.suspension.internal.JfrPinnedMonitor;
import org.playmore.suspension.internal.SuspensionConfig;
import org.playmore.suspension.internal.SuspensionMetrics;
import org.playmore.suspension.internal.SuspensionReporter;
import org.playmore.suspension.internal.SuspensionSampler;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * 挂起检测门面（FR-008/FR-010/FR-013）。
 * <p>
 * 服务启动时在 {@code AppConfig.init()} 之后调用 {@link #init()}：
 * 加载配置、启动异步汇总、注册 Agent 兼容性指标、按需启动 JFR 辅助监控。
 * 初始化失败 fail-open：检测关闭，业务不受影响（§10）。
 * <p>
 * <b>动态降级（FR-013）</b>：{@link #disable(String)} 关闭全局检测
 * （挂起钩子一次静态字段读取后直接返回，不改变虚拟线程调度语义）；
 * {@link #enable()} 恢复。
 *
 * @author playmore
 */
public final class SuspensionDetector {

    private static final Logger log = LogManager.getLogger(SuspensionDetector.class);

    private static final AtomicInteger AGENT_COMPATIBLE = new AtomicInteger(0);

    private static volatile boolean initialized;
    private static volatile boolean enabled;
    private static volatile SuspensionConfig config;
    private static volatile SuspensionSampler sampler;
    private static volatile JfrPinnedMonitor pinnedMonitor;
    private static volatile JfrDiagnosticSession diagnosticSession;

    private SuspensionDetector() {
    }

    // ==================== 初始化 ====================

    /**
     * 使用默认配置链初始化（AppConfig 已初始化时复用其 Config，否则自行加载）。
     */
    public static synchronized void init() {
        init(null);
    }

    /**
     * 使用指定配置初始化（业务可传入 AppConfig.getConfig() 以支持 profile）。
     */
    public static synchronized void init(Config appConfig) {
        if (initialized) {
            return;
        }
        initialized = true;
        try {
            Config root = appConfig != null ? appConfig : loadConfig();
            SuspensionConfig cfg = SuspensionConfig.from(root);
            config = cfg;
            sampler = new SuspensionSampler(cfg);

            SuspensionReporter.start(cfg);
            reportAgentStatus();

            if (!cfg.enabled()) {
                enabled = false;
                SuspensionHook.setEnabled(false);
                log.info("虚拟线程挂起检测未启用（suspension-agent.enabled=false）");
                return;
            }
            enabled = true;
            log.info("虚拟线程挂起检测已初始化: {}", cfg);

            if (cfg.jfrPinnedEnabled()) {
                pinnedMonitor = JfrPinnedMonitor.start(cfg);
            }
            if (cfg.jfrDiagnoseEnabled()) {
                diagnosticSession = JfrDiagnosticSession.start(
                        java.time.Duration.ofMinutes(cfg.jfrDiagnoseAutoOffMinutes()), cfg.serviceName());
            }
        } catch (Throwable t) {
            enabled = false;
            try {
                SuspensionHook.setEnabled(false);
            } catch (Throwable ignored) {
                // 忽略
            }
            log.error("虚拟线程挂起检测初始化失败，已 fail-open 关闭检测，业务不受影响", t);
        }
    }

    /**
     * 关闭并释放资源（测试 / 服务关停流程使用）。
     */
    public static synchronized void shutdown() {
        enabled = false;
        initialized = false;
        JfrPinnedMonitor pinned = pinnedMonitor;
        if (pinned != null) {
            pinned.close();
            pinnedMonitor = null;
        }
        JfrDiagnosticSession diagnose = diagnosticSession;
        if (diagnose != null) {
            diagnose.close();
            diagnosticSession = null;
        }
        SuspensionReporter.shutdown();
    }

    // ==================== 状态查询 ====================

    /**
     * 检测是否激活（初始化成功且未降级）。挂起作用域开启前的唯一判断。
     */
    public static boolean isDetectionActive() {
        return enabled;
    }

    public static SuspensionSampler sampler() {
        SuspensionSampler s = sampler;
        if (s == null) {
            // 未初始化时拒绝采样（零开销兜底）
            s = new SuspensionSampler(0, null);
        }
        return s;
    }

    static double nonSuspendingSampleRate() {
        SuspensionConfig cfg = config;
        return cfg == null ? 1.0 : cfg.nonSuspendingSampleRate();
    }

    /**
     * 违规作用域是否采集挂起点堆栈（未初始化时按默认开启）。
     */
    static boolean nonSuspendingStackEnabled() {
        SuspensionConfig cfg = config;
        return cfg == null || cfg.nonSuspendingViolationStackEnabled();
    }

    /**
     * Agent 运行状态：not-loaded / disabled / compatible / incompatible。
     */
    public static String agentStatus() {
        return System.getProperty("suspension.agent.status", "not-loaded");
    }

    public static boolean isAgentCompatible() {
        return "compatible".equals(agentStatus());
    }

    // ==================== 动态降级（FR-013） ====================

    /**
     * 手动/自动关闭检测。幂等；不改变虚拟线程原有调度语义。
     */
    public static void disable(String reason) {
        if (!enabled) {
            return;
        }
        enabled = false;
        try {
            SuspensionHook.setEnabled(false);
        } catch (Throwable ignored) {
            // Agent 未加载时 Hook 仍可访问（应用侧副本），此处防御
        }
        log.warn("虚拟线程挂起检测已关闭（降级）: {}", reason);
        SuspensionMetrics.recordDropped("degraded");
    }

    /**
     * 恢复检测（需配置允许且 Agent 兼容）。
     */
    public static void enable() {
        SuspensionConfig cfg = config;
        if (cfg == null || !cfg.enabled()) {
            return;
        }
        SuspensionHook.setEnabled(true);
        enabled = true;
        log.info("虚拟线程挂起检测已恢复");
    }

    // ==================== 内部 ====================

    private static Config loadConfig() {
        // 优先复用 AppConfig（支持 profile），通过反射避免对 common 模块的硬依赖
        try {
            Class<?> appConfig = Class.forName("org.playmore.common.config.AppConfig");
            Object cfg = appConfig.getMethod("getConfig").invoke(null);
            if (cfg instanceof Config typesafe) {
                return typesafe;
            }
        } catch (Throwable ignored) {
            // AppConfig 不存在或未初始化，回退默认加载链
        }
        return ConfigFactory.load();
    }

    /**
     * 上报 Agent 兼容性指标与告警（FR-002 一次明确告警 + 一个可观测指标）。
     */
    private static void reportAgentStatus() {
        String status = agentStatus();
        AGENT_COMPATIBLE.set("compatible".equals(status) ? 1 : 0);
        SuspensionMetrics.registerAgentCompatibleGauge(AGENT_COMPATIBLE);

        switch (status) {
            case "compatible" -> log.info("suspension-agent 兼容性: compatible");
            case "disabled" -> log.info("suspension-agent 未启用检测（disabled）");
            case "not-loaded" -> log.warn(
                    "suspension-agent 未加载（-javaagent 缺失），挂起检测不会捕获任何事件。"
                            + "生产环境请添加 -javaagent:playmore-suspension-agent.jar");
            default -> {
                String detail = System.getProperty("suspension.agent.status.detail", "");
                log.warn("suspension-agent 与当前 JDK 不兼容，检测已 fail-open 关闭: {}", detail);
            }
        }

        // 防御：Agent 已加载但 runtime 使用的仍是应用侧副本（理论上不会同时成立）
        if ("compatible".equals(status) && ScopeRegistry.class.getClassLoader() != null) {
            log.warn("bootstrap 类未由 Bootstrap ClassLoader 加载，Agent 插桩可能无法观测到作用域");
        }

        // monitor/Object.wait 路径状态（部分降级可见性）
        String monitorHook = System.getProperty("suspension.agent.monitorHook", "unknown");
        if ("supported".equals(monitorHook)) {
            log.info("monitor/Object.wait 挂起路径检测: supported");
        } else if (!"unknown".equals(monitorHook)) {
            log.warn("monitor/Object.wait 挂起路径检测已降级: {}", monitorHook);
        }
    }
}
