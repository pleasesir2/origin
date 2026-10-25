package org.playmore.suspension.internal;

import com.typesafe.config.Config;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * 检测运行时配置（对应需求文档 §19.1 的 HOCON 结构，键名 {@code suspension-agent.*}）。
 * <p>
 * 默认值由 runtime jar 内 reference.conf 提供，业务在 application.conf 中覆盖。
 *
 * @author playmore
 */
public final class SuspensionConfig {

    private final boolean enabled;
    private final String serviceName;
    private final double defaultSampleRate;
    private final Map<String, Double> logicOverrides;
    private final boolean nonSuspendingViolationLogEnabled;
    private final boolean nonSuspendingViolationMetricEnabled;
    private final long nonSuspendingViolationLogIntervalSeconds;
    private final boolean nonSuspendingViolationStackEnabled;
    private final double nonSuspendingSampleRate;
    private final int reporterQueueCapacity;
    private final int maxReporterErrors;
    private final boolean jfrPinnedEnabled;
    private final long jfrPinnedThresholdMs;
    private final boolean jfrDiagnoseEnabled;
    private final long jfrDiagnoseAutoOffMinutes;

    private SuspensionConfig(Config config) {
        Config root = config.hasPath("suspension-agent")
                ? config.getConfig("suspension-agent")
                : config;

        this.enabled = getBoolean(root, "enabled", true);
        this.serviceName = getString(root, "service-name", "unknown");
        this.defaultSampleRate = clampRate(getDouble(root, "default-sample-rate", 0.01));
        this.logicOverrides = parseOverrides(root);
        this.nonSuspendingViolationLogEnabled =
                getBoolean(root, "non-suspending.violation-log-enabled", true);
        this.nonSuspendingViolationMetricEnabled =
                getBoolean(root, "non-suspending.violation-metric-enabled", true);
        this.nonSuspendingViolationLogIntervalSeconds =
                getLong(root, "non-suspending.violation-log-interval-seconds", 60);
        this.nonSuspendingViolationStackEnabled =
                getBoolean(root, "non-suspending.violation-stack-enabled", true);
        this.nonSuspendingSampleRate =
                clampRate(getDouble(root, "non-suspending.sample-rate", 1.0));
        this.reporterQueueCapacity = getInt(root, "reporter.queue-capacity", 4096);
        this.maxReporterErrors = getInt(root, "degradation.max-reporter-errors", 32);
        this.jfrPinnedEnabled = getBoolean(root, "jfr-pinned.enabled", false);
        this.jfrPinnedThresholdMs = getLong(root, "jfr-pinned.threshold-ms", 20);
        this.jfrDiagnoseEnabled = getBoolean(root, "jfr-diagnose.enabled", false);
        this.jfrDiagnoseAutoOffMinutes = getLong(root, "jfr-diagnose.auto-off-minutes", 15);
    }

    public static SuspensionConfig from(Config config) {
        return new SuspensionConfig(config);
    }

    private static Map<String, Double> parseOverrides(Config root) {
        if (!root.hasPath("logic-overrides")) {
            return Collections.emptyMap();
        }
        Map<String, Double> overrides = new HashMap<>();
        Config oc = root.getConfig("logic-overrides");
        for (Map.Entry<String, Object> entry : oc.root().unwrapped().entrySet()) {
            if (entry.getValue() instanceof Number number) {
                overrides.put(entry.getKey(), clampRate(number.doubleValue()));
            }
        }
        return Collections.unmodifiableMap(overrides);
    }

    private static double clampRate(double rate) {
        if (rate < 0) {
            return 0;
        }
        return Math.min(rate, 1.0);
    }

    private static boolean getBoolean(Config c, String path, boolean def) {
        return c.hasPath(path) ? c.getBoolean(path) : def;
    }

    private static String getString(Config c, String path, String def) {
        return c.hasPath(path) ? c.getString(path) : def;
    }

    private static int getInt(Config c, String path, int def) {
        return c.hasPath(path) ? c.getInt(path) : def;
    }

    private static long getLong(Config c, String path, long def) {
        return c.hasPath(path) ? c.getLong(path) : def;
    }

    private static double getDouble(Config c, String path, double def) {
        return c.hasPath(path) ? c.getDouble(path) : def;
    }

    public boolean enabled() {
        return enabled;
    }

    public String serviceName() {
        return serviceName;
    }

    public double defaultSampleRate() {
        return defaultSampleRate;
    }

    public Map<String, Double> logicOverrides() {
        return logicOverrides;
    }

    public boolean nonSuspendingViolationLogEnabled() {
        return nonSuspendingViolationLogEnabled;
    }

    public boolean nonSuspendingViolationMetricEnabled() {
        return nonSuspendingViolationMetricEnabled;
    }

    public long nonSuspendingViolationLogIntervalSeconds() {
        return nonSuspendingViolationLogIntervalSeconds;
    }

    public boolean nonSuspendingViolationStackEnabled() {
        return nonSuspendingViolationStackEnabled;
    }

    public double nonSuspendingSampleRate() {
        return nonSuspendingSampleRate;
    }

    public int reporterQueueCapacity() {
        return reporterQueueCapacity;
    }

    public int maxReporterErrors() {
        return maxReporterErrors;
    }

    public boolean jfrPinnedEnabled() {
        return jfrPinnedEnabled;
    }

    public long jfrPinnedThresholdMs() {
        return jfrPinnedThresholdMs;
    }

    public boolean jfrDiagnoseEnabled() {
        return jfrDiagnoseEnabled;
    }

    public long jfrDiagnoseAutoOffMinutes() {
        return jfrDiagnoseAutoOffMinutes;
    }

    @Override
    public String toString() {
        return "SuspensionConfig{enabled=" + enabled
                + ", service=" + serviceName
                + ", sampleRate=" + defaultSampleRate
                + ", overrides=" + logicOverrides.size()
                + ", jfrPinned=" + jfrPinnedEnabled
                + ", jfrDiagnose=" + jfrDiagnoseEnabled + '}';
    }
}
