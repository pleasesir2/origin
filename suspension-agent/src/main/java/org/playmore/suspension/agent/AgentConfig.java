package org.playmore.suspension.agent;

import java.io.FileInputStream;
import java.io.InputStream;
import java.util.Properties;

/**
 * Agent 启动配置（仅 Agent 自身需要的最小集合，采样/JFR 等业务配置由 runtime 模块读取）。
 * <p>
 * 来源优先级：agentArgs 内联键值 &gt; agentArgs 指定的 properties 文件 &gt; 系统属性 &gt; 默认值。
 * agentArgs 支持两种形式：
 * <ul>
 *   <li>{@code -javaagent:agent.jar=enabled=true,fail-open=true}</li>
 *   <li>{@code -javaagent:agent.jar=config/suspension-agent.properties}（.properties 文件路径）</li>
 * </ul>
 * agentmain（Attach 自引导）额外支持 {@code bootstrap=<jar路径>} 键，由
 * {@code SuspensionAgentBootstrap} 传入，用于定位需追加到 Bootstrap 的 jar。
 *
 * @author playmore
 */
final class AgentConfig {

    /** 是否启用检测（false 时 Agent 完成兼容性上报后直接返回，不插桩） */
    final boolean enabled;

    /** 兼容性校验失败时是否 fail-open（关闭检测、允许业务继续启动），默认 true */
    final boolean failOpen;

    /** agentmain 自引导时传入的 bootstrap jar 路径 */
    final String bootstrapJarPath;

    private AgentConfig(boolean enabled, boolean failOpen, String bootstrapJarPath) {
        this.enabled = enabled;
        this.failOpen = failOpen;
        this.bootstrapJarPath = bootstrapJarPath;
    }

    static AgentConfig parse(String agentArgs) {
        Properties props = new Properties();
        loadDefaults(props);
        if (agentArgs != null && !agentArgs.isBlank()) {
            String args = agentArgs.trim();
            if (args.endsWith(".properties") || args.endsWith(".conf")) {
                try (InputStream in = new FileInputStream(args)) {
                    props.load(in);
                } catch (Exception e) {
                    AgentLogger.warn("读取 Agent 配置文件失败，使用默认配置: " + args + ", 原因: " + e.getMessage());
                }
            } else {
                parseInline(props, args);
            }
        }
        // 系统属性兖底覆盖
        overlay(props, "suspension.agent.enabled", "enabled");
        overlay(props, "suspension.agent.fail-open", "fail-open");

        return new AgentConfig(
                Boolean.parseBoolean(props.getProperty("enabled", "true")),
                Boolean.parseBoolean(props.getProperty("fail-open", "true")),
                props.getProperty("bootstrap"));
    }

    private static void loadDefaults(Properties props) {
        props.setProperty("enabled", "true");
        props.setProperty("fail-open", "true");
    }

    private static void parseInline(Properties props, String args) {
        for (String pair : args.split("[,;]")) {
            int idx = pair.indexOf('=');
            if (idx > 0) {
                props.setProperty(pair.substring(0, idx).trim(), pair.substring(idx + 1).trim());
            }
        }
    }

    private static void overlay(Properties props, String sysKey, String key) {
        String value = System.getProperty(sysKey);
        if (value != null && !value.isBlank()) {
            props.setProperty(key, value.trim());
        }
    }
}
