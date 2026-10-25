package org.playmore.hotfix.agent;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.util.jar.Attributes;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;

/**
 * Agent 自引导加载器（Self-Extracting Agent）
 * <p>
 * 当各工程模块（game/chat/gateway）通过 Maven 依赖 hotfix 模块时，
 * hotfix 的类会被打进各自的 fat jar 中。
 * 此时无需单独部署 hotswap.jar，只需在 Bootstrap 启动时调用 {@link #ensureAgentLoaded()}，
 * 即可自动完成 Agent 加载。
 * <p>
 * <b>配置控制</b>：
 * <p>
 * 通过 application.conf 中的 {@code hotfix.enabled} 配置项控制是否启用热更（默认 false）：
 * <pre>
 * hotfix {
 *   enabled = true
 * }
 * </pre>
 * <p>
 * <b>工作原理</b>：
 * <ol>
 *   <li>读取 {@code hotfix.enabled} 配置，未启用则跳过</li>
 *   <li>检测 {@link HotfixAgent#inst} 是否已初始化（即是否通过 -javaagent 加载）</li>
 *   <li>如果未加载，在临时目录动态生成一个最小化的 agent jar（仅包含 MANIFEST.MF）</li>
 *   <li>通过 Attach API 将 agent jar 加载到当前 JVM</li>
 *   <li>JVM 调用 {@link HotfixAgent#agentmain}，获取 Instrumentation 供 {@code HotfixEngine} 使用</li>
 * </ol>
 * <p>
 * <b>为什么 agent jar 只需要 MANIFEST.MF？</b>
 * <p>
 * Attach API 的 {@code VirtualMachine.loadAgent()} 要求一个独立的 jar 文件，
 * 但 agent jar 中的类不需要包含所有依赖——因为 {@code agentmain} 执行时，
 * classpath 上已经有了所有类（fat jar 包含了 hotfix 的类）。
 * 所以 agent jar 只需要 MANIFEST.MF 中声明 {@code Agent-Class} 即可。
 * <p>
 * <b>使用方式</b>：
 * <pre>
 * // 在各 Bootstrap.main() 中，AppConfig.init() 之后调用
 * AgentBootstrap.ensureAgentLoaded();
 * </pre>
 * <p>
 * <b>兼容性</b>：
 * <ul>
 *   <li>如果已通过 -javaagent 加载，不会重复加载</li>
 *   <li>如果配置 hotfix.enabled = false，直接跳过</li>
 *   <li>如果 Attach API 不可用（如 JRE 环境），会打印警告并跳过</li>
 *   <li>JDK 9+ 需要添加 {@code -Djdk.attach.allowAttachSelf=true}</li>
 * </ul>
 *
 * @author playmore
 */
public class AgentBootstrap {

    private static final Logger logger = LogManager.getLogger("HOTFIX");

    /** Agent-Class 的全限定类名 */
    private static final String AGENT_CLASS_NAME = "org.playmore.hotfix.agent.HotfixAgent";

    /**
     * 确保 Agent 已加载（幂等操作）
     * <p>
     * 加载流程：
     * <ol>
     *   <li>检查 {@code hotfix.enabled} 配置，未启用则跳过</li>
     *   <li>如果已通过 -javaagent 加载，直接返回 true</li>
     *   <li>否则尝试通过 Attach API 动态加载</li>
     * </ol>
     * <p>
     * <b>注意</b>：必须在 {@code AppConfig.init()} 之后调用，否则无法读取配置。
     *
     * @return true 表示 Agent 已成功加载，false 表示未启用或加载失败
     */
    public static boolean ensureAgentLoaded() {
        // 检查配置开关
        if (!isHotfixEnabled()) {
            logger.info("热更未启用（hotfix.enabled = false），跳过 Agent 加载");
            return false;
        }

        // 已通过 -javaagent 加载
        if (HotfixAgent.inst != null) {
            logger.info("Agent 已通过 -javaagent 加载，跳过自引导");
            return true;
        }

        logger.info("未检测到 -javaagent 加载，尝试通过 Attach API 自引导加载 Agent...");

        try {
            File agentJar = createMinimalAgentJar();
            attachAgent(agentJar);

            // 验证加载结果
            if (HotfixAgent.inst != null) {
                logger.info("Agent 自引导加载成功！");
                return true;
            } else {
                logger.error("Agent 自引导加载完成，但 Instrumentation 未初始化");
                return false;
            }
        } catch (Exception e) {
            logger.error("Agent 自引导加载失败: {}", e.getMessage(), e);
            return false;
        }
    }

    /**
     * 在临时目录创建最小化的 agent jar（仅包含 MANIFEST.MF）
     * <p>
     * MANIFEST.MF 内容：
     * <pre>
     * Agent-Class: org.playmore.hotfix.agent.HotfixAgent
     * Can-Redefine-Classes: true
     * Can-Retransform-Classes: true
     * </pre>
     *
     * @return 临时 agent jar 文件
     * @throws IOException 创建失败时抛出
     */
    private static File createMinimalAgentJar() throws IOException {
        File tempJar = File.createTempFile("hotswap-agent-", ".jar");
        tempJar.deleteOnExit();

        Manifest manifest = new Manifest();
        Attributes attrs = manifest.getMainAttributes();
        attrs.put(Attributes.Name.MANIFEST_VERSION, "1.0");
        attrs.putValue("Agent-Class", AGENT_CLASS_NAME);
        attrs.putValue("Can-Redefine-Classes", "true");
        attrs.putValue("Can-Retransform-Classes", "true");

        try (JarOutputStream jos = new JarOutputStream(new FileOutputStream(tempJar), manifest)) {
            // 空 jar，只需要 MANIFEST.MF
            jos.flush();
        }

        logger.info("创建临时 Agent jar: {}", tempJar.getAbsolutePath());
        return tempJar;
    }

    /**
     * 通过 Attach API 将 agent jar 加载到当前 JVM
     * <p>
     * 使用反射调用 Attach API，避免编译期依赖 tools.jar（JDK 9+ 已内置）。
     * <p>
     * <b>JDK 9+ 注意事项</b>：
     * 需要在启动参数中添加 {@code -Djdk.attach.allowAttachSelf=true}，
     * 否则 Attach API 无法 attach 到自身进程。
     *
     * @param agentJar agent jar 文件路径
     * @throws Exception Attach 失败时抛出
     */
    private static void attachAgent(File agentJar) throws Exception {
        // 获取当前 JVM 的 PID
        long pid = ProcessHandle.current().pid();
        logger.info("当前 JVM PID: {}", pid);

        // 通过反射调用 Attach API（兼容 JDK 8 和 JDK 9+）
        // JDK 9+ 中 VirtualMachine 在 jdk.attach 模块中
        Class<?> vmClass;
        try {
            vmClass = Class.forName("com.sun.tools.attach.VirtualMachine");
        } catch (ClassNotFoundException e) {
            throw new RuntimeException(
                    "Attach API 不可用，请确保使用 JDK（而非 JRE）运行，" +
                    "或在启动参数中添加 -javaagent:hotswap.jar", e);
        }

        // VirtualMachine.attach(pid)
        Object vm;
        try {
            vm = vmClass.getMethod("attach", String.class)
                    .invoke(null, String.valueOf(pid));
        } catch (Exception e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            // AttachNotSupportedException 或 IOException（JDK 9+ 不允许 attach self）
            if (cause.getMessage() != null && cause.getMessage().contains("attach")) {
                throw new RuntimeException(
                        "Attach API 无法 attach 到自身进程。请在启动参数中添加: " +
                        "-Djdk.attach.allowAttachSelf=true\n" +
                        "完整启动命令示例: java -Djdk.attach.allowAttachSelf=true -jar playmore_game.jar\n" +
                        "或者使用传统方式: java -javaagent:hotswap.jar -jar playmore_game.jar", cause);
            }
            throw e;
        }

        try {
            // vm.loadAgent(agentJarPath)
            vmClass.getMethod("loadAgent", String.class)
                    .invoke(vm, agentJar.getAbsolutePath());
            logger.info("Attach API loadAgent 完成");
        } finally {
            // vm.detach()
            vmClass.getMethod("detach").invoke(vm);
        }
    }

    /**
     * 检查热更是否启用
     * <p>
     * 读取 application.conf 中的 {@code hotfix.enabled} 配置项，默认 false。
     * <p>
     * 同时支持通过系统属性 {@code -Dhotfix.enabled=true} 覆盖配置文件。
     *
     * @return true 表示热更已启用
     */
    private static boolean isHotfixEnabled() {
        // 优先检查系统属性（支持 -Dhotfix.enabled=true 覆盖）
        String sysProp = System.getProperty("hotfix.enabled");
        if (sysProp != null) {
            return Boolean.parseBoolean(sysProp);
        }

        // 从 AppConfig 读取（需要在 AppConfig.init() 之后调用）
        try {
            Class<?> appConfigClass = Class.forName("org.playmore.common.config.AppConfig");
            // 调用 AppConfig.getBoolean("hotfix.enabled", false)
            return (boolean) appConfigClass.getMethod("getBoolean", String.class, boolean.class)
                    .invoke(null, "hotfix.enabled", false);
        } catch (Exception e) {
            logger.warn("读取 hotfix.enabled 配置失败，默认不启用: {}", e.getMessage());
            return false;
        }
    }
}
