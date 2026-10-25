package org.playmore.suspension.agent;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;

/**
 * Agent 自引导加载器（开发 / 集成测试场景，与 hotfix 模块 {@code AgentBootstrap} 同款模式）。
 * <p>
 * 生产环境应使用 {@code -javaagent} 加载；本工具用于开发环境与单元/集成测试：
 * 当 agent 类已在 classpath 上时，动态生成一个最小 agent jar（MANIFEST + bootstrap 类），
 * 通过 Attach API 加载到当前 JVM 并完成插桩。
 * <p>
 * <b>前置条件</b>：
 * <ul>
 *   <li>JDK 9+ 需启动参数 {@code -Djdk.attach.allowAttachSelf=true}；</li>
 *   <li>必须在任何业务使用 {@code SuspensionScope} 之前调用
 *       （否则 bootstrap 类被应用类加载器抢先加载，Agent 会 fail-open）；</li>
 *   <li>suspension-agent 与 suspension-bootstrap 需在 classpath 上。</li>
 * </ul>
 *
 * @author playmore
 */
public final class SuspensionAgentBootstrap {

    private static final String AGENT_CLASS_NAME = "org.playmore.suspension.agent.SuspensionAgent";

    /**
     * 会被追加到 Bootstrap ClassLoader 的类（与 suspension-bootstrap 模块保持一致）。
     * <p>
     * suspension-bootstrap 新增类时必须同步补到这里：钩子运行在 Bootstrap 上下文，
     * 清单外的类对它不可见（NoClassDefFoundError 会被钩子“不得抛出”的约束静默吞掉，
     * 表现为功能无声失效）。生产 {@code -javaagent} 路径是整包追加，不受此清单影响，
     * 所以这个遗漏只会在自引导（测试）路径暴露。
     */
    private static final String[] BOOTSTRAP_CLASSES = {
            "org/playmore/suspension/bootstrap/SuspendTypes.class",
            "org/playmore/suspension/bootstrap/SuspendPoint.class",
            "org/playmore/suspension/bootstrap/ScopeState.class",
            "org/playmore/suspension/bootstrap/ScopeRegistry.class",
            "org/playmore/suspension/bootstrap/SuspensionHook.class",
    };

    private SuspensionAgentBootstrap() {
    }

    /**
     * 确保 Agent 已加载（幂等）。
     *
     * @return true 表示 Agent 已安装（不代表兼容性校验通过，
     * 兼容性结果请读取系统属性 {@code suspension.agent.status}）
     */
    public static boolean ensureAgentLoaded() {
        return ensureAgentLoaded(null);
    }

    /**
     * 确保 Agent 已加载（幂等）。
     *
     * @param extraArgs 追加的 Agent 参数（如 {@code "fail-open=true"}），可为空
     */
    public static synchronized boolean ensureAgentLoaded(String extraArgs) {
        if (SuspensionAgent.isInstalled()) {
            return true;
        }
        try {
            File agentJar = createAgentJar();
            String args = "bootstrap=" + agentJar.getAbsolutePath()
                    + (extraArgs == null || extraArgs.isBlank() ? "" : ";" + extraArgs);
            attach(agentJar, args);
            if (SuspensionAgent.isInstalled()) {
                AgentLogger.info("Agent 自引导加载成功");
                return true;
            }
            AgentLogger.error("Agent 自引导加载完成，但安装标志未置位", null);
            return false;
        } catch (Throwable t) {
            AgentLogger.error("Agent 自引导加载失败: " + t.getMessage(), t);
            return false;
        }
    }

    /**
     * 生成最小 agent jar：MANIFEST（Agent-Class）+ bootstrap 类字节码。
     * agentmain 执行时 classpath 上已有全部 agent 类，因此 jar 内无需包含 agent 类。
     */
    private static File createAgentJar() throws IOException {
        File jar = File.createTempFile("suspension-agent-", ".jar");
        jar.deleteOnExit();

        Manifest manifest = new Manifest();
        Attributes attrs = manifest.getMainAttributes();
        attrs.put(Attributes.Name.MANIFEST_VERSION, "1.0");
        attrs.putValue("Agent-Class", AGENT_CLASS_NAME);
        attrs.putValue("Can-Redefine-Classes", "true");
        attrs.putValue("Can-Retransform-Classes", "true");

        ClassLoader cl = SuspensionAgentBootstrap.class.getClassLoader();
        try (JarOutputStream jos = new JarOutputStream(new FileOutputStream(jar), manifest)) {
            for (String resource : BOOTSTRAP_CLASSES) {
                try (InputStream in = cl.getResourceAsStream(resource)) {
                    if (in == null) {
                        throw new IOException("classpath 缺少 bootstrap 类资源: " + resource
                                + "（请确认 suspension-bootstrap 依赖存在）");
                    }
                    jos.putNextEntry(new JarEntry(resource));
                    in.transferTo(jos);
                    jos.closeEntry();
                }
            }
        }
        return jar;
    }

    /**
     * 通过 Attach API 加载 agent jar 到当前 JVM（反射调用，避免编译期依赖 jdk.attach）。
     */
    private static void attach(File agentJar, String args) throws Exception {
        long pid = ProcessHandle.current().pid();

        Class<?> vmClass;
        try {
            vmClass = Class.forName("com.sun.tools.attach.VirtualMachine");
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("Attach API 不可用，请使用 JDK（而非 JRE）运行", e);
        }

        Object vm;
        try {
            vm = vmClass.getMethod("attach", String.class).invoke(null, String.valueOf(pid));
        } catch (Exception e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            throw new IllegalStateException(
                    "Attach API 无法 attach 到自身进程，请添加启动参数: -Djdk.attach.allowAttachSelf=true",
                    cause);
        }

        try {
            vmClass.getMethod("loadAgent", String.class, String.class)
                    .invoke(vm, agentJar.getAbsolutePath(), args);
        } finally {
            vmClass.getMethod("detach").invoke(vm);
        }
    }
}
