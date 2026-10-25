package org.playmore.suspension.agent;

import lombok.Getter;

import java.io.File;
import java.lang.instrument.Instrumentation;
import java.util.jar.JarFile;

/**
 * 虚拟线程挂起检测 Agent 入口（FR-001/FR-002/FR-013）。
 * <p>
 * <b>启动方式</b>（生产推荐）：
 * <pre>
 * java -javaagent:playmore-suspension-agent.jar=enabled=true,fail-open=true -jar playmore_game.jar
 * </pre>
 * 或指定 properties 配置文件：
 * <pre>
 * java -javaagent:playmore-suspension-agent.jar=config/suspension-agent.properties -jar playmore_game.jar
 * </pre>
 * <p>
 * <b>启动流程</b>：
 * <ol>
 *   <li>输出 Agent 版本、JDK 版本、厂商（FR-001，不输出敏感参数与环境变量）；</li>
 *   <li>执行 {@link JdkCompatibility} 校验：虚拟线程运行时探测 + 方法签名核实；</li>
 *   <li>校验失败 → 记录状态并 fail-open（默认），业务启动不受影响；</li>
 *   <li>校验通过 → 将 agent jar 追加到 Bootstrap ClassLoader 搜索路径
 *       （仅 {@code org.playmore.suspension.bootstrap.*} 会被 Bootstrap 实际加载），
 *       注册 {@link VirtualThreadTransformer}；若 VirtualThread 已加载则 retransform；</li>
 *   <li>运行状态写入系统属性 {@code suspension.agent.status}，
 *       由 runtime 模块读取并上报指标 {@code virtual_thread.suspension.agent.compatible}。</li>
 * </ol>
 *
 * @author playmore
 */
public final class SuspensionAgent {

    /**
     * Agent 版本（随发布更新）
     */
    public static final String VERSION = "1.0.0";

    /**
     * Agent 运行状态系统属性键
     */
    public static final String STATUS_PROPERTY = "suspension.agent.status";
    public static final String STATUS_DETAIL_PROPERTY = "suspension.agent.status.detail";
    public static final String VERSION_PROPERTY = "suspension.agent.version";

    /**
     * 状态取值
     */
    public static final String STATUS_COMPATIBLE = "compatible";
    public static final String STATUS_INCOMPATIBLE = "incompatible";
    public static final String STATUS_DISABLED = "disabled";

    private static final Object LOCK = new Object();
    /**
     * -- GETTER --
     * Agent 是否已完成安装（幂等标志，供自引导与重复加载检测使用）。
     */
    @Getter
    private static volatile boolean installed;

    private SuspensionAgent() {
    }

    /**
     * -javaagent 启动入口：业务类初始化前完成插桩（FR-001）。
     */
    public static void premain(String agentArgs, Instrumentation inst) {
        start(agentArgs, inst, null);
    }

    /**
     * Attach API 动态加载入口（开发/测试自引导）。
     * agentArgs 需包含 {@code bootstrap=<jar路径>}（由 SuspensionAgentBootstrap 生成），
     * 该 jar 内含 bootstrap 类，将被追加到 Bootstrap ClassLoader。
     */
    public static void agentmain(String agentArgs, Instrumentation inst) {
        start(agentArgs, inst, null);
    }

    private static void start(String agentArgs, Instrumentation inst, File ignored) {
        synchronized (LOCK) {
            if (installed) {
                AgentLogger.warn("Agent 重复加载，忽略本次请求（已安装，状态="
                        + System.getProperty(STATUS_PROPERTY, "unknown") + "）");
                return;
            }
            installed = true;
        }

        System.setProperty(VERSION_PROPERTY, VERSION);
        AgentLogger.info("启动，版本=" + VERSION);

        AgentConfig config = AgentConfig.parse(agentArgs);
        RuntimeInfo runtime = RuntimeInfo.current();
        AgentLogger.info("运行时: " + runtime);

        if (!config.enabled) {
            markStatus(STATUS_DISABLED, "配置 enabled=false");
            AgentLogger.info("检测功能未启用（enabled=false），不执行插桩");
            return;
        }

        // ---------- FR-002 兼容性校验（能力探测，不依赖厂商/版本白名单） ----------
        JdkCompatibility.Result compatibility = JdkCompatibility.verify();
        AgentLogger.info("兼容性校验: " + compatibility.summary());
        for (String warning : compatibility.warnings()) {
            AgentLogger.warn(warning);
        }
        if (!compatibility.compatible()) {
            markStatus(STATUS_INCOMPATIBLE, compatibility.summary());
            AgentLogger.warn("JDK 不兼容，虚拟线程挂起检测已关闭（fail-open），业务启动不受影响");
            if (!config.failOpen) {
                throw new IllegalStateException("suspension-agent 兼容性校验失败且 fail-open=false: "
                        + compatibility.reasons());
            }
            return;
        }

        try {
            // ---------- agentmain 防双份静态状态检查 ----------
            checkBootstrapClassesNotLoaded(inst);

            // ---------- 追加 Bootstrap 搜索路径 ----------
            File bootstrapJar = resolveBootstrapJar(config);
            inst.appendToBootstrapClassLoaderSearch(new JarFile(bootstrapJar));
            AgentLogger.info("Bootstrap 搜索路径已追加: " + bootstrapJar.getName());

            // ---------- 注册转换器；已加载则 retransform ----------
            VirtualThreadTransformer transformer = new VirtualThreadTransformer();
            inst.addTransformer(transformer, true);
            try {
                retransformVirtualThread(inst);
            } finally {
                // VirtualThread 在此处已确认加载并完成 retransform；转换器使命结束，
                // 立即注销，保证后续任何类加载都没有 transformer 分发开销。
                inst.removeTransformer(transformer);
            }
            if (!transformer.isTransformed()) {
                throw new IllegalStateException("VirtualThread 未成功插桩，检测功能 fail-open 关闭");
            }

            // afterYield + state 已在两遍式字节码校验中确认并完成插桩
            System.setProperty(MONITOR_HOOK_PROPERTY, "supported");
            AgentLogger.info("monitor/Object.wait 挂起路径检测: supported（无 JDK 内部反射访问）");

            markStatus(STATUS_COMPATIBLE, compatibility.summary());
            AgentLogger.info("安装完成，检测已激活");
        } catch (Throwable t) {
            markStatus(STATUS_INCOMPATIBLE, t.toString());
            AgentLogger.error("安装失败，检测功能关闭（fail-open），业务启动不受影响", t);
            if (!config.failOpen) {
                throw t instanceof RuntimeException re ? re : new RuntimeException(t);
            }
        }
    }

    /**
     * agentmain 动态加载场景：若业务已提前使用 runtime API，
     * 应用类加载器可能已加载 bootstrap 类，导致与 Bootstrap 追加后出现两份静态状态。
     * 发现时必须 fail-open 并明确告警（FR-002/§13.3）。
     */
    private static void checkBootstrapClassesNotLoaded(Instrumentation inst) {
        for (Class<?> clazz : inst.getAllLoadedClasses()) {
            if ("org.playmore.suspension.bootstrap.ScopeRegistry".equals(clazz.getName())
                    && clazz.getClassLoader() != null) {
                throw new IllegalStateException(
                        "ScopeRegistry 已被应用类加载器加载（业务在 Agent 附加前已使用检测 API），"
                                + "无法安全追加到 Bootstrap。请在启动早期加载 Agent 或使用 -javaagent");
            }
        }
    }

    /**
     * 定位需要追加到 Bootstrap 的 jar：优先 agentArgs 指定（自引导路径），否则为 agent 自身 jar。
     */
    private static File resolveBootstrapJar(AgentConfig config) throws Exception {
        if (config.bootstrapJarPath != null) {
            File jar = new File(config.bootstrapJarPath);
            if (jar.isFile()) {
                return jar;
            }
            throw new IllegalStateException("bootstrap jar 不存在: " + jar);
        }
        File ownJar = new File(SuspensionAgent.class.getProtectionDomain()
                .getCodeSource().getLocation().toURI());
        if (!ownJar.isFile()) {
            throw new IllegalStateException("Agent 未以 jar 形式部署，无法定位 bootstrap 类: " + ownJar);
        }
        return ownJar;
    }

    /**
     * VirtualThread 可能已被 JVM 或其他组件提前加载，需对已加载类执行 retransform。
     */
    private static void retransformVirtualThread(Instrumentation inst) throws Exception {
        for (Class<?> clazz : inst.getAllLoadedClasses()) {
            if ("java.lang.VirtualThread".equals(clazz.getName())) {
                if (!inst.isModifiableClass(clazz)) {
                    throw new IllegalStateException("java.lang.VirtualThread 不可修改，无法插桩");
                }
                AgentLogger.info("java.lang.VirtualThread 已加载，执行 retransform");
                inst.retransformClasses(clazz);
                return;
            }
        }
        throw new IllegalStateException("java.lang.VirtualThread 尚未加载，无法执行一次性 retransform");
    }

    private static void markStatus(String status, String detail) {
        System.setProperty(STATUS_PROPERTY, status);
        if (detail != null) {
            // 状态详情只保留校验摘要，不包含环境变量/参数等敏感信息
            System.setProperty(STATUS_DETAIL_PROPERTY, detail);
        }
    }

    /**
     * monitor 路径状态系统属性键：supported / unsupported:原因
     */
    public static final String MONITOR_HOOK_PROPERTY = "suspension.agent.monitorHook";
}
