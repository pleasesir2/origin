package org.playmore.common.groovy;

import groovy.lang.GroovyClassLoader;
import groovy.util.GroovyScriptEngine;
import groovy.util.ResourceException;
import groovy.util.ScriptException;
import lombok.extern.log4j.Log4j2;

import java.lang.reflect.Method;
import java.util.Objects;

/**
 * Groovy 脚本执行工具（独立公共逻辑）。
 * <p>
 * 任何服务模块均可直接使用此工具执行 Groovy 脚本，无需依赖 EventBus 路由或 Actor 部署。
 * <p>
 * 支持两种模式：
 * <ul>
 *   <li><b>远程模式</b>：传入 Groovy 源码文本（{@code scriptContent}），进程内动态编译执行</li>
 *   <li><b>本地模式</b>：传入脚本路径（{@code groovyPath}），通过 {@link GroovyScriptEngine} 从文件系统加载执行</li>
 * </ul>
 * <p>
 * <b>线程安全</b>：{@link GroovyClassLoader} 本身线程安全，可在任意线程调用 {@link #execute}。
 * 若在 gRPC 线程等不可阻塞的上下文中使用，应通过 {@code vertx.executeBlocking()} 包装。
 *
 * @author playmore
 */
@Log4j2
public class GroovyExecutor {

    private static final GroovyExecutor INSTANCE = new GroovyExecutor();

    private final GroovyClassLoader groovyClassLoader;

    /**
     * 远程模式专用的沙箱化 ClassLoader（懒初始化）。
     * <p>
     * 与本地模式分离：本地脚本来自受控的文件系统目录（运维可信），
     * 远程脚本来自 HTTP 请求体（不可信），必须经沙箱编译。
     */
    private volatile GroovyClassLoader sandboxedClassLoader;

    /**
     * 使用当前线程上下文 ClassLoader 创建（适用于大多数运行时场景）。
     */
    public GroovyExecutor() {
        this.groovyClassLoader = new GroovyClassLoader(
                Thread.currentThread().getContextClassLoader());
    }

    /**
     * 使用指定的父 ClassLoader 创建（适用于需要共享特定 classpath 的场景，
     * 如传入 GroovyScriptEngine 的 ClassLoader 以复用项目 classpath）。
     *
     * @param parentClassLoader 父 ClassLoader
     */
    public GroovyExecutor(ClassLoader parentClassLoader) {
        this.groovyClassLoader = new GroovyClassLoader(parentClassLoader);
    }

    /**
     * 获取全局单例实例。
     *
     * @return 全局 GroovyExecutor 实例
     */
    public static GroovyExecutor getInstance() {
        return INSTANCE;
    }

    /**
     * 获取（或创建）沙箱化 ClassLoader。
     * <p>
     * 每次远程编译都<b>新建</b> ClassLoader：远程脚本类不可复用（内容每次可能不同），
     * 复用同一 ClassLoader 会导致类定义不断累积、Metaspace 单调增长。
     * 用完即弃可让整个 ClassLoader 及其类被 GC 回收。
     */
    private GroovyClassLoader newSandboxedClassLoader() {
        return new GroovyClassLoader(
                groovyClassLoader.getParent() == null
                        ? Thread.currentThread().getContextClassLoader()
                        : groovyClassLoader.getParent(),
                GroovySandboxConfig.buildRemoteConfig());
    }

    /**
     * 执行 Groovy 脚本。
     *
     * @param groovyPath    本地脚本路径/名称（本地模式，scriptContent 为空时使用）
     * @param scriptContent 脚本源码内容（远程模式，非空时优先使用）
     * @param methodName    要调用的方法名
     * @param inputs        方法入参（空格分隔）
     * @param scriptEngine  GroovyScriptEngine（本地模式需要，可为 null — 仅远程模式时）
     * @return 执行结果字符串
     */
    @SuppressWarnings({"rawtypes"})
    public String execute(String groovyPath, String scriptContent,
                          String methodName, String inputs,
                          GroovyScriptEngine scriptEngine) {
        boolean remoteMode = scriptContent != null && !scriptContent.isBlank();
        // 远程脚本不可信：设置执行 deadline，配合编译期注入的循环 checkpoint
        // 使死循环脚本能被真正中止（详见 ScriptExecutionGuard 的能力边界说明）
        long timeoutMillis = remoteMode ? GroovySandboxConfig.timeoutMillis() : 0L;
        ScriptExecutionGuard.enter(timeoutMillis);
        try {
            Class clazz = loadClass(groovyPath, scriptContent, scriptEngine);
            return invokeMethod(clazz, methodName, inputs);
        } catch (ScriptTimeoutException e) {
            log.error("Groovy 脚本执行超时被中止: methodName={}, timeoutMs={}", methodName, timeoutMillis);
            return "execute groovy script timeout: " + e.getMessage();
        } catch (Exception e) {
            // 沙箱拦截（SecurityException/MultipleCompilationErrors）也会走到这里，
            // 保留原有「返回错误字符串而非抛出」的契约，避免影响既有调用方
            log.error("Groovy 脚本执行异常: methodName={}", methodName, e);
            return "execute groovy script error: " + e.getMessage();
        } finally {
            // 必须清理：WORKER 线程会被复用，残留 deadline 会误伤后续脚本
            ScriptExecutionGuard.exit();
        }
    }

    /**
     * 加载脚本 Class：远程模式优先，否则走本地文件模式。
     * <p>
     * <b>远程模式</b>使用沙箱化 ClassLoader（{@link GroovySandboxConfig}）：
     * 编译期拦截危险 API + 循环体注入 checkpoint；用完即弃以便 Metaspace 回收。
     */
    private Class<?> loadClass(String groovyPath, String scriptContent,
                               GroovyScriptEngine scriptEngine) throws ScriptException, ResourceException {
        if (scriptContent != null && !scriptContent.isBlank()) {
            log.info("远程模式：沙箱编译传入的 Groovy 源码（{}字符, sandbox={}, loopCheckpoint={}）",
                    scriptContent.length(), GroovySandboxConfig.sandboxEnabled(),
                    GroovySandboxConfig.loopCheckpointEnabled());
            try (GroovyClassLoader loader = newSandboxedClassLoader()) {
                return loader.parseClass(scriptContent);
            } catch (java.io.IOException e) {
                throw new IllegalStateException("关闭沙箱 ClassLoader 失败", e);
            }
        }
        if (scriptEngine == null) {
            throw new IllegalStateException(
                    "本地模式需要 GroovyScriptEngine，但未提供（scriptEngine == null）");
        }
        log.info("本地模式：加载脚本文件 {}", groovyPath);
        return scriptEngine.loadScriptByName(groovyPath);
    }

    /**
     * 反射调用脚本方法。
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private String invokeMethod(Class clazz, String methodName, String inputs) throws Exception {
        Method method = null;
        for (Method declaredMethod : clazz.getDeclaredMethods()) {
            if (Objects.equals(declaredMethod.getName(), methodName)) {
                method = declaredMethod;
                break;
            }
        }
        if (method == null) {
            log.error("method not found: {}", methodName);
            return "method not found";
        }

        method.setAccessible(true);
        Object result;
        if (method.getParameterCount() > 0) {
            String[] inputArgs = (inputs == null || inputs.isEmpty())
                    ? new String[0] : inputs.split(" ");
            result = method.invoke(clazz.getDeclaredConstructor().newInstance(), (Object) inputArgs);
        } else {
            result = method.invoke(clazz.getDeclaredConstructor().newInstance());
        }
        return result == null ? "result is null" : result.toString();
    }
}
