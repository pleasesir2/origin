package org.playmore.api.verticle.groovy;

import groovy.util.GroovyScriptEngine;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.annotation.Subscribe;
import org.playmore.api.verticle.BaseVerticle;
import org.playmore.api.verticle.eventbus.event.impl.GroovyEvent;
import org.playmore.common.groovy.GroovyExecutor;
import org.playmore.common.transport.proto.GroovyExecuteRequest;
import org.playmore.common.transport.proto.GroovyExecuteResponse;

import java.io.File;
import java.nio.file.Path;

/**
 * Groovy 脚本执行 Actor
 * <p>
 * EventBus 载荷直接走 gRPC proto 消息（不可变对象，经 {@code InJvmMessageCodec} 零拷贝直传，
 * 无 JSON 序列化/反序列化开销），委托给 {@link GroovyExecutor} 执行。
 * <p>
 * 本 Actor 提供 EventBus 接入方式，适用于同 JVM 内通过 {@code VertxUtil.sendEvent} 触发的场景
 * （如 chat 模块的 HttpActor）。跨服远程调用走 gRPC Provider 直接调用 GroovyExecutor。
 * <p>
 * 支持两种模式：
 * <ul>
 *   <li><b>本地模式</b>：传 {@code groovyPath}，从项目文件系统加载已有脚本</li>
 *   <li><b>远程模式</b>：传 {@code scriptContent}（Groovy 源码文本），在进程内动态编译执行</li>
 * </ul>
 *
 * @author zhangpeng
 */
@Log4j2
public class DoGroovyActor extends BaseVerticle {

    private final GroovyScriptEngine groovyScriptEngine;
    private final GroovyExecutor groovyExecutor;
    /** 脚本根目录（与 {@link GroovyScriptEngine} 构造时一致），用于绝对路径归一化 */
    private final String[] scriptRoots;

    public DoGroovyActor(GroovyScriptEngine groovyScriptEngine, String[] scriptRoots) {
        this.groovyScriptEngine = groovyScriptEngine;
        this.scriptRoots = scriptRoots == null ? new String[0] : scriptRoots.clone();
        // 使用 GroovyScriptEngine 的 ClassLoader 作为父级，共享项目 classpath
        this.groovyExecutor = new GroovyExecutor(groovyScriptEngine.getClass().getClassLoader());
    }

    @Override
    public void start() throws Exception {
        super.start();
    }

    /**
     * 执行 Groovy 脚本（支持本地文件和远程源码两种模式）。
     * <p>
     * 委托给 {@link GroovyExecutor#execute}，传入本 Actor 持有的 {@link GroovyScriptEngine}
     * 以支持本地文件加载模式。
     *
     * @param req 执行请求（groovyPath/scriptContent、methodName、inputs）
     * @return 执行响应（code=0 成功，result 为脚本返回文本）
     */
    @Subscribe(groovyEvent = GroovyEvent.EXECUTE_GROOVY_SCRIPTS)
    public GroovyExecuteResponse executeGroovyScripts(GroovyExecuteRequest req) {
        try {
            String scriptContent = req.getScriptContent().isEmpty() ? null : req.getScriptContent();
            String groovyPath = req.getGroovyPath().isEmpty() ? null : req.getGroovyPath();
            if (groovyPath != null) {
                groovyPath = toEngineScriptName(groovyPath);
            }
            String methodName = req.getMethodName();
            String inputs = req.getInputs();

            String result = groovyExecutor.execute(groovyPath, scriptContent, methodName, inputs, groovyScriptEngine);
            return GroovyExecuteResponse.newBuilder()
                    .setCode(0)
                    .setMessage("")
                    .setResult(result == null ? "" : result)
                    .build();
        } catch (Exception e) {
            log.error("execute groovy script error", e);
            return GroovyExecuteResponse.newBuilder()
                    .setCode(-1)
                    .setMessage("execute groovy script error: " + e.getMessage())
                    .build();
        }
    }

    /**
     * 将脚本路径归一化为 {@link GroovyScriptEngine} 可接受的「相对 root 的脚本名」。
     * <p>
     * {@code loadScriptByName} 要求传入相对脚本根目录的路径；调用方（如 GM 后台）
     * 可能传入绝对路径，直接透传在 Windows 上会被当作 URL 解析，盘符（如 {@code D:\...}）
     * 被误判为协议前缀，抛 {@code ResourceException: unknown protocol: d}。
     * <p>
     * 绝对路径若位于某个已注册根目录下则转为相对路径（忽略大小写，兼容 Windows 盘符大小写差异）；
     * 否则直接报错（避免引擎把它当 URL 解析后抛出不明所以的 unknown protocol）。
     */
    private String toEngineScriptName(String groovyPath) {
        Path scriptPath = Path.of(groovyPath);
        if (!scriptPath.isAbsolute()) {
            return groovyPath;
        }
        Path normalized = scriptPath.normalize();
        String scriptStr = normalized.toString();
        for (String root : scriptRoots) {
            String prefix = Path.of(root).normalize() + File.separator;
            if (scriptStr.length() > prefix.length()
                    && scriptStr.regionMatches(true, 0, prefix, 0, prefix.length())) {
                String relative = scriptStr.substring(prefix.length()).replace('\\', '/');
                log.info("绝对路径归一化为相对脚本名: {} -> {}", groovyPath, relative);
                return relative;
            }
        }
        throw new IllegalArgumentException("脚本绝对路径不在已注册的脚本根目录下: " + groovyPath
                + "，可用根目录: " + java.util.Arrays.toString(scriptRoots)
                + "（请改用相对脚本名的写法，如 HttpTest.groovy）");
    }
}
