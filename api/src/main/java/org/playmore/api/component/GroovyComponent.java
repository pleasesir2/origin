package org.playmore.api.component;

import groovy.util.GroovyScriptEngine;
import io.vertx.core.Future;
import io.vertx.core.ThreadingModel;
import lombok.Getter;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.verticle.groovy.DoGroovyActor;
import org.playmore.common.component.AutoBind;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.config.AppConfig;
import org.playmore.common.util.JvmUtil;
import org.playmore.common.util.VertxHolder;
import org.playmore.api.verticle.DeployVerticleOptions;

import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Groovy 脚本执行公共组件（供 game / chat 复用）
 * <p>
 * 职责：
 * <ol>
 *   <li>解析并加载 Groovy 脚本根目录</li>
 *   <li>创建 {@link GroovyScriptEngine} 单例</li>
 *   <li>部署 {@link DoGroovyActor} Worker Verticle（阻塞型，多实例）</li>
 * </ol>
 * <p>
 * <b>可配置项（application.conf）</b>：
 * <ul>
 *   <li>{@code groovy.script-root} — 脚本根目录（绝对/相对路径，优先级最高）</li>
 *   <li>{@code groovy.candidate-paths} — 候选路径列表（找不到 script-root 时依序尝试）</li>
 *   <li>{@code groovy.classpath-resource} — classpath 资源路径回退</li>
 *   <li>{@code groovy.worker-instances} — DoGroovyActor 实例数（默认 CPU/2）</li>
 * </ul>
 * <p>
 * <b>可通过系统属性覆盖</b>：{@code -Dgroovy.script-root=/path/to/scripts}
 *
 * @author playmore
 */
@Getter
@Log4j2
@AutoBind
public class GroovyComponent implements ComponentLifecycle {

    private static final String CONFIG_KEY_SCRIPT_ROOT = "groovy.script-root";
    private static final String CONFIG_KEY_CANDIDATE_PATHS = "groovy.candidate-paths";
    private static final String CONFIG_KEY_CLASSPATH_RESOURCE = "groovy.classpath-resource";
    private static final String CONFIG_KEY_WORKER_INSTANCES = "groovy.worker-instances";

    private GroovyScriptEngine groovyScriptEngine;

    @Override
    public String name() {
        return "groovy-component";
    }

    @Override
    public void start() {
        try {
            String[] roots = resolveScriptRoots();
            log.info("groovy script roots: {}", (Object) roots);
            groovyScriptEngine = new GroovyScriptEngine(roots);

            int defaultInstances = Math.max(1, JvmUtil.CPU_NUM / 2);
            int scriptInstances = AppConfig.getInt(CONFIG_KEY_WORKER_INSTANCES, defaultInstances);

            // WORKER 部署：脚本编译/反射执行为潜在阻塞操作，不得占用 event-loop
            // 使用 Supplier 方式创建 Verticle，避免 setInstances(>1) 时 Vert.x 抛出
            // "Can't specify > 1 instances for already created verticle"
            Future<String> future = VertxHolder.vertx.deployVerticle(
                    () -> new DoGroovyActor(groovyScriptEngine, roots),
                    new DeployVerticleOptions().setThreadingModel(ThreadingModel.WORKER).setInstances(scriptInstances));
            future.toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
        } catch (IOException e) {
            log.error("groovy script engine init error: ", e);
            throw new RuntimeException(e);
        } catch (TimeoutException e) {
            log.error("groovy script engine init timeout: ", e);
            throw new RuntimeException(e);
        } catch (ExecutionException | InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * 解析脚本根目录。
     * 优先级：
     * 1) 系统属性 -Dgroovy.script-root 指定的绝对/相对目录
     * 2) 配置文件 groovy.script-root 指定的目录
     * 3) 配置文件 groovy.candidate-paths 中列出的候选路径（依序尝试）
     * 4) 配置文件 groovy.classpath-resource 指定的 classpath 资源
     * 命中第一个存在的目录即返回。
     */
    private String[] resolveScriptRoots() {
        // 1) 系统属性覆盖
        String override = System.getProperty(CONFIG_KEY_SCRIPT_ROOT);
        if (override != null && !override.isEmpty()) {
            File f = new File(override);
            if (f.isDirectory()) {
                return new String[]{ensureTrailingSlash(f.getAbsolutePath())};
            }
            log.warn("-D{}={} 不是有效目录，忽略", CONFIG_KEY_SCRIPT_ROOT, override);
        }

        // 2) 配置文件指定
        String configured = AppConfig.getString(CONFIG_KEY_SCRIPT_ROOT, "");
        if (!configured.isEmpty()) {
            File f = new File(configured);
            if (f.isDirectory()) {
                return new String[]{ensureTrailingSlash(f.getAbsolutePath())};
            }
            log.warn("{}={} 不是有效目录，尝试候选路径", CONFIG_KEY_SCRIPT_ROOT, configured);
        }

        // 3) 候选路径列表（配置为逗号分隔字符串）
        String candidatesConf = AppConfig.getString(CONFIG_KEY_CANDIDATE_PATHS, "scripts/groovy,conf/scripts/groovy");
        String[] candidates = candidatesConf.split(",");
        for (String c : candidates) {
            String trimmed = c.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            File f = new File(trimmed);
            if (f.isDirectory()) {
                return new String[]{ensureTrailingSlash(f.getAbsolutePath())};
            }
        }

        // 4) classpath 回退（jar 化部署时脚本随资源打入）
        String resource = AppConfig.getString(CONFIG_KEY_CLASSPATH_RESOURCE, "");
        if (!resource.isEmpty()) {
            URL url = Thread.currentThread().getContextClassLoader().getResource(resource);
            if (url != null && "file".equals(url.getProtocol())) {
                return new String[]{ensureTrailingSlash(new File(url.getFile()).getAbsolutePath())};
            }
        }

        // 都找不到，返回配置目录让 GroovyScriptEngine 抛出明确的 IOException
        String fallback = candidates.length == 0 ? "scripts/groovy" : candidates[0].trim();
        log.error("未找到 groovy 脚本根目录，回退到: {}", fallback);
        return new String[]{fallback};
    }

    private static String ensureTrailingSlash(String path) {
        return path.endsWith(File.separator) || path.endsWith("/") ? path : path + File.separator;
    }

    @Override
    public void stop() {
        // GroovyScriptEngine 无显式关闭 API；Verticle 会由 Vert.x.close() 统一 undeploy
    }
}
