package org.playmore.api.server;

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import com.google.inject.Injector;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.config.AppContext;
import org.playmore.api.lock.config.LockConfig;
import org.playmore.api.metrics.MailboxDiscardWatchdog;
import org.playmore.api.metrics.VertxMetricsBootstrap;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.codec.InJvmMessageCodec;
import org.playmore.api.verticle.eventbus.interceptor.ActorActivationInterceptor;
import org.playmore.common.component.ComponentManager;
import org.playmore.common.config.AppConfig;
import org.playmore.common.config.EnvironmentGuard;
import org.playmore.common.util.VertxHolder;

/**
 * 服务器启动模板（供 game / gateway / chat / account 复用）
 * <p>
 * 固化通用步骤：
 * <ol>
 *   <li>加载 HOCON 配置（AppConfig.init）</li>
 *   <li>加载 HotfixAgent</li>
 *   <li>构建 Guice Injector（子类提供 Module）</li>
 *   <li>启动本地 Vert.x（含 metrics 配置和 InJvmMessageCodec 注册）</li>
 *   <li>执行 beforeComponentStartCallback 钩子</li>
 *   <li>ComponentManager 按 {@code components.conf} 顺序启动所有组件</li>
 *   <li>调用 postStartHook 钩子，子类执行专属初始化</li>
 *   <li>注册 GracefulShutdown 停机钩子（preShutdownHook → beforeStop 回调 → 组件逆序 stop → Vert.x close）</li>
 * </ol>
 * <p>
 * <b>子类使用方式</b>：
 * <pre>
 *   public class GatewayBootstrap {
 *       public static void main(String[] args) {
 *           new ServerBootstrap("GatewayServer", new GatewayModule())
 *               .beforeStopCallback(GatewayShutdownNotifier::notifyGatewayOffline)
 *               .start();
 *       }
 *   }
 * </pre>
 *
 * @author zhangpeng
 */
@Log4j2
public class ServerBootstrap {

    /**
     * 服务名（用于日志、shutdown hook 命名）
     */
    private final String serverName;

    /**
     * Guice Module 列表
     */
    private final AbstractModule[] modules;

    /**
     * OTel/metrics 中标识本服务实例的名称（默认取 transport.server-type）
     */
    private String metricsServiceName;

    /**
     * metrics 中标识服务实例的 ID（如 gatewayId / serverId），默认 "0"
     */
    private String metricsInstanceId = "0";

    /**
     * 停机钩子：停服最开头执行的回调（如通知其他服务本节点即将下线）
     */
    private Runnable preShutdownHook;

    /**
     * 停机钩子：组件 stop 前执行的回调（如网关下线广播通知）
     */
    private Runnable beforeStopCallback;

    /**
     * 停机钩子：组件 stop 前的最后一个回调（如全量玩家 ACK 存档）
     */
    private Runnable beforeComponentStopCallback;

    /**
     * 组件启动前的自定义钩子（在所有组件 start 之前执行）
     */
    private Runnable beforeComponentStartCallback;

    /**
     * 组件启动完成后的自定义钩子（如各服务分发器组件的 @CmdHandler 扫描）
     */
    private PostStartHook postStartHook;

    /**
     * 停机超时（秒），默认 15
     */
    private int shutdownTimeoutSeconds = 15;

    public ServerBootstrap(String serverName, AbstractModule... modules) {
        this.serverName = serverName;
        this.modules = modules;
    }

    public ServerBootstrap metricsInstanceId(String id) {
        this.metricsInstanceId = id;
        return this;
    }

    public ServerBootstrap metricsServiceName(String name) {
        this.metricsServiceName = name;
        return this;
    }

    public ServerBootstrap preShutdownHook(Runnable hook) {
        this.preShutdownHook = hook;
        return this;
    }

    public ServerBootstrap beforeStopCallback(Runnable callback) {
        this.beforeStopCallback = callback;
        return this;
    }

    public ServerBootstrap beforeComponentStopCallback(Runnable callback) {
        this.beforeComponentStopCallback = callback;
        return this;
    }

    public ServerBootstrap beforeComponentStartCallback(Runnable callback) {
        this.beforeComponentStartCallback = callback;
        return this;
    }

    public ServerBootstrap postStartHook(PostStartHook hook) {
        this.postStartHook = hook;
        return this;
    }

    public ServerBootstrap shutdownTimeoutSeconds(int seconds) {
        this.shutdownTimeoutSeconds = seconds;
        return this;
    }

    /**
     * 启动服务器（执行完整流程）
     */
    public void start() {
        try {
            // Step 1: 加载配置
            String profile = System.getProperty("profile", "");
            if (profile.isEmpty()) {
                AppConfig.init();
            } else {
                AppConfig.init(profile);
            }

            // Step 1.5: 生产环境安全守卫（密钥/环境隔离 fail-fast，早于一切组件启动）
            EnvironmentGuard.verifyProdSafety();
            // Step 1.6: 锁子系统配置（lock.conf → 不可变 LockConfig；无 lock 段则默认 DISABLED）
            LockConfig.initialize();
            org.playmore.common.lock.LockRole lockRole = LockConfig.get().role();
            org.playmore.common.transport.lock.LockContextRuntime.initialize(
                    lockRole, LockConfig.get().reentryHint().maxBranchDepth());

            // Step 2: 加载 HotfixAgent（反射调用，避免 api 模块硬依赖 hotfix 模块）
            loadHotfixAgent();

            // Step 2.5: 自启动挂起检测 Agent 并初始化检测运行时
            // （反射调用，避免 api 模块硬依赖 suspension 模块；
            // 必须在 Guice 装配/业务使用检测 API 之前完成，保证 bootstrap 类由启动类加载器加载）
            loadSuspensionAgent();
            initSuspensionDetector();

            // Step 3: 构建 Guice Injector
            Injector injector = Guice.createInjector(modules);
            AppContext.init(injector);

            // Step 4: 启动本地 Vert.x
            VertxOptions vertxOptions = buildVertxOptions();
            /*
              是否启用 metrics（读取 metrics.enabled，默认 true）
             */
            boolean metricsEnabled = AppConfig.getBoolean("metrics.enabled", true);
            if (metricsEnabled) {
                String serviceName = metricsServiceName != null ? metricsServiceName
                        : AppConfig.getString("transport.server-type", serverName.toLowerCase());
                VertxMetricsBootstrap.configureVertxOptions(vertxOptions, serviceName, metricsInstanceId);
            }
            VertxHolder.init(Vertx.vertx(vertxOptions));
            VertxHolder.vertx.eventBus().registerCodec(new InJvmMessageCodec());
            // 必达投递拦截器：必须在任何组件启动（可能立即产生投递）之前注册。
            // 各服务统一注册，未注册激活器的域里它只是一次注册表查找后放行。
            ActorActivationInterceptor.register(VertxHolder.vertx);
            // 邮箱溢出丢弃看门狗：采样 vertx.eventbus.discarded，静默丢弃变有声告警
            // （依赖 metrics 开启后 Vert.x 内核自动计数，自身只做周期读取，零热路径成本）
            if (metricsEnabled) {
                MailboxDiscardWatchdog.start(VertxHolder.vertx);
            }
            if (LockConfig.get().enabled() && LockConfig.get().role() != org.playmore.common.lock.LockRole.DISABLED) {
                org.playmore.common.transport.util.TracedTimer.setPeriodic(1_000L,
                        org.playmore.common.transport.util.TimerDefine.LockHeaderSweep, id -> {
                            long now = System.currentTimeMillis();
                            org.playmore.api.lock.LockHeaderCodec.sweep(now);
                        });
            }

            // Step 5: 组件启动前的自定义钩子
            if (beforeComponentStartCallback != null) {
                beforeComponentStartCallback.run();
            }

            // Step 6: ComponentManager 按 components.conf 顺序启动组件
            ComponentManager componentManager = new ComponentManager(injector);
            componentManager.loadAndStart(profile.isEmpty() ? null : profile);

            // Step 7: 组件启动后的自定义初始化（如 handler 自动注册等）
            if (postStartHook != null) {
                postStartHook.after(injector);
            }

            // Step 8: 注册优雅停服钩子
            GracefulShutdown.builder()
                    .serverName(serverName)
                    .components(componentManager.getStartedComponents())
                    .preShutdownHook(preShutdownHook)
                    .beforeStopCallback(beforeStopCallback)
                    .beforeComponentStopCallback(beforeComponentStopCallback)
                    .shutdownTimeoutSeconds(shutdownTimeoutSeconds)
                    .build()
                    .registerShutdownHook();

            log.info("++++++++++++++++++++++++++ start {} success ++++++++++++++++++++++++++", serverName);
        } catch (Exception e) {
            log.error("start {} error: ", serverName, e);
            System.exit(1);
        }
    }

    /**
     * 按 {@code vertx} 配置节构建 {@link VertxOptions}。
     * <p>
     * 未配置的项保持 Vert.x 默认值（线程池大小传 0 即视为「不覆盖」），因此本方法对
     * 没有声明 {@code vertx} 节的服务完全无副作用。
     * <p>
     * 重点是 {@code max-event-loop-execute-time}：Vert.x 默认 2s，而世界 tick 周期只有 50ms。
     * 沿用默认值意味着 EventLoop 被阻塞 1.9s（丢 38 帧）也不会有任何告警，
     * 阻塞问题只能等到玩家投诉才被发现。
     *
     * @return 已应用配置的 VertxOptions
     */
    private static VertxOptions buildVertxOptions() {
        VertxOptions options = new VertxOptions();

        int eventLoopSize = AppConfig.getInt("vertx.event-loop-pool-size", 0);
        if (eventLoopSize > 0) {
            options.setEventLoopPoolSize(eventLoopSize);
        }
        int workerSize = AppConfig.getInt("vertx.worker-pool-size", 0);
        if (workerSize > 0) {
            options.setWorkerPoolSize(workerSize);
        }
        int internalBlockingSize = AppConfig.getInt("vertx.internal-blocking-pool-size", 0);
        if (internalBlockingSize > 0) {
            options.setInternalBlockingPoolSize(internalBlockingSize);
        }

        long maxEventLoopMs = AppConfig.getLong("vertx.max-event-loop-execute-time-ms", 0);
        if (maxEventLoopMs > 0) {
            options.setMaxEventLoopExecuteTime(maxEventLoopMs)
                    .setMaxEventLoopExecuteTimeUnit(java.util.concurrent.TimeUnit.MILLISECONDS);
        }
        long maxWorkerMs = AppConfig.getLong("vertx.max-worker-execute-time-ms", 0);
        if (maxWorkerMs > 0) {
            options.setMaxWorkerExecuteTime(maxWorkerMs)
                    .setMaxWorkerExecuteTimeUnit(java.util.concurrent.TimeUnit.MILLISECONDS);
        }
        long blockedCheckMs = AppConfig.getLong("vertx.blocked-thread-check-interval-ms", 0);
        if (blockedCheckMs > 0) {
            options.setBlockedThreadCheckInterval(blockedCheckMs)
                    .setBlockedThreadCheckIntervalUnit(java.util.concurrent.TimeUnit.MILLISECONDS);
        }
        long warningExceptionMs = AppConfig.getLong("vertx.warning-exception-time-ms", 0);
        if (warningExceptionMs > 0) {
            options.setWarningExceptionTime(warningExceptionMs)
                    .setWarningExceptionTimeUnit(java.util.concurrent.TimeUnit.MILLISECONDS);
        }

        log.info("Vert.x 运行时配置: eventLoop={}, worker={}, internalBlocking={}, "
                        + "maxEventLoopExecuteTime={}ms, blockedThreadCheckInterval={}ms",
                options.getEventLoopPoolSize(), options.getWorkerPoolSize(),
                options.getInternalBlockingPoolSize(),
                options.getMaxEventLoopExecuteTimeUnit().toMillis(options.getMaxEventLoopExecuteTime()),
                options.getBlockedThreadCheckIntervalUnit().toMillis(options.getBlockedThreadCheckInterval()));
        return options;
    }

    /**
     * 组件启动完成后的钩子接口
     */
    @FunctionalInterface
    public interface PostStartHook {
        void after(Injector injector) throws Exception;
    }

    /**
     * 反射调用 {@code org.playmore.hotfix.agent.AgentBootstrap#ensureAgentLoaded()}。
     * <p>
     * 之所以用反射：避免 {@code api} 模块硬依赖 {@code hotfix} 模块（各服务打包时自行引入 hotfix）。
     * 未引入 hotfix 模块时，静默跳过。
     */
    private static void loadHotfixAgent() {
        try {
            Class<?> clazz = Class.forName("org.playmore.hotfix.agent.AgentBootstrap");
            clazz.getMethod("ensureAgentLoaded").invoke(null);
            log.info("HotfixAgent 加载成功");
        } catch (ClassNotFoundException e) {
            log.debug("hotfix 模块不存在，跳过 HotfixAgent 加载");
        } catch (Exception e) {
            log.warn("HotfixAgent 加载失败: {}", e.getMessage());
        }
    }

    /**
     * 反射调用 {@code org.playmore.suspension.agent.SuspensionAgentBootstrap#ensureAgentLoaded()}，
     * 实现挂起检测 Agent 的自启动（与 hotfix 同款模式，无需外部 -javaagent 参数）。
     * <p>
     * 之所以用反射：避免 {@code api} 模块硬依赖 suspension-agent 模块（各服务打包时自行引入）。
     * 未引入时静默跳过。配置 {@code suspension-agent.enabled=false} 时不加载（零占用）。
     * <p>
     * <b>前提</b>：与 hotfix 一致，需要 JVM 参数 {@code -Djdk.attach.allowAttachSelf=true}；
     * 生产环境仍推荐 -javaagent 方式（本方法作为开发/简化部署路径）。
     */
    private static void loadSuspensionAgent() {
        if (!AppConfig.getBoolean("suspension-agent.enabled", true)) {
            log.info("suspension-agent.enabled=false，跳过挂起检测 Agent 自启动");
            return;
        }
        try {
            Class<?> clazz = Class.forName("org.playmore.suspension.agent.SuspensionAgentBootstrap");
            boolean loaded = (boolean) clazz.getMethod("ensureAgentLoaded").invoke(null);
            if (loaded) {
                log.info("挂起检测 Agent 自启动完成，状态: {}",
                        System.getProperty("suspension.agent.status", "unknown"));
            } else {
                log.warn("挂起检测 Agent 自启动失败（fail-open，不影响业务）");
            }
        } catch (ClassNotFoundException e) {
            log.debug("suspension-agent 模块不存在，跳过挂起检测 Agent 自启动");
        } catch (Exception e) {
            log.warn("挂起检测 Agent 自启动异常（fail-open，不影响业务）: {}", e.getMessage());
        }
    }

    /**
     * 反射调用 {@code org.playmore.suspension.api.SuspensionDetector#init()} 初始化检测运行时
     * （采样、异步汇总、指标、JFR 辅助监控）。未引入 suspension-runtime 时静默跳过。
     */
    private static void initSuspensionDetector() {
        if (!AppConfig.getBoolean("suspension-agent.enabled", true)) {
            return;
        }
        try {
            Class<?> clazz = Class.forName("org.playmore.suspension.api.SuspensionDetector");
            clazz.getMethod("init").invoke(null);
        } catch (ClassNotFoundException e) {
            log.debug("suspension-runtime 模块不存在，跳过挂起检测初始化");
        } catch (Exception e) {
            log.warn("挂起检测初始化异常（fail-open，不影响业务）: {}", e.getMessage());
        }
    }
}
