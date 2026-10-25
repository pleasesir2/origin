package org.playmore.common.transport.grpc;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpClientOptions;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.http.HttpVersion;
import io.vertx.grpc.client.GrpcClient;
import io.vertx.grpc.server.GrpcServer;
import lombok.Getter;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.config.AppConfig;
import org.playmore.common.transport.TransportLauncher;
import org.playmore.common.transport.discovery.ServiceInstance;
import org.playmore.common.transport.discovery.ServiceMetadataKeys;
import org.playmore.common.transport.grpc.provider.ProviderFutureProxyFactory;
import org.playmore.common.transport.grpc.router.ServiceRouter;
import org.playmore.common.transport.grpc.router.TransportProviderConfig;
import org.playmore.common.util.VertxHolder;

import java.util.List;
import java.util.function.Function;

/**
 * 基于 Vert.x gRPC 的传输层基础设施实现（纯基础设施，不含业务方法）
 * <p>
 * 职责：
 * <ul>
 *   <li><b>Server</b>：启动 Vert.x {@link GrpcServer}，从配置文件加载并桥接 gRPC Provider</li>
 *   <li><b>Client</b>：创建 Vert.x {@link GrpcClient}，初始化 {@link ServiceRouter}</li>
 *   <li><b>服务发现</b>：通过 {@link EtcdServiceRegistry} 注册自身 + Watch 远端节点变更</li>
 * </ul>
 * <p>
 * Provider 和 Consumer 均由配置文件驱动（对象形态，来自 playmore.rpc 生成的
 * transport-generated.conf，见 {@link TransportProviderConfig} /
 * {@link org.playmore.common.transport.grpc.router.TransportConsumerConfig}）：
 * <pre>
 * transport {
 *   server-type = "game"
 *
 *   # Provider：grpc-class 为 vertx-grpc 官方生成物（*GrpcService），
 *   #           impl 为生成的 Provider 骨架或手写 Rpc*ServiceProvider
 *   providers {
 *     RpcGameService {
 *       grpc-class = "org.playmore.common.transport.proto.RpcGameServiceGrpcService"
 *       impl       = "org.playmore.common.transport.grpc.provider.RpcGameServiceProvider"
 *     }
 *   }
 *
 *   # Consumer：grpc-class 为 ServiceMethod 常量载体（*GrpcClient），
 *   #           RpcModule 据此按命名约定推导 *Client 契约并创建治理代理
 *   consumers {
 *     RpcGatewayService { grpc-class = "...RpcGatewayServiceGrpcClient"; providers = ["gateway"] }
 *   }
 * }
 * </pre>
 *
 * @author zhangpeng
 */
public class GrpcTransportLauncher implements TransportLauncher {

    private static final Logger log = LogManager.getLogger(GrpcTransportLauncher.class);


    // ======================== Vert.x gRPC Server ========================

    private GrpcServer grpcServer;
    private HttpServer httpServer;

    // ======================== Vert.x gRPC Client + 接口级路由 ========================

    private GrpcClient grpcClient;
    @Getter
    private ServiceRouter serviceRouter;

    // ======================== 配置 ========================

    private final int serverPort;
    /**
     * 本节点在 etcd 注册的 serverId（启动后可用；供 Provider 实现类回填响应）
     */
    private static volatile int selfServerId;

    private final ServiceInstance selfInstance;
    /**
     * -- GETTER --
     * etcd 服务注册与发现（供对账循环等 account 侧编排组件使用）
     */
    @Getter
    private final EtcdServiceRegistry registry;

    /**
     * Provider 实例化策略（支持依赖注入）
     * <p>
     * 外部传入 Guice Injector::getInstance 或其他 DI 容器的获取方法。
     * 默认为反射构造（无依赖注入）。
     */
    private final Function<Class<?>, Object> providerInstanceFactory;

    /**
     * @param serverPort   gRPC Server 监听端口
     * @param selfInstance 当前节点信息（注册到 etcd）
     * @param registry     etcd 服务注册与发现
     */
    public GrpcTransportLauncher(int serverPort,
                                 ServiceInstance selfInstance, EtcdServiceRegistry registry) {
        this(serverPort, selfInstance, registry, null);
    }

    /**
     * @param serverPort              gRPC Server 监听端口
     * @param selfInstance            当前节点信息（注册到 etcd）
     * @param registry                etcd 服务注册与发现
     * @param providerInstanceFactory Provider 实例化策略（传入 Guice injector::getInstance 支持依赖注入）
     */
    public GrpcTransportLauncher(int serverPort,
                                 ServiceInstance selfInstance, EtcdServiceRegistry registry,
                                 Function<Class<?>, Object> providerInstanceFactory) {
        this.serverPort = serverPort;
        this.selfInstance = selfInstance;
        this.registry = registry;
        this.providerInstanceFactory = providerInstanceFactory;
    }

    // ======================== 生命周期管理 ========================

    /**
     * 本节点 serverId（未启动 gRPC 传输层时为 0）
     */
    public static int selfServerId() {
        return selfServerId;
    }

    @Override
    public void start() throws Exception {
        Vertx vertx = VertxHolder.vertx;
        selfServerId = selfInstance.getServerId();

        // Step 1: 启动 Vert.x gRPC Server
        grpcServer = GrpcServer.server(vertx);

        // 从配置文件加载 Provider，通过 ProviderProxyFactory 对 AsyncService 实现套代理
        List<TransportProviderConfig.ProviderEntry> providerEntries = TransportProviderConfig.load();
        if (selfInstance.getMetadata() == null) {
            selfInstance.setMetadata(new java.util.HashMap<>());
        }
        selfInstance.getMetadata().put(ServiceMetadataKeys.VERSION,
                AppConfig.getString("transport.version", "1.0.0"));
        selfInstance.getMetadata().put(ServiceMetadataKeys.WEIGHT,
                String.valueOf(AppConfig.getInt("transport.weight", 100)));
        String configuredTags = AppConfig.getString("transport.tags", "");
        if (!configuredTags.isBlank()) {
            for (String pair : configuredTags.split(",")) {
                String[] keyValue = pair.trim().split("=", 2);
                if (keyValue.length != 2 || keyValue[0].isBlank() || keyValue[1].isBlank()) {
                    throw new IllegalArgumentException("非法 transport.tags: " + configuredTags);
                }
                selfInstance.getMetadata().put(ServiceMetadataKeys.tag(keyValue[0].trim()),
                        keyValue[1].trim());
            }
        }
        // build 指纹（热更平台 L1 版本守卫）：反射读取 hotfix 模块 BuildInfo，
        // 未引入 hotswap 依赖的进程静默跳过（common 不硬依赖 hotfix）
        try {
            Class<?> buildInfo = Class.forName("org.playmore.hotfix.version.BuildInfo");
            String buildId = String.valueOf(buildInfo.getMethod("buildId").invoke(null));
            selfInstance.getMetadata().put(ServiceMetadataKeys.tag("build"), buildId);
        } catch (ClassNotFoundException e) {
            // 无 hotfix 模块，跳过
        } catch (Exception e) {
            log.warn("读取 build 指纹失败，跳过 etcd tag 注册: {}", e.toString());
        }
        for (TransportProviderConfig.ProviderEntry entry : providerEntries) {
            String grpcSimpleName = entry.grpcClassName().substring(entry.grpcClassName().lastIndexOf('.') + 1);
            String serviceName = grpcSimpleName.endsWith("GrpcService")
                    ? grpcSimpleName.substring(0, grpcSimpleName.length() - "GrpcService".length())
                    : grpcSimpleName.endsWith("Grpc")
                      ? grpcSimpleName.substring(0, grpcSimpleName.length() - 4) : grpcSimpleName;
            selfInstance.getMetadata().put(ServiceMetadataKeys.capability(serviceName), "true");
            try {
                Class<?> grpcClass = Class.forName(entry.grpcClassName());
                Class<?> implClass = Class.forName(entry.implName());

                // 实例化业务实现类（优先从 Guice 容器获取，支持依赖注入）
                Object impl = resolveProviderImpl(implClass);

                if (!grpcSimpleName.endsWith("GrpcService")) {
                    // grpc-java AsyncService（StreamObserver）旧路径已退役：
                    // 业务侧无人注入 AsyncService，框架只保留 Vert.x 官方 Future 契约一条路径
                    throw new IllegalArgumentException("grpc-class 必须是 vertx-grpc 官方生成物 *GrpcService: "
                            + entry.grpcClassName());
                }
                // ProviderFutureProxyFactory 包装回包契约 + trace 提取后，
                // 4.5 逐方法 callHandler 注册（5.x 的 GrpcServer.addService(Service) 形态已退役）
                GrpcServiceBinding binding = ProviderFutureProxyFactory.create(grpcClass, impl);
                binding.bind(grpcServer);
                log.info("[start] gRPC Provider 已注册: {} → {}（Future 契约 + 自动回包）", implClass.getSimpleName(), grpcClass.getSimpleName());
            } catch (Exception e) {
                log.error("gRPC Provider 实例化失败: {}, e: {}", entry, e);
                throw new RuntimeException("Provider 启动失败: " + entry, e);
            }
        }

        httpServer = vertx.createHttpServer(new HttpServerOptions().setPort(serverPort));
        Future<HttpServer> serverFuture = httpServer.requestHandler(req -> {
            log.info("[grpc-req] version={} path={} content-type={} grpc-encoding={} grpc-timeout={}",
                    req.version(), req.path(), req.getHeader("content-type"),
                    req.getHeader("grpc-encoding"), req.getHeader("grpc-timeout"));
            try {
                grpcServer.handle(req);
            } catch (Exception e) {
                log.error("[grpc-req] GrpcServer.handle 异常: path={}", req.path(), e);
                throw e;
            }
        }).listen();
        serverFuture.toCompletionStage().toCompletableFuture().get();

        // 配置 port=0 时由 OS 分配随机端口，回填实际端口供 etcd 注册使用
        int actualPort = httpServer.actualPort();
        if (selfInstance.getPort() <= 0) {
            selfInstance.setPort(actualPort);
        }
        log.info("[start] Vert.x gRPC Server 启动成功, 端口: {}", actualPort);

        // Step 2: 创建 Vert.x 原生 gRPC Client（共享 EventLoop，纯 Vert.x HTTP/2 传输，
        // 不再经过 GrpcIoClient 桥接 grpc-java；grpc-java 旧路径已退役）
        //
        // 禁止使用 GrpcClient.client(vertx) 全默认配置：默认无有效连接超时与死连接探测，
        // 目标节点 TCP 连接半死（进程异常退出/休眠唤醒）时，发往该地址的请求会挂在
        // 死连接上长达数十秒，远超业务 fan-out 超时窗口且零回报。
        // 4.5 池配置收敛在 HttpClientOptions（http2MaxSize / keepAliveTimeout / poolCleanerPeriod），
        // 直接传给 GrpcClient 工厂；5.x 的独立 PoolOptions + createHttpClient 双参形态已退役。
        grpcClient = GrpcClient.client(vertx, buildHttpClientOptions());

        // Step 3: 创建 ServiceRouter（接口级路由；Watch 的是远端目录，不依赖自身注册）
        serviceRouter = new ServiceRouter(grpcClient, registry);

        // Step 4: 从 application.conf 配置文件自动注册接口路由（配置驱动，无需硬编码）
        serviceRouter.registerFromConfig();

        log.info("[start] Vert.x gRPC 传输层启动成功, {}, etcd 注册延迟到所有组件就绪后（afterStart）", selfInstance);
    }

    /**
     * 对外发布：注册自身到 etcd（Lease + KeepAlive + 对账循环）。
     * <p>
     * 从 {@link #start()} 拆出，由 {@code GrpcTransportComponent#afterStart()} 在
     * <b>所有组件 start 完成</b>后统一调用 —— 节点对服务发现可见即代表全组件就绪，
     * 避免其他节点把 RPC 流量打到半就绪进程。注册失败沿 afterStart 的 fail-fast 语义中断启动。
     */
    @Override
    public void registerSelf() throws Exception {
        registry.register(selfInstance);
    }

    /**
     * gRPC Client HTTP 传输层参数（全部可经 application.conf / transport.conf 覆盖）。
     * <p>
     * 关键防护（针对半死 TCP 连接导致请求挂起零回报）：
     * <ul>
     *   <li><b>protocolVersion = HTTP_2 + http2ClearTextUpgrade = false</b>（必需，与
     *       {@code GrpcClient.client(vertx)} 官方默认完全一致）—— 自建 HttpClient 默认是
     *       HTTP/1.1，会报 "HTTP response missing content-type header"；而若只设 HTTP_2
     *       但保留默认的 upgrade=true（HTTP/1.1 Upgrade 协商），gRPC 服务端不回 upgrade
     *       响应，同样报该错。官方默认是 prior-knowledge h2c（升级开关显式关闭），必须照抄；</li>
     *   <li><b>connectTimeout</b>（默认 5s）—— 连接建立失败快速报错，而非默认 60s 挂起；</li>
     *   <li><b>tcpKeepAlive</b>（默认开）—— OS 层 TCP 保活探测半死连接；</li>
     *   <li><b>http2KeepAliveTimeout</b>（默认 10s）—— HTTP/2 PING 无应答即判死并关闭重建；</li>
     *   <li><b>idleTimeout</b>（默认 30s）—— 空闲连接主动关闭，避免长期持有未知状态的连接。</li>
     * </ul>
     */
    private static HttpClientOptions buildHttpClientOptions() {
        int connectTimeout = AppConfig.getInt("transport.grpc-client.connect-timeout-ms", 5000);
        int http2KeepAliveTimeout = AppConfig.getInt("transport.grpc-client.http2-keep-alive-timeout-seconds", 10);
        int idleTimeout = AppConfig.getInt("transport.grpc-client.idle-timeout-seconds", 30);
        boolean tcpKeepAlive = AppConfig.getBoolean("transport.grpc-client.tcp-keep-alive", true);
        int http2MaxPoolSize = AppConfig.getInt("transport.grpc-client.http2-max-pool-size", 1);
        // 4.5 池化参数收敛在 HttpClientOptions：keepAliveTimeout 回收空闲连接、
        // poolCleanerPeriod 驱动池清理；5.x PoolOptions 的 maxLifetime 强制轮换
        // 在 4.5 无对应 API，由 idleTimeout + keepAliveTimeout 组合覆盖连接老化场景
        int keepAliveTimeout = AppConfig.getInt("transport.grpc-client.keep-alive-timeout-seconds", 60);
        int poolCleanerPeriod = AppConfig.getInt("transport.grpc-client.pool-cleaner-period-ms", 30000);
        log.info("[start] gRPC Client 传输参数: connectTimeout={}ms, http2KeepAliveTimeout={}s, "
                        + "idleTimeout={}s, tcpKeepAlive={}, http2MaxPoolSize={}, keepAliveTimeout={}s, poolCleanerPeriod={}ms",
                connectTimeout, http2KeepAliveTimeout, idleTimeout, tcpKeepAlive,
                http2MaxPoolSize, keepAliveTimeout, poolCleanerPeriod);
        return new HttpClientOptions()
                .setProtocolVersion(HttpVersion.HTTP_2)
                // 必须显式 false：与 GrpcClientBuilderImpl 官方默认一致（prior-knowledge h2c）；
                // HttpClientOptions 自带默认是 true（Upgrade 协商），gRPC 服务端不支持该握手
                .setHttp2ClearTextUpgrade(false)
                .setConnectTimeout(connectTimeout)
                .setHttp2KeepAliveTimeout(http2KeepAliveTimeout)
                .setIdleTimeout(idleTimeout)
                .setTcpKeepAlive(tcpKeepAlive)
                .setHttp2MaxPoolSize(http2MaxPoolSize)
                .setKeepAliveTimeout(keepAliveTimeout)
                .setPoolCleanerPeriod(poolCleanerPeriod);
    }

    @Override
    public void shutdown() {
        // Step 1: 先关闭配置热更新监听（复用 registry 的 etcd client，须先于 registry.close()，
        //         否则 Watch 流中断会触发重连并报错）
        if (serviceRouter != null) {
            serviceRouter.closeConfigWatcher();
        }

        // Step 2: 从 etcd 注销（让其他节点尽快感知下线）
        if (registry != null) {
            registry.close();
        }

        // Step 3: 关闭路由器（含优雅停服等待 in-flight 请求 + 健康检查器）
        if (serviceRouter != null) {
            serviceRouter.shutdown();
        }

        // Step 4: 关闭 Failback 重试定时器
        org.playmore.common.transport.grpc.cluster.ClusterInvoker.shutdown();

        // Step 5: 关闭 gRPC Client
        if (grpcClient != null) {
            grpcClient.close();
        }

        // Step 6: 关闭 gRPC Server
        if (httpServer != null) {
            httpServer.close();
            log.info("Vert.x gRPC Server 已关闭");
        }
    }

    /**
     * 解析 Provider 实现类实例（优先通过 providerInstanceFactory → 降级为反射 newInstance）
     * <p>
     * 通过外部传入的工厂获取实现类实例（如 Guice Injector::getInstance），
     * 使得 Provider 实现类内部可以使用 {@code @Inject} 注入依赖。
     * 如果工厂未配置或获取失败，则降级为反射构造。
     *
     * @param implClass Provider 实现类
     * @return 实现类实例（已完成依赖注入）
     */
    private Object resolveProviderImpl(Class<?> implClass) throws Exception {
        // 优先通过外部工厂获取（支持 @Inject 依赖注入）
        if (providerInstanceFactory != null) {
            try {
                return providerInstanceFactory.apply(implClass);
            } catch (Exception e) {
                log.warn("DI 容器无法注入 Provider 实现类, 降级为反射构造: {}, 原因: {}", implClass.getSimpleName(), e.getMessage());
            }
        }
        // 降级：反射构造（无依赖注入）
        return implClass.getDeclaredConstructor().newInstance();
    }

    public int getServerPort() {
        return serverPort;
    }
}