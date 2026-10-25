package org.playmore.game.module;

import com.google.inject.AbstractModule;
import com.google.inject.Provides;
import com.google.inject.Singleton;
import io.micrometer.core.instrument.MeterRegistry;
import org.playmore.api.config.AppContext;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.component.AutoBindModule;
import org.playmore.common.config.AppConfig;
import org.playmore.common.transport.TransportLauncher;
import org.playmore.common.transport.discovery.ServerTypes;
import org.playmore.common.transport.discovery.ServiceInstance;
import org.playmore.common.transport.grpc.EtcdServiceRegistry;
import org.playmore.common.transport.grpc.GrpcTransportLauncher;
import org.playmore.common.transport.grpc.proxy.RpcModule;
import org.playmore.game.domain.db.dao.ServerConfig;

/**
 * 游戏模块的 Guice 绑定配置
 * <p>
 * <b>Consumer 配置驱动注入（对标 Dubbo @EnableDubbo）</b>：
 * 通过 {@code install(new RpcModule(...))} 自动从 {@code transport.consumers} 配置中
 * 读取所有 Consumer 声明并注入 Guice，无需为每个 Consumer 手写 {@code @Provides} 方法。
 * <p>
 * <b>新增 Consumer 接口只需改 application.conf 配置，Module 代码零修改。</b>
 *
 * @author zhangpeng
 */
public class GameModule extends AbstractModule {

    /** 在 configure 阶段创建，供 bind 和 RpcModule 共享 */
    private GrpcTransportLauncher transportLauncher;

    @Override
    protected void configure() {
        // ====== 自动组件扫描（含所有 ComponentLifecycle 实现类） ======
        install(new AutoBindModule("org.playmore.game", "org.playmore.api", "org.playmore.common"));

        // ====== 传输层 ======
        transportLauncher = createTransportLauncher();
        bind(TransportLauncher.class).toInstance(transportLauncher);
        // 生成的调用门面（ChatRpcClient）经 AppContext.getBean(GrpcTransportLauncher.class)
        // 延迟取 ServiceRouter（与 gateway / account 模块的 bind 保持一致）
        bind(GrpcTransportLauncher.class).toInstance(transportLauncher);

        // ====== RPC Provider 业务分发（Sink 绑定由 playmore.rpc 的 provider.sink 生成） ======
        install(new TransportSinkModule());

        // ====== Consumer 自动注入（配置驱动，对标 Dubbo @EnableDubbo） ======
        install(new RpcModule(transportLauncher::getServiceRouter));
    }

    /**
     * 创建 TransportLauncher 实例
     */
    private GrpcTransportLauncher createTransportLauncher() {
        int grpcPort = AppConfig.getInt("transport.grpc.port", 50051);
        int serverId = AppConfig.getInt("treasure.game.server.id", 1);
        String host = AppConfig.getString("transport.grpc.host", "127.0.0.1");

        String[] etcdEndpoints = AppConfig.getString("transport.etcd.endpoints", "http://127.0.0.1:2379").split(",");
        String namespace = AppConfig.getString("transport.etcd.namespace", "/playmore");
        long leaseTtl = AppConfig.getInt("transport.etcd.lease-ttl-seconds", 10);

        ServiceInstance selfInstance = ServiceInstance.builder()
                .serverId(serverId)
                .serverType(ServerTypes.fromConfig(AppConfig.getString("transport.server-type", "game")))
                .host(host)
                .port(grpcPort)
                .group(AppConfig.getString("transport.group", ServiceInstance.DEFAULT_GROUP))
                .build();

        EtcdServiceRegistry registry = new EtcdServiceRegistry(etcdEndpoints, namespace, leaseTtl);
        // 传入 Guice Injector 实例化工厂，使 Provider 实现类支持 @Inject 依赖注入
        // 延迟获取 Injector（configure 阶段 Injector 尚未构建完成，start 时才使用）
        return new GrpcTransportLauncher(grpcPort, selfInstance, registry,
                clazz -> AppContext.getInjector().getInstance(clazz));
    }

    @Provides
    @Singleton
    ServerConfig provideServerConfig() {
        ServerConfig config = new ServerConfig();
        config.loadFromConfig();
        return config;
    }

    @Provides
    @Singleton
    MeterRegistry provideMeterRegistry() {
        // MetricsManager 采用 NoOp 模式：始终返回有效的 Registry
        // 未启用 metrics 时为 SimpleMeterRegistry，无需 isInitialized() 检查
        return MetricsManager.globalRegistry();
    }

    @Provides
    @Singleton
    MongoManagerComponent provideMongoManager() {
        MongoManagerComponent mongoManager = new MongoManagerComponent();
        return mongoManager;
    }

    /**
     * 提供 RedisManagerComponent（公共缓存：begingame 阶段校验 token）
     */
    @Provides
    @Singleton
    org.playmore.api.redis.RedisManagerComponent provideRedisManager() {
        org.playmore.api.redis.RedisManagerComponent redisManager = new org.playmore.api.redis.RedisManagerComponent();
        return redisManager;
    }
}
