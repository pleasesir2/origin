package org.playmore.account.module;

import com.google.inject.AbstractModule;
import com.google.inject.Provides;
import com.google.inject.Singleton;
import io.micrometer.core.instrument.MeterRegistry;
import org.playmore.api.config.AppContext;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.component.AutoBindModule;
import org.playmore.common.config.AppConfig;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.common.transport.TransportLauncher;
import org.playmore.common.transport.discovery.ServerTypes;
import org.playmore.common.transport.discovery.ServiceInstance;
import org.playmore.common.transport.grpc.EtcdServiceRegistry;
import org.playmore.common.transport.grpc.GrpcTransportLauncher;
import org.playmore.common.transport.grpc.proxy.RpcModule;
import org.playmore.common.util.VertxHolder;

/**
 * 账号服 Guice 绑定配置。
 * <p>
 * 账号服是<b>无状态 HTTP 服务</b>，同时作为 gRPC Consumer 连接 game 服务：
 * <ul>
 *   <li>{@link MongoManagerComponent} — 账号持久化（全局账号库）</li>
 *   <li>{@link RedisManagerComponent} — token / openId 公共缓存</li>
 *   <li>{@link RpcModule} — gRPC Consumer 自动注入（用于远程 Groovy 脚本执行等场景）</li>
 * </ul>
 *
 * @author playmore
 */
public class AccountModule extends AbstractModule {

    /** 在 configure 阶段创建，供 bind 和 RpcModule 共享 */
    private GrpcTransportLauncher transportLauncher;

    @Override
    protected void configure() {
        // 自动扫描 @AutoBind 注解的组件（含 AccountService / AccountIdGenerator 的 JIT 绑定）
        install(new AutoBindModule("org.playmore.account", "org.playmore.api", "org.playmore.common"));

        // ====== 传输层（仅作为 Consumer，不暴露 Provider） ======
        transportLauncher = createTransportLauncher();
        bind(TransportLauncher.class).toInstance(transportLauncher);
        bind(GrpcTransportLauncher.class).toInstance(transportLauncher);
        // 热更对账循环需要拿 EtcdServiceRegistry / launcher
        bind(org.playmore.account.service.HotfixReconciler.TransportLauncherHolder.class)
                .toInstance(new org.playmore.account.service.HotfixReconciler.TransportLauncherHolder(transportLauncher));

        // ====== Consumer 自动注入（配置驱动，对标 Dubbo @EnableDubbo） ======
        install(new RpcModule(transportLauncher::getServiceRouter));
    }

    /**
     * 创建 TransportLauncher 实例（仅作为 Consumer，serverPort=0 不暴露 gRPC Server）
     */
    private GrpcTransportLauncher createTransportLauncher() {
        int grpcPort = AppConfig.getInt("transport.grpc.port", 0);
        String host = AppConfig.getString("transport.grpc.host", "127.0.0.1");

        String[] etcdEndpoints = AppConfig.getString("transport.etcd.endpoints", "http://127.0.0.1:2379").split(",");
        String namespace = AppConfig.getString("transport.etcd.namespace", "/playmore");
        long leaseTtl = AppConfig.getInt("transport.etcd.lease-ttl-seconds", 10);

        ServiceInstance selfInstance = ServiceInstance.builder()
                .serverId(0)
                .serverType(ServerTypes.fromConfig(AppConfig.getString("transport.server-type", "account")))
                .host(host)
                .port(grpcPort)
                .group(AppConfig.getString("transport.group", ServiceInstance.DEFAULT_GROUP))
                .build();

        EtcdServiceRegistry registry = new EtcdServiceRegistry(etcdEndpoints, namespace, leaseTtl);
        // 延迟获取 Injector（configure 阶段 Injector 尚未构建完成，start 时才使用）
        return new GrpcTransportLauncher(grpcPort, selfInstance, registry,
                clazz -> AppContext.getInjector().getInstance(clazz));
    }

    /**
     * 提供 MongoManagerComponent（账号库连接）
     */
    @Provides
    @Singleton
    MongoManagerComponent provideMongoManager() {
        MongoManagerComponent mongoManager = new MongoManagerComponent();
        return mongoManager;
    }

    /**
     * 提供 RedisManagerComponent（公共缓存）
     */
    @Provides
    @Singleton
    RedisManagerComponent provideRedisManager() {
        RedisManagerComponent redisManager = new RedisManagerComponent();
        return redisManager;
    }

    /**
     * 提供 MeterRegistry
     */
    @Provides
    @Singleton
    MeterRegistry provideMeterRegistry() {
        return MetricsManager.globalRegistry();
    }
}
