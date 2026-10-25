package org.playmore.gateway.module;

import com.google.inject.AbstractModule;
import com.google.inject.Provides;
import com.google.inject.Singleton;
import io.micrometer.core.instrument.MeterRegistry;
import org.playmore.api.config.AppContext;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.component.AutoBindModule;
import org.playmore.common.config.AppConfig;
import org.playmore.common.transport.TransportLauncher;
import org.playmore.common.transport.discovery.ServerTypes;
import org.playmore.common.transport.discovery.ServiceInstance;
import org.playmore.common.transport.grpc.EtcdServiceRegistry;
import org.playmore.common.transport.grpc.GrpcTransportLauncher;
import org.playmore.common.transport.grpc.proxy.RpcModule;
import org.playmore.gateway.config.GatewayServerConfig;

/**
 * 网关模块的 Guice 绑定配置
 * <p>
 * <b>Consumer 配置驱动注入（对标 Dubbo @EnableDubbo）</b>：
 * 通过 {@code install(new RpcModule(...))} 自动从 {@code transport.consumers} 配置中
 * 读取所有 Consumer 声明并注入 Guice，无需为每个 Consumer 手写 {@code @Provides} 方法。
 * <p>
 * <b>新增 Consumer 接口只需改 application.conf 配置，Module 代码零修改。</b>
 *
 * @author zhangpeng
 */
public class GatewayModule extends AbstractModule {

    /**
     * 在 configure 阶段创建，供 @Provides 和 RpcModule 共享
     */
    private GrpcTransportLauncher transportLauncher;

    @Override
    protected void configure() {
        // ====== 自动组件扫描（含所有 ComponentLifecycle 实现类） ======
        install(new AutoBindModule("org.playmore.gateway", "org.playmore.api", "org.playmore.common"));

        // GatewayServerConfig / ExternalEventManager 已经通过 @AutoBind 自动绑定
        bind(GatewayServerConfig.class).in(Singleton.class);

        // ====== 传输层 ======
        transportLauncher = createTransportLauncher();
        bind(TransportLauncher.class).toInstance(transportLauncher);
        // 供需要 etcd Registry 的组件直接注入具体类型（如 GameNodeWatchComponent）
        bind(GrpcTransportLauncher.class).toInstance(transportLauncher);

        // ====== RPC Provider 业务分发（Sink 绑定由 playmore.rpc 的 provider.sink 生成） ======
        install(new TransportSinkModule());

        // ====== Consumer 自动注入（配置驱动，对标 Dubbo @EnableDubbo） ======
        install(new RpcModule(transportLauncher::getServiceRouter));
    }

    /**
     * 创建 TransportLauncher 实例
     * <p>
     * 在 configure 阶段创建（而非 @Provides），使 RpcModule 可以引用同一实例。
     */
    private GrpcTransportLauncher createTransportLauncher() {
        int grpcPort = AppConfig.getInt("transport.grpc.port", 50060);
        int gatewayId = AppConfig.getInt("gateway.provider.id", 1);
        String host = AppConfig.getString("transport.grpc.host", "127.0.0.1");

        String[] etcdEndpoints = AppConfig.getString("transport.etcd.endpoints", "http://127.0.0.1:2379").split(",");
        String namespace = AppConfig.getString("transport.etcd.namespace", "/playmore");
        long leaseTtl = AppConfig.getInt("transport.etcd.lease-ttl-seconds", 10);

        ServiceInstance selfInstance = ServiceInstance.builder()
                .serverId(gatewayId)
                .serverType(ServerTypes.fromConfig(AppConfig.getString("transport.server-type", "gateway")))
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
    MeterRegistry provideMeterRegistry() {
        // MetricsManager 采用 NoOp 模式：始终返回有效的 Registry
        return MetricsManager.globalRegistry();
    }

    /**
     * 提供 RedisManagerComponent（公共缓存：连接确认阶段校验账号服下发的 token）
     */
    @Provides
    @Singleton
    org.playmore.api.redis.RedisManagerComponent provideRedisManager() {
        return new org.playmore.api.redis.RedisManagerComponent();
    }
}
