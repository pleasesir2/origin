package org.playmore.chat.module;

import com.google.inject.AbstractModule;
import com.google.inject.Provides;
import com.google.inject.Singleton;
import io.micrometer.core.instrument.MeterRegistry;
import org.playmore.api.config.AppContext;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.exception.GameError;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.api.transport.ServerIdAllocator;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.component.AutoBindModule;
import org.playmore.common.config.AppConfig;
import org.playmore.common.transport.TransportLauncher;
import org.playmore.common.transport.discovery.ServerTypes;
import org.playmore.common.transport.discovery.ServiceInstance;
import org.playmore.common.transport.grpc.EtcdServiceRegistry;
import org.playmore.common.transport.grpc.GrpcTransportLauncher;
import org.playmore.common.transport.grpc.proxy.RpcModule;
import org.playmore.common.util.VertxHolder;

/**
 * 聊天模块的 Guice 绑定配置（gRPC + etcd 传输层 + MongoDB）
 * <p>
 * 已移除集群 EventBus 相关依赖，改为 gRPC + etcd 进行跨服通讯与服务发现。
 * <p>
 * <b>Consumer 配置驱动注入（对标 Dubbo @EnableDubbo）</b>：
 * 通过 {@code install(new RpcModule(...))} 自动从 {@code transport.consumers} 配置中
 * 读取所有 Consumer 声明并注入 Guice。
 *
 * @author zhangpeng
 */
public class ChatModule extends AbstractModule {

    /**
     * 在 configure 阶段创建，供 @Provides 和 RpcModule 共享
     */
    private GrpcTransportLauncher transportLauncher;

    @Override
    protected void configure() {
        // 自动扫描 @AutoBind 注解的组件（包括所有 ComponentLifecycle 实现类）
        install(new AutoBindModule("org.playmore.chat", "org.playmore.api", "org.playmore.common"));

        // 旧的 chat 数据服务层（ChatRoomService / ChatPrivateRoomService / ChatMsgService /
        // ChatRoomChannelService / ProviderConfigService）已整体删除；无状态化
        // （docs/refactor/44）后 Redis 为热态唯一真相源（ChannelKey + Lua 定序），
        // Mongo 只作归档（ChatArchiveActor 消费 chat:arch Stream）。
        // 新服务（ChatPublishService / ChatChannelStore / ChatSessionStore / ChatPipeline /
        // ChatFanout 等）为 @Singleton + @Inject，经 Guice JIT 绑定级联创建。

        // ====== RPC Provider 业务分发（Sink 绑定由 playmore.rpc 的 provider.sink 生成） ======
        install(new TransportSinkModule());

        // ====== 传输层 ======
        transportLauncher = createTransportLauncher();
        bind(TransportLauncher.class).toInstance(transportLauncher);
        // 与 game / gateway / account 保持一致：生成的调用门面（如 ChatRpcClient）
        // 经 AppContext.getBean(GrpcTransportLauncher.class) 延迟取 ServiceRouter
        bind(GrpcTransportLauncher.class).toInstance(transportLauncher);

        // ====== Consumer 自动注入（配置驱动） ======
        install(new RpcModule(transportLauncher::getServiceRouter));
    }

    /**
     * 创建 TransportLauncher 实例
     */
    private GrpcTransportLauncher createTransportLauncher() {
        int grpcPort = AppConfig.getInt("transport.grpc.port", 50070);
        String host = AppConfig.getString("transport.grpc.host", "127.0.0.1");

        String[] etcdEndpoints = AppConfig.getString("transport.etcd.endpoints", "http://127.0.0.1:2379").split(",");
        String namespace = AppConfig.getString("transport.etcd.namespace", "/playmore");
        long leaseTtl = AppConfig.getInt("transport.etcd.lease-ttl-seconds", 10);

        ServiceInstance selfInstance = ServiceInstance.builder()
                // 多实例地基（doc/refactor/44 §2.4-A）：serverId 必须按实例配置，
                // 否则第 2 个实例覆盖同一 etcd key（/playmore/services/chat/default/{serverId}），
                // 服务目录永远只有 1 个 chat 节点。
                // 配置示例：transport.server-id = 1（每实例不同；grpc.port 同步区分）
                .serverId(ServerIdAllocator.serverId())
                .serverType(ServerTypes.fromConfig(AppConfig.getString("transport.server-type", "chat")))
                .host(host)
                .port(grpcPort)
                .group(AppConfig.getString("transport.group", ServiceInstance.DEFAULT_GROUP))
                .build();

        EtcdServiceRegistry registry = new EtcdServiceRegistry(etcdEndpoints, namespace, leaseTtl);
        // 传入 Guice Injector 实例化工厂，使 Provider 实现类支持 @Inject 依赖注入
        return new GrpcTransportLauncher(grpcPort, selfInstance, registry,
                clazz -> AppContext.getInjector().getInstance(clazz));
    }

    /**
     * 提供 MongoManagerComponent（替代 DataSourceManager + MyBatisPlusInitializer）
     */
    @Provides
    @Singleton
    MongoManagerComponent provideMongoManager() {
        MongoManagerComponent mongoManager = new MongoManagerComponent();
        return mongoManager;
    }

    /**
     * 提供 RedisManagerComponent（chat 热态唯一真相源，doc/refactor/44 §7）
     * <p>
     * <b>必须显式单例</b>（对标 AccountModule）：ComponentManager 经
     * {@code injector.getInstance()} 启动组件（components.conf），RedisStreamOps /
     * ChatChannelStore 等经构造注入获取 —— 两路必须是同一实例，否则
     * 组件系统 start 的是实例 A（日志"初始化完成"），业务注入的是未初始化的
     * 实例 B（getApi()=null → NPE）。
     */
    @Provides
    @Singleton
    RedisManagerComponent provideRedisManager() {
        return new RedisManagerComponent();
    }

    /**
     * 提供 chat Provider 虚拟线程执行域
     * <p>
     * 与 {@code ChatVirtualExecutionComponent} 必须同实例（对标 RedisManagerComponent
     * 的单例约束）：ComponentManager 启动的是组件实例，本方法提供的是其持有的
     * {@link org.playmore.common.transport.grpc.execution.RpcVirtualExecutionDomain}。
     */
    @Provides
    @Singleton
    org.playmore.common.transport.grpc.execution.RpcVirtualExecutionDomain provideRpcVirtualExecutionDomain(
            org.playmore.chat.component.ChatVirtualExecutionComponent component) {
        return component.domain();
    }

    /**
     * 提供 MeterRegistry
     */
    @Provides
    @Singleton
    MeterRegistry provideMeterRegistry() {
        // MetricsManager 采用 NoOp 模式：始终返回有效的 Registry
        return MetricsManager.globalRegistry();
    }
}
