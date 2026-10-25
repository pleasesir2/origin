package org.playmore.common.transport.grpc.proxy;

import com.google.inject.AbstractModule;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.transport.grpc.router.ServiceRouter;
import org.playmore.common.transport.grpc.router.TransportConsumerConfig;

import java.util.List;
import java.util.function.Supplier;

/**
 * RPC 服务治理 Guice 模块 —— 配置驱动的 Consumer 绑定
 * <p>
 * <b>设计说明</b>（对标 Dubbo @DubboReference 注解扫描）：
 * <ul>
 *   <li>Dubbo: @DubboReference 注解 → 扫描生成代理 Bean → 注入</li>
 *   <li>本框架: 读取 {@code transport.consumers} 配置 →
 *       实例化生成的 {@code RpcXxxServiceClientProxy} 静态代理 → 注入</li>
 * </ul>
 * <p>
 * <b>Provider 侧完全无需配置</b> —— Provider 通过 {@code transport.providers} 配置
 * 自动注册，不依赖此模块。
 * <p>
 * <b>框架装配</b>：业务模块只需在自己的 Module 中 {@code install} 本模块
 * （Consumer 契约的绑定入口；Sink 绑定入口见生成的 {@code TransportSinkModule}）：
 * <pre>
 * public class GatewayModule extends AbstractModule {
 *     &#64;Override
 *     protected void configure() {
 *         install(new RpcModule(transportLauncher::getServiceRouter));
 *         install(new TransportSinkModule());  // Provider 侧 Sink 绑定（生成物）
 *     }
 * }
 * </pre>
 * <p>
 * <b>配置示例</b>（对象形态，由 {@code playmore.rpc} 的 consumer 块生成到
 * {@code transport-generated.conf}，人工 {@code transport.conf} 只做环境项与方法级覆盖）：
 * <pre>
 * transport {
 *   consumers {
 *     RpcGameService {
 *       grpc-class   = "org.playmore.common.transport.proto.RpcGameServiceGrpcClient"
 *       providers    = ["game"]      # Provider serverType 列表
 *       group        = "default"     # 服务分组
 *       load-balance = "round_robin" # 负载均衡策略
 *       cluster      = "failfast"    # 容错策略
 *       timeout      = 5000          # 超时（毫秒）
 *       retries      = 2             # 重试次数
 *       # 方法级覆盖在人工 transport.conf，HOCON 深合并：
 *       # methods { cast { timeout = 1000 } }
 *     }
 *   }
 * }
 * </pre>
 * <p>
 * <b>业务使用</b>：
 * <pre>
 * &#64;Inject
 * private RpcGameServiceClient gameService;  // 注入契约接口即可
 *
 * Future&lt;RpcResponse&gt; future = gameService.call(request);  // 调用即生效
 * </pre>
 * <p>
 * <b>单一路径</b>：grpc-java AsyncService（StreamObserver）旧路径已退役 ——
 * 业务侧无人注入 AsyncService（ArchUnit 已上锁禁止引用底层绑定类），
 * 框架只保留 Vert.x 官方 Future 契约一条路径。
 * <p>
 * <b>时序安全</b>：configure() 阶段业务模块的 install 顺序无所谓 ——
 * 生成的 {@code RpcXxxServiceClientProxy} 内部通过 {@link RpcCallRuntime} 的
 * Supplier + DCL 延迟获取 ServiceRouter，
 * 首次调用 RPC 时才真正使用路由，此时 GrpcTransportLauncher 已启动完成。
 *
 * @author zhangpeng
 * @see RpcCallRuntime
 */
public class RpcModule extends AbstractModule {

    private static final Logger log = LogManager.getLogger(RpcModule.class);

    private final Supplier<ServiceRouter> routerSupplier;

    /**
     * @param routerSupplier ServiceRouter 延迟获取（避免启动时序问题：Guice configure 阶段 router 可能尚未启动）
     */
    public RpcModule(Supplier<ServiceRouter> routerSupplier) {
        this.routerSupplier = routerSupplier;
    }

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    protected void configure() {
        List<TransportConsumerConfig.ConsumerEntry> entries = TransportConsumerConfig.load();

        for (TransportConsumerConfig.ConsumerEntry entry : entries) {
            try {
                // 1. 加载 ServiceMethod 常量载体类（consumer 配置的 grpc-class 即 *GrpcClient）
                Class<?> carrierClass = Class.forName(entry.grpcClassName());

                // 2. 命名约定推导契约接口：key 即 service 名 → XxxClient
                Class<?> clientInterface = findClientInterface(carrierClass, entry.name());

                // 3. 实例化生成的静态代理 RpcXxxServiceClientProxy（configure 阶段安全：
                //    内部 RpcCallRuntime 经 Supplier 延迟取 router，首次 RPC 调用时才求值）
                Object proxy = newClientProxy(clientInterface, routerSupplier);

                // 4. 绑定到 XxxClient 契约接口（类型安全的委托）
                bind((Class) clientInterface).toInstance(proxy);

                log.info("[RPC Consumer 注册] {} → {} (providers={}, group={}, lb={}, cluster={}, timeout={}ms, retries={}, methods={})",
                        entry.name(), clientInterface.getSimpleName(), entry.providers(), entry.group(),
                        entry.loadBalance(), entry.cluster(), entry.timeout(), entry.retries(),
                        entry.methods().keySet());

            } catch (ClassNotFoundException e) {
                throw new IllegalStateException("RPC Consumer 类未找到: " + entry.grpcClassName()
                        + "，请确认 transport-generated.conf 与本模块依赖的版本一致，"
                        + "或生成的 RpcXxxServiceClientProxy 缺失——请先跑 generate.bat 重新生成", e);
            } catch (Exception e) {
                throw new IllegalStateException("RPC Consumer 初始化失败: " + entry.name(), e);
            }
        }

        if (!entries.isEmpty()) {
            log.info("[RPC Consumer 装配完成] 共注册 {} 个服务", entries.size());
        }
    }

    /**
     * 实例化官方生成的 {@code XxxClientProxy} 静态代理（doc/静态生成任务 D1 方案 A）。
     * <p>
     * 命名约定：{@code XxxClient}（契约接口）同包加 {@code Proxy} 后缀；
     * 构造器签名固定为 {@code (Supplier<ServiceRouter>)}。反射仅发生在启动期一次，
     * 调用热路径零反射（生成方法体直连 {@link RpcCallRuntime#invoke}）。
     */
    private Object newClientProxy(Class<?> clientInterface, Supplier<ServiceRouter> routerSupplier)
            throws Exception {
        String proxyClassName = clientInterface.getPackageName() + "." + clientInterface.getSimpleName() + "Proxy";
        try {
            Class<?> proxyClass = Class.forName(proxyClassName);
            return proxyClass.getConstructor(Supplier.class).newInstance(routerSupplier);
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException(
                    "生成的静态代理类未找到: " + proxyClassName
                            + "——契约接口存在但 ClientProxy 生成物过期，请先跑 generate.bat 重新生成", e);
        } catch (NoSuchMethodException e) {
            throw new IllegalStateException(
                    "静态代理构造器签名不符（应为 (Supplier<ServiceRouter>)）: " + proxyClassName
                            + "——生成器与 RpcCallRuntime 版本不一致，请先跑 generate.bat 重新生成", e);
        }
    }

    /**
     * 按命名约定推导官方生成的 {@code XxxClient} 契约接口。
     * <p>
     * {@code grpc-class}（{@code XxxGrpcClient}）砍后缀得到 service 名，再加 {@code Client}；
     * 并校验与配置 key（{@code TransportConsumerConfig} 保证二者一致）吻合。
     */
    private Class<?> findClientInterface(Class<?> carrierClass, String serviceName) throws ClassNotFoundException {
        String simpleName = carrierClass.getSimpleName();
        if (!simpleName.endsWith("GrpcClient")) {
            throw new IllegalArgumentException("非官方生成的 XxxGrpcClient 类: " + carrierClass.getName());
        }
        String baseName = simpleName.substring(0, simpleName.length() - "GrpcClient".length());
        if (!baseName.equals(serviceName)) {
            throw new IllegalArgumentException("grpc-class 与 consumer key 不一致: carrier="
                    + carrierClass.getSimpleName() + ", key=" + serviceName);
        }
        return Class.forName(carrierClass.getPackageName() + "." + serviceName + "Client");
    }
}
