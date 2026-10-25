package org.playmore.common.transport.grpc.proxy;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.vertx.core.Future;
import io.vertx.core.MultiMap;
import io.vertx.core.Vertx;
import io.vertx.core.net.SocketAddress;
import io.vertx.grpc.client.GrpcClientRequest;
import io.vertx.grpc.client.GrpcClientResponse;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.common.ServiceMethod;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.config.AppConfig;
import org.playmore.common.lock.LockContexts;
import org.playmore.common.lock.LockPropagation;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.TracingMetric;
import org.playmore.common.protocol.ProtocolNames;
import org.playmore.common.transport.discovery.NodeKey;
import org.playmore.common.transport.grpc.cluster.ClusterInvoker;
import org.playmore.common.transport.grpc.cluster.ClusterStrategy;
import org.playmore.common.transport.grpc.interceptor.InterceptorPlan;
import org.playmore.common.transport.grpc.interceptor.RpcContext;
import org.playmore.common.transport.grpc.interceptor.RpcInterceptorChain;
import org.playmore.common.transport.grpc.interceptor.RpcInvocation;
import org.playmore.common.transport.grpc.provider.RpcStatusException;
import org.playmore.common.transport.grpc.router.*;
import org.playmore.common.transport.grpc.tracing.OTelInitializer;
import org.playmore.common.transport.grpc.tracing.TracingInterceptor;
import org.playmore.common.transport.lock.LockContextRuntime;
import org.playmore.common.transport.proto.EmptyResponse;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcRouteMeta;
import org.playmore.common.transport.proto.ServerType;
import org.playmore.common.transport.util.EnvelopeBodyLog;
import org.playmore.common.util.MdcUtil;
import org.playmore.common.util.VertxHolder;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * RPC Client 调用运行时 —— 治理逻辑的唯一手写归宿（doc/静态生成任务 M0）
 * <p>
 * 治理逻辑只在本文里存在一份；生成的 {@code RpcXxxServiceClientProxy} 只做
 * 类型化胶水（ServiceMethod 常量 + route_meta 描述符直传），不含任何治理逻辑。
 * 语义变更（容错、超时、回包契约、trace）只改本文一处生效。
 * <p>
 * <b>治理语义</b>（自 {@code RpcVertxClientProxyFactory}（已退役）原样搬运，行为零变化）：
 * <ul>
 *   <li>路由选择 —— 请求 {@code route_meta} 优先，单 Provider 接口默认 ANY 兜底；
 *       consistent_hash 缺省以 {@code RpcRequest.roleId} 兜底亲和键</li>
 *   <li>超时控制 —— per-request {@code GrpcClientRequest.timeout}</li>
 *   <li>集群容错 —— failfast / failover / failsafe / failback（{@link ClusterInvoker} 复用）</li>
 *   <li>负载均衡 —— least_active 接线（{@code onCallStart/onCallEnd}，FAILOVER 重试逐次计数）</li>
 *   <li>健康检查 —— 成功/失败自动记录（仅传输层失败计入失败次数，节点应答业务错误视为存活；
 *       见 {@link RpcFailureClassifier}），非定向调用失败排除节点</li>
 *   <li>拦截器链 —— 异步生命周期 begin/complete（{@link RpcInterceptorChain}）：
 *       CLIENT Span 覆盖真实 Future 完成（含 failover 重试），重试以 rpc.retry 事件记录</li>
 *   <li>广播 —— fire-and-forget 逐节点直发；fan-out 经 {@link FanOutScope} 聚合逐节点结果，
 *       fan-out 成功/失败节点数记入 CLIENT Span 属性（summary，不逐节点建 Span）</li>
 *   <li>trace 注入 —— W3C {@code traceparent}（全局 Propagator）+ 兼容期旧
 *       {@code x-trace-id}/{@code x-span-id} 双写；roleId 随 {@code x-role-id} 传播
 *       （见 doc/refactor/opentelemetry-tracing-unification-plan.md §7.2）</li>
 * </ul>
 * <p>
 * <b>使用方式</b>（由生成的 {@code RpcXxxServiceClientProxy} 持有，业务不直接引用）：
 * <pre>
 * // 注入官方生成的 Client 契约接口
 * &#64;Inject RpcGameServiceClient gameService;
 *
 * RpcRequest routed = request.toBuilder()
 *     .setRouteMeta(RpcRoutes.direct(ServerType.GAME, gameServerId).toProto())
 *     .build();
 * // fire-and-forget（返回的 Future 可忽略）
 * gameService.cast(routed);
 * // request-response
 * Future&lt;RpcResponse&gt; future = gameService.call(routed);
 * RpcResponse resp = future.toCompletionStage().toCompletableFuture().get(3, TimeUnit.SECONDS);
 * </pre>
 *
 * @author zhangpeng
 */
public final class RpcCallRuntime {

    private static final Logger log = LogManager.getLogger(RpcCallRuntime.class);

    /**
     * 请求/响应日志的 cmd 标注：经 {@link org.playmore.common.transport.util.CmdPeek#cmdIdOf}
     * 零反射提取 {@code cmd_id} 并转可读协议名。
     */
    private static String cmdTag(Object proto) {
        int cmdId = org.playmore.common.transport.util.CmdPeek.cmdIdOf(proto);
        return cmdId != 0 ? ProtocolNames.tag(cmdId) : "-";
    }

    private final String interfaceName;
    private final Supplier<ServiceRouter> routerSupplier;
    private volatile ServiceRouter serviceRouter;
    private final RpcInterceptorChain interceptorChain = RpcInterceptorChain.getInstance();

    /** 接口拦截计划（懒绑定一次；链由 GrpcTransportComponent 启动期冻结，早于任何调用）。 */
    private volatile InterceptorPlan interceptorPlan;

    /**
     * @param interfaceName  路由 interfaceName（= playmore.rpc 里的 service 名）
     * @param routerSupplier ServiceRouter 延迟获取（避免启动时序问题）
     */
    public RpcCallRuntime(String interfaceName, Supplier<ServiceRouter> routerSupplier) {
        this.interfaceName = interfaceName;
        this.routerSupplier = routerSupplier;
    }

    /**
     * 为本接口的一个方法创建调用句柄（doc/refactor/55 §7.1）。
     * <p>
     * 生成的 {@code RpcXxxServiceClientProxy} 在构造器里逐方法调用，聚合方法身份
     * （methodName / ServiceMethod 常量 / route_meta 描述符）与治理快照缓存槽；
     * 构造期零 router 触达（延迟获取语义不变），热路径经句柄读缓存治理零 Map 查找。
     */
    public RpcMethodHandle methodHandle(String methodName, ServiceMethod<?, ?> serviceMethod,
                                        Descriptors.FieldDescriptor routeMetaField) {
        return new RpcMethodHandle(interfaceName, methodName, serviceMethod, routeMetaField);
    }

    /**
     * 解析 ServiceMethod 常量的框架内代持入口（启动期一次反射，结果进程级缓存）。
     * <p>
     * {@code <Iface>GrpcClient.<METHOD>} 是自持绑定产物，按 {@code GrpcBindingArchTest}
     * 约束业务/生成门面不得直接引用——需要 ServiceMethod 的生成门面（如
     * {@code ChatRpcClient}）经本方法代持，反射只发生在构造期一次。
     *
     * @param interfaceName 服务名（如 {@code RpcChatService}）
     * @param methodName    方法常量名（如 {@code Call}）
     * @return 对应的 ServiceMethod 常量
     */
    public static ServiceMethod<?, ?> serviceMethod(String interfaceName, String methodName) {
        return SERVICE_METHODS.computeIfAbsent(interfaceName + "#" + methodName, k -> {
            String carrier = "org.playmore.common.transport.proto." + interfaceName + "GrpcClient";
            try {
                Field field = Class.forName(carrier).getField(methodName);
                return (ServiceMethod<?, ?>) field.get(null);
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException(
                        "ServiceMethod 常量解析失败: " + carrier + "." + methodName
                                + "（确认 playmore.rpc 已声明该方法并重新生成）", e);
            }
        });
    }

    /** {@link #serviceMethod} 的进程级缓存（常量载体类是编译期单例，可安全共享） */
    private static final Map<String, ServiceMethod<?, ?>> SERVICE_METHODS = new ConcurrentHashMap<>();

    /** 接口拦截计划（懒绑定；并发重复绑定经 chain 内 computeIfAbsent 归并，拿到同一实例）。 */
    private InterceptorPlan interceptorPlan() {
        InterceptorPlan plan = interceptorPlan;
        if (plan == null) {
            plan = interceptorChain.bind(interfaceName);
            interceptorPlan = plan;
        }
        return plan;
    }

    /**
     * 调用入口（生成的 {@code RpcXxxServiceClientProxy} 每方法经 {@link RpcMethodHandle} 直连此方法）
     * <p>
     * 流程：解析路由计划（route_meta 优先）→ 广播 / 单播（集群容错）分派 → 返回
     * {@link Future}（内部 {@link CompletableFuture} 桥接）。
     * 治理参数经句柄快照获取（doc/refactor/55 §10.2）：版本一致时零 Map 查找。
     *
     * @param method  方法调用句柄（代理构造期经 {@link #methodHandle} 创建）
     * @param request 请求 proto 消息
     * @param <T>     响应类型（由 ServiceMethod 解码器保证，与响应消息一致）
     * @return 响应 Future
     */
    @SuppressWarnings("unchecked")
    public <T> Future<T> invoke(RpcMethodHandle method, Object request) {
        // 请求 route_meta 是请求级路由的唯一入口；缺省时只允许单 Provider 接口使用配置默认 ANY
        Descriptors.FieldDescriptor routeMetaField = method.routeMetaField();
        RpcRouteMeta msgMeta = null;
        if (routeMetaField != null && request instanceof Message msg && msg.hasField(routeMetaField)) {
            msgMeta = (RpcRouteMeta) msg.getField(routeMetaField);
        }

        String methodName = method.methodName();
        ServiceRouter router = router();
        if (router == null) {
            // 传输层尚未启动（GrpcTransportComponent 未 start 完成）：返回语义清晰的失败，
            // 避免后续 defaultRoute(...) 抛裸 NPE 让调用方无从定位；
            // supplier 无缓存语义，传输层就绪后下一次调用即自动恢复。
            return Future.failedFuture(new IllegalStateException(
                    "传输层尚未就绪（ServiceRouter 未初始化），无法发起 RPC 调用: "
                            + interfaceName + "." + methodName
                            + "——请检查 components.conf 中 GrpcTransportComponent 是否先于调用方组件启动"));
        }
        InvocationRoute plan = msgMeta != null
                ? InvocationRoute.fromProto(msgMeta)
                : router.defaultRoute(interfaceName);

        // consistent_hash 亲和键兜底仅用于本地选择，不重建请求 protobuf
        long roleId = org.playmore.common.transport.util.CmdPeek.roleIdOf(request);
        if (plan.hashKey() == null && roleId > 0) {
            plan = plan.withAffinity(new AffinityKey(String.valueOf(roleId)));
        }

        InvocationPlan invocationPlan = new InvocationPlan(interfaceName, methodName, plan,
                method.governance(router));

        CompletableFuture<Object> result = new CompletableFuture<>();
        if (plan.isBroadcast()) {
            doBroadcast(method.serviceMethod(), request, invocationPlan, router, result);
        } else {
            doInvoke(method.serviceMethod(), request, invocationPlan, router, result);
        }
        // 调用点类型由 ServiceMethod 解码器保证（旧 JDK 代理的 (T) cast 同等语义）
        return (Future<T>) Future.fromCompletionStage(result);
    }

    /**
     * 单播调用（含集群容错）
     * <p>
     * 拦截器生命周期：整个逻辑调用（含 failover 重试 / failback）一次
     * 恰好一次 {@link RpcInvocation#complete}——CLIENT Span 耗时覆盖真实网络等待。
     */
    private void doInvoke(ServiceMethod<?, ?> serviceMethod, Object request,
                          InvocationPlan invocation, ServiceRouter router,
                          CompletableFuture<Object> result) {
        InvocationRoute route = invocation.route();
        int contextServerId = route.targetServerId() != null ? route.targetServerId() : -1;
        RpcContext ctx = new RpcContext(interfaceName, invocation.methodName(), contextServerId,
                RpcContext.CallType.CAST);
        LockPropagation lockSnap = LockContexts.current();
        if (lockSnap == null) {
            // 「存在必转发」（docs/53 §9.1/§9.5）：无显式 scope 但持锁 lineage 在场
            // （如裸 lockWrite 持锁中发起 RPC）时合成 HINT_ONLY hint 随请求带走，
            // 对端凭 hint 读重入；写重入须 permit 验签（§9.3）
            lockSnap = LockContexts.hintFromCurrentLineage();
        }
        ctx.setLockSnapshot(lockSnap);
        ctx.setPropagateLock(true);
        RpcInvocation rpcInvocation;
        try {
            rpcInvocation = interceptorPlan().begin(ctx);
        } catch (Exception e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            result.completeExceptionally(cause);
            return;
        }
        int retries = ClusterInvoker.allowedRetries(invocation.cluster(), invocation.retries(),
                invocation.idempotent());
        if (lockSnap != null && lockSnap.hasWriteAuthority()) {
            retries = 0;
        }
        if (invocation.cluster() == ClusterStrategy.FAILOVER && invocation.retries() > 0 && retries == 0) {
            log.warn("非幂等 RPC 禁止自动重试: {}.{}", interfaceName, invocation.methodName());
        }
        Set<NodeKey> excludedNodes = ConcurrentHashMap.newKeySet();
        // 响应值载体：先于 completion 落定，invokeAsync 成功时取其值完成对外 Future
        CompletableFuture<Object> valueSink = new CompletableFuture<>();
        // failover 尝试计数 + 最近一次失败原因（重试事件观测用）
        AtomicInteger attemptNo = new AtomicInteger();
        AtomicReference<Throwable> lastFailure = new AtomicReference<>();
        ClusterInvoker.invokeAsync(invocation.cluster(),
                        () -> {
                            int attempt = attemptNo.incrementAndGet();
                            if (attempt > 1) {
                                rpcInvocation.onRetry(attempt, lastFailure.get());
                            }
                            return doSingleInvoke(serviceMethod, request, invocation, router, ctx,
                                    excludedNodes, valueSink)
                                    .whenComplete((ignored, attemptError) -> {
                                        if (attemptError != null) {
                                            lastFailure.set(attemptError);
                                        }
                                    });
                        },
                        retries, invocation.failbackRetryIntervalMillis(),
                        invocation.failbackMaxRetries(), ctx.toString())
                .whenComplete((ignored, error) -> {
                    if (error == null) {
                        valueSink.whenComplete((values, valueError) -> {
                            rpcInvocation.complete(valueError);
                            if (valueError == null) {
                                result.complete(values);
                            } else {
                                result.completeExceptionally(valueError);
                            }
                        });
                    } else {
                        rpcInvocation.complete(error);
                        result.completeExceptionally(error);
                    }
                });
    }

    /**
     * 执行单次 RPC 调用：选节点 → least_active 接线 → Vert.x GrpcClient 发请求
     * （per-request timeout + trace 注入）→ 异步落定（释放计数 + 健康记录）
     * <p>
     * 含同步发起失败路径处理。
     * <p>
     * <b>节点就绪等待</b>：节点上线事件与 {@code ServiceRouter} 目录更新来自两条
     * 独立的 etcd Watch 流，无顺序保证；节点刚上线瞬间定向调用可能查不到候选。
     * 因此无候选时不立即抛 {@link NoAvailableNodeException}，而是在
     * {@code transport.no-available-node-wait-ms} 预算内（默认 1000ms，且不超过
     * 方法超时）经 Vert.x 定时器异步重试选节点，避免对账等场景误报无可用节点。
     */
    private CompletableFuture<Void> doSingleInvoke(ServiceMethod<?, ?> serviceMethod, Object request,
                                                   InvocationPlan invocation, ServiceRouter router,
                                                   RpcContext ctx, Set<NodeKey> excludedNodes,
                                                   CompletableFuture<Object> valueSink) {
        // 拦截器 begin 在 doInvoke 层完成（一次逻辑调用一次，failover 重试不重复建 Span）
        long deadlineNanos = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(noNodeWaitBudgetMillis(invocation));
        return invokeAttempt(serviceMethod, request, invocation, router, ctx, excludedNodes, valueSink,
                deadlineNanos, 1);
    }

    /**
     * 无候选时的等待重试间隔（毫秒）
     */
    private static final long NO_NODE_RETRY_INTERVAL_MS = 200;

    /**
     * 无候选时等待节点就绪的总预算（毫秒）：
     * {@code transport.no-available-node-wait-ms}（默认 1000，0 关闭），并受方法超时封顶。
     */
    private static long noNodeWaitBudgetMillis(InvocationPlan invocation) {
        long configured = AppConfig.getLong("transport.no-available-node-wait-ms", 1000L);
        if (configured <= 0) {
            return 0;
        }
        long timeout = invocation.timeoutMillis();
        return timeout > 0 ? Math.min(configured, timeout) : configured;
    }

    /**
     * 无候选且仍在等待预算内：经 Vert.x 定时器异步重选节点（非阻塞，event-loop 安全）。
     *
     * @return 重试 Future；预算耗尽或不具备调度条件时返回 null，由调用方抛 {@link NoAvailableNodeException}
     */
    private CompletableFuture<Void> scheduleNodeWaitRetry(ServiceMethod<?, ?> serviceMethod, Object request,
                                                          InvocationPlan invocation, ServiceRouter router,
                                                          RpcContext ctx, Set<NodeKey> excludedNodes,
                                                          CompletableFuture<Object> valueSink,
                                                          long deadlineNanos, int attempt) {
        long remainingMillis = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
        if (remainingMillis <= 0) {
            return null;
        }
        Vertx vertx = VertxHolder.vertx;
        if (vertx == null) {
            return null;
        }
        long delay = Math.min(NO_NODE_RETRY_INTERVAL_MS, remainingMillis);
        if (attempt == 1) {
            log.info("RPC 暂无可用节点，等待目录更新后重试: interface={}, route={}, 剩余预算={}ms",
                    interfaceName, invocation.route(), remainingMillis);
        }
        CompletableFuture<Void> retryFuture = new CompletableFuture<>();
        vertx.setTimer(delay, id -> invokeAttempt(serviceMethod, request, invocation, router, ctx,
                excludedNodes, valueSink, deadlineNanos, attempt + 1)
                .whenComplete((values, error) -> {
                    if (error == null) {
                        retryFuture.complete(values);
                    } else {
                        retryFuture.completeExceptionally(error);
                    }
                }));
        return retryFuture;
    }

    /**
     * 单次调用尝试：选节点 → 发起请求；无候选且预算内交由 {@link #scheduleNodeWaitRetry} 异步重试
     */
    private CompletableFuture<Void> invokeAttempt(ServiceMethod<?, ?> serviceMethod, Object request,
                                                  InvocationPlan invocation, ServiceRouter router,
                                                  RpcContext ctx, Set<NodeKey> excludedNodes,
                                                  CompletableFuture<Object> valueSink,
                                                  long deadlineNanos, int attempt) {
        InvocationRoute plan = invocation.route();
        RouteTarget target = null;
        LoadBalancer loadBalancer = null;
        AtomicBoolean settled = new AtomicBoolean(false);
        CompletableFuture<Void> completion = new CompletableFuture<>();
        try {
            target = router.select(interfaceName, plan, excludedNodes);
            if (target == null) {
                CompletableFuture<Void> delayed = scheduleNodeWaitRetry(serviceMethod, request, invocation,
                        router, ctx, excludedNodes, valueSink, deadlineNanos, attempt);
                if (delayed != null) {
                    return delayed;
                }
                throw new NoAvailableNodeException(interfaceName, plan, excludedNodes);
            }

            // least_active 接线：选中即计入活跃调用（FAILOVER 重试时每次独立计数）
            loadBalancer = router.getLoadBalancer(interfaceName, plan.serverType());
            if (loadBalancer != null) {
                loadBalancer.onCallStart(target.nodeKey());
            }

            SocketAddress address = router.addressOf(target.nodeKey());
            if (address == null) {
                throw new NoAvailableNodeException(interfaceName, plan, excludedNodes);
            }

            long timeoutMillis = invocation.timeoutMillis();
            recordServerAddress(ctx, address);
            if (ctx.isPropagateLock()) {
                ctx.setLockTargetServerId(String.valueOf(target.nodeKey().serverId()));
            }
            Future<Object> call = sendRequest(router, address, serviceMethod, request,
                    timeoutMillis, ctx);

            RouteTarget finalTarget = target;
            LoadBalancer finalLoadBalancer = loadBalancer;
            call.onComplete(ar -> {
                settle(finalTarget, finalLoadBalancer, ar.succeeded(), ar.cause(), plan,
                        excludedNodes, settled, router);
                if (ar.succeeded()) {
                    valueSink.complete(ar.result());
                    completion.complete(null);
                } else {
                    completion.completeExceptionally(ar.cause());
                }
            });

            return completion;
        } catch (Exception e) {
            // 同步发起失败：释放活跃计数并记录失败（异步路径由 onComplete 落定负责，幂等）
            if (target != null) {
                settle(target, loadBalancer, false, e, plan, excludedNodes, settled, router);
            }
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            return CompletableFuture.failedFuture(cause);
        }
    }

    /**
     * 经 Vert.x 原生 GrpcClient 发起单次 unary 调用（官方 request/response API）
     * <p>
     * 调用形态与官方生成物 {@code XxxGrpcClientImpl} 一致：
     * {@code request(address, serviceMethod) → end(req) → response().last()}，
     * 追加 per-request timeout 与 trace metadata 注入。
     * <p>
     * 出站/入站日志在捕获的 callContext 上短暂激活（MDC 对齐 trace_id/span_id），
     * 激活结束即恢复此前 MDC——不依赖回调线程的 ThreadLocal（见文档 §7.2.2 / §11.3）。
     */
    @SuppressWarnings("unchecked")
    private Future<Object> sendRequest(ServiceRouter router, SocketAddress address,
                                       ServiceMethod<?, ?> serviceMethod, Object request,
                                       long timeoutMillis, RpcContext ctx) {
        String fullMethod = serviceMethod.fullMethodName();
        long startNanos = System.nanoTime();
        Context callContext = ctx != null ? ctx.getCallTraceContext() : null;
        // 出站明细：请求卡在传输层（连接池/半死连接）时，这是唯一能证明
        // 「已发出但未收到响应」的日志，禁止删除。
        // 去重策略（用户裁决）：消息体明细由业务层 [cs-in]/[cs-out] 唯一打印，
        // 传输层 INFO 只留路由元数据，请求体降 DEBUG——信封体 body 经
        // EnvelopeBodyLog 按 cmdId 反解成业务 PB（可读结构体而非二进制串）。
        // 服务端 [grpc-in] 收到请求 INFO 同步打印（Jaeger 非全量采样，双侧 in/out
        // 全量落盘，逐跳时间戳对账定位耗时），与服务端 [grpc-in] 回包日志对账
        // （安全审计 issue 3：RpcRequest body 含客户端业务体如 BeginGameRq token，禁止全文入日志）
        if (log.isInfoEnabled()) {
            try (Scope ignored = OTelInitializer.activate(callContext)) {
                log.info("[grpc-out] 发出请求: address={}, method={}, cmd={}, timeout={}ms",
                        address, fullMethod, cmdTag(request), timeoutMillis);
            }
        }
        if (log.isDebugEnabled()) {
            try (Scope ignored = OTelInitializer.activate(callContext)) {
                log.debug("[grpc-out] 请求体: address={}, method={}, cmd={}, req={}",
                        address, fullMethod, cmdTag(request), EnvelopeBodyLog.safeLog(request));
            }
        }
        ServiceMethod<Object, Object> typedMethod = (ServiceMethod<Object, Object>) serviceMethod;
        return router.getGrpcClient()
                .request(address, typedMethod)
                .compose((GrpcClientRequest<Object, Object> grpcReq) -> {
                    if (timeoutMillis > 0) {
                        // 4.5 用 idleTimeout（无数据活动即超时失败，unary 场景 ≈ per-request deadline）；
                        // 5.x 的 timeout(long, TimeUnit)（发送 grpc-timeout header）在 4.5 不存在
                        grpcReq.idleTimeout(timeoutMillis);
                    }
                    injectTraceHeaders(grpcReq.headers(), ctx);
                    return grpcReq.end(request)
                            .compose(v -> grpcReq.response())
                            .compose(resp -> resp.last().recover(err -> Future.failedFuture(
                                    toStatusException(resp, err))));
                })
                .onComplete(ar -> {
                    long costMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    // 收到回执恢复 INFO（含 EmptyResponse 空回执）：caller 侧总耗时
                    //（网络往返 + 服务端处理）必须逐跳可见——Jaeger 非全量采样时
                    // 这是耗时排查的主证据；resp 体仍由服务端 [grpc-in] 回包唯一打印，
                    // 此处不带消息体；失败 ERROR 照常（健康探测依赖）
                    try (Scope ignored = OTelInitializer.activate(callContext)) {
                        if (ar.succeeded()) {
                            log.debug("[grpc-out] 收到回执: address={}, method={}, 耗时={}ms, empty={}",
                                    address, fullMethod, costMs, ar.result() instanceof EmptyResponse);
                        } else {
                            log.error("[grpc-out] 调用失败: address={}, method={}, 耗时={}ms, error={}",
                                    address, fullMethod, costMs, ar.cause().toString());
                        }
                    }
                });
    }

    /**
     * 4.5 的 {@code last()} 失败只给 {@code NoStackTraceThrowable("Invalid gRPC status ...")}
     * （无结构化状态码）；从 {@code GrpcClientResponse.status()/statusMessage()} 捞回状态
     * 包装为 {@link RpcStatusException}，供 {@link RpcFailureClassifier} 区分业务错误与传输故障。
     * 传输层故障（连接失败 / 超时 / 流重置）时 status 为 null → 兜底 {@link GrpcStatus#UNKNOWN}，
     * UNKNOWN 不属于业务错误，仍会正确计入节点健康失败次数。
     */
    private static RpcStatusException toStatusException(GrpcClientResponse<?, ?> resp, Throwable err) {
        GrpcStatus status = resp.status() != null ? resp.status() : GrpcStatus.UNKNOWN;
        String message = resp.statusMessage() != null ? resp.statusMessage() : String.valueOf(err.getMessage());
        return new RpcStatusException(status, message, err);
    }

    /**
     * trace 注入（W3C 优先 + 兼容期旧 header 双写，见文档 §7.5）：
     * <ol>
     *   <li>W3C {@code traceparent}/{@code tracestate}：经全局 Propagator 从
     *       <b>捕获的 callContext</b>（含本次 CLIENT Span）注入，不读回调线程的
     *       {@code Context.current()}（event-loop 上那是别的调用）；</li>
     *   <li>旧 {@code x-trace-id}/{@code x-span-id} 双写（迁移窗口，全服升级后删除）：
     *       SpanContext 有效时写入真实 traceId/spanId，Provider 端 traceparent 优先、
     *       旧 header 兜底；</li>
     *   <li>无有效 Span（未加载 Agent / 调用点无活跃链路）时退 MDC traceId（只读不生成，
     *       见文档 §5.3 禁止伪 traceId），并计入 fallback 指标；</li>
     *   <li>roleId 随 {@code x-role-id} 传播（业务元数据，不属追踪协议、不进 Baggage）。</li>
     * </ol>
     */
    private void injectTraceHeaders(MultiMap headers, RpcContext ctx) {
        Context callContext = ctx != null && ctx.getCallTraceContext() != null
                ? ctx.getCallTraceContext() : Context.current();
        // 1. W3C traceparent（Agent 统一配置的 Propagator 组合）
        try {
            OTelInitializer.propagator().inject(callContext, headers, OTelInitializer.MULTIMAP_SETTER);
        } catch (Exception ignore) {
            // 注入异常走旧 header 兜底，不影响请求发送
        }
        // 2. 兼容期旧 header 双写
        SpanContext spanContext = Span.fromContext(callContext).getSpanContext();
        if (spanContext.isValid()) {
            headers.set(OTelInitializer.LEGACY_TRACE_ID_HEADER, spanContext.getTraceId());
            headers.set(OTelInitializer.LEGACY_SPAN_ID_HEADER, spanContext.getSpanId());
        } else {
            String traceId = MdcUtil.currentTraceId();
            if (traceId != null && !traceId.isEmpty()) {
                headers.set(OTelInitializer.LEGACY_TRACE_ID_HEADER, traceId);
                MetricsManager.increment(TracingMetric.LEGACY_HEADER_INJECT_FALLBACK,
                        "service", interfaceName);
            }
        }
        // 3. roleId 业务元数据传播
        String roleId = MdcUtil.getRoleId();
        if (roleId != null) {
            headers.set(OTelInitializer.ROLE_ID_HEADER, roleId);
        }
        if (ctx != null && ctx.isPropagateLock()) {
            LockContextRuntime.current().injectOutbound(headers, ctx.getLockSnapshot());
        }
    }

    /**
     * 把选中节点地址记入 CLIENT Span 属性（OTel 语义 server.address）
     */
    private static void recordServerAddress(RpcContext ctx, SocketAddress address) {
        Context callContext = ctx.getCallTraceContext();
        if (callContext == null) {
            return;
        }
        Span span = Span.fromContext(callContext);
        if (span.isRecording()) {
            span.setAttribute(TracingInterceptor.SERVER_ADDRESS, String.valueOf(address));
        }
    }

    /**
     * 广播 fan-out 汇总属性记入 CLIENT Span（summary 模式，不逐节点建 Span，见文档 §8.3）
     */
    private static void recordFanOutSummary(RpcContext ctx, long successCount, long failureCount) {
        Context callContext = ctx.getCallTraceContext();
        if (callContext == null) {
            return;
        }
        Span span = Span.fromContext(callContext);
        if (span.isRecording()) {
            span.setAttribute(TracingInterceptor.RPC_FANOUT_SUCCESS, successCount);
            span.setAttribute(TracingInterceptor.RPC_FANOUT_FAILURE, failureCount);
        }
    }

    /**
     * 落定：释放 least_active 活跃计数 + 记录节点健康（原子落定，幂等）
     * <p>
     * 健康判定见 {@link RpcFailureClassifier}：业务错误（节点已返回 gRPC 状态响应）
     * 证明节点存活，记为成功以复位失败计数；只有传输层故障才累计失败并摘除节点。
     */
    private void settle(RouteTarget target, LoadBalancer loadBalancer, boolean success,
                        Throwable cause, InvocationRoute plan, Set<NodeKey> excludedNodes,
                        AtomicBoolean settled, ServiceRouter router) {
        if (settled.compareAndSet(false, true)) {
            if (loadBalancer != null) {
                loadBalancer.onCallEnd(target.nodeKey());
            }
            if (success || RpcFailureClassifier.isBusinessError(cause)) {
                router.getHealthChecker().recordSuccess(target.nodeKey());
            } else {
                router.getHealthChecker().recordFailure(target.nodeKey());
            }
            if (!success && !plan.isDirect()) {
                excludedNodes.add(target.nodeKey());
            }
        }
    }

    /**
     * 广播调用（遍历目标 serverType + 分组下的所有节点）
     * <p>
     * 两种形态：调用方经 {@link FanOutScope} 挂接聚合器 → fan-out 逐节点结果聚合；
     * 否则 fire-and-forget（返回的 Future 在全部节点落定后完成，值为最后一条响应，可忽略）。
     * <p>
     * 拦截器生命周期：整次广播一次 begin，全部节点落定（或发起失败）时一次 complete；
     * 逐节点结果以 fan-out summary 属性（成功/失败节点数）记入同一条 CLIENT Span。
     */
    private void doBroadcast(ServiceMethod<?, ?> serviceMethod, Object request,
                             InvocationPlan invocation, ServiceRouter router,
                             CompletableFuture<Object> result) {
        String methodName = invocation.methodName();
        InvocationRoute plan = invocation.route();
        RpcContext ctx = new RpcContext(interfaceName, methodName, -1, RpcContext.CallType.BROADCAST);
        LockPropagation lockSnap = LockContexts.current();
        try {
            LockContextRuntime.current().rejectBroadcastIfPermitActive(lockSnap);
        } catch (org.playmore.common.transport.lock.LockAuthorityLeakException e) {
            result.completeExceptionally(e);
            return;
        }
        ctx.setLockSnapshot(lockSnap);
        ctx.setPropagateLock(false);
        ServerType serverType = plan.serverType();
        RpcInvocation rpcInvocation;
        try {
            rpcInvocation = interceptorPlan().begin(ctx);
        } catch (Exception e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            result.completeExceptionally(cause);
            return;
        }
        result.whenComplete((ignored, error) -> rpcInvocation.complete(error));
        try {
            List<RouteTarget> targets = router.selectAllTargets(interfaceName, plan);

            @SuppressWarnings("unchecked")
            FanOutResultObserver<Object> fanOut = (FanOutResultObserver<Object>) FanOutScope.current();
            if (fanOut != null) {
                doFanOut(methodName, serviceMethod, request, fanOut, targets, serverType,
                        invocation.timeoutMillis(), router, result, ctx);
            } else {
                doFireAndForgetBroadcast(methodName, serviceMethod, request, targets, serverType,
                        invocation.timeoutMillis(), router, result, ctx);
            }
        } catch (Exception e) {
            result.completeExceptionally(e);
        }
    }

    /**
     * fire-and-forget 广播：逐节点直发，单节点失败仅记录健康与日志；
     * 全部节点落定后完成对外 Future（值为最后一条响应，通常为 EmptyResponse，可忽略）
     */
    private void doFireAndForgetBroadcast(String methodName, ServiceMethod<?, ?> serviceMethod, Object request,
                                          List<RouteTarget> targets, ServerType serverType,
                                          long timeoutMillis, ServiceRouter router,
                                          CompletableFuture<Object> result, RpcContext ctx) {
        if (targets.isEmpty()) {
            log.warn("RPC 广播无可用目标节点, 消息未投递: service={}, method={}, serverType={}",
                    interfaceName, methodName, serverType);
            result.complete(null);
            return;
        }
        AtomicInteger pending = new AtomicInteger(targets.size());
        AtomicInteger successCount = new AtomicInteger();
        for (RouteTarget target : targets) {
            try {
                SocketAddress address = router.addressOf(target.nodeKey());
                if (address == null) {
                    throw new IllegalStateException("节点地址缺失: " + target.nodeKey());
                }
                sendRequest(router, address, serviceMethod, request, timeoutMillis, ctx)
                        .onComplete(ar -> {
                            if (ar.succeeded() || RpcFailureClassifier.isBusinessError(ar.cause())) {
                                router.getHealthChecker().recordSuccess(target.nodeKey());
                                if (ar.succeeded()) {
                                    successCount.incrementAndGet();
                                }
                            } else {
                                router.getHealthChecker().recordFailure(target.nodeKey());
                                log.error("RPC 广播失败, service={}, method={}, nodeKey={}, e: {}",
                                        interfaceName, methodName, target.nodeKey(), ar.cause());
                            }
                            if (pending.decrementAndGet() == 0) {
                                recordFanOutSummary(ctx, successCount.get(),
                                        targets.size() - successCount.get());
                                result.complete(ar.succeeded() ? ar.result() : null);
                            }
                        });
            } catch (Exception e) {
                // 发起阶段异常属传输层故障：计入健康失败次数
                router.getHealthChecker().recordFailure(target.nodeKey());
                log.error("RPC 广播发起失败, service={}, method={}, nodeKey={}, e: {}",
                        interfaceName, methodName, target.nodeKey(), e);
                if (pending.decrementAndGet() == 0) {
                    recordFanOutSummary(ctx, successCount.get(), targets.size() - successCount.get());
                    result.complete(null);
                }
            }
        }
    }

    /**
     * fan-out（广播 + 逐节点结果收集）：结果经 {@link FanOutResultObserver} 按 serverId 回报，
     * 全部节点落定后回调 onCompleted（无可用节点时立即回调）。
     */
    private void doFanOut(String methodName, ServiceMethod<?, ?> serviceMethod, Object request,
                          FanOutResultObserver<Object> fanOut, List<RouteTarget> targets,
                          ServerType serverType, long timeoutMillis, ServiceRouter router,
                          CompletableFuture<Object> result, RpcContext ctx) {
        if (targets.isEmpty()) {
            log.warn("RPC fan-out 无可用节点: service={}, serverType={}", interfaceName, serverType);
            fanOut.onCompleted();
            result.complete(null);
            return;
        }

        // per-request 超时封顶到聚合窗口内：治理配置的接口超时（如 35s）若晚于
        // fan-out 聚合超时（如 30s），请求级兜底永远来不及生效，零回报超时无法定位到具体节点
        long fanOutRemaining = fanOut.remainingTimeoutMillis();
        long effectiveTimeout = fanOutRemaining > 0 ? Math.min(timeoutMillis, fanOutRemaining) : timeoutMillis;
        log.info("RPC fan-out 发起: service={}, method={}, serverType={}, 节点数={}, 节点清单={}, perRequestTimeout={}ms",
                interfaceName, methodName, serverType, targets.size(),
                targets.stream().map(t -> t.nodeKey().toString()).toList(), effectiveTimeout);

        AtomicInteger pending = new AtomicInteger(targets.size());
        AtomicInteger successCount = new AtomicInteger();
        for (RouteTarget target : targets) {
            int nodeId = target.nodeKey().serverId();
            try {
                SocketAddress address = router.addressOf(target.nodeKey());
                if (address == null) {
                    throw new IllegalStateException("节点地址缺失: " + target.nodeKey());
                }
                sendRequest(router, address, serviceMethod, request, effectiveTimeout, ctx)
                        .onComplete(ar -> {
                            if (ar.succeeded()) {
                                MetricsManager.increment("rpc.fanout.node", "result", "success",
                                        "serverType", serverType.name());
                                router.getHealthChecker().recordSuccess(target.nodeKey());
                                successCount.incrementAndGet();
                                fanOut.onNodeResult(nodeId, ar.result());
                            } else {
                                MetricsManager.increment("rpc.fanout.node", "result", "failure",
                                        "serverType", serverType.name());
                                // 业务错误证明节点存活，不计健康失败次数
                                if (!RpcFailureClassifier.isBusinessError(ar.cause())) {
                                    router.getHealthChecker().recordFailure(target.nodeKey());
                                }
                                fanOut.onNodeError(nodeId, ar.cause());
                            }
                            if (pending.decrementAndGet() == 0) {
                                recordFanOutSummary(ctx, successCount.get(),
                                        targets.size() - successCount.get());
                                fanOut.onCompleted();
                                result.complete(null);
                            }
                        });
            } catch (Exception e) {
                // 调用发起失败（如节点恰好在发送前下线）：属传输层故障，转为该节点错误，不影响其他节点
                MetricsManager.increment("rpc.fanout.node", "result", "failure",
                        "serverType", serverType.name());
                router.getHealthChecker().recordFailure(target.nodeKey());
                fanOut.onNodeError(nodeId, e);
                if (pending.decrementAndGet() == 0) {
                    recordFanOutSummary(ctx, successCount.get(),
                            targets.size() - successCount.get());
                    fanOut.onCompleted();
                    result.complete(null);
                }
            }
        }
    }

    private ServiceRouter router() {
        ServiceRouter r = serviceRouter;
        if (r == null) {
            synchronized (this) {
                r = serviceRouter;
                if (r == null) {
                    serviceRouter = r = routerSupplier.get();
                }
            }
        }
        return r;
    }
}
