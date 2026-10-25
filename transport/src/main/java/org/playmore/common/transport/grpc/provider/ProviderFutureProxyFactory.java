package org.playmore.common.transport.grpc.provider;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.context.Context;
import io.vertx.core.Vertx;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.transport.grpc.GrpcServiceBinding;
import org.playmore.common.util.MdcUtil;

import java.lang.reflect.Method;

/**
 * Provider 端服务工厂 —— 基于 codegen 自持生成的 RPC 绑定产物（唯一路径）
 * <p>
 * 业务实现生成的契约接口（如 {@code RpcGameService}，方法签名
 * {@code Future<Resp> method(Req request)}），本工厂将其包装为
 * {@link GrpcServiceBinding}（4.5 逐方法 {@code callHandler} 的绑定元数据），
 * 由 {@code GrpcTransportLauncher} 调 {@code bind(GrpcServer)} 完成注册
 * （5.x 的 {@code grpc.server.Service} / {@code GrpcServer.addService} 形态已随 4.5 降级退役）。
 * <p>
 * <b>类型化路径唯一化</b>（doc/静态生成任务 D1 执行记录 2026-09-04）：装配全部委托给生成物
 * {@code Rpc*ServiceGrpcService.bind(impl)}（逐方法 {@code GrpcProviderCallRuntime.bind(...)}
 * 直接方法引用，热路径零反射）；旧「无 bind 生成物」的反射兜底路径已删除 ——
 * 治理逻辑（trace 提取 / MDC / 回包契约 / lock 激活）只在
 * {@link GrpcProviderCallRuntime} 一份，生成物缺失 bind 时启动即报错（fail fast）。
 * <p>
 * 业务只写纯业务逻辑，<b>不写回包代码</b>（回包契约见 {@link GrpcProviderCallRuntime}
 * 的 {@code ACK_ONLY} / {@code REQUIRED} 语义）：
 * <pre>
 * public class GameProviderImpl implements RpcGameService {
 *     public Future&lt;EmptyResponse&gt; cast(RpcRequest request) {
 *         dispatcher.dispatchGameMessage(request);
 *         return null;   // fire-and-forget：返回 null，运行时自动补 EmptyResponse
 *     }
 *     public Future&lt;RpcResponse&gt; call(RpcRequest request) {
 *         return futureRequestEvent(...).map(this::toResponse);   // 异步回包
 *     }
 * }
 * </pre>
 * <p>
 * trace 兜底读取（SERVER Span / MDC / context local 三级，语义与
 * {@code GrpcProviderCallRuntime} 写入侧配套，见
 * doc/refactor/opentelemetry-tracing-unification-plan.md §7.3）：
 * {@link #currentTraceId()} / {@link #currentOtelContext()} 供业务在任意线程兜底获取
 * 当前调用的链路信息。
 *
 * @author zhangpeng
 */
public final class ProviderFutureProxyFactory {

    private static final Logger log = LogManager.getLogger(ProviderFutureProxyFactory.class);

    /** Vert.x context local：当前调用的 traceId */
    public static final String ACTOR_TRACE_ID_KEY = "actor-trace-id";
    /** Vert.x context local：当前调用的 OTel Context（含 remote parent Span） */
    public static final String ACTOR_OTEL_CONTEXT_KEY = "actor-otel-context";

    private ProviderFutureProxyFactory() {
    }

    /**
     * 为 Future 风格契约实现创建 gRPC 服务绑定元数据（4.5 形态）
     * <p>
     * 委托生成物静态 {@code bind(Object impl)}（doc/48 §5）：逐方法
     * {@code GrpcProviderCallRuntime.bind(...)} 装配直接方法引用，热路径零反射。
     * 本方法内仅有的反射（{@code getMethod("bind")}）是启动期一次性成本。
     * 返回的 {@link GrpcServiceBinding} 由 {@code GrpcTransportLauncher} 调
     * {@code bind(grpcServer)} 完成注册。
     *
     * @param grpcServiceClass 生成的绑定类（如 {@code RpcGameServiceGrpcService.class}）
     * @param implementation   契约接口（如 {@code RpcGameService}）的业务实现实例
     * @return 服务绑定元数据（{@code GrpcTransportLauncher} 调 {@code bind(grpcServer)} 注册）
     */
    public static GrpcServiceBinding create(Class<?> grpcServiceClass, Object implementation) {
        try {
            Class<?> contractInterface = findContractInterface(grpcServiceClass);
            if (!contractInterface.isInstance(implementation)) {
                throw new IllegalArgumentException(
                        implementation.getClass().getSimpleName() + " 未实现契约接口 " + contractInterface.getName());
            }

            // 类型化路径（doc/48 §5）：生成物静态 bind(impl) 装配直接方法引用，零反射热路径；
            // 旧反射兜底已删除（治理逻辑只在 GrpcProviderCallRuntime 一份）
            try {
                Method typedBind = grpcServiceClass.getMethod("bind", Object.class);
                GrpcServiceBinding binding = (GrpcServiceBinding) typedBind.invoke(null, implementation);
                log.info("[start] Provider Future 服务已创建（类型化绑定）: {} → {}",
                        implementation.getClass().getSimpleName(), grpcServiceClass.getSimpleName());
                return binding;
            } catch (NoSuchMethodException e) {
                throw new IllegalStateException(
                        "生成物缺少类型化 bind(Object): " + grpcServiceClass.getName()
                                + "——请先跑 generate.bat 重新生成", e);
            }
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Provider Future 服务创建失败: grpcServiceClass=" + grpcServiceClass.getName()
                    + ", impl=" + implementation.getClass().getName(), e);
        }
    }

    /**
     * 当前线程正在处理的 RPC 调用的 traceId（无则返回 null）
     * <p>
     * 读取顺序（doc/refactor/47 §3.5）：当前 OTel ThreadLocal（虚拟线程执行域路径，
     * {@code activate} 后有效）→ MDC（日志视图）→ Vert.x context local（EventLoop 兼容路径）。
     */
    public static String currentTraceId() {
        SpanContext spanContext = Span.current().getSpanContext();
        if (spanContext.isValid()) {
            return spanContext.getTraceId();
        }
        String mdcTraceId = MdcUtil.currentTraceId();
        if (mdcTraceId != null) {
            return mdcTraceId;
        }
        io.vertx.core.Context context = Vertx.currentContext();
        return context != null ? context.get(ACTOR_TRACE_ID_KEY) : null;
    }

    /**
     * 当前线程正在处理的 RPC 调用的 OTel Context（无则返回 null）
     * <p>
     * 优先读取当前 OTel ThreadLocal（虚拟线程执行域路径），再兼容旧 Vert.x
     * context local（EventLoop 路径）。若上游 traceId 为标准 W3C 格式
     * （32 位十六进制），返回的 Context 中包含 remote parent Span，业务创建
     * 子 Span 时会自动关联调用链。
     */
    public static Context currentOtelContext() {
        Context current = Context.current();
        if (Span.fromContext(current).getSpanContext().isValid()) {
            return current;
        }
        io.vertx.core.Context context = Vertx.currentContext();
        return context != null ? context.get(ACTOR_OTEL_CONTEXT_KEY) : null;
    }

    /**
     * 按命名约定推导契约接口：{@code XxxGrpcService} → 同包 {@code Xxx}
     */
    private static Class<?> findContractInterface(Class<?> grpcServiceClass) throws ClassNotFoundException {
        String simpleName = grpcServiceClass.getSimpleName();
        if (!simpleName.endsWith("GrpcService")) {
            throw new IllegalArgumentException("非生成的 XxxGrpcService 类: " + grpcServiceClass.getName());
        }
        String contractName = simpleName.substring(0, simpleName.length() - "GrpcService".length());
        return Class.forName(grpcServiceClass.getPackageName() + "." + contractName);
    }
}
