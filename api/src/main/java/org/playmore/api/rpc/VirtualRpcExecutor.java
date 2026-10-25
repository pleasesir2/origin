package org.playmore.api.rpc;

import com.google.protobuf.MessageLite;
import io.vertx.core.Future;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.transport.grpc.execution.RpcExecutionContext;
import org.playmore.common.transport.grpc.execution.RpcVirtualExecutionDomain;

import java.lang.reflect.Method;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Provider 虚拟线程执行模式统一封装（doc/refactor/47 裁决版）
 * <p>
 * 对标 {@link RpcCmdExecutor} 的角色 —— 后者收口「在目标 Actor 线程还原执行 handler」
 * 的模式，本类收口「业务方法<b>直接抛入虚拟线程</b>」的模式（唯一需要这种模式的形态：
 * 编排层 {@code PmFuture.await()} 顺序编排，如 chat）。
 * 业务 Sink 方法只写业务体（对标 {@code BaseRpcHandler#action()} 的子类契约），
 * 「提交执行域 / {@code requireVirtual} 断言 / 超载回业务码响应」全部由本类统一承载：
 *
 * <pre>{@code
 * @Override
 * public Future<ChatHistoryRs> history(ChatHistoryReq request) {
 *     return chatExecutor.call("History", () -> {
 *         // 业务体：顺序 await 编排，直接 return 响应对象
 *     }, ChatHistoryRs.class);
 * }
 * }</pre>
 *
 * <p>
 * <b>busy 响应自动构造</b>：按响应类型反射 {@code newBuilder().setCode(busyCode).build()}
 * 预构造并缓存（protobuf 不可变消息全程复用同一实例，运行期零反射）；
 * 要求响应 proto 含 {@code int32 code} 字段（chat 全部满足），否则首次拒绝时
 * fail-fast 抛出 —— 比静默回 gRPC 错误状态更早暴露契约缺口。
 * <p>
 * 执行域容量与生命周期由持有方管理（chat 为 {@code ChatVirtualExecutionComponent}）；
 * 本类无状态共享语义（busy 缓存只读并发安全），可按服务单例。
 *
 * @author zhangpeng
 */
public final class VirtualRpcExecutor {

    private static final Logger log = LogManager.getLogger(VirtualRpcExecutor.class);

    private final RpcVirtualExecutionDomain domain;
    private final String service;
    private final int busyCode;
    /** 响应类型 → 预构造 busy 响应（protobuf 不可变消息复用） */
    private final ConcurrentMap<Class<?>, MessageLite> busyCache = new ConcurrentHashMap<>();

    /**
     * @param domain   虚拟线程执行域（由模块组件管理生命周期）
     * @param service  服务名（指标低基数标签，如 {@code "RpcChatService"}）
     * @param busyCode 超载业务码（如 {@code GameError.SERVER_IS_BUSY.getCode()}）
     */
    public VirtualRpcExecutor(RpcVirtualExecutionDomain domain, String service, int busyCode) {
        this.domain = domain;
        this.service = service;
        this.busyCode = busyCode;
    }

    /**
     * 把业务体抛入虚拟线程执行（Provider Sink 方法入口调用，通常在 gRPC EventLoop 上）。
     * <ul>
     *   <li>业务体在虚拟线程执行（可安全使用 {@code PmFuture.await()} 顺序编排），
     *       进入前统一 {@link RpcExecutionContext#requireVirtual()} 断言；</li>
     *   <li>返回的 {@link Future} 完成回调回调用线程的 Vert.x Context（代理层回包路径照常）；</li>
     *   <li>超载 / 排队超时 / draining 拒绝时完成预构造的 busy 响应
     *       （{@code response.code = busyCode}，gRPC Status 保持 OK）。</li>
     * </ul>
     *
     * @param method       方法名（指标低基数标签）
     * @param body         业务体（直接 return 响应对象；异常向上传播为 failed future）
     * @param responseType 响应类型（busy 响应构造依据，须含 {@code int32 code} 字段）
     */
    public <T extends MessageLite> Future<T> call(String method, Callable<T> body, Class<T> responseType) {
        return domain.execute(service, method, () -> {
            RpcExecutionContext.requireVirtual();
            return body.call();
        }, () -> busyOf(responseType));
    }

    /** 预构造的 busy 响应（按响应类型缓存复用） */
    @SuppressWarnings("unchecked")
    private <T extends MessageLite> T busyOf(Class<T> responseType) {
        return (T) busyCache.computeIfAbsent(responseType, this::buildBusyResponse);
    }

    /**
     * 反射构造 busy 响应：{@code newBuilder().setCode(busyCode).build()}。
     * 响应类型无 {@code int32 code} 字段时 fail-fast（契约缺口尽早暴露）。
     */
    private MessageLite buildBusyResponse(Class<?> responseType) {
        try {
            Object builder = responseType.getMethod("newBuilder").invoke(null);
            Method setCode = builder.getClass().getMethod("setCode", int.class);
            setCode.invoke(builder, busyCode);
            return (MessageLite) builder.getClass().getMethod("build").invoke(builder);
        } catch (Exception e) {
            throw new IllegalStateException("VirtualRpcExecutor busy 响应构造失败（响应类型须含 int32 code 字段）: "
                    + responseType.getName() + ", busyCode=" + busyCode, e);
        }
    }

    /** 供测试与诊断：预构造缓存命中数 */
    int busyCacheSize() {
        return busyCache.size();
    }
}
