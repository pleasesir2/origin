package org.playmore.api.rpc.dispatch;

import io.vertx.core.Future;
import io.vertx.core.MultiMap;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.rpc.RpcCmdEnvelope;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.eventbus.event.BroadcastAddress;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

import java.util.function.Function;

/**
 * EventBus 分发目标：按路由元数据把 {@link RpcCmdEnvelope} 投递到目标域（doc/refactor/48 §6.4，P2）。
 * <p>
 * 传输线程（gRPC event-loop）上只做「算地址 → 投递」，handler 的构造与执行在目标
 * Actor / Verticle 线程上由 {@code RpcCmdExecutor} 完成。目标职责只保留：
 * targetId 提取、unique address 校验、activation hints、mustDeliver、
 * send / request / publish、EventBus 错误透传。
 * <p>
 * 它不创建 Handler、不调用 {@code RpcCmdExecutor}、也不持有虚拟执行域 ——
 * Handler 创建统一由 {@code RpcCmdExecutor} 经 {@link RpcHandlerBinding} 承担。
 * 本对象在启动期由 {@code EventBusHandlerRoute.bind(...)} 构建后冻结，
 * 不可变、可被多线程并发调用。
 *
 * @author zhangpeng
 */
public final class EventBusCmdHandlerTarget implements RpcDispatchTarget {

    private static final Logger log = LogManager.getLogger(EventBusCmdHandlerTarget.class);

    private final int rqCmd;
    private final int rsCmd;
    private final String handlerName;
    private final String routeName;
    private final Address address;
    private final Function<RpcRequest, String> targetIdExtractor;
    private final boolean mustDeliver;

    /**
     * @param rqCmd            请求 cmdId（日志用）
     * @param rsCmd            响应 cmdId（写进信封，供 handler 回包）
     * @param handlerName      handler 类名（日志用）
     * @param routeName        路由名（日志用）
     * @param address          目标域事件地址
     * @param targetIdExtractor 实例后缀提取器（返回 null = 无后缀）
     * @param mustDeliver      是否需要投递前激活目标 Actor（必达）
     */
    public EventBusCmdHandlerTarget(int rqCmd, int rsCmd, String handlerName, String routeName,
                                    Address address, Function<RpcRequest, String> targetIdExtractor,
                                    boolean mustDeliver) {
        this.rqCmd = rqCmd;
        this.rsCmd = rsCmd;
        this.handlerName = handlerName;
        this.routeName = routeName;
        this.address = address;
        this.targetIdExtractor = targetIdExtractor;
        this.mustDeliver = mustDeliver;
    }

    @Override
    public void cast(RpcRequest request) {
        deliver(request, false);
    }

    @Override
    @SuppressWarnings("unchecked")
    public Future<RpcResponse> call(RpcRequest request) {
        // B4 契约：目标侧 RpcCmdExecutor 对 BaseFutureHandler 返回 RpcResponse，归并 consumer 原样 reply
        return (Future<RpcResponse>) deliver(request, true);
    }

    /**
     * 按路由元数据投递命令信封（传输线程只算地址 + 投递，不构造 handler）。
     *
     * @param request 已归一化的请求
     * @param isCall  是否 request/reply（true 返回应答 Future，false 返回 null）
     * @return isCall 时的应答 Future，否则 null
     */
    private Future<?> deliver(RpcRequest request, boolean isCall) {
        RpcCmdEnvelope envelope = new RpcCmdEnvelope(request.getCmdId(), rsCmd, request);

        // 广播路由：publish，无 targetId、无必达
        if (address instanceof BroadcastAddress) {
            VertxUtil.publishEvent(address, envelope);
            return isCall ? Future.succeededFuture() : null;
        }

        String targetId = targetIdExtractor.apply(request);
        if (targetId == null && address.hasUniqueAddress()) {
            // 有后缀域但解析不出实例 id（如 roleId<=0 的断线通知）：
            // 告警并丢弃，而不是投递到无后缀地址抛异常
            log.warn("路由 {} 需要实例后缀但无法解析, cmdId: {}, handler: {}, roleId: {}",
                    routeName, request.getCmdId(), handlerName, request.getRoleId());
            return isCall
                    ? Future.failedFuture("路由 " + routeName + " 缺少实例后缀, cmdId: " + request.getCmdId())
                    : null;
        }

        if (mustDeliver) {
            MultiMap hints = activationHints(request);
            if (isCall) {
                return VertxUtil.futureRequestEventMustDeliver(address, targetId, envelope, hints);
            }
            VertxUtil.sendEventMustDeliver(address, targetId, envelope, hints);
            return null;
        }

        // 普通投递
        if (isCall) {
            return targetId == null
                    ? VertxUtil.futureRequestEvent(address, envelope)
                    : VertxUtil.futureRequestEvent(address, envelope, targetId);
        }
        if (targetId == null) {
            VertxUtil.sendEvent(address, envelope);
        } else {
            VertxUtil.sendEvent(address, envelope, targetId);
        }
        return null;
    }

    /**
     * 从请求提取必达激活 hints（player 域约定：channelId / gatewayServerId）。
     */
    private static MultiMap activationHints(RpcRequest request) {
        if (!request.hasChannelId()) {
            return null;
        }
        MultiMap hints = MultiMap.caseInsensitiveMultiMap();
        hints.set(VertxUtil.HEADER_CHANNEL_ID, request.getChannelId().getChannelId());
        hints.set(VertxUtil.HEADER_GATEWAY_SERVER_ID,
                Integer.toString(request.getChannelId().getGatewayServerId()));
        return hints;
    }
}
