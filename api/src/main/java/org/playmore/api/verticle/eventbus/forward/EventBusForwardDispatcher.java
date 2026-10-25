package org.playmore.api.verticle.eventbus.forward;

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.vertx.core.Future;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.api.util.VertxPlayerUtil;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.eventbus.event.BroadcastAddress;
import org.playmore.common.internal.proto.EventBusForwardRq;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

/**
 * RPC → EventBus 直通转发的接收侧执行器。
 * <p>
 * 由 {@link EventBusForwardHook} 调用 —— 该钩子作为框架内置直通登记在 {@code RpcDispatchHooks}，
 * 被自动装进每个服务的 cmd 分发表（{@code game} / {@code chat} / 未来任何服务；
 * {@code gateway} 无 RpcRequest 业务路由；{@code account} 当前为纯 Consumer）：
 * <ol>
 *   <li>从 {@code RpcRequest.body} 解出 {@link EventBusForwardRq}（信封带 cmdId，body 模式）</li>
 *   <li>白名单校验（地址名 + payload.type_url）</li>
 *   <li>unpack 业务 {@link Any} 为具体 {@link Message}</li>
 *   <li>按 {@code must_deliver}/{@code reply}/地址类型投递本地 EventBus</li>
 * </ol>
 * <p>
 * 本类不感知具体业务事件——业务只负责在启动期往 {@link EventBusForwardRegistry} 登记。
 *
 * @author zhangpeng
 */
public final class EventBusForwardDispatcher {

    private static final Logger log = LogManager.getLogger(EventBusForwardDispatcher.class);

    private static final String METRIC_OK = "rpc.eventbus_forward.ok";
    private static final String METRIC_REJECT = "rpc.eventbus_forward.reject";
    private static final String METRIC_FAIL = "rpc.eventbus_forward.fail";

    private EventBusForwardDispatcher() {
    }

    /**
     * fire-and-forget 转发（对应 gRPC Cast）。
     */
    public static void cast(RpcRequest request) {
        try {
            Decoded decoded = decode(request);
            if (decoded == null) {
                return;
            }
            deliver(decoded, request.getChannelId());
            MetricsManager.increment(METRIC_OK, "mode", "cast",
                    "address", decoded.route().address().name());
        } catch (Exception e) {
            MetricsManager.increment(METRIC_FAIL, "mode", "cast");
            log.error("EventBus 直通转发失败(cast), roleId: {}, error: {}",
                    request.getRoleId(), e.getMessage(), e);
        }
    }

    /**
     * request/reply 转发（对应 gRPC Call）。
     * <p>
     * {@code EventBusForwardRq.reply=false} 时仍可走 Call：投递后立即返回成功 ACK，
     * 不等待 EventBus 应答（语义=「已受理」）。{@code reply=true} 时把 EventBus 应答
     * 封进 {@link RpcResponse}。
     */
    public static Future<RpcResponse> call(RpcRequest request) {
        final Decoded decoded;
        try {
            decoded = decode(request);
        } catch (Exception e) {
            MetricsManager.increment(METRIC_FAIL, "mode", "call");
            return Future.failedFuture(e);
        }
        if (decoded == null) {
            return Future.failedFuture("EventBus 直通转发被拒绝（未登记或载荷非法）");
        }

        if (!decoded.forward().getReply()) {
            try {
                deliver(decoded, request.getChannelId());
                MetricsManager.increment(METRIC_OK, "mode", "call_ack",
                        "address", decoded.route().address().name());
                return Future.succeededFuture(RpcResponse.newBuilder().setCode(0).setMessage("accepted").build());
            } catch (Exception e) {
                MetricsManager.increment(METRIC_FAIL, "mode", "call_ack");
                return Future.failedFuture(e);
            }
        }

        return requestDeliver(decoded, request.getChannelId()).map(body -> {
            MetricsManager.increment(METRIC_OK, "mode", "call_reply",
                    "address", decoded.route().address().name());
            return toRpcResponse(body);
        }).recover(err -> {
            MetricsManager.increment(METRIC_FAIL, "mode", "call_reply");
            return Future.failedFuture(err);
        });
    }

    // ==================== 解码 / 投递 ====================

    private record Decoded(EventBusForwardRq forward, EventBusForwardRegistry.Route route, Message payload) {
    }

    private static Decoded decode(RpcRequest request) throws InvalidProtocolBufferException {
        EventBusForwardRq forward = EventBusForwardRq.parseFrom(TransportBody.of(request));
        if (forward.getEventAddress().isEmpty()) {
            MetricsManager.increment(METRIC_REJECT, "reason", "empty_payload");
            log.warn("EventBus 直通转发缺少 RpcRequest.body（EventBusForwardRq）");
            return null;
        }
        if (!forward.hasPayload() || forward.getPayload().getTypeUrl().isEmpty()) {
            MetricsManager.increment(METRIC_REJECT, "reason", "empty_inner_payload");
            log.warn("EventBus 直通转发缺少业务 payload, eventAddress: {}", forward.getEventAddress());
            return null;
        }

        EventBusForwardRegistry.Route route =
                EventBusForwardRegistry.lookup(forward.getEventAddress(), forward.getPayload());
        if (route == null) {
            MetricsManager.increment(METRIC_REJECT, "reason", "not_registered",
                    "address", forward.getEventAddress(),
                    "type", EventBusForwardRegistry.typeNameOf(forward.getPayload()));
            log.warn("EventBus 直通转发未登记, eventAddress: {}, type: {}",
                    forward.getEventAddress(), EventBusForwardRegistry.typeNameOf(forward.getPayload()));
            return null;
        }

        // 运行期零反射：白名单命中即证明类型正确，直接用注册期预算好的 Parser 解 Any.value
        Message payload = route.parser().parseFrom(forward.getPayload().getValue());
        return new Decoded(forward, route, payload);
    }

    private static void deliver(Decoded decoded, PbChannelId channelId) {
        Address address = decoded.route().address();
        String targetId = resolveTargetId(decoded.forward());
        Message payload = decoded.payload();

        if (address instanceof BroadcastAddress) {
            VertxUtil.publishEvent(address, payload);
            return;
        }

        if (decoded.forward().getMustDeliver()) {
            long roleId = parseRoleId(targetId);
            if (roleId <= 0) {
                throw new IllegalArgumentException(
                        "must_deliver=true 需要合法的数字 target_id(roleId), got: " + targetId);
            }
            VertxPlayerUtil.sendEventMustDeliver(roleId, address, payload, channelId);
            return;
        }

        if (targetId.isEmpty()) {
            VertxUtil.sendEvent(address, payload);
        } else {
            VertxUtil.sendEvent(address, payload, targetId);
        }
    }

    private static Future<Object> requestDeliver(Decoded decoded, PbChannelId channelId) {
        Address address = decoded.route().address();
        String targetId = resolveTargetId(decoded.forward());
        Message payload = decoded.payload();

        if (address instanceof BroadcastAddress) {
            return Future.failedFuture("广播地址不支持 request/reply 转发: " + address.name());
        }

        if (decoded.forward().getMustDeliver()) {
            long roleId = parseRoleId(targetId);
            if (roleId <= 0) {
                return Future.failedFuture(
                        "must_deliver=true 需要合法的数字 target_id(roleId), got: " + targetId);
            }
            return VertxPlayerUtil.futureRequestEventMustDeliver(roleId, address, payload, channelId);
        }

        if (targetId.isEmpty()) {
            return VertxUtil.futureRequestEvent(address, payload);
        }
        return VertxUtil.futureRequestEvent(address, payload, targetId);
    }

    private static String resolveTargetId(EventBusForwardRq forward) {
        return forward.getTargetId();
    }

    private static long parseRoleId(String targetId) {
        if (targetId == null || targetId.isEmpty()) {
            return -1;
        }
        try {
            return Long.parseLong(targetId);
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    /**
     * 把 EventBus 应答封进 {@link RpcResponse}。
     * <p>
     * 业务 Message 经 {@link TransportBody#writeResponse} 写进 {@code rpc_request}
     * 载体分支的 {@code body}（cmd_id = 0：EventBus 直通无独立响应协议号，
     * 类型由登记表 {@code EventBusForwardRegistry} 决定）。非 Message 回包降级为 text。
     */
    private static RpcResponse toRpcResponse(Object body) {
        RpcResponse.Builder builder = RpcResponse.newBuilder().setCode(0);
        if (body == null) {
            return builder.setMessage("null").build();
        }
        if (body instanceof Message msg) {
            TransportBody.writeResponse(builder, 0, msg);
            return builder.build();
        }
        if (body instanceof Throwable t) {
            return builder.setCode(1).setMessage(t.getMessage() == null ? t.toString() : t.getMessage()).build();
        }
        return builder.setText(String.valueOf(body)).build();
    }
}
