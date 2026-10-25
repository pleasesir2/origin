package org.playmore.api.verticle.eventbus.forward;

import com.google.protobuf.Any;
import com.google.protobuf.Message;
import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.common.internal.proto.EventBusForwardRq;
import org.playmore.common.transport.EventBusForwardCmd;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcRouteMeta;

/**
 * 构造「RPC → EventBus 直通转发」请求的发送侧工具。
 * <p>
 * 典型用法（发送侧：任意需要跨进程捅对方 EventBus 的模块，如 account / chat / game）：
 * <pre>{@code
 * RpcRequest req = EventBusForwardRequests.cast(
 *         PlayerEvent.SAVE_AND_ACK, String.valueOf(roleId), payload, roleId, channelId, true)
 *         .toBuilder()
 *         .setRouteMeta(RpcRoutes.direct(ServerType.GAME, gameServerId).toProto())
 *         .build();
 * gameService.cast(req);
 * }</pre>
 * <p>
 * 接收侧必须事先 {@code EventBusForwardRegistry.register(PlayerEvent.SAVE_AND_ACK, Payload.class)}，
 * 否则会被拒绝。
 *
 * @author zhangpeng
 */
public final class EventBusForwardRequests {

    private EventBusForwardRequests() {
    }

    /**
     * 构造 fire-and-forget 转发请求（配合 {@code RpcGameService.cast}）。
     *
     * @param address     目标 EventBus 地址枚举
     * @param targetId    目标 Verticle 唯一标识；无后缀地址传 null/空
     * @param payload     业务 protobuf（将被 {@link Any#pack} 进 {@link EventBusForwardRq}）
     * @param roleId      玩家 id（写进 RpcRequest；必达激活时也可从 targetId 解析）
     * @param channelId   连接标识；可为 null
     * @param mustDeliver 是否必达
     * @return 已填好 cmdId/payload 的 RpcRequest（调用方再补 route_meta）
     */
    public static RpcRequest cast(Address address, String targetId, Message payload,
                                  long roleId, PbChannelId channelId, boolean mustDeliver) {
        return build(address, targetId, payload, roleId, channelId, mustDeliver, false, null);
    }

    /**
     * 构造需要应答的转发请求（配合 {@code RpcGameService.call}，{@code reply=true}）。
     */
    public static RpcRequest call(Address address, String targetId, Message payload,
                                  long roleId, PbChannelId channelId, boolean mustDeliver) {
        return build(address, targetId, payload, roleId, channelId, mustDeliver, true, null);
    }

    /**
     * 完整构造，可附带路由元数据。
     */
    public static RpcRequest build(Address address, String targetId, Message payload,
                                   long roleId, PbChannelId channelId,
                                   boolean mustDeliver, boolean reply, RpcRouteMeta routeMeta) {
        if (address == null) {
            throw new IllegalArgumentException("address must not be null");
        }
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }

        EventBusForwardRq.Builder forward = EventBusForwardRq.newBuilder()
                .setEventAddress(address.name())
                .setPayload(Any.pack(payload))
                .setMustDeliver(mustDeliver)
                .setReply(reply);
        if (targetId != null && !targetId.isEmpty()) {
            forward.setTargetId(targetId);
        }

        RpcRequest.Builder request = RpcRequest.newBuilder()
                .setCmdId(EventBusForwardCmd.EVENT_BUS_FORWARD_RQ)
                .setRoleId(roleId);
        // 信封带 cmd_id → 业务体走 body（v2 线格式）；EventBusForwardRq 内层的动态业务载荷仍保留 Any
        TransportBody.write(request, forward.build());
        if (channelId != null) {
            request.setChannelId(channelId);
        }
        if (routeMeta != null) {
            request.setRouteMeta(routeMeta);
        }
        return request.build();
    }
}
