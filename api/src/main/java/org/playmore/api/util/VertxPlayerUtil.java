package org.playmore.api.util;

import io.vertx.core.MultiMap;
import io.vertx.core.eventbus.DeliveryOptions;
import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.common.transport.proto.PbChannelId;

import static org.playmore.api.util.VertxUtil.*;

/**
 * 玩家维度的 EventBus 必达投递便捷工具。
 * <p>
 * 提供 {@code (long roleId, PbChannelId)} 形式的便捷重载，
 * 内部将 channelId 转为必达 hints 后委托给 {@link VertxUtil} 的泛化必达方法。
 * <p>
 * 与业务 proto（{@link PbChannelId}）耦合的方法放在此类，
 * {@link VertxUtil} 保持零业务 proto 依赖。
 *
 * @author zhangpeng
 */
public final class VertxPlayerUtil {

    private VertxPlayerUtil() {
    }

    /**
     * 点对点发送（必达，player 便捷重载，调用点零改动）。
     *
     * @param roleId    目标玩家 id
     * @param address   事件地址
     * @param message   消息体
     * @param channelId 客户端连接标识；可为 null（系统/定时器触发，无连接上下文）
     */
    public static void sendEventMustDeliver(long roleId, Address address, Object message, PbChannelId channelId) {
        VertxUtil.sendEventMustDeliver(address, String.valueOf(roleId), message, channelHints(channelId));
    }

    /**
     * 请求-应答（必达，阻塞 await，须在虚拟线程中调用）。
     *
     * @param roleId    目标玩家 id
     * @param address   事件地址
     * @param message   请求消息体
     * @param channelId 客户端连接标识；可为 null
     * @param <T>       返回结果类型
     * @return 应答结果
     */
    public static <T> T requestEventMustDeliver(long roleId, Address address, Object message, PbChannelId channelId) {
        return org.playmore.common.util.PmFuture.await(VertxUtil.<T>futureRequestEventMustDeliver(address, String.valueOf(roleId), message,
                channelHints(channelId)));
    }

    /**
     * 非阻塞请求-应答（必达，player 便捷重载）。
     */
    public static <T> io.vertx.core.Future<T> futureRequestEventMustDeliver(long roleId, Address address, Object message,
                                                                            PbChannelId channelId) {
        return VertxUtil.futureRequestEventMustDeliver(address, String.valueOf(roleId), message, channelHints(channelId));
    }

    /**
     * 把连接标识转为必达 hints（player 便捷重载共用）。
     */
    static MultiMap channelHints(PbChannelId channelId) {
        if (channelId == null) {
            return null;
        }
        MultiMap hints = MultiMap.caseInsensitiveMultiMap();
        hints.set(HEADER_CHANNEL_ID, channelId.getChannelId());
        hints.set(HEADER_GATEWAY_SERVER_ID, Integer.toString(channelId.getGatewayServerId()));
        return hints;
    }
}
