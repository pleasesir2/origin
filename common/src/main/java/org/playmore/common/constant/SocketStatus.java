package org.playmore.common.constant;

/**
 * Socket 关闭状态常量
 * <p>
 * 定义 Gateway 和 Game 之间的控制消息状态码。
 * 放在 common 模块以便所有服务都能引用。
 *
 * @author Administrator
 */
public interface SocketStatus {
    /**
     * 网关 -> 通知游戏服 网关下线
     */
    byte GATEWAY_SERVER_CLOSING = 1;
    /**
     * 网关 -> 通知游戏服 客户端断开
     */
    byte CLIENT_CLOSING = 2;
    /**
     * 游戏服 -> 通知网关 游戏服下线
     */
    byte GAME_SERVER_CLOSING = 3;
    /**
     * 游戏服 -> 通知网关断开 客户端
     */
    byte GAME_CLOSE_CLIENT = 4;
}
