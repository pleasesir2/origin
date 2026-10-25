package org.playmore.api.session;

/**
 * 会话信息（roleId → 连接标识的映射记录）。
 * <p>
 * Redis value 序列化格式：{@code channelId|gatewayServerId|bindTimeMillis}
 *
 * @param roleId          玩家角色 id
 * @param channelId       WebSocket 连接唯一标识（textHandlerID）
 * @param gatewayServerId 网关节点 id（内嵌于 ChannelId，路由自包含）
 * @param bindTimeMillis  绑定时间戳（毫秒）
 * @author playmore
 */
public record SessionInfo(long roleId, String channelId, int gatewayServerId, long bindTimeMillis) {

    private static final String SEPARATOR = "|";

    /**
     * 序列化为 Redis value：{@code channelId|gatewayServerId|bindTimeMillis}
     */
    public String encode() {
        return channelId + SEPARATOR + gatewayServerId + SEPARATOR + bindTimeMillis;
    }

    /**
     * 从 Redis value 反序列化。
     *
     * @param roleId 已知的 roleId（key 中已包含）
     * @param value  Redis 存储的字符串
     * @return 解析后的 SessionInfo；格式非法返回 null
     */
    public static SessionInfo parse(long roleId, String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        try {
            // 从右向左分割（channelId 本身可能包含 '|'，但 textHandlerID 通常不含；
            // 为安全起见用 lastIndexOf 保护最后两段数字）
            int lastSep = value.lastIndexOf(SEPARATOR);
            if (lastSep < 0) {
                return null;
            }
            int secondLastSep = value.lastIndexOf(SEPARATOR, lastSep - 1);
            if (secondLastSep < 0) {
                return null;
            }

            String channelId = value.substring(0, secondLastSep);
            int gatewayServerId = Integer.parseInt(value.substring(secondLastSep + 1, lastSep));
            long bindTimeMillis = Long.parseLong(value.substring(lastSep + 1));

            if (channelId.isEmpty()) {
                return null;
            }
            return new SessionInfo(roleId, channelId, gatewayServerId, bindTimeMillis);
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
