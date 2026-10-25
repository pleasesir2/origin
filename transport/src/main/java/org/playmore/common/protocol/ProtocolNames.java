package org.playmore.common.protocol;

/**
 * cmdId → 可读协议名（日志展示用）。
 * <p>
 * 委托 {@link ProtocolMessages}（自动生成，随协议注册表同步更新），
 * 本类只做格式化收口：新增协议无需改这里，日志自动带新协议名。
 *
 * @author zhangpeng
 */
public final class ProtocolNames {

    private ProtocolNames() {
    }

    /**
     * 协议短名：proto 全名取尾段（如 {@code BeginGameRq}）。
     * <p>
     * 未注册的 cmdId（如心跳 cmdId=0）回退常量名，再回退 {@code "?"}。
     *
     * @param cmdId 协议 ID
     * @return 协议短名，保证非 null
     */
    public static String name(int cmdId) {
        String full = ProtocolMessages.messageName(cmdId);
        if (full != null) {
            int idx = full.lastIndexOf('.');
            return idx >= 0 ? full.substring(idx + 1) : full;
        }
        String constant = ProtocolMessages.constantName(cmdId);
        return constant != null ? constant : "?";
    }

    /**
     * 日志内嵌格式：{@code 1001(BeginGameRq)}，未知为 {@code 99999(?)}。
     * <p>
     * 用法：直接替换日志占位符的 cmdId 数值参数，如
     * {@code log.info("cmdId={}", ProtocolNames.tag(cmdId))}。
     *
     * @param cmdId 协议 ID
     * @return {@code cmdId(短名)} 格式字符串
     */
    public static String tag(int cmdId) {
        return cmdId + "(" + name(cmdId) + ")";
    }
}
