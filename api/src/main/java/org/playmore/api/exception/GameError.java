package org.playmore.api.exception;


import lombok.Getter;

import java.util.Arrays;
import java.util.BitSet;
import java.util.Objects;

/**
 * 统一游戏错误码枚举
 * <p>
 * 错误码分段规则：
 * <ul>
 *   <li>200: 成功</li>
 *   <li>1-99: 框架级系统错误</li>
 *   <li>100-199: 通信/RPC 错误</li>
 *   <li>1000-1999: 玩家通用错误</li>
 *   <li>8000-8999: 聊天错误</li>
 *   <li>9000-9999: GM/运维错误</li>
 * </ul>
 * <p>
 * 新增错误码时，请在对应模块的段内追加，并确保不重复（{@link #codeDuplicateCheck()}）。
 *
 * @author zhangpeng
 */
@Getter
public enum GameError {

    // ==================== 200: 成功 ====================
    OK(200, "成功"),

    // ==================== 1-99: 框架级系统错误 ====================
    SERVER_EXCEPTION(10, "服务器内部异常"),
    UNKNOWN_ERROR(11, "未知错误"),
    PARAM_ERROR(12, "参数错误"),
    CONFIG_NOT_FOUND(13, "配置未找到"),
    PARSE_PROTO_FAIL(16, "协议解析失败"),
    FUTURE_AWAIT_TIMEOUT(17, "异步等待超时"),
    DATA_VERSION_CONFLICT(18, "数据版本冲突"),

    // ==================== 100-199: 通信/RPC 错误 ====================
    RPC_SERVICE_EXCEPTION(100, "RPC 服务异常"),
    RPC_TIMEOUT(101, "RPC 调用超时"),
    RPC_INVOKE_FAIL(102, "RPC 调用失败"),
    SERVER_NOT_FOUND(103, "目标服务未找到"),
    SERVER_CONNECT_FAIL(104, "服务器连接失败"),
    SERVER_CONNECT_TIMEOUT(105, "服务器连接超时"),
    SERVER_IS_BUSY(106, "服务器繁忙"),
    CLUSTER_INVOKE_FAIL(107, "集群调用失败"),
    GAME_SERVER_MAINTENANCE(108, "游戏维护中"),
    EVENTBUS_TIMEOUT(109, "EventBus 通信超时"),
    EVENTBUS_NO_HANDLERS(110, "EventBus 目标无消费者"),
    EVENTBUS_SEND_FAIL(111, "EventBus 发送失败"),
    ACTOR_NOT_FOUND(112, "主角未找到"),

    // ==================== 1000-1999: 玩家通用错误 ====================
    PLAYER_NOT_FOUND(1000, "玩家不存在"),
    PLAYER_OFFLINE(1001, "玩家不在线"),
    PLAYER_NAME_DUPLICATE(1002, "玩家名称重复"),
    PLAYER_LEVEL_NOT_ENOUGH(1003, "玩家等级不足"),
    PLAYER_RESOURCE_NOT_ENOUGH(1004, "资源不足"),
    PLAYER_VIP_NOT_ENOUGH(1005, "VIP 等级不足"),

    // ==================== 8000-8999: 聊天错误 ====================
    CHAT_CONTENT_TOO_LONG(8000, "聊天内容过长"),
    CHAT_COOLDOWN(8001, "聊天冷却中"),
    CHAT_FORBIDDEN(8002, "已被禁言"),
    CHAT_CONTENT_EMPTY(8003, "聊天内容为空"),
    CHAT_MSG_TYPE_INVALID(8004, "消息类型不合法"),
    CHAT_SENSITIVE(8005, "内容包含违规词"),
    /** 私聊被对方拉黑（对发送方模糊化，防试探） */
    CHAT_BLOCKED(8006, "对方拒绝接收你的消息"),
    CHAT_STRANGER_LIMIT(8007, "陌生人私聊次数已达上限"),
    CHAT_NO_PERMISSION(8008, "无发言权限"),
    /** 私聊消息定序异常（网络抖动，可重试） */
    CHAT_SEQ_FENCED(8009, "网络抖动，请重试"),
    CHAT_BLOCK_TARGET_INVALID(8010, "无法拉黑该对象"),
    CHAT_BLOCK_FULL(8011, "黑名单已满，请先解除部分"),
    CHAT_BLOCK_NOT_FOUND(8012, "对方不在你的黑名单中"),
    CHAT_BLOCK_DISABLED(8013, "该功能暂未开放"),
    CHAT_BLOCK_RATE_LIMIT(8014, "操作过于频繁，请稍后再试"),
    /** 频道 mid 水位重建中（doc/refactor/49 D7：meta 丢失后三源重建窗口期，可重试） */
    CHAT_CHANNEL_REBUILDING(8015, "频道恢复中，请稍后重试"),

    // ==================== 9000-9999: GM/运维错误 ====================
    GM_CMD_NOT_FOUND(9000, "GM 命令不存在"),
    GM_PERMISSION_DENIED(9001, "GM 权限不足"),

    // ==================== 9100-9199: 登录/账号错误 ====================
    TOKEN_INVALID(9100, "token 无效或已过期"),
    TOKEN_ACCOUNT_MISMATCH(9101, "token 与账号不匹配"),
    ZONE_MISMATCH(9102, "区服不匹配"),
    CREATE_ROLE_FORBIDDEN(9103, "禁止创角"),
    LOGIN_FAIL(9104, "登录失败"),
    PLAYER_ACTIVATE_FAIL(9105, "玩家激活失败（存档缺失或部署失败）"),

    /** 过载保护（T6c）：服务处于 CRITICAL 过载，暂时拒绝新玩家进入以保护已在线玩家 */
    SERVER_BUSY(9106, "服务器繁忙，请稍后重试"),

    /** 卸载未完成，或本地未确认增量还没写回，登录可稍后重试 */
    DATA_PROTECTING(9107, "数据保护中，请稍后"),
    ;

    private final int code;
    private final String msg;

    GameError(int code, String msg) {
        this.code = code;
        this.msg = msg;
    }

    /**
     * 拼接角色相关的错误描述信息
     *
     * @param roleId 角色 ID
     * @param params 附加参数
     * @return 格式化的错误描述
     */
    public static String err(long roleId, Object... params) {
        return String.format("roleId=%d, msg=%s", roleId, Objects.nonNull(params) ? Arrays.toString(params) : "[]");
    }

    /**
     * 根据错误码查找对应的 GameError 枚举
     *
     * @param code 错误码
     * @return 对应的 GameError，未找到返回 null
     */
    public static GameError valueOf(int code) {
        for (GameError err : GameError.values()) {
            if (err.getCode() == code) {
                return err;
            }
        }
        return null;
    }

    /**
     * 错误码重复检查（启动时调用）
     *
     * @throws IllegalStateException 如果存在重复的错误码
     */
    public static void codeDuplicateCheck() {
        BitSet bitSet = new BitSet();
        for (GameError error : GameError.values()) {
            if (!bitSet.get(error.getCode())) {
                bitSet.set(error.getCode());
            } else {
                throw new IllegalStateException("错误码重复: " + error);
            }
        }
    }

    /**
     * 判断错误码是否表示系统级错误（框架/RPC 错误）
     *
     * @return true 表示系统级错误
     */
    public boolean isSystemError() {
        return code < 200 && code != OK.code;
    }

    /**
     * 判断错误码是否表示业务级错误
     *
     * @return true 表示业务级错误
     */
    public boolean isBusinessError() {
        return code >= 1000;
    }
}
