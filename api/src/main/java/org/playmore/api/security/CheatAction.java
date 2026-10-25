package org.playmore.api.security;

/**
 * 作弊处置策略枚举。
 * <p>
 * 当 {@link CheatDetector} 检测到异常行为后，由 {@link AntiCheatManager} 根据严重程度选择处置策略。
 *
 * @author playmore
 */
public enum CheatAction {

    /** 仅记录日志，不做处理（用于观察期）。 */
    LOG_ONLY,

    /** 发送警告消息给玩家。 */
    WARN,

    /** 拒绝本次操作（操作不生效，但不断开连接）。 */
    REJECT,

    /** 临时禁止操作（冷却一段时间后恢复）。 */
    COOLDOWN,

    /** 强制断开连接。 */
    DISCONNECT,

    /** 封号（需要人工审核确认）。 */
    BAN
}
