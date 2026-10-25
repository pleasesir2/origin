package org.playmore.api.exception;

import lombok.Getter;

import java.io.Serial;

/**
 * 统一游戏异常类
 * <p>
 * 替代原有的 TreasureException + MwException 双层继承体系，
 * 所有游戏异常统一使用此类，携带 {@link GameError} 错误码信息。
 * <p>
 * 使用方式：
 * <pre>{@code
 * // 使用 GameError 枚举
 * throw new GameException(GameError.PLAYER_NOT_FOUND, "roleId: ", roleId);
 *
 * // 使用原始错误码（兼容旧代码）
 * throw new GameException(1000, "玩家不存在");
 *
 * // 包装底层异常
 * throw new GameException(GameError.SERVER_EXCEPTION, "数据库操作失败", cause);
 * }</pre>
 *
 * @author playmore
 */
@Getter
public class GameException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * 错误码
     */
    private final int code;

    /**
     * 错误码枚举（可能为 null，当使用原始 code 构造时）
     */
    private final GameError gameError;

    /**
     * 通过 GameError 枚举构造
     *
     * @param gameError 错误码枚举
     * @param messages  附加错误描述信息
     */
    public GameException(GameError gameError, Object... messages) {
        super(buildMessage(gameError, messages));
        this.code = gameError.getCode();
        this.gameError = gameError;
    }

    /**
     * 通过 GameError 枚举 + 底层异常构造
     *
     * @param gameError 错误码枚举
     * @param message   错误描述
     * @param cause     底层异常
     */
    public GameException(GameError gameError, String message, Throwable cause) {
        super(message != null ? message : gameError.getMsg(), cause);
        this.code = gameError.getCode();
        this.gameError = gameError;
    }

    /**
     * 通过原始错误码构造（兼容旧代码）
     *
     * @param code     错误码
     * @param messages 附加错误描述信息
     */
    public GameException(int code, Object... messages) {
        super(buildMessage(code, messages));
        this.code = code;
        this.gameError = GameError.valueOf(code);
    }

    /**
     * 通过 Throwable 构造
     *
     * @param cause 底层异常
     */
    public GameException(Throwable cause) {
        super(cause);
        this.code = GameError.SERVER_EXCEPTION.getCode();
        this.gameError = GameError.SERVER_EXCEPTION;
    }

    /**
     * 判断是否为系统级错误
     *
     * @return true 表示系统错误（框架/RPC 层面）
     */
    public boolean isSystemError() {
        return gameError != null && gameError.isSystemError();
    }

    /**
     * 判断是否为业务级错误
     *
     * @return true 表示业务错误（玩家操作层面）
     */
    public boolean isBusinessError() {
        return gameError != null && gameError.isBusinessError();
    }

    @Override
    public String toString() {
        String errorName = gameError != null ? gameError.name() : "UNKNOWN";
        return "GameException[code=" + code + ", error=" + errorName + ", message=" + getMessage() + "]";
    }

    // ==================== 内部辅助方法 ====================

    private static String buildMessage(GameError gameError, Object... messages) {
        if (messages == null || messages.length == 0) {
            return gameError.getMsg();
        }
        StringBuilder sb = new StringBuilder(gameError.getMsg());
        for (Object msg : messages) {
            if (msg != null) {
                sb.append(' ').append(msg);
            }
        }
        return sb.toString();
    }

    private static String buildMessage(int code, Object... messages) {
        StringBuilder sb = new StringBuilder("error_code=").append(code);
        if (messages != null) {
            for (Object msg : messages) {
                if (msg != null) {
                    sb.append(' ').append(msg);
                }
            }
        }
        return sb.toString();
    }
}
