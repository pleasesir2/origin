package org.playmore.api.db;

import java.io.Serial;

/**
 * 带版本或 epoch 守卫的 update 一条都没匹配到。
 * <p>
 * 调用方不得把这次写成成功，也不得清掉待回放标记。
 */
public final class UpdateGuardMissException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    public UpdateGuardMissException(String message) {
        super(message);
    }

    public UpdateGuardMissException(String message, Throwable cause) {
        super(message, cause);
    }

    public static boolean matches(Throwable error) {
        Throwable current = error;
        for (int depth = 0; current != null && depth < 8; depth++) {
            if (current instanceof UpdateGuardMissException) {
                return true;
            }
            Throwable next = current.getCause();
            if (next == current) {
                return false;
            }
            current = next;
        }
        return false;
    }
}
