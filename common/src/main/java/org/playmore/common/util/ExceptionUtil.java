package org.playmore.common.util;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import org.playmore.common.exception.TreasureException;

/**
 * 异常处理工具类
 * <p>
 * 提供统一的异常分析和日志记录方法。
 * 支持 TreasureException（旧）和 RuntimeException 的分类处理。
 *
 * @author zhangpeng
 */
public class ExceptionUtil {

    private static final Logger log = LogManager.getLogger(ExceptionUtil.class);

    /**
     * 异常分析与日志记录
     * <p>
     * 根据异常类型选择不同的日志级别：
     * - 业务异常（TreasureException 及子类）：WARN 级别
     * - 未知异常：ERROR 级别
     *
     * @param clazz 发生异常的类
     * @param t     异常
     */
    public static void analysisThrowable(Class<?> clazz, Throwable t) {
        Throwable throwable;
        Throwable ex = (throwable = t.getCause()) == null ? t : throwable;
        // 兼容旧的 TreasureException 和新的 GameException（GameException extends RuntimeException）
        if (ex instanceof TreasureException || isGameException(ex)) {
            log.warn(ex.getMessage(), ex);
        } else {
            log.error("{} 未处理异常: {}", clazz.getSimpleName(), ex.getMessage(), ex);
        }
    }

    /**
     * 判断是否为 GameException（通过类名判断，避免 common 模块依赖 api 模块）
     *
     * @param ex 异常
     * @return true 表示是 GameException
     */
    private static boolean isGameException(Throwable ex) {
        return ex != null && ex.getClass().getName().equals("org.playmore.api.exception.GameException");
    }
}
