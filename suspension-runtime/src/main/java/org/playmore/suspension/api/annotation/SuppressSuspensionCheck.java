package org.playmore.suspension.api.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 抑制 {@code SuspensionCheckProcessor} 静态检查（FR-011 白名单）。
 * <p>
 * 必须填写原因，空 reason 会产生编译错误。例如：
 * <pre>
 * {@code @SuppressSuspensionCheck(reason = "仅在服务关闭阶段调用，不位于 Actor 请求处理链")}
 * void flushOnShutdown() { saveFuture.get(); }
 * </pre>
 *
 * @author playmore
 */
@Documented
@Target({ElementType.METHOD, ElementType.TYPE})
@Retention(RetentionPolicy.RUNTIME)
public @interface SuppressSuspensionCheck {

    /** 抑制原因（必填，非空） */
    String reason();
}
