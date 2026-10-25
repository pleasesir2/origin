package org.playmore.suspension.api.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 标记需要运行时挂起检测的方法（FR-007）。
 * <p>
 * 通过 Guice AOP（{@code SuspensionGuiceModule}）在代理初始化阶段解析并缓存注解元数据，
 * 运行时不会对每次调用做反射解析。被代理方法进入时按采样率开启
 * {@code SuspensionScope}，退出时异步汇总结果。
 * <p>
 * 注意：检测结果仅用于诊断与约束验证，不得作为事务、并发控制或核心业务分支依据。
 *
 * @author playmore
 */
@Documented
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface DetectSuspension {

    /**
     * 逻辑名称（指标/日志标签，必须为有界基数常量）。
     * 空串时默认 {@code 类简单名.方法名}。
     */
    String logic() default "";

    /**
     * 采样率 [0,1]；小于 0 时使用配置（logic-overrides &gt; default-sample-rate）。
     */
    double sampleRate() default -1;
}
