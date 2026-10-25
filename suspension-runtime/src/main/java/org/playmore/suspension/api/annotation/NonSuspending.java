package org.playmore.suspension.api.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 标记原则上不允许发生虚拟线程挂起的方法（FR-007）。
 * <p>
 * 双重约束：
 * <ul>
 *   <li><b>编译期</b>：{@code SuspensionCheckProcessor} 静态检查直接/间接调用链，
 *       发现已知阻塞 API 输出编译错误或告警；</li>
 *   <li><b>运行时</b>：方法实际发生挂起时，输出采样告警和指标
 *       （{@code virtual_thread.non_suspending.violation}），日志按频率限制。</li>
 * </ul>
 * 适用于明确要求执行期间不能等待的 Actor 状态修改或关键计算逻辑。
 *
 * @author playmore
 */
@Documented
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface NonSuspending {

    /**
     * 逻辑名称（指标/日志标签）。空串时默认 {@code 类简单名.方法名}。
     */
    String logic() default "";

    /**
     * 框架内置 fail-fast（默认 false，仅观测+告警）。
     * <p>
     * true 时，被代理方法<b>正常执行完成后</b>若检测到过挂起，
     * 框架自动抛出 {@code SuspensionViolationException} 中止本次调用
     * （异常沿业务调用栈传播，不影响 JDK 虚拟线程状态机；
     * 违规指标与日志仍会先记录）。业务方法自身抛出的异常优先，
     * 违规异常仅作为 suppressed 附加。
     */
    boolean failFast() default false;
}
