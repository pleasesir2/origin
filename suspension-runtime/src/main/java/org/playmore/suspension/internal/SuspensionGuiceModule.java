package org.playmore.suspension.internal;

import com.google.inject.AbstractModule;
import com.google.inject.matcher.Matchers;
import org.playmore.suspension.api.annotation.DetectSuspension;
import org.playmore.suspension.api.annotation.NonSuspending;

/**
 * 注解接入的 Guice 绑定模块（FR-007）。
 * <p>
 * 业务在 Guice 装配阶段 {@code install(new SuspensionGuiceModule())} 后，
 * 被 {@code @DetectSuspension} / {@code @NonSuspending} 标记的方法自动开启检测作用域。
 * <p>
 * <b>Guice AOP 限制</b>：仅对 Guice 管理的实例生效；目标类与方法不得为 final，
 * 不得是 private；无参构造或可通过 Guice 创建。
 * <p>
 * 首批接入建议只标记少量入口（§19.13），确认正确性与性能后再扩大范围。
 *
 * @author playmore
 */
public final class SuspensionGuiceModule extends AbstractModule {

    @Override
    protected void configure() {
        DetectSuspensionInterceptor interceptor = new DetectSuspensionInterceptor();
        bindInterceptor(Matchers.any(), Matchers.annotatedWith(DetectSuspension.class), interceptor);
        bindInterceptor(Matchers.any(), Matchers.annotatedWith(NonSuspending.class), interceptor);
    }
}
