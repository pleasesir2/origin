package org.playmore.suspension.internal;

import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.playmore.suspension.api.SuspensionScope;
import org.playmore.suspension.api.annotation.DetectSuspension;
import org.playmore.suspension.api.annotation.NonSuspending;

import java.lang.reflect.Method;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * {@code @DetectSuspension} / {@code @NonSuspending} 注解的 Guice AOP 拦截器（FR-007）。
 * <p>
 * 注解元数据在方法首次调用时解析一次并缓存（{@link ConcurrentHashMap}），
 * 之后每次调用只做一次 Map 查询，不会对每次调用做反射注解解析。
 * <p>
 * {@code @NonSuspending(failFast = true)}：业务方法正常执行完成后，
 * 若检测到过挂起，由严格作用域的 close() 自动抛出
 * {@code SuspensionViolationException}；业务异常优先不被掩盖。
 *
 * @author playmore
 */
public final class DetectSuspensionInterceptor implements MethodInterceptor {

    /** 无注解方法的缓存占位（避免重复反射解析） */
    private static final Meta NONE = new Meta(null, false, false, -1);

    private final ConcurrentMap<Method, Meta> metaCache = new ConcurrentHashMap<>();

    @Override
    public Object invoke(MethodInvocation invocation) throws Throwable {
        Meta meta = metaCache.computeIfAbsent(invocation.getMethod(), DetectSuspensionInterceptor::resolve);
        if (meta == NONE) {
            return invocation.proceed();
        }
        try (SuspensionScope ignored = openScope(meta)) {
            return invocation.proceed();
        }
    }

    private static SuspensionScope openScope(Meta meta) {
        if (meta.nonSuspending) {
            return meta.failFast
                    ? SuspensionScope.openStrict(meta.logic)
                    : SuspensionScope.openNonSuspending(meta.logic);
        }
        return SuspensionScope.open(meta.logic, meta.sampleRate);
    }

    private static Meta resolve(Method method) {
        NonSuspending nonSuspending = method.getAnnotation(NonSuspending.class);
        if (nonSuspending != null) {
            return new Meta(logicOf(nonSuspending.logic(), method), true,
                    nonSuspending.failFast(), -1);
        }
        DetectSuspension detect = method.getAnnotation(DetectSuspension.class);
        if (detect != null) {
            return new Meta(logicOf(detect.logic(), method), false, false, detect.sampleRate());
        }
        return NONE;
    }

    private static String logicOf(String logic, Method method) {
        if (logic != null && !logic.isBlank()) {
            return logic;
        }
        return method.getDeclaringClass().getSimpleName() + "." + method.getName();
    }

    private record Meta(String logic, boolean nonSuspending, boolean failFast, double sampleRate) {
    }
}
