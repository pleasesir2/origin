package org.playmore.suspension.agent;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * JDK 兼容性校验（FR-002）。
 * <p>
 * 校验策略：<b>能力探测优先，不依赖厂商/版本白名单</b>。
 * <ol>
 *   <li>运行时探测：实际创建并运行一个虚拟线程，验证 JDK 确实支持；</li>
 *   <li>{@code java.lang.VirtualThread} 目标方法签名是否与插桩预期完全一致；</li>
 *   <li>{@code jdk.internal.vm.Continuation.yield(ContinuationScope)} 是否存在。</li>
 * </ol>
 * 字节码结构（如 {@code yieldContinuation} 内确实调用 {@code Continuation.yield}）
 * 由 {@link VirtualThreadTransformer} 在插桩前做第二遍预扫描确认，
 * 任何一项不满足都不得继续模糊插桩，必须 fail-open。
 *
 * @author playmore
 */
public final class JdkCompatibility {

    /** 插桩目标类 */
    static final String VIRTUAL_THREAD = "java.lang.VirtualThread";
    static final String CONTINUATION = "jdk.internal.vm.Continuation";
    static final String CONTINUATION_SCOPE = "jdk.internal.vm.ContinuationScope";

    private JdkCompatibility() {
    }

    /**
     * 校验结果。
     *
     * @param compatible 是否兼容
     * @param reasons    不兼容原因列表（兼容时为空）
     * @param warnings   兼容但存在告警
     */
    public record Result(boolean compatible, List<String> reasons, List<String> warnings) {

        public static Result ok(List<String> warnings) {
            return new Result(true, List.of(), warnings);
        }

        public static Result fail(List<String> reasons) {
            return new Result(false, reasons, List.of());
        }

        public String summary() {
            if (compatible) {
                return warnings.isEmpty() ? "COMPATIBLE" : "COMPATIBLE(warnings=" + warnings + ")";
            }
            return "INCOMPATIBLE(reasons=" + reasons + ")";
        }
    }

    /**
     * 执行完整校验。任何一步失败都会累积原因，最终由调用方决定 fail-open。
     */
    public static Result verify() {
        List<String> reasons = new ArrayList<>();
        List<String> warnings = new ArrayList<>();

        verifyVirtualThreadRuntime(reasons);
        verifyMethodSignatures(reasons);
        verifyContinuation(reasons);

        return reasons.isEmpty() ? Result.ok(warnings) : Result.fail(reasons);
    }

    // ==================== 虚拟线程运行时探测 ====================

    /**
     * 实际创建并运行一个虚拟线程，验证当前 JDK 确实支持虚拟线程。
     * 比厂商/版本白名单更可靠——能跑就是兼容。
     */
    static void verifyVirtualThreadRuntime(List<String> reasons) {
        try {
            AtomicBoolean executed = new AtomicBoolean(false);
            Thread vt = Thread.ofVirtual().name("suspension-probe").start(() -> executed.set(true));
            vt.join(5000);
            if (!executed.get()) {
                reasons.add("虚拟线程探测超时：线程未能在 5s 内完成执行");
            }
        } catch (UnsupportedOperationException e) {
            reasons.add("当前 JDK 不支持虚拟线程: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            reasons.add("虚拟线程探测被中断: " + e.getMessage());
        } catch (Throwable t) {
            reasons.add("虚拟线程探测异常: " + t);
        }
    }

    // ==================== VirtualThread 方法签名校验 ====================

    /**
     * 通过反射核对目标方法签名（只读元数据，不触发可访问性检查）。
     * 以下签名已在 Temurin 25.0.3+9 上逐一核实，任何变化都必须视为不兼容。
     */
    static void verifyMethodSignatures(List<String> reasons) {
        try {
            Class<?> vt = Class.forName(VIRTUAL_THREAD, false, null);
            requireMethod(vt, "park", reasons);
            requireMethod(vt, "parkNanos", reasons, long.class);
            requireMethod(vt, "sleepNanos", reasons, long.class);
            requireMethod(vt, "tryYield", reasons);
            requireMethod(vt, "yieldContinuation", reasons);
            requireMethod(vt, "parkOnCarrierThread", reasons, boolean.class, long.class);
        } catch (ClassNotFoundException e) {
            reasons.add("目标类不存在: " + VIRTUAL_THREAD);
        }
    }

    private static void requireMethod(Class<?> owner, String name, List<String> reasons, Class<?>... params) {
        try {
            owner.getDeclaredMethod(name, params);
        } catch (NoSuchMethodException e) {
            StringBuilder sig = new StringBuilder(owner.getName()).append('#').append(name).append('(');
            for (Class<?> p : params) {
                sig.append(p.getSimpleName()).append(',');
            }
            sig.append(')');
            reasons.add("目标方法签名缺失: " + sig);
        }
    }

    static void verifyContinuation(List<String> reasons) {
        try {
            Class<?> scope = Class.forName(CONTINUATION_SCOPE, false, null);
            Class<?> cont = Class.forName(CONTINUATION, false, null);
            cont.getDeclaredMethod("yield", scope);
        } catch (ClassNotFoundException e) {
            reasons.add("目标类不存在: " + e.getMessage());
        } catch (NoSuchMethodException e) {
            reasons.add("目标方法签名缺失: " + CONTINUATION + "#yield(ContinuationScope)");
        }
    }

    private static void requireField(Class<?> owner, String name, List<String> reasons) {
        try {
            owner.getDeclaredField(name);
        } catch (NoSuchFieldException e) {
            reasons.add("目标字段缺失: " + owner.getName() + "#" + name);
        }
    }
}
