package org.playmore.suspension.bootstrap;

import java.io.Serial;

/**
 * 虚拟线程挂起点的堆栈载体：仅用于“带出”挂起瞬间的调用栈，不代表任何错误。
 * <p>
 * 由 {@link SuspensionHook} 在挂起的虚拟线程自身上构造（此时栈上是
 * {@code park ← LockSupport.park ← ... ← 业务代码}），构造即完成栈回溯采集，
 * 之后可跨线程只读使用（上报线程打印日志、作为 {@code SuspensionViolationException} 的 cause）。
 * <p>
 * 设计要点：
 * <ul>
 *   <li>关闭 suppression，避免被误当成可附加 suppressed 的普通异常；</li>
 *   <li>message 在 {@link #getMessage()} 懒生成，构造路径不做任何字符串拼接；</li>
 *   <li>仅依赖 java.base（本类随 bootstrap 层一起追加到 Bootstrap ClassLoader）。</li>
 * </ul>
 *
 * @author playmore
 */
public final class SuspendPoint extends Throwable {

    @Serial
    private static final long serialVersionUID = 1L;

    /** 触发采集的挂起类型位，见 {@link SuspendTypes} */
    private final int typeBit;

    /**
     * @param typeBit {@link SuspendTypes} 中的位值
     */
    public SuspendPoint(int typeBit) {
        super(null, null, false, true);
        this.typeBit = typeBit;
    }

    /** 触发采集的挂起类型位 */
    public int typeBit() {
        return typeBit;
    }

    @Override
    public String getMessage() {
        return "虚拟线程挂起点: " + SuspendTypes.toString(typeBit);
    }
}
