package org.playmore.suspension.bootstrap;

/**
 * 单个检测作用域的原始状态（热路径友好：仅原始类型字段，无方法封装）。
 * <p>
 * 字段直接 public 是有意为之：挂起钩子只允许做字段级读写，
 * 任何 getter/setter 都会增加热路径成本。业务侧不直接使用本类，
 * 应通过 {@code SuspensionScope} API 访问。
 * <p>
 * 未发生挂起时不创建任何事件明细对象（FR-004），所有信息保存在本对象字段中。
 *
 * @author playmore
 */
public final class ScopeState {

    /** 父作用域（嵌套时非空），关闭时挂起结果向其传播 */
    public ScopeState parent;

    /** 是否发生过挂起 */
    public boolean suspended;

    /** 挂起次数（饱和计数，不抛出溢出异常） */
    public int suspendCount;

    /** 挂起类型位图，见 {@link SuspendTypes} */
    public int suspendTypeBits;

    /** 首次挂起的 System.nanoTime()，0 表示未记录 */
    public long firstSuspendNanos;

    /**
     * 挂起类型的 4-bit 栈：由 park/parkNanos/sleepNanos 入口压入、出口弹出。
     * <p>
     * 使用栈而非单槽位，是因为 JDK 25 的 {@code sleepNanos} 内部会循环调用
     * {@code parkNanos}（嵌套等待路径），出口必须与入口严格配对。
     * 读取「栈底」类型作为事件分类（外层优先：sleep 不应被其内部的
     * parkNanos 误分类为 TIMED_PARK）。0 表示空栈。
     * 深度上限 8（int 32 位 / 4），超出时丢弃最外层，实际嵌套不超过 2 层。
     */
    public int pendingTypeStack;

    /**
     * 是否在挂起瞬间采集堆栈。默认关闭；仅违规作用域（{@code @NonSuspending} / 严格模式）
     * 在配置开启时置位。子作用域继承父作用域取值。
     */
    public boolean captureStack;

    /**
     * 首个“可采集”的挂起点堆栈（挂起的虚拟线程自身采集）。
     * 未开启采集、或挂起走 carrier 侧卸载路径（monitor/Object.wait）时为 null。
     */
    public SuspendPoint suspendStack;

    public ScopeState(ScopeState parent) {
        this.parent = parent;
        this.captureStack = parent != null && parent.captureStack;
    }
}
