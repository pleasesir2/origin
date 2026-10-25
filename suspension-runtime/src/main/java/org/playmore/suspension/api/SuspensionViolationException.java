package org.playmore.suspension.api;

/**
 * 检测作用域内发生虚拟线程挂起时抛出的业务中止异常（fail-fast）。
 * <p>
 * 由业务在<b>挂起恢复之后</b>通过 {@link SuspensionScope#throwIfSuspended()} 主动抛出，
 * 用于中止本次业务逻辑（如拒绝 Actor 指令、回滚内存修改、向上游返回失败）。
 * <p>
 * <b>为什么不是挂起瞬间自动抛出</b>：在 {@code Continuation.yield} 返回处
 * 注入异常会跳过 {@code VirtualThread.park()} 中剩余的状态机迁移
 * （如 {@code setState(RUNNING)}），导致线程实际运行但内部状态停在 PARKED，
 * 后续 unpark 可能把运行中的虚拟线程重复提交调度，造成挂死或状态损坏。
 * 因此检测模块只负责观测，中止动作由业务在正常执行点完成。
 *
 * @author playmore
 */
public class SuspensionViolationException extends RuntimeException {

    private final transient SuspensionSummary summary;

    /**
     * cause 为挂起瞬间采集的挂起点堆栈（{@code Caused by: ...SuspendPoint}），
     * 本异常自身的栈只是 close()/throwIfSuspended() 的位置，定位挂起根因应看 cause。
     * 未采集到时 cause 为 null。
     */
    public SuspensionViolationException(SuspensionSummary summary) {
        super("检测作用域内发生虚拟线程挂起: " + summary, summary.suspendStack());
        this.summary = summary;
    }

    /**
     * 发生挂起时的检测结果快照。
     */
    public SuspensionSummary summary() {
        return summary;
    }
}
