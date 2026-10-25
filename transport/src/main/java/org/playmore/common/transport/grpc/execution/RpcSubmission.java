package org.playmore.common.transport.grpc.execution;

/**
 * 执行域准入结果（doc/refactor/48 §6.5.3，P3）。
 * <p>
 * {@link RpcVirtualExecutionDomain#submit} 的轻量返回值（enum 常量，零分配），
 * 让提交方（如 {@code VirtualCmdHandlerTarget}）区分「已接受」与「立即拒绝」：
 * <ul>
 *   <li>{@link #STARTED}：已进入虚拟线程执行；</li>
 *   <li>{@link #QUEUED}：已进入显式有界队列（此后失败只能经 reject 回调异步通知，
 *       queue-timeout 无法撤销已返回的接受）；</li>
 *   <li>{@link #REJECTED_OVERLOAD} / {@link #REJECTED_DRAINING}：立即拒绝
 *       （在返回前确定，cast 语义下可同步向调用方表达失败）。</li>
 * </ul>
 *
 * @author playmore
 */
public enum RpcSubmission {

    STARTED(null),
    QUEUED(null),
    REJECTED_OVERLOAD("overload"),
    REJECTED_DRAINING("draining");

    private final String reason;

    RpcSubmission(String reason) {
        this.reason = reason;
    }

    /** 是否立即拒绝（提交线程同步可知） */
    public boolean rejected() {
        return reason != null;
    }

    /** 拒绝原因（固定低基数，指标 / 日志标签用）；非拒绝时为 null */
    public String reason() {
        return reason;
    }
}
