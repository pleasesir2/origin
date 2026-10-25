package org.playmore.api.disruptor.task;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import lombok.Getter;
import lombok.Setter;
import org.playmore.common.transport.grpc.tracing.ContextSnapshot;
import org.playmore.common.util.ExceptionUtil;
import org.playmore.common.util.MdcUtil;

import java.util.Objects;
import java.util.Queue;

/**
 * Disruptor 异步任务基类（跨线程链路传播边界）
 * <p>
 * <b>链路快照模型</b>（见 doc/refactor/opentelemetry-tracing-unification-plan.md §9.2）：
 * Disruptor 是「发布线程 → 消费线程」的异步边界，ThreadLocal 上下文（OTel Context /
 * MDC）不会自动跟随。任务构造时捕获<b>完整 OTel Context 快照</b>（而非只存 traceId
 * 字符串），消费侧 {@link #run()} 执行期间恢复（makeCurrent + MDC 同步），结束精确
 * 恢复消费线程原有上下文——既保证跨 Disruptor 链路不断（出站调用继承上游 trace），
 * 又保证消费线程复用不串扰。
 * <p>
 * 无活跃链路时（未启用 SDK / 发布点无 Span）快照为 null，行为退化为旧 traceId 兜底。
 *
 * @ClassName BaseTask
 * @Author: Administrator
 * @CreateDate: 2025/7/31 22:41
 * @Version: 1.0
 */
public abstract class BaseTask implements Runnable {

    private static final Logger log = LogManager.getLogger(BaseTask.class);

    @Setter
    protected Queue<BaseTask> queue;
    @Getter
    protected String traceId;
    protected Throwable t;
    protected long startTime;
    protected String req;

    /**
     * 发布线程的链路上下文快照（统一经 {@link ContextSnapshot} 捕获）；
     * 消费线程执行期间恢复（OTel Context + MDC），执行结束（{@link #clear()}）清空引用防泄漏。
     */
    private ContextSnapshot snapshot;

    public BaseTask() {
        snapshot = ContextSnapshot.capture();
        traceId = snapshot.traceId() != null ? snapshot.traceId() : MdcUtil.currentTraceId();
        startTime = System.currentTimeMillis();
    }

    public BaseTask(long startTime) {
        this.startTime = startTime;
    }

    public String getReq() {
        if (req != null) {
            return req;
        }

        return getClass().getSimpleName();
    }

    public void clear() {
        req = null;
        t = null;
        traceId = null;
        queue = null;
        snapshot = null;
    }

    public Queue<BaseTask> queue() {
        return queue;
    }

    @Override
    public void run() {
        // 恢复发布线程的链路上下文（快照内含 traceId 兜底；激活结束精确还原消费线程原状）
        ContextSnapshot current = snapshot != null ? snapshot : ContextSnapshot.noop();
        try (io.opentelemetry.context.Scope ignored = current.activate()) {
            try {
                try {
                    actionBefore();
                } catch (Throwable t) {
                    ExceptionUtil.analysisThrowable(getClass(), t);
                    this.t = t;
                }

                if (Objects.isNull(t)) {
                    try {
                        action();
                    } catch (Throwable t) {
                        this.t = t;
                    }
                }

                if (Objects.nonNull(t)) {
                    try {
                        handleInvokeThrowable(t);
                    } catch (Throwable t) {
                        ExceptionUtil.analysisThrowable(getClass(), t);
                    }
                }

                try {
                    onCompletion();
                } catch (Throwable t) {
                    ExceptionUtil.analysisThrowable(getClass(), t);
                }
            } finally {
                // MDC 由快照 Scope 关闭时精确恢复（不再无差别 clearAll，避免误清并行业务字段）
            }
        }
    }

    public long startTime() {
        return startTime;
    }

    /**
     * 执行当前task任务逻辑前
     *
     * @param args 参数
     */
    protected abstract void actionBefore(Object... args);

    /**
     * 执行当前task任务逻辑
     */
    protected abstract void action() throws Exception;

    /**
     * 处理报错
     *
     * @param t 异常
     */
    protected abstract void handleInvokeThrowable(Throwable t);

    /**
     * 完成任务
     */
    protected abstract void onCompletion();
}
