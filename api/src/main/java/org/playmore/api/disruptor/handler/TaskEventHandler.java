package org.playmore.api.disruptor.handler;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import com.lmax.disruptor.EventHandler;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.DisruptorMetric;
import org.playmore.common.util.ExceptionUtil;
import org.playmore.common.util.NumberUtil;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * @ClassName TaskEventHandler
 * @Description: 类描述
 * @Author: Administrator
 * @CreateDate: 2025/7/31 22:46
 * @UpdateUser: 更新人
 * @UpdateDate: 2025/7/31 22:46
 * @UpdateRemark: 更新的信息
 * @Version: 1.0
 */
public class TaskEventHandler implements EventHandler<TaskEventBuffer> {

    private static final Logger log = LogManager.getLogger(TaskEventHandler.class);

    private final AtomicBoolean stopping;
    private final boolean inspectionTimeConsuming;

    public TaskEventHandler(AtomicBoolean stopping) {
        this(stopping, true);
    }

    public TaskEventHandler(AtomicBoolean stopping, boolean inspectionTimeConsuming) {
        this.stopping = stopping;
        this.inspectionTimeConsuming = inspectionTimeConsuming;
    }

    public boolean isSameThread() {
        return false;
    }

    @Override
    public void onEvent(TaskEventBuffer event, long sequence, boolean endOfBatch) {
        try {
            if (stopping.get()) {
                return;
            }
            event.execute();
            long duration = System.currentTimeMillis() - event.startTime();

            // 监控指标：记录任务消费耗时
            recordConsumeMetrics(event, duration);

            if (inspectionTimeConsuming && duration >= NumberUtil.HALF_OF_HUNDRED) {
                log.warn("taskUnit take more than 50ms, spend times: {}ms, execute service: {}, traceId: {}", duration, event.req(), event.traceId());
            }
        } catch (Throwable ex) {
            // 监控指标：记录消费异常
            MetricsManager.increment(DisruptorMetric.CONSUME_ERRORS,
                    "disruptor", "single", "task", event.req());
            ExceptionUtil.analysisThrowable(getClass(), ex);
        } finally {
            event.clear();
        }
    }

    /**
     * 记录消费端监控指标
     */
    private void recordConsumeMetrics(TaskEventBuffer event, long duration) {
        // 消费耗时分布
        MetricsManager.timer(DisruptorMetric.CONSUME_DURATION,
                "disruptor", "single", "task", event.req())
                .record(duration, TimeUnit.MILLISECONDS);
        // 消费成功计数
        MetricsManager.increment(DisruptorMetric.MESSAGES_CONSUMED,
                "disruptor", "single");
    }
}
