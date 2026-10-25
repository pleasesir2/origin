package org.playmore.api.disruptor.handler;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import com.lmax.disruptor.WorkHandler;
import lombok.Getter;
import org.playmore.api.disruptor.TaskDisruptor;
import org.playmore.api.disruptor.queue.ConcurrentArrayQueue;
import org.playmore.api.disruptor.task.BaseTask;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.DisruptorMetric;
import org.playmore.common.util.ExceptionUtil;
import org.playmore.common.util.NumberUtil;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * @ClassName TaskWorkHandler
 * @Description: 类描述
 * @Author: Administrator
 * @CreateDate: 2025/7/31 22:48
 * @UpdateUser: 更新人
 * @UpdateDate: 2025/7/31 22:48
 * @UpdateRemark: 更新的信息
 * @Version: 1.0
 */
public class TaskWorkHandler implements WorkHandler<TaskEventBuffer> {

    private static final Logger log = LogManager.getLogger(TaskWorkHandler.class);


    private static final String ASYNC = "async";
    private final AtomicBoolean stopping;
    private final TaskDisruptor taskDisruptor;
    @Getter
    private TaskEventBuffer currentEvent;
    @Getter
    private Thread currentThread;

    public TaskWorkHandler(AtomicBoolean stopping, TaskDisruptor disruptor) {
        this.stopping = stopping;
        taskDisruptor = disruptor;
    }

    @Override
    public void onEvent(TaskEventBuffer event) throws Exception {
        try {
            if (stopping.get()) {
                log.warn("当前服务未初始化完成或服务正在停止, service: {}", event.req());
                return;
            }
            currentEvent = event;
            currentThread = Thread.currentThread();
            event.execute();
            long duration = System.currentTimeMillis() - event.startTime();

            // 监控指标：记录任务消费耗时和计数
            recordConsumeMetrics(event, duration);

            if (duration >= NumberUtil.HALF_OF_HUNDRED) {
                log.warn("taskUnit take more than 50ms, spend times:{}ms, execute service:{}, traceId:{}", duration, event.req(), event.traceId());
            }
        } catch (Throwable t) {
            // 监控指标：记录消费异常
            MetricsManager.increment(DisruptorMetric.CONSUME_ERRORS,
                    "disruptor", taskDisruptor.getDisruptorName(), "task", event.req());
            ExceptionUtil.analysisThrowable(event.task().getClass(), t);
        } finally {
            // 将下一个任务放入消息环中
            ConcurrentArrayQueue<BaseTask> queue = (ConcurrentArrayQueue<BaseTask>) event.task().queue();
            if (Objects.nonNull(queue)) {
                // 移除当前, 获取下一个; 为了保证当前任务执行完后再移除当前任务, 不能先移除
                // 原因: 先移除会出现当前任务执行的线程与刚抛入的任务所执行的线程是两个不同的线程
                BaseTask nextTask = queue.pollAndPeek();

                if (Objects.nonNull(nextTask)) {
                    taskDisruptor.tryPublish(nextTask);
                }
            }

            currentEvent = null;
            currentThread = null;
            event.clear();
        }
    }

    /**
     * 记录消费端监控指标
     */
    private void recordConsumeMetrics(TaskEventBuffer event, long duration) {
        String disruptorName = taskDisruptor.getDisruptorName();
        // 消费耗时分布
        MetricsManager.timer(DisruptorMetric.CONSUME_DURATION,
                "disruptor", disruptorName, "task", event.req())
                .record(duration, TimeUnit.MILLISECONDS);
        // 消费成功计数
        MetricsManager.increment(DisruptorMetric.MESSAGES_CONSUMED,
                "disruptor", disruptorName);
    }
}
