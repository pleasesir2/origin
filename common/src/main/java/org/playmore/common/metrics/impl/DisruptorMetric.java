package org.playmore.common.metrics.impl;

import org.playmore.common.metrics.Metric;

/**
 * Disruptor 消息环相关指标名称。
 *
 * @author playmore
 */
public enum DisruptorMetric implements Metric {
    /** Disruptor RingBuffer 剩余容量 */
    REMAINING_CAPACITY("disruptor.ringbuffer.remaining.capacity"),
    /** Disruptor 消息发布计数 */
    MESSAGES_PUBLISHED("disruptor.messages.published"),
    /** Disruptor 消息消费计数 */
    MESSAGES_CONSUMED("disruptor.messages.consumed"),
    /** Disruptor 任务消费耗时 */
    CONSUME_DURATION("disruptor.consume.duration"),
    /** Disruptor 消费异常计数 */
    CONSUME_ERRORS("disruptor.consume.errors"),
    /** Disruptor 有序队列积压量 */
    QUEUE_BACKLOG("disruptor.queue.backlog"),
    PUBLISH_REJECTED("disruptor.publish.rejected");

    private final String name;

    DisruptorMetric(String name) {
        this.name = name;
    }

    @Override
    public String toString() {
        return name;
    }
}
