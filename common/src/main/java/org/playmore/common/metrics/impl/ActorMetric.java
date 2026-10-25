package org.playmore.common.metrics.impl;

import org.playmore.common.metrics.Metric;

/**
 * Actor 消息处理相关指标名称。
 *
 * @author playmore
 */
public enum ActorMetric implements Metric {
    /** Actor 消息处理耗时（业务层，区别于 Vert.x 内核的 eventbus 指标） */
    MESSAGE_DURATION("actor.message.duration"),
    /** Actor 消息慢处理计数（超过阈值） */
    MESSAGE_SLOW("actor.message.slow"),
    /** EventBus 消费者邮箱溢出被丢弃的消息数（Vert.x 内核静默丢弃，看门狗采样增量） */
    MAILBOX_DISCARDED("actor.mailbox.discarded"),
    /** @Subscribe/@ExternalSubscribe 方法违规返回 Future 被运行期拦截（doc/54 §5.6） */
    SUBSCRIBE_INVALID_ASYNC_RETURN("actor.subscribe.invalid.async.return");

    private final String name;

    ActorMetric(String name) {
        this.name = name;
    }

    @Override
    public String toString() {
        return name;
    }
}
