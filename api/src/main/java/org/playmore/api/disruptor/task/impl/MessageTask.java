package org.playmore.api.disruptor.task.impl;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import org.playmore.api.disruptor.TaskDisruptor;
import org.playmore.api.disruptor.task.BaseTask;

/**
 * @ClassName MessageTask
 * @Description: 类描述
 * @Author: Administrator
 * @CreateDate: 2025/7/31 22:45
 * @UpdateUser: 更新人
 * @UpdateDate: 2025/7/31 22:45
 * @UpdateRemark: 更新的信息
 * @Version: 1.0
 */
public class MessageTask implements Runnable {

    private static final Logger log = LogManager.getLogger(MessageTask.class);


    private final TaskDisruptor disruptor;
    private final BaseTask task;

    public MessageTask(TaskDisruptor disruptor, BaseTask task) {
        this.disruptor = disruptor;
        this.task = task;
    }

    @Override
    public void run() {
        disruptor.publish(task);
        log.info("traceId: {}req: {}, task{}, 抛入消息环成功!", task.getTraceId(), task.getReq(), task.getClass());
    }
}
