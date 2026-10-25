package org.playmore.gateway.component;

import org.playmore.api.disruptor.TaskDisruptor;
import org.playmore.api.disruptor.task.BaseTask;
import org.playmore.common.component.AutoBind;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.util.JvmUtil;

import java.util.concurrent.atomic.AtomicBoolean;


/**
 * 网关执行器组件
 * <p>
 * 仅保留 noOrderDisruptor 用于执行 ConfirmWork（涉及 RSA 加解密等 CPU 密集型计算），
 * 避免阻塞 Netty EventLoop 和 Vert.x EventBus。
 * <p>
 * 普通消息转发已改为直接通过 EventBus 发送，不再经过 Disruptor 中转。
 *
 * @author Administrator
 */
@AutoBind
public class GateExecutorComponent implements ComponentLifecycle {

    private TaskDisruptor noOrderDisruptor;

    /**
     * 发布无序任务（用于 ConfirmWork 等 CPU 密集型任务）。
     * <p>
     * 调用点位于 Vert.x EventLoop（WebSocket 帧回调）上，因此这里<b>不能</b>用阻塞的
     * {@code publish}：环满时它会自旋等待，把该 EventLoop 上所有连接一起挂死。
     * 改为非阻塞投递，环满时返回 false 交由调用方快速拒绝（关连接让客户端重连），
     * 把过载影响限制在单条连接上。
     *
     * @return true 投递成功；false 表示握手队列已满（过载）
     */
    public boolean publishNoOrderReceiveTask(BaseTask task) {
        return noOrderDisruptor.tryPublishNext(task);
    }

    @Override
    public String name() {
        return "gateway-executor";
    }

    @Override
    public void start() {
        // AtomicBoolean 语义：true=未初始化完成或正在停止。
        // 初始必须为 false 表示「已启动可消费」，否则 TaskWorkHandler 永远丢弃所有任务，
        // 客户端 confirm 包被静默吃掉，5s 后被网关以「未发送确认消息」踢掉。
        noOrderDisruptor = new TaskDisruptor("confirm", 65536,
                TaskDisruptor.newWaitStrategy(), new AtomicBoolean(false), JvmUtil.CPU_NUM, -1);
    }

    @Override
    public void afterStart() {
        noOrderDisruptor.start();
    }

    @Override
    public void stop() {
        // 先标记 stopping，让 worker 不再消费新事件，再 halt 线程
        noOrderDisruptor.getStatus().set(true);
        noOrderDisruptor.stop();
    }
}
