package org.playmore.api.disruptor.thread;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import org.playmore.api.disruptor.OneServerDisruptor;
import org.playmore.common.transport.util.TimerDefine;
import org.playmore.common.transport.util.TracedTimer;
import org.playmore.common.util.VertxHolder;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * 基于 Vert.x Timer 的定时事件调度器
 * <p>
 * 替代原 java.util.Timer 实现，优势：
 * <ul>
 *   <li>零额外线程开销（复用 Vert.x EventLoop）</li>
 *   <li>异常不会导致整个调度器死掉（每次回调独立）</li>
 *   <li>生命周期与 Vert.x 实例绑定，自动管理</li>
 * </ul>
 *
 * @author zhangpeng
 */
public class TimerThread {

    private static final Logger log = LogManager.getLogger(TimerThread.class);

    /**
     * 事件集合（仅在 Vert.x EventLoop 线程中访问，无需加锁）
     */
    private final List<ITimerEvent> events = new ArrayList<>(30);
    /**
     * 主线程（Disruptor）
     */
    private final OneServerDisruptor main;
    /**
     * Vert.x 周期定时器 ID（-1 表示未启动）
     */
    private long timerId = -1;
    /**
     * 调度器名称（用于日志）
     */
    private final String name;

    public TimerThread(OneServerDisruptor main) {
        this.main = main;
        this.name = main.getDisruptorName() + "-Timer";
    }

    public void start() {
        // 入口级追踪统一由 TracedTimer 包装（每次 tick 一条 root trace）
        timerId = TracedTimer.setPeriodic(main.getHeart(), TimerDefine.DisruptorTimer, name, id -> tick());
        log.info("{} 定时调度器启动, 间隔: {}ms", name, main.getHeart());
    }

    /**
     * 每个心跳周期执行一次
     */
    private void tick() {
        try {
            Iterator<ITimerEvent> it = events.iterator();
            while (it.hasNext()) {
                ITimerEvent event = it.next();
                // 检查是否到期
                if (event.remain() <= 0) {
                    if (event.getLoop() > 0) {
                        event.setLoop(event.getLoop() - 1);
                    }
                    // 投递到 Disruptor 消费线程执行
                    main.addCommand(event);
                }
                // loop == 0 表示已完成所有循环，移除
                if (event.getLoop() == 0) {
                    it.remove();
                }
            }
        } catch (Exception e) {
            log.error("{} tick 异常: {}", name, e);
        }
    }

    public void stop(boolean flag) {
        if (timerId != -1) {
            VertxHolder.vertx.cancelTimer(timerId);
            timerId = -1;
        }
        events.clear();
        log.info("{} 定时调度器已停止", name);
    }

    /**
     * 添加定时事件
     * <p>
     * 注意：此方法应在 Vert.x EventLoop 线程或 Disruptor 消费线程中调用。
     * 如果从其他线程调用，需要通过 vertx.runOnContext() 包装。
     *
     * @param event 定时事件
     */
    public void addTimerEvent(ITimerEvent event) {
        events.add(event);
    }

    /**
     * 移除定时事件
     *
     * @param event 定时事件
     */
    public void removeTimerEvent(ITimerEvent event) {
        events.remove(event);
    }
}