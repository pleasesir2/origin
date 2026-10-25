package org.playmore.api.disruptor.handler;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import com.lmax.disruptor.ExceptionHandler;
import org.playmore.api.disruptor.task.BaseTask;
import org.playmore.common.util.ExceptionUtil;

/**
 * @ClassName EventErrorHandler
 * @Description: 类描述
 * @Author: Administrator
 * @CreateDate: 2025/8/12 23:33
 * @UpdateUser: 更新人
 * @UpdateDate: 2025/8/12 23:33
 * @UpdateRemark: 更新的信息
 * @Version: 1.0
 */
public class EventErrorHandler implements ExceptionHandler<TaskEventBuffer> {

    private static final Logger log = LogManager.getLogger(EventErrorHandler.class);

    private static class InstanceHolder {
        private static final EventErrorHandler INSTANCE = new EventErrorHandler();
    }

    public static EventErrorHandler getInstance() {
        return InstanceHolder.INSTANCE;
    }


    /**
     * 处理事件异常
     *
     * @param e     异常
     * @param event 当前事件
     */
    public static void handleException(Throwable e, TaskEventBuffer event) {
        try {
            BaseTask command = event.task();
            ExceptionUtil.analysisThrowable(command.getClass(), e);
        } catch (Exception ex) {
            log.error(ex);
        }
    }

    @Override
    public void handleEventException(Throwable ex, long sequence, TaskEventBuffer event) {
        EventErrorHandler.handleException(ex, event);
    }

    @Override
    public void handleOnStartException(Throwable ex) {
        log.error("handleOnStartException ex: {}", ex);
    }

    @Override
    public void handleOnShutdownException(Throwable ex) {
        log.error("handleOnShutdownException ex: {}", ex);
    }
}
