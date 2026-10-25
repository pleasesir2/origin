package org.playmore.api.disruptor.handler;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import com.lmax.disruptor.ExceptionHandler;

/**
 * @ClassName ErrorHandler
 * @Description: 类描述
 * @Author: Administrator
 * @CreateDate: 2025/7/31 22:47
 * @UpdateUser: 更新人
 * @UpdateDate: 2025/7/31 22:47
 * @UpdateRemark: 更新的信息
 * @Version: 1.0
 */
public class ErrorHandler<TaskEventBuffer> implements ExceptionHandler<TaskEventBuffer> {

    private static final Logger log = LogManager.getLogger(ErrorHandler.class);

    @Override
    public void handleEventException(Throwable ex, long sequence, TaskEventBuffer event) {
        log.error("{}", ex);
    }

    @Override
    public void handleOnStartException(Throwable ex) {
        log.error("{}", ex);
    }

    @Override
    public void handleOnShutdownException(Throwable ex) {
        log.error("{}", ex);
    }
}
