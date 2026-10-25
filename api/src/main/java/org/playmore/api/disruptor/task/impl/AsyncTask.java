package org.playmore.api.disruptor.task.impl;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.ThreadContext;
import org.playmore.api.disruptor.task.BaseTask;
import org.playmore.common.util.ExceptionUtil;
import org.playmore.common.util.MdcUtil;

/**
 * @ClassName AsyncTask
 * @Description: 类描述
 * @Author: Administrator
 * @CreateDate: 2025/7/31 22:43
 * @UpdateUser: 更新人
 * @UpdateDate: 2025/7/31 22:43
 * @UpdateRemark: 更新的信息
 * @Version: 1.0
 */
public abstract class AsyncTask extends BaseTask {

    private static final Logger log = LogManager.getLogger(AsyncTask.class);

    public AsyncTask() {
        super();
    }

    public AsyncTask(long startTime) {
        super(startTime);
    }

    @Override
    protected void actionBefore(Object... args) {
        log.info(getReq());
    }

    @Override
    protected void handleInvokeThrowable(Throwable t) {
        ExceptionUtil.analysisThrowable(getClass(), t);
    }

    @Override
    protected void onCompletion() {
        log.info("{} {}", getReq(), ThreadContext.get(MdcUtil.TRACE_ID));
    }

}
