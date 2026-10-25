package org.playmore.api.handler.abs;


import org.playmore.api.handler.BaseRpcHandler;
import org.playmore.common.util.ExceptionUtil;

/**
 * 无返回值 Handler 基类
 *
 * @author zhangpeng
 */
public abstract class BaseVoidHandler extends BaseRpcHandler {
    @Override
    protected void handleInvokeThrowable(Throwable t) {
        ExceptionUtil.analysisThrowable(getClass(), t);
    }

    @Override
    protected void onCompletion() {
        // do nothing
    }
}
