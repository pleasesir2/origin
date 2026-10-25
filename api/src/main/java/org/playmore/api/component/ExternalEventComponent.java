package org.playmore.api.component;

import com.google.inject.Inject;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.verticle.manager.ExternalEventManager;
import org.playmore.common.component.AutoBind;
import org.playmore.common.component.ComponentLifecycle;

/**
 * ExternalEventManager 组件化包装
 * <p>
 * 将 ExternalEventManager 的初始化纳入 ComponentLifecycle 统一管理。
 * 负责 GM 命令注册、外部事件消费者初始化等。
 *
 * @author zhangpeng
 */
@Log4j2
@AutoBind
public class ExternalEventComponent implements ComponentLifecycle {

    private final ExternalEventManager externalEventManager;

    @Inject
    public ExternalEventComponent(ExternalEventManager externalEventManager) {
        this.externalEventManager = externalEventManager;
    }

    @Override
    public String name() {
        return "external-event";
    }

    @Override
    public void start() {
        externalEventManager.init();
        log.info("[start] ==================== {} 组件启动完成====================", name());
    }

    @Override
    public void stop() {
        log.info("[stop] ==================== {} 组件停止完成====================", name());
    }
}
