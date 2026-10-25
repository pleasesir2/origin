package org.playmore.api.listener;

import java.io.Serial;

/**
 * 应用启动事件（已移除 Spring ApplicationEvent 依赖）
 * <p>
 * 在 Guice 环境下不再需要 Spring 事件机制，保留类以兼容引用。
 * </p>
 *
 * @author Administrator
 */
public class AppStartedEvent {
    @Serial
    private static final long serialVersionUID = 9036962395005093020L;

    private final Object source;

    public AppStartedEvent(Object source) {
        this.source = source;
    }

    public Object getSource() {
        return source;
    }
}
