package org.playmore.common.component;

/**
 * 组件生命周期接口
 * <p>
 * 组件启停由 {@code components.conf} 配置文件驱动：
 * <ul>
 *   <li>配置中出现的组件才会被启动，实现「可插拔」</li>
 *   <li>配置的书写顺序即启动顺序，停止时按逆序执行</li>
 *   <li>不再需要 order() 方法，也不再需要枚举定义顺序</li>
 * </ul>
 *
 * @author zhangpeng
 */
public interface ComponentLifecycle {

    /**
     * 组件名称（仅用于日志）
     */
    default String name() {
        return getClass().getSimpleName();
    }

    /**
     * 组件启动
     */
    void start() throws Exception;

    /**
     * 组件启动后逻辑（所有组件 start 完成后统一执行）
     */
    default void afterStart() {
    }

    /**
     * 服务就绪后逻辑（所有组件 start + afterStart 完成、服务对外就绪后统一执行，如后台预热）
     */
    default void onReady() {
    }

    /**
     * 组件停止前逻辑
     */
    default void beforeStop() {
    }

    /**
     * 组件停止逻辑
     */
    void stop();
}
