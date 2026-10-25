package org.playmore.api.config;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;


/**
 * 应用启动事件监听器（已移除 Spring ApplicationListener 依赖）
 * <p>
 * 在 Guice 环境下不再需要 Spring 事件机制，
 * 由各模块 Bootstrap 主动调用即可。
 * </p>
 *
 * @author Administrator
 */
public class ExportServiceListener {

    private static final Logger log = LogManager.getLogger(ExportServiceListener.class);


    /**
     * 手动触发启动完成事件
     */
    public void onStarted() {
        try {
            log.info("[start] ----------Vert.x 集群 EventBus 服务就绪---------");
        } catch (Exception ex) {
            log.error(ex);
            System.exit(1);
        }
    }
}
