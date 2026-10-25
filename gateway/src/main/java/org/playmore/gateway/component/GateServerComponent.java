package org.playmore.gateway.component;

import lombok.Getter;
import lombok.extern.log4j.Log4j2;
import org.playmore.common.component.AutoBind;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.config.AppConfig;
import org.playmore.common.util.Environment;

/**
 * 网关服务组件（使用 AppConfig 替代 Spring @Value）
 * <p>
 * 已从 Netty 迁移到 Vert.x WebSocket Server。
 *
 * @author Administrator
 */
@Log4j2
@AutoBind
public class GateServerComponent implements ComponentLifecycle {

    private final String serverName;
    @Getter
    private final int port;
    @Getter
    private final int gatewayId;
    @Getter
    private final String environment;
    @Getter
    private final int checkConnectInterval;

    /**
     * Vert.x WebSocket 网络组件（替代 Netty 实现）
     */
    @Getter
    private GateNetComponent gatewayNettyServer;

    public GateServerComponent() {
        this.serverName = AppConfig.getString("application.name", "");
        this.port = AppConfig.getInt("gateway.port");
        this.gatewayId = AppConfig.getInt("gateway.provider.id");
        this.environment = AppConfig.getString("environment", "");
        this.checkConnectInterval = AppConfig.getInt("check.connect.second.interval");
    }

    @Override
    public String name() {
        return serverName + "-" + gatewayId;
    }

    @Override
    public void start() {
        try {
            startNetServer();
        } catch (Exception e) {
            log.error("网关启动失败!!!{}", e);
            System.exit(1);
        }
    }

    public void startNetServer() throws Exception {
        gatewayNettyServer = new GateNetComponent(port);
        // Vert.x WebSocket 非阻塞启动，不再需要单独线程
        gatewayNettyServer.start();
        gatewayNettyServer.afterStart();
    }

    @Override
    public void stop() {
        gatewayNettyServer.stop();
    }

    public boolean isRelease() {
        return Environment.isRelease(environment);
    }
}
