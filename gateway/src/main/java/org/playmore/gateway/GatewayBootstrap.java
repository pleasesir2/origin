package org.playmore.gateway;

import lombok.extern.log4j.Log4j2;
import org.playmore.common.config.AppConfig;
import org.playmore.api.server.ServerBootstrap;
import org.playmore.gateway.bootstrap.GatewayShutdownNotifier;
import org.playmore.gateway.module.GatewayModule;

/**
 * 网关启动入口
 * <p>
 * 完全使用公共 {@link ServerBootstrap} 模板：只提供 Module + 停机回调。
 * 所有组件（gRPC 传输层、GateServer、Executor 等）由 {@code components.conf} 驱动。
 *
 * @author zhangpeng
 */
@Log4j2
public class GatewayBootstrap {

    static void main(String[] args) {
        try {
            // 先读一次配置拿 gatewayId 用于 metrics 实例标识
            String profile = System.getProperty("profile", "");
            if (profile.isEmpty()) {
                AppConfig.init();
            } else {
                AppConfig.init(profile);
            }
            int gatewayId = AppConfig.getInt("gateway.provider.id", 1);

            new ServerBootstrap("GatewayServer", new GatewayModule())
                    .metricsServiceName("gateway")
                    .metricsInstanceId(String.valueOf(gatewayId))
                    .beforeStopCallback(GatewayShutdownNotifier::notifyGatewayOffline)
                    .shutdownTimeoutSeconds(15)
                    .start();
        } catch (Exception ex) {
            log.error("GatewayBootstrap error", ex);
            System.exit(1);
        }
    }
}