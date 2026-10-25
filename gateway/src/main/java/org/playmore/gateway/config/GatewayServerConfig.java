package org.playmore.gateway.config;

import lombok.Getter;
import org.playmore.common.config.AppConfig;

import java.util.Objects;

/**
 * 网关服务器配置（使用 AppConfig 替代 Spring @Value）
 *
 * @author Administrator
 */
@Getter
public class GatewayServerConfig {
    private final String environment;
    private final int port;
    private final boolean sslEnable;
    private final String sslPath;
    private final String certificateFile;
    private final String privateKeyFile;

    public GatewayServerConfig() {
        this.environment = AppConfig.getString("environment", "dev");
        this.port = AppConfig.getInt("gateway.port");
        this.sslEnable = AppConfig.getBoolean("gateway.ssl.enabled", false);
        this.sslPath = AppConfig.getString("gateway.ssl.path", "");
        this.certificateFile = AppConfig.getString("gateway.ssl.certificate.chain.file", "");
        this.privateKeyFile = AppConfig.getString("gateway.ssl.private.key.file", "");
    }

    /**
     * 是否是线上环境
     *
     * @return true 线上环境
     */
    public boolean isReleaseEnv() {
        return Objects.nonNull(environment) && "release".equalsIgnoreCase(environment);
    }
}
