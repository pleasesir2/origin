package org.playmore.gateway.config;

/**
 * Spring Boot RunListener 已不再需要（已移除 Spring Boot）
 * <p>
 * ReactorNetty 的配置已迁移到 GatewayBootstrap.main() 中。
 * </p>
 *
 * @author Administrator
 */
public class BeforeContextStartConfig {
    // 已移除 Spring Boot，ReactorNetty 的系统属性设置
    // 已不再需要（不再使用 Spring WebFlux）
}