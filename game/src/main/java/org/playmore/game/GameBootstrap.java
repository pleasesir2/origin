package org.playmore.game;

import lombok.extern.log4j.Log4j2;
import org.playmore.api.server.ServerBootstrap;
import org.playmore.common.config.AppConfig;
import org.playmore.common.util.JvmUtil;
import org.playmore.game.module.GameModule;

/**
 * 游戏服启动类
 * <p>
 * 完全使用公共 {@link ServerBootstrap} 模板：只提供 Module。
 * 所有组件（gRPC 传输层、Net、DataBackup、Groovy、PlayerManager、World、RpcDispatcher 等）
 * 由 {@code components.conf} 驱动。
 *
 * @author zhangpeng
 */
@Log4j2
public class GameBootstrap {

    static void main(String[] args) {
        try {
            // JVM 虚拟线程调度器
            System.setProperty("jdk.virtualThreadScheduler.maxPoolSize",
                    String.valueOf(JvmUtil.CPU_NUM * 8));

            // 提前加载配置（ServerBootstrap.start 内部会再调 init，AppConfig.init 幂等）
            String profile = System.getProperty("profile", "");
            if (profile.isEmpty()) {
                AppConfig.init();
            } else {
                AppConfig.init(profile);
            }
            String serverId = String.valueOf(AppConfig.getInt("treasure.game.server.id", 1));

            new ServerBootstrap("GameServer", new GameModule())
                    .metricsServiceName("game")
                    .metricsInstanceId(serverId)
                    .beforeStopCallback(GameShutdownNotifier::notifyGameOffline)
                    .shutdownTimeoutSeconds((int) (org.playmore.common.wal.WalDurabilityBudget.VERTX_CLOSE_MS / 1000L))
                    .start();
        } catch (Exception ex) {
            log.error("GameBootstrap start error", ex);
            System.exit(1);
        }
    }
}