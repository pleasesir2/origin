package org.playmore.game.domain.db.dao;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import lombok.Data;
import org.playmore.common.config.AppConfig;
import org.playmore.common.util.CheckNull;

import java.util.Date;
import java.util.List;
import java.util.Objects;

/**
 * 服务器配置（使用 AppConfig 替代 Spring @Value / @ConfigurationProperties）
 *
 * @author Administrator
 */
@Data
public class ServerConfig {

    private static final Logger log = LogManager.getLogger(ServerConfig.class);

    private int globalEventGroupNum;
    private int globalEventBufferSize;
    private int playerEventGroupNum;
    private int playerEventBufferSize;
    private int asyncMessageEventThreadNum;
    private int kafkaRingBufferSize;
    private int kafkaRingBufferConsumerSize;
    private int serverId;
    private String environment = "test";
    private int rpcPort;
    private String applicationName;
    private List<Integer> slaveServerIdList;
    private Date openTime;
    /**
     * gm开关
     */
    private boolean gmFlag;
    /**
     * 禁止创角
     */
    private byte forbidCreateRole;

    /**
     * 从配置文件加载（替代 Spring @ConfigurationProperties 和 @Value）
     */
    public void loadFromConfig() {
        if (AppConfig.hasPath("treasure.event.group.globalEventGroupNum")) {
            this.globalEventGroupNum = AppConfig.getInt("treasure.event.group.globalEventGroupNum");
        }
        if (AppConfig.hasPath("treasure.event.group.globalEventBufferSize")) {
            this.globalEventBufferSize = AppConfig.getInt("treasure.event.group.globalEventBufferSize");
        }
        if (AppConfig.hasPath("treasure.event.group.playerEventGroupNum")) {
            this.playerEventGroupNum = AppConfig.getInt("treasure.event.group.playerEventGroupNum");
        }
        if (AppConfig.hasPath("treasure.event.group.playerEventBufferSize")) {
            this.playerEventBufferSize = AppConfig.getInt("treasure.event.group.playerEventBufferSize");
        }
        if (AppConfig.hasPath("treasure.event.group.asyncMessageEventThreadNum")) {
            this.asyncMessageEventThreadNum = AppConfig.getInt("treasure.event.group.asyncMessageEventThreadNum");
        }
        if (AppConfig.hasPath("treasure.event.group.kafkaRingBufferSize")) {
            this.kafkaRingBufferSize = AppConfig.getInt("treasure.event.group.kafkaRingBufferSize");
        }
        if (AppConfig.hasPath("treasure.event.group.kafkaRingBufferConsumerSize")) {
            this.kafkaRingBufferConsumerSize = AppConfig.getInt("treasure.event.group.kafkaRingBufferConsumerSize");
        }
        this.serverId = AppConfig.getInt("treasure.game.server.id");
        this.environment = AppConfig.getString("environment", "test");
        this.applicationName = AppConfig.getString("application.name", "");
        this.gmFlag = AppConfig.getBoolean("gmFlag", false);
    }

    public void init() {
        if (openTime == null) {
            throw new IllegalStateException("服务器未在账号服配置, 当前服务器ID: " + serverId);
        }
    }

    /**
     * 是否是线上环境
     *
     * @return true 线上环境
     */
    public boolean isReleaseEnv() {
        return Objects.nonNull(environment) && "release".equalsIgnoreCase(environment);
    }

    public synchronized void setSlaveServerIdList(List<Integer> serverIdList) {
        if (CheckNull.isEmpty(serverIdList)) {
            return;
        }
        if (slaveServerIdList != null) {
            log.error("从服信息已经初始化过了, cur: {}", slaveServerIdList);
        }

        slaveServerIdList = serverIdList;
    }

    public boolean isForbidCreateRole() {
        return forbidCreateRole == 1;
    }
}
