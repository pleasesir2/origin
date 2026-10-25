package org.playmore.common.metrics.impl;

import org.playmore.common.metrics.Metric;

/**
 * 玩家相关指标名称。
 *
 * @author playmore
 */
public enum PlayerMetric implements Metric {
    /** 在线玩家数量 */
    ONLINE_COUNT("player.online.count"),
    /** 玩家预热结果统计 */
    PRELOAD_RESULT("player.preload.result"),
    /** 停服存档尝试总次数 */
    SHUTDOWN_SAVE_ATTEMPT("shutdown.save.attempt"),
    /** 停服存档重试次数 */
    SHUTDOWN_SAVE_RETRY_ATTEMPT("shutdown.save.retry.attempt"),
    /** 停服存档最终结果 */
    SHUTDOWN_SAVE_RESULT("shutdown.save.result"),
    /** 停服存档部分超时失败（有超时即 +1，计数不进 tag） */
    SHUTDOWN_SAVE_PARTIAL_FAILURE("shutdown.save.partial_failure"),
    /** 预热玩家条数（tag: result=success|failed，有界） */
    PRELOAD_PLAYERS("player.preload.players"),
    /** 旧连接断线被忽略 */
    DISCONNECT_STALE("player.disconnect.stale"),
    /** 即时存档成功 */
    SAVE_NOW_SUCCESS("player.save.now.success"),
    /** 即时存档失败（Mongo 未确认） */
    SAVE_NOW_FAIL("player.save.now.fail"),
    /** 即时存档耗时 */
    SAVE_NOW_DURATION("player.save.now.duration"),
    /** 登录因在线上限 / 排队 / 停服被拒绝（tag: reason=full|queue|timeout|stopping） */
    LOGIN_REJECTED("player.login.rejected"),
    /** 登录排队长度（gauge） */
    LOGIN_QUEUED("player.login.queued"),
    /** 待回放写回 Mongo 成功 */
    BACKUP_REPLAY_SUCCESS("player.backup.replay.success"),
    /** 待回放写回失败（标记保留，稍后重试） */
    BACKUP_REPLAY_FAIL("player.backup.replay.fail"),
    /**
     * 待回放守卫命中 0 行（标记保留）。
     * 告警条件：出现即告警。版本或 epoch 守卫没打中文档，增量没有写回。
     */
    BACKUP_REPLAY_GUARD_MISS("player.backup.replay.guard_miss"),
    /** 尚未写回 Mongo 的待回放条数（gauge） */
    BACKUP_PENDING("player.backup.pending");

    private final String name;

    PlayerMetric(String name) {
        this.name = name;
    }

    @Override
    public String toString() {
        return name;
    }
}
