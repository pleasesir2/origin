package org.playmore.game.component.backup;

import com.google.inject.Inject;
import lombok.extern.log4j.Log4j2;
import org.playmore.common.component.AutoBind;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.config.AppConfig;
import org.playmore.common.transport.util.TimerDefine;
import org.playmore.common.transport.util.TracedTimer;
import org.playmore.common.util.VertxHolder;
import org.playmore.game.domain.logic.shared.PlayerDataBackupManager;

/**
 * 数据备份组件 —— 管理 MapDB + WAL 备份系统的生命周期
 * <p>
 * 职责：
 * <ul>
 *   <li>启动时初始化 {@link PlayerDataBackupManager}（自动执行 WAL 恢复）</li>
 *   <li>启动定时 tick（Checkpoint + Dump）</li>
 *   <li>停服时确保所有备份数据落盘</li>
 * </ul>
 *
 * @author playmore
 */
@Log4j2
@AutoBind
public class DataBackupComponent implements ComponentLifecycle {

    private final PlayerDataBackupManager backupManager;

    /** 定时 tick 的 timer ID */
    private long tickTimerId = -1;
    /** 待回放重试的 timer ID */
    private long replayTimerId = -1;

    @Inject
    public DataBackupComponent(PlayerDataBackupManager backupManager) {
        this.backupManager = backupManager;
    }

    @Override
    public String name() {
        return "data-backup";
    }

    @Override
    public void start() {
        boolean enabled = AppConfig.getBoolean("backup.enabled", true);
        if (!enabled) {
            log.info("[start] 数据备份功能已禁用，跳过初始化");
            return;
        }

        log.info("[start] 正在初始化数据备份组件...");
        backupManager.init();

        // 注册 Micrometer 监控指标（备份条目数、WAL 写入数、缓冲积压量）
        backupManager.registerMetrics();

        // 启动定时 tick（默认每 60s 执行一次 Checkpoint + Dump 检查）
        // 入口级追踪统一由 TracedTimer 包装（每次 tick 一条 root trace）
        long tickIntervalMs = AppConfig.getLong("backup.tick-interval-ms", 60_000);
        tickTimerId = TracedTimer.setPeriodic(tickIntervalMs, TimerDefine.DataBackupTick, id -> {
            try {
                backupManager.tick();
            } catch (Exception e) {
                log.error("备份 tick 异常: {}", e.getMessage(), e);
            }
        });

        long replayIntervalMs = AppConfig.getLong("backup.replay-interval-ms", 5_000L);
        if (replayIntervalMs < 1L) {
            replayIntervalMs = 5_000L;
        }
        replayTimerId = TracedTimer.setPeriodic(replayIntervalMs, TimerDefine.BackupReplay, id ->
                Thread.startVirtualThread(() -> {
                    try {
                        backupManager.replayAllPending();
                    } catch (Exception e) {
                        log.error("待回放扫描异常: {}", e.getMessage(), e);
                    }
                }));

        log.info("[start] ==================== {} 组件启动完成====================", name());
    }

    @Override
    public void afterStart() {
        boolean enabled = AppConfig.getBoolean("backup.enabled", true);
        if (!enabled) {
            return;
        }

        // 所有组件已启动（包括 gRPC 传输层和 MongoDbActor），此时可以安全地执行数据恢复
        // 检测上次是否宕机，如果是则将 MapDB 备份中的未落盘数据补写回 MongoDB
        log.info("[afterStart] 开始回放未确认增量，然后执行宕机恢复检测...");
        try {
            backupManager.replayAllPending();
            PlayerDataBackupManager.RecoveryResult result = backupManager.detectAndRecover();
            if (result.recoveredCount() > 0) {
                log.warn("[afterStart] 宕机恢复完成，已补写 MongoDB: {}", result);
            } else {
                log.info("[afterStart] 无需宕机恢复");
            }
        } catch (Exception e) {
            log.error("[afterStart] 启动恢复异常: {}", e.getMessage(), e);
        }
    }

    @Override
    public void beforeStop() {
        log.info("[stop] 正在执行最终 Checkpoint...");
        backupManager.checkpointAll();
    }

    @Override
    public void stop() {
        // 取消定时器
        if (tickTimerId != -1) {
            VertxHolder.vertx.cancelTimer(tickTimerId);
            tickTimerId = -1;
        }
        if (replayTimerId != -1) {
            VertxHolder.vertx.cancelTimer(replayTimerId);
            replayTimerId = -1;
        }

        // 关闭备份管理器
        backupManager.shutdown();
        log.info("[stop] ==================== {} 组件停止完成====================", name());
    }
}
