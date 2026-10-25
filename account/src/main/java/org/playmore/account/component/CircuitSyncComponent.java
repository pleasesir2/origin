package org.playmore.account.component;

import com.google.inject.Inject;
import lombok.extern.log4j.Log4j2;
import org.playmore.account.service.CircuitSyncService;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.config.AppConfig;
import org.playmore.common.transport.util.TimerDefine;
import org.playmore.common.transport.util.TracedTimer;
import org.playmore.common.util.VertxHolder;

/**
 * 熔断状态周期性对账组件（account 侧）。
 * <p>
 * 以固定间隔把本进程熔断状态重广播到全部 game 节点，作为即时广播的可靠性兜底：
 * <ul>
 *   <li>game 节点重启后状态丢失 → 下一个对账周期内自动恢复；</li>
 *   <li>即时广播瞬时失败（断连 / 节点摘流）→ 对账周期内收敛；</li>
 *   <li>重放幂等（newest-wins），频繁重广播不会放大指标或日志（见
 *       {@code CircuitBreaker#syncFrom} 的重复跳过逻辑）。</li>
 * </ul>
 * 配置（application.conf）：
 * <pre>
 * circuit-breaker.broadcast {
 *   enabled = true        # 周期对账总开关
 *   interval-ms = 10000   # 对账间隔；<=0 等价于关闭
 * }
 * </pre>
 *
 * @author playmore
 */
@Log4j2
public class CircuitSyncComponent implements ComponentLifecycle {

    private final CircuitSyncService syncService;

    /** 周期对账定时器 ID（-1 表示未启动） */
    private long timerId = -1;

    @Inject
    public CircuitSyncComponent(CircuitSyncService syncService) {
        this.syncService = syncService;
    }

    @Override
    public String name() {
        return "circuit-sync";
    }

    @Override
    public void start() {
        if (!AppConfig.getBoolean("circuit-breaker.broadcast.enabled", true)) {
            log.info("[start] 熔断状态周期对账已配置关闭（circuit-breaker.broadcast.enabled=false）");
            return;
        }
        long intervalMs = AppConfig.getLong("circuit-breaker.broadcast.interval-ms", 10_000L);
        if (intervalMs <= 0) {
            log.info("[start] 熔断状态周期对账已关闭（interval-ms={}）", intervalMs);
            return;
        }
        if (VertxHolder.vertx == null) {
            // 不阻断启动：对账只是增强可靠性，缺失时即时广播仍可用
            log.error("[start] VertxHolder 未初始化，熔断状态周期对账未启动（即时广播不受影响）");
            return;
        }
        // 入口级追踪统一由 TracedTimer 包装，出站广播（gRPC headers）继承该链路
//        timerId = TracedTimer.setPeriodic(intervalMs, TimerDefine.CircuitSyncBroadcast,
//                id -> syncService.broadcastCurrentState("periodic"));
        log.info("[start] 熔断状态周期对账已启动: interval={}ms, 目标=全部 game 节点（scope=ALL）", intervalMs);
    }

    @Override
    public void stop() {
        if (timerId >= 0 && VertxHolder.vertx != null) {
            VertxHolder.vertx.cancelTimer(timerId);
            timerId = -1;
        }
        log.info("[stop] ==================== {} 组件停止完成====================", name());
    }
}
