package org.playmore.account.component;

import com.google.inject.Inject;
import lombok.extern.log4j.Log4j2;
import org.playmore.account.service.HotfixReconciler;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.config.AppConfig;
import org.playmore.common.transport.util.TimerDefine;
import org.playmore.common.transport.util.TracedTimer;
import org.playmore.common.util.VertxHolder;

/**
 * 热更补丁对账组件（account 侧）。
 * <p>
 * 启动 etcd watch（节点上线触发增量对账）+ 定时全量对账（默认 60s）。
 * 配置：
 * <pre>
 * hotfix.reconcile {
 *   enabled = true
 *   interval-ms = 60000
 * }
 * </pre>
 *
 * @author playmore
 */
@Log4j2
public class HotfixReconcilerComponent implements ComponentLifecycle {

    private final HotfixReconciler reconciler;
    private long timerId = -1;

    @Inject
    public HotfixReconcilerComponent(HotfixReconciler reconciler) {
        this.reconciler = reconciler;
    }

    @Override
    public String name() {
        return "hotfix-reconciler";
    }

    @Override
    public void start() {
        if (!AppConfig.getBoolean("hotfix.reconcile.enabled", true)) {
            log.info("[start] 热更对账已配置关闭（hotfix.reconcile.enabled=false）");
            return;
        }
        try {
            reconciler.startWatch();
        } catch (Exception e) {
            log.error("[start] 热更对账 etcd watch 启动失败（定时对账仍可用）", e);
        }

        long intervalMs = AppConfig.getLong("hotfix.reconcile.interval-ms", 60_000L);
        if (intervalMs <= 0) {
            log.info("[start] 热更定时对账已关闭（interval-ms={}）", intervalMs);
            return;
        }
        if (VertxHolder.vertx == null) {
            log.error("[start] VertxHolder 未初始化，热更定时对账未启动");
            return;
        }
        timerId = TracedTimer.setPeriodic(intervalMs, TimerDefine.HotfixReconcile,
                id -> {
                    try {
                        reconciler.reconcileAll();
                    } catch (Exception e) {
                        log.warn("热更定时对账异常", e);
                    }
                });
        log.info("[start] 热更对账已启动: interval={}ms（etcd watch + 定时全量）", intervalMs);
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
