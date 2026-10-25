package org.playmore.account.component;

import com.google.inject.Inject;
import lombok.extern.log4j.Log4j2;
import org.playmore.account.service.HotfixReconciler;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.config.AppConfig;
import org.playmore.hotfix.api.HotfixEngine;

/**
 * account 自身补丁两阶段重放。
 * <p>
 * <ul>
 *   <li><b>早装</b>（本组件 start）：Mongo + Agent 已就绪，对 ACTIVE 补丁走 retransform
 *       （transformer 常驻，未加载类首次加载时自动生效）</li>
 *   <li><b>晚装</b>：子类降级依赖 AppContext / ExternalEventManager，由
 *       {@link #replaySubclassPhase()} 在 postStartHook 调用</li>
 * </ul>
 * 配置：{@code hotfix.replay.enabled}（默认 true）。
 *
 * @author playmore
 */
@Log4j2
public class HotfixReplayComponent implements ComponentLifecycle {

    private final HotfixReconciler reconciler;

    @Inject
    public HotfixReplayComponent(HotfixReconciler reconciler) {
        this.reconciler = reconciler;
    }

    @Override
    public String name() {
        return "hotfix-replay";
    }

    @Override
    public void start() {
        if (!AppConfig.getBoolean("hotfix.replay.enabled", true)) {
            log.info("[start] account 补丁重放已关闭");
            return;
        }
        if (!HotfixEngine.available()) {
            log.info("[start] HotfixAgent 未加载，跳过 account 补丁早装");
            return;
        }
        try {
            // 早装：尝试全部；结构变更类失败留给晚装
            reconciler.replayLocal(false);
            log.info("[start] account 补丁早装完成, buildId={}", HotfixEngine.buildId());
        } catch (Exception e) {
            log.error("[start] account 补丁早装异常（fail-open）", e);
        }
    }

    /**
     * 晚装阶段：子类降级类补丁（须在 AppContext / ExternalEventManager 就绪后调用）。
     * 由 AccountBootstrap postStartHook 触发。
     */
    public void replaySubclassPhase() {
        if (!AppConfig.getBoolean("hotfix.replay.enabled", true) || !HotfixEngine.available()) {
            return;
        }
        try {
            reconciler.replayLocal(true);
            log.info("account 补丁晚装（子类降级）完成");
        } catch (Exception e) {
            log.error("account 补丁晚装异常（fail-open）", e);
        }
    }

    @Override
    public void stop() {
        // no-op
    }
}
