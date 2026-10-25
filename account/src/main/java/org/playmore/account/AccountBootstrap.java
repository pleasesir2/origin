package org.playmore.account;

import lombok.extern.log4j.Log4j2;
import org.playmore.account.component.HotfixReplayComponent;
import org.playmore.account.module.AccountModule;
import org.playmore.api.config.AppContext;
import org.playmore.api.server.ServerBootstrap;

/**
 * 账号服启动类（Vert.x 本地模式 + MongoDB + Redis + gRPC Consumer）。
 * <p>
 * <b>定位</b>：无状态账号认证服务，可多节点水平扩展。
 * 完全使用公共 {@link ServerBootstrap} 模板：只提供 Module。
 * 所有组件（gRPC 传输层、Mongo、Redis、TokenPoolComponent 等）由 {@code components.conf} 统一管理。
 * <p>
 * postStartHook 触发热更补丁晚装（子类降级类依赖 AppContext / ExternalEventManager 就绪）。
 *
 * @author playmore
 */
@Log4j2
public class AccountBootstrap {

    static void main(String[] args) {
        new ServerBootstrap("AccountServer", new AccountModule())
                .metricsServiceName("account")
                .shutdownTimeoutSeconds(10)
                .postStartHook(injector -> {
                    try {
                        HotfixReplayComponent replay = AppContext.getBean(HotfixReplayComponent.class);
                        replay.replaySubclassPhase();
                    } catch (Exception e) {
                        log.warn("account 热更补丁晚装跳过: {}", e.toString());
                    }
                })
                .start();
    }
}
