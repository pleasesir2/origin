package org.playmore.api.server;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import io.vertx.core.Vertx;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.util.VertxHolder;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;


/**
 * 优雅停服管理器
 * <p>
 * 统一管理所有服务（Game / Gateway / Chat / Account）的停服顺序，保证：
 * <ol>
 *   <li>Phase 1: 执行 preShutdownHook（停服最开头的通知回调）</li>
 *   <li>Phase 2: 执行自定义停服前回调（如网关下线广播通知等）</li>
 *   <li>Phase 2.5: 执行组件停止前回调（如全量玩家存档，此时 EventBus 和 DB 组件仍在工作）</li>
 *   <li>Phase 3: 按组件启动顺序的<b>逆序</b>停止所有 ComponentLifecycle（beforeStop → stop）</li>
 *   <li>Phase 4: 关闭 Vert.x 实例（离开集群、释放资源）</li>
 * </ol>
 * <p>
 * 使用方式：
 * <pre>
 *   GracefulShutdown.builder()
 *       .components(componentManager.getStartedComponents())
 *       .preShutdownHook(() -> notifyClusterOffline())
 *       .beforeStopCallback(() -> GatewayShutdownNotifier.notifyGatewayOffline())
 *       .build()
 *       .registerShutdownHook();
 * </pre>
 *
 * @author zhangpeng
 */
public class GracefulShutdown {

    private static final Logger log = LogManager.getLogger(GracefulShutdown.class);

    /**
     * 所有 ComponentLifecycle 组件（按启动顺序排列，停服时逆序执行）
     */
    private final List<ComponentLifecycle> components;

    /**
     * 停服最开头执行的回调（如通知集群本节点即将下线）
     */
    private final Runnable preShutdownHook;

    /**
     * 停服前回调（在 preShutdownHook 之后、stop 组件之前执行）
     * 适用于网关下线广播等场景
     */
    private final Runnable beforeStopCallback;

    /**
     * 组件停止前回调（在 beforeStopCallback 之后、stop 组件之前执行）
     * <p>
     * 适用于全量玩家存档等场景：此时 EventBus 和 DB 组件仍在工作，
     * 可以安全地通过 EventBus 广播存档事件给所有 PlayerActor。
     */
    private final Runnable beforeComponentStopCallback;

    /**
     * 服务名称（用于日志标识）
     */
    private final String serverName;

    /**
     * 停服超时时间（秒）
     */
    private final int shutdownTimeoutSeconds;

    /**
     * 防止重复执行停服
     */
    private final AtomicBoolean shutdownStarted = new AtomicBoolean(false);

    private GracefulShutdown(String serverName,
                             List<ComponentLifecycle> components,
                             Runnable preShutdownHook,
                             Runnable beforeStopCallback,
                             Runnable beforeComponentStopCallback,
                             int shutdownTimeoutSeconds) {
        this.serverName = serverName;
        this.components = components != null ? components : Collections.emptyList();
        this.preShutdownHook = preShutdownHook;
        this.beforeStopCallback = beforeStopCallback;
        this.beforeComponentStopCallback = beforeComponentStopCallback;
        this.shutdownTimeoutSeconds = shutdownTimeoutSeconds;
    }

    /**
     * 注册 JVM shutdown hook
     * <p>
     * JVM shutdown hook 中按严格顺序执行停服：
     * <ol>
     *   <li>执行 preShutdownHook</li>
     *   <li>执行 beforeStopCallback</li>
     *   <li>执行 beforeComponentStopCallback</li>
     *   <li>停止所有 ComponentLifecycle</li>
     *   <li>关闭 Vert.x</li>
     * </ol>
     */
    public void registerShutdownHook() {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (!shutdownStarted.compareAndSet(false, true)) {
                log.info("[{}] 停服已在进行中，跳过重复执行", serverName);
                return;
            }

            log.info("*******************************[{}] 开始优雅停服*******************************", serverName);

            try {
                // Phase 1: 执行停服最开头回调（如通知集群本节点即将下线）
                phasePreShutdownHook();

                // Phase 2: 执行停服前回调（如网关下线广播通知）
                phaseBeforeStopCallback();

                // Phase 2.5: 执行组件停止前回调（如全量玩家存档）
                phaseBeforeComponentStopCallback();

                // Phase 3: 停止所有 ComponentLifecycle
                phaseStopComponents();

                // Phase 4: 关闭 Vert.x（离开集群、释放资源）
                phaseCloseVertx();

            } catch (Exception e) {
                log.error("[{}] 优雅停服过程中发生异常: {}", serverName, e);
            }

            log.info("*******************************[{}] 停服完成*******************************", serverName);
        }, serverName + "-shutdown-hook"));
    }

    /**
     * Phase 1: 执行停服最开头回调
     * <p>
     * 此时所有组件仍在运行，可用于通知其他服务本节点即将下线。
     */
    private void phasePreShutdownHook() {
        if (preShutdownHook == null) {
            return;
        }

        log.info("[{}] Phase 1: 执行 preShutdownHook...", serverName);
        try {
            preShutdownHook.run();
        } catch (Exception e) {
            log.error("[{}] Phase 1: preShutdownHook 执行异常: {}", serverName, e);
        }
        log.info("[{}] Phase 1: preShutdownHook 完成", serverName);
    }

    /**
     * Phase 2: 执行停服前回调
     * <p>
     * 此时 EventBus 仍在工作，可以用来发送下线通知等出站消息。
     */
    private void phaseBeforeStopCallback() {
        if (beforeStopCallback == null) {
            return;
        }

        log.info("[{}] Phase 2: 执行停服前回调...", serverName);
        try {
            beforeStopCallback.run();
            // 给异步消息一点时间发出去
            Thread.sleep(500);
        } catch (Exception e) {
            log.error("[{}] Phase 2: 停服前回调执行异常: {}", serverName, e);
        }
        log.info("[{}] Phase 2: 停服前回调完成", serverName);
    }

    /**
     * Phase 2.5: 执行组件停止前回调
     * <p>
     * 此时 EventBus 和所有 ComponentLifecycle 仍在工作，
     * 可以安全地通过 EventBus 发送存档事件给所有 PlayerActor。
     * <p>
     * 典型用途：停服前全量玩家 ACK 存档。
     * 回调内部通过 CountDownLatch 等待所有 ACK，不再需要外部硬等待。
     */
    private void phaseBeforeComponentStopCallback() {
        if (beforeComponentStopCallback == null) {
            return;
        }

        log.info("[{}] Phase 2.5: 执行组件停止前回调（ACK 存档）...", serverName);
        try {
            beforeComponentStopCallback.run();
            // 不再硬等待，回调内部已通过 CountDownLatch 等待所有 ACK
        } catch (Exception e) {
            log.error("[{}] Phase 2.5: 组件停止前回调执行异常: {}", serverName, e);
        }
        log.info("[{}] Phase 2.5: 组件停止前回调完成", serverName);
    }

    /**
     * Phase 3: 停止所有 ComponentLifecycle
     * <p>
     * 按组件启动顺序的<b>逆序</b>依次调用 beforeStop → stop。
     */
    private void phaseStopComponents() {
        if (components == null || components.isEmpty()) {
            log.info("[{}] Phase 3: 无 ComponentLifecycle 组件需要停止", serverName);
            return;
        }

        log.info("[{}] Phase 3: 开始按启动顺序的逆序停止 {} 个 ComponentLifecycle 组件...", serverName, components.size());

        // 逆序停止（不影响原列表）
        List<ComponentLifecycle> reversed = new ArrayList<>(components);
        Collections.reverse(reversed);

        for (ComponentLifecycle component : reversed) {
            try {
                log.info("[{}] 正在停止组件: {}", serverName, component.name());
                component.beforeStop();
                component.stop();
                log.info("[{}] 组件已停止: {}", serverName, component.name());
            } catch (Exception e) {
                log.error("[{}] 停止组件异常: {}, 错误: {}", serverName, component.name(), e);
            }
        }

        log.info("[{}] Phase 3: 所有 ComponentLifecycle 组件已停止", serverName);
    }

    /**
     * Phase 4: 关闭 Vert.x 实例
     * <p>
     * 关闭 EventBus、离开集群、释放所有资源。
     * 其他集群节点会通过 Infinispan/JGroups 的 nodeLeft 事件感知到本节点离开。
     */
    private void phaseCloseVertx() {
        Vertx vertx = VertxHolder.vertx;
        if (vertx == null) {
            log.info("[{}] Phase 4: Vert.x 实例为空，跳过关闭", serverName);
            return;
        }

        log.info("[{}] Phase 4: 开始关闭 Vert.x...", serverName);

        CountDownLatch latch = new CountDownLatch(1);
        vertx.close().onComplete(ar -> {
            if (ar.succeeded()) {
                log.info("[{}] Vert.x 集群节点已优雅关闭", serverName);
            } else {
                log.error("[{}] Vert.x 关闭异常: {}", serverName, ar.cause());
            }
            latch.countDown();
        });

        try {
            if (!latch.await(shutdownTimeoutSeconds, TimeUnit.SECONDS)) {
                log.warn("[{}] Phase 4: Vert.x 关闭超时（{}s）", serverName, shutdownTimeoutSeconds);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("[{}] Phase 4: Vert.x 关闭被中断", serverName);
        }
    }

    /**
     * 构建器
     */
    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String serverName = "Server";
        private List<ComponentLifecycle> components;
        private Runnable preShutdownHook;
        private Runnable beforeStopCallback;
        private Runnable beforeComponentStopCallback;
        private int shutdownTimeoutSeconds = 15;

        public Builder serverName(String serverName) {
            this.serverName = serverName;
            return this;
        }

        /**
         * 传入按启动顺序排列的组件列表（停服时会自动逆序）
         */
        public Builder components(List<ComponentLifecycle> components) {
            this.components = components;
            return this;
        }

        public Builder preShutdownHook(Runnable hook) {
            this.preShutdownHook = hook;
            return this;
        }

        public Builder beforeStopCallback(Runnable callback) {
            this.beforeStopCallback = callback;
            return this;
        }

        public Builder beforeComponentStopCallback(Runnable callback) {
            this.beforeComponentStopCallback = callback;
            return this;
        }

        public Builder shutdownTimeoutSeconds(int seconds) {
            this.shutdownTimeoutSeconds = seconds;
            return this;
        }

        public GracefulShutdown build() {
            return new GracefulShutdown(serverName, components,
                    preShutdownHook, beforeStopCallback, beforeComponentStopCallback, shutdownTimeoutSeconds);
        }
    }
}
