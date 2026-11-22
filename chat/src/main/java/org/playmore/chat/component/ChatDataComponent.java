package org.playmore.chat.component;

import io.vertx.core.json.JsonObject;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.config.AppContext;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.DeployVerticleOptions;
import org.playmore.api.verticle.eventbus.event.impl.ChatEvent;
import org.playmore.chat.channel.ChatCellConfig;
import org.playmore.chat.store.ChatArchiveSwitch;
import org.playmore.chat.verticle.ChatArchiveActor;
import org.playmore.common.component.AutoBind;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.config.AppConfig;
import org.playmore.common.util.VertxHolder;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Chat 归档 Actor 部署组件 —— 部署 {@link ChatArchiveActor}（VIRTUAL_THREAD）。
 * <p>
 * 无状态化（docs/refactor/44 §2.4-改动 4）：原 ChatDataActor（进程内双缓存 +
 * 号段发号 + 环形缓冲）已退役；本组件现部署的是归档 Stream 的消费者。
 * 必须在 {@code RedisManagerComponent} 之后启动（依赖 Redis Stream 消费者组）。
 * <p>
 * 启动期校验（doc/refactor/49 D5/D6）：① cell 数与 Redis 集群指纹一致（防 mid 分裂）；
 * ② 归档开关组合合法性预检（非法组合只告警不阻断 —— 归一逻辑在 {@link ChatArchiveSwitch}）。
 *
 * @author playmore
 */
@Log4j2
@AutoBind
public class ChatDataComponent implements ComponentLifecycle {

    private String deploymentId;

    @Override
    public String name() {
        return "chat-archive";
    }

    @Override
    public void start() {
        // D6：cell 数一致性校验（不一致即 fail-fast，拒绝带病运行）
        ChatCellConfig.verifyOrFailFast(AppContext.getBean(RedisManagerComponent.class));
        AppContext.getBean(org.playmore.chat.owner.ChatCellDirectory.class).start();
        // D5：归档开关组合预检（非法组合提前在启动日志留痕；归一逻辑见 ChatArchiveSwitch）
        boolean master = ChatArchiveSwitch.consumeEnabled();
        boolean produce = AppConfig.getBoolean("chat.archive.produce-enabled", master);
        if (produce) {
            ChatArchiveSwitch.produceEnabled();   // 触发一次非法组合检测告警（若非法）
        }
        log.info("[{}] 归档开关: enabled={}, produceEnabled={}, maxStreamLen={}",
                name(), master, ChatArchiveSwitch.produceEnabled(), ChatArchiveSwitch.maxStreamLen());

        CountDownLatch latch = new CountDownLatch(1);
        VertxHolder.vertx.deployVerticle(ChatArchiveActor.class,
                new DeployVerticleOptions().setInstances(1)).onComplete(ar -> {
                    if (ar.succeeded()) {
                        deploymentId = ar.result();
                        log.info("[{}] ChatArchiveActor 部署成功", name());
                    } else {
                        log.error("[{}] ChatArchiveActor 部署失败", name(), ar.cause());
                    }
                    latch.countDown();
                });
        try {
            if (!latch.await(15, TimeUnit.SECONDS)) {
                log.warn("[{}] ChatArchiveActor 部署超时", name());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("[start] ==================== {} 组件启动完成====================", name());
    }

    @Override
    public void stop() {
        if (deploymentId == null) {
            AppContext.getBean(org.playmore.chat.owner.ChatCellDirectory.class).stop();
            return;
        }
        AppContext.getBean(org.playmore.chat.owner.ChatCellDirectory.class).stop();
        // 优雅停服：先排空 chat:arch（Actor 侧同步消费至清空），保证停服后 Mongo 数据完整
        //（备份/迁移窗口干净；排空失败或残留由重启后 XAUTOCLAIM 接管，至少一次不丢）
        drainArchive();
        CountDownLatch latch = new CountDownLatch(1);
        VertxHolder.vertx.undeploy(deploymentId).onComplete(ar -> {
            if (ar.succeeded()) {
                log.info("[{}] ChatArchiveActor undeploy 成功", name());
            } else {
                log.error("[{}] ChatArchiveActor undeploy 失败", name(), ar.cause());
            }
            latch.countDown();
        });
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                log.warn("[{}] undeploy 超时", name());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        deploymentId = null;
        log.info("[stop] ==================== {} 组件停止完成====================", name());
    }

    /** 经 EventBus 请求 ARCHIVE_DRAIN（Actor 虚拟线程执行；本方法运行在停服钩子平台线程，latch 同步桥） */
    private void drainArchive() {
        try {
            CountDownLatch latch = new CountDownLatch(1);
            final int[] drained = {-1};
            VertxUtil.<JsonObject>futureRequestEvent(ChatEvent.ARCHIVE_DRAIN, "")
                    .onComplete(ar -> {
                        if (ar.succeeded() && ar.result() instanceof JsonObject result) {
                            drained[0] = result.getInteger("drained", -1);
                        }
                        latch.countDown();
                    });
            if (!latch.await(15, TimeUnit.SECONDS)) {
                log.warn("[{}] 停服排空超时（残留由重启 XAUTOCLAIM 接管）", name());
                return;
            }
            log.info("[{}] 停服排空完成: {} 条", name(), drained[0]);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.warn("[{}] 停服排空异常（残留由重启 XAUTOCLAIM 接管）: {}", name(), e.getMessage());
        }
    }
}
