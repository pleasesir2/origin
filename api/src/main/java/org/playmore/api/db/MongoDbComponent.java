package org.playmore.api.db;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.verticle.db.MongoShardRouter;
import org.playmore.api.verticle.db.impl.MongoDbActor;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.util.VertxHolder;
import org.playmore.api.verticle.DeployVerticleOptions;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * MongoDB 操作 Verticle 组件 —— 部署 {@link MongoDbActor}，注册 {@code DB_INTERNAL_EVENT} 归并 consumer。
 * <p>
 * <b>为什么必须存在</b>：所有存档路径（{@code PlayerActor.saveNow} / 200ms 节流异步存档 /
 * MapDB 宕机恢复补写）都通过 EventBus 向
 * {@link org.playmore.api.verticle.eventbus.event.impl.DatabaseEvent} 投递，
 * 而该地址的唯一消费者就是 {@link MongoDbActor}。若没有任何地方部署它：
 * <ul>
 *   <li>{@code send} 路径（异步存档）消息被 EventBus 静默丢弃 —— 玩家数据不落盘且无报错</li>
 *   <li>{@code request} 路径（saveNow / 恢复补写）抛 {@code NO_HANDLERS} —— 存档全部失败</li>
 * </ul>
 * <p>
 * <b>启动顺序</b>：必须在 {@link MongoManagerComponent} 之后、任何会触发存档的业务组件之前。
 * <p>
 * <b>分片部署（{@code mongodb.shardCount}）</b>：按分片数逐个部署，
 * <b>每个分片是一次独立的单实例部署</b>，通过部署配置注入
 * {@link MongoDbActor#CONFIG_SHARD_INDEX}，Verticle 据此决定自己监听的地址后缀。
 * <p>
 * <b>为什么不能用 {@code setInstances(n)}</b>：那样 n 个实例会监听<b>同一个</b>地址，
 * EventBus 按 round-robin 分发，同一玩家的连续存档会散到不同实例并发执行 ——
 * 旧版本覆盖新版本。必须让每个实例拥有各自的分片地址，配合
 * {@link org.playmore.api.verticle.db.MongoShardRouter} 的主键哈希路由才能保证顺序。
 * <p>
 * <b>连接池不随分片数增长</b>：{@code MongoClient.createShared} 让所有分片共用同一连接池，
 * 加分片只提升写并发度与 CPU 并行度，不增加 MongoDB 连接。连接数仍由 {@code mongodb.maxPoolSize} 决定。
 * <p>
 * <b>线程模型</b>：{@code VIRTUAL_THREAD}（{@link DeployVerticleOptions} 默认）。
 * {@link org.playmore.api.verticle.BaseMongoActor} 的所有操作基于 {@link Future#await()}，
 * 必须运行在虚拟线程上。
 *
 * @author zhangpeng
 */
@Log4j2
public class MongoDbComponent implements ComponentLifecycle {

    /** 单个 Verticle 的部署 / 卸载超时（秒）。 */
    private static final long DEPLOY_TIMEOUT_SECONDS = 30;

    private final List<String> deploymentIds = new ArrayList<>();

    @Override
    public String name() {
        return "mongo-db-verticle";
    }

    @Override
    public void start() {
        int shardCount = MongoShardRouter.shardCount();

        try {
            // 阻塞等待部署完成：后续组件（World / PlayerManager）启动即可能触发存档，
            // consumer 必须先就绪，否则消息被静默丢弃。
            for (int shard = 0; shard < shardCount; shard++) {
                DeployVerticleOptions options = new DeployVerticleOptions();
                options.setConfig(new JsonObject().put(MongoDbActor.CONFIG_SHARD_INDEX, shard));
                String deploymentId = VertxHolder.vertx
                        .deployVerticle(MongoDbActor.class, options)
                        .toCompletionStage()
                        .toCompletableFuture()
                        .get(DEPLOY_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                deploymentIds.add(deploymentId);
            }
            log.info("[start] ==================== {} 组件启动完成, 分片数: {} ====================",
                    name(), shardCount);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("MongoDbActor 部署被中断", e);
        } catch (Exception e) {
            // 存档链路不可用等价于数据必然丢失，直接让启动失败，不允许「带病上线」
            throw new RuntimeException("MongoDbActor 部署失败，存档链路不可用", e);
        }
    }

    @Override
    public void stop() {
        if (deploymentIds.isEmpty()) {
            return;
        }

        CountDownLatch latch = new CountDownLatch(deploymentIds.size());
        for (String id : deploymentIds) {
            VertxHolder.vertx.undeploy(id).onComplete(ar -> {
                if (ar.succeeded()) {
                    log.info("[{}] MongoDbActor undeploy 成功: {}", name(), id);
                } else {
                    log.error("[{}] MongoDbActor undeploy 失败: {}", name(), id, ar.cause());
                }
                latch.countDown();
            });
        }

        try {
            if (!latch.await(DEPLOY_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                log.warn("[{}] MongoDbActor undeploy 超时", name());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        deploymentIds.clear();
        log.info("[stop] ==================== {} 组件停止完成====================", name());
    }
}
