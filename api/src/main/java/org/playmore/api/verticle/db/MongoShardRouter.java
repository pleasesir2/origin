package org.playmore.api.verticle.db;

import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.eventbus.event.impl.DatabaseEvent;
import org.playmore.common.config.AppConfig;
import org.playmore.common.internal.proto.PbMongoOperateMsg;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * MongoDB 分片路由 —— 把存档操作按文档主键哈希固定投递到同一个 {@code MongoDbActor} 分片。
 * <p>
 * <b>为什么要分片</b>：{@code MongoDbActor} 跑在虚拟线程模型上，处理函数内部用
 * {@code Future.await} 等 Mongo 应答。await 会让出虚拟线程，于是同一实例可以并发处理多条消息 ——
 * 这带来吞吐，但也意味着<b>同一玩家的两次连续存档可能乱序落库，旧版本覆盖新版本</b>。
 * <p>
 * 单实例并不能解决乱序（await 让出后下一条消息立刻开始处理），把实例数简单调大则会让乱序范围更广。
 * 正确做法是两件事配合：
 * <ol>
 *   <li><b>本类</b>：同一文档（主键相同）恒定路由到同一分片 —— 保证有序的前提；</li>
 *   <li>{@code MongoDbActor} 的分片内写串行化门闸 —— 保证同一分片的写按提交顺序执行。</li>
 * </ol>
 * 两者合起来的效果是：<b>同一文档严格有序，不同文档跨分片并行</b>。
 * <p>
 * <b>吞吐收益来自哪里</b>（注意不是连接数）：{@code MongoClient.createShared} 让所有分片共用
 * 同一个连接池，因此加分片<b>不会增加 MongoDB 连接数</b>。真实收益是三块：
 * <ul>
 *   <li>微批 flush 从「全局串行 1 个在途 bulkWrite」变成「N 个分片并行」，
 *       这是高频存档路径的主要瓶颈解除点；</li>
 *   <li>写串行化的代价被摊薄：串行粒度是分片而非全局，分片数即写并发度；</li>
 *   <li>query/update 的 JSON 解析 CPU 分散到多个载体线程。</li>
 * </ul>
 *
 * @author zhangpeng
 */
public final class MongoShardRouter {

    /**
     * 分片数配置键。启动后不可变更：分片数变化会改变所有文档的归属分片，
     * 运行期修改会让「同一文档恒定同一分片」的前提失效。
     */
    public static final String CONFIG_SHARD_COUNT = "mongodb.shardCount";

    /** 分片数默认值。1 表示不分片，行为与改造前一致。 */
    private static final int DEFAULT_SHARD_COUNT = 1;

    /**
     * 无分片键消息的轮询计数器（如批量插入、按条件查询）。
     * 这类操作没有单文档语义，顺序无意义，平均分散即可。
     */
    private static final AtomicInteger ROUND_ROBIN = new AtomicInteger();

    /** 分片数缓存（启动后不变，避免每次存档都解析配置）。 */
    private static volatile int shardCount = -1;

    private MongoShardRouter() {
    }

    /**
     * 当前分片数。
     */
    public static int shardCount() {
        int count = shardCount;
        if (count < 0) {
            count = Math.max(1, AppConfig.getInt(CONFIG_SHARD_COUNT, DEFAULT_SHARD_COUNT));
            shardCount = count;
        }
        return count;
    }

    /**
     * 计算消息归属的分片下标。
     *
     * @param msg MongoDB 操作消息
     * @return 分片下标 {@code [0, shardCount)}
     */
    public static int shardOf(PbMongoOperateMsg msg) {
        int count = shardCount();
        if (count == 1) {
            return 0;
        }
        String shardKey = msg.getShardKey();
        if (shardKey.isEmpty()) {
            // 无主键语义：轮询分散。取绝对值避免计数器溢出成负数后落到非法下标。
            return Math.floorMod(ROUND_ROBIN.getAndIncrement(), count);
        }
        // String.hashCode 是 JDK 规范固定算法，跨进程/跨重启结果一致；
        // floorMod 保证负 hash 也落在合法区间。
        return Math.floorMod(shardKey.hashCode(), count);
    }

    /**
     * 消息归属分片的 EventBus 地址后缀（{@code MongoDbActor.uniqueAddress()} 的取值）。
     *
     * @param msg MongoDB 操作消息
     * @return 分片后缀字符串
     */
    public static String shardSuffix(PbMongoOperateMsg msg) {
        return Integer.toString(shardOf(msg));
    }

    // ==================== 发送入口（所有存档调用方统一走这里） ====================

    /**
     * 发送写操作（fire-and-forget，不等 ACK）。
     *
     * @param msg MongoDB 操作消息
     */
    public static void sendOperate(PbMongoOperateMsg msg) {
        VertxUtil.sendEvent(DatabaseEvent.MONGO_OPERATE, msg, shardSuffix(msg));
    }

    /**
     * 发送写操作并等待 ACK（阻塞 await，必须在虚拟线程中调用）。
     *
     * @param msg MongoDB 操作消息
     * @param <T> 结果类型
     * @return 操作结果
     */
    public static <T> T requestOperate(PbMongoOperateMsg msg) {
        return VertxUtil.requestEvent(DatabaseEvent.MONGO_OPERATE, msg, shardSuffix(msg));
    }

    /**
     * 发送写操作并等待 ACK（非阻塞，返回 Future）。
     * <p>
     * 供 EventLoop 线程的 ACK 化写路径使用：
     * MongoDbActor 处理成功 reply {@code true} 时 complete，
     * 处理失败 reply {@code Throwable} 时 fail。按 {@code _id} 分片保证同实体保序。
     *
     * @param msg MongoDB 操作消息
     * @param <T> 结果类型（通常为 Boolean）
     * @return ACK 结果的 Future
     */
    public static <T> io.vertx.core.Future<T> futureOperate(PbMongoOperateMsg msg) {
        return VertxUtil.futureRequestEvent(DatabaseEvent.MONGO_OPERATE, msg, shardSuffix(msg));
    }

    /**
     * 发送查询（非阻塞，返回 Future）。
     *
     * @param msg MongoDB 操作消息
     * @param <T> 结果类型
     * @return 查询结果的 Future
     */
    public static <T> io.vertx.core.Future<T> futureQuery(PbMongoOperateMsg msg) {
        return VertxUtil.futureRequestEvent(DatabaseEvent.MONGO_QUERY, msg, shardSuffix(msg));
    }

    /**
     * 发送批量操作（fire-and-forget）。
     *
     * @param msg MongoDB 操作消息
     */
    public static void sendBatch(PbMongoOperateMsg msg) {
        VertxUtil.sendEvent(DatabaseEvent.MONGO_BATCH, msg, shardSuffix(msg));
    }

    /**
     * 微批聚合地址（每分片一个 consumer）。
     *
     * @param shardIndex 分片下标
     * @return 该分片的聚合地址
     */
    public static String bulkAddress(int shardIndex) {
        return BulkUpsertAggregator.ADDRESS + "." + shardIndex;
    }
}
