package org.playmore.api.verticle.db;

import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.Promise;
import org.playmore.common.metrics.MetricsManager;

import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * 分片内写串行化门闸 —— 保证同一 {@code MongoDbActor} 分片的写操作按提交顺序落库。
 * <p>
 * <b>它解决什么问题</b>：{@code MongoDbActor} 是虚拟线程 Verticle，处理函数里的
 * {@code PmFuture.await(mongoClient.updateCollection(...))} 会让出虚拟线程，Vert.x 随即在
 * 同一 Context 上开始处理下一条消息。于是「两条写消息按 A、B 顺序进来，却按 B、A 顺序落库」
 * 是完全可能的 —— 对玩家存档来说这就是<b>旧快照覆盖新快照，玩家进度回退</b>。
 * <p>
 * <b>做法</b>：维护一条 Promise 链。每个写操作进来时把自己挂到链尾，并先 await 前一个操作
 * 完成再执行自己。链的读写发生在<b>同一次同步代码段内</b>（{@code tail} 读取与写入之间没有
 * 任何挂起点），因此在虚拟线程 Context 上是原子的，无需加锁。
 * <p>
 * <b>为什么串行化不会成为瓶颈</b>：串行粒度是<b>分片</b>而不是全局。写并发度 = 分片数
 * （{@code mongodb.shardCount}），需要更高写并发就加分片。而高频玩家存档主力走的是
 * {@link BulkUpsertAggregator} 微批路径，一次 bulkWrite 携带上百条操作，
 * 每分片「1 个在途 bulkWrite」已经能覆盖很高的 TPS。
 * <p>
 * <b>只管写不管读</b>：查询无顺序要求，走 {@code MONGO_QUERY} 时不经过本门闸，保持完全并发。
 * <p>
 * <b>线程约束</b>：只能在虚拟线程 Verticle Context 上使用（依赖 {@code Future.await}）。
 *
 * @author zhangpeng
 */
public final class ShardWriteGate {

    /** 门闸等待耗时指标：持续偏高说明该分片写压力饱和，应增加分片数。 */
    private static final String METRIC_GATE_WAIT = "mongodb.shard.gate.wait";

    /** 分片标识（仅用于指标标签）。 */
    private final String shardTag;

    /**
     * 串行链链尾：最后一个入队操作的完成信号。
     * <p>初始为已完成，第一个操作无需等待。</p>
     */
    private Future<Void> tail = Future.succeededFuture();

    /** 当前排队中的写操作数（含正在执行的那个），供观测饱和度。 */
    private int queueDepth;

    public ShardWriteGate(int shardIndex) {
        this.shardTag = Integer.toString(shardIndex);
    }

    /**
     * 串行执行一个写操作：先等前一个操作完成，再执行 {@code action}。
     * <p>
     * {@code action} 内部可以自由使用 {@code Future.await}；本门闸保证在它返回（或抛出）之前，
     * 后续排队的写操作不会开始。
     *
     * @param action 写操作
     * @param <T>    返回值类型
     * @return {@code action} 的返回值
     */
    public <T> T runExclusive(Supplier<T> action) {
        Promise<Void> mine = Promise.promise();
        // 读 tail 与写 tail 之间没有挂起点 → 在虚拟线程 Context 上原子，无需加锁
        Future<Void> predecessor = tail;
        tail = mine.future();
        queueDepth++;

        try {
            if (!predecessor.isComplete()) {
                long waitStart = System.currentTimeMillis();
                try {
                    PmFuture.await(predecessor);
                } catch (Throwable ignored) {
                    // 前驱失败与本操作无关：链只用于排序，不传递失败
                }
                MetricsManager.cachedTimer(METRIC_GATE_WAIT, "shard", shardTag)
                        .record(System.currentTimeMillis() - waitStart, TimeUnit.MILLISECONDS);
            }
            return action.get();
        } finally {
            queueDepth--;
            // 必须无条件放行后继，否则一次异常就会永久堵死整个分片的写入
            mine.complete();
        }
    }

    /**
     * 当前排队写操作数（含在执行的那个）。持续 &gt; 1 说明本分片写入已饱和。
     */
    public int queueDepth() {
        return queueDepth;
    }
}
