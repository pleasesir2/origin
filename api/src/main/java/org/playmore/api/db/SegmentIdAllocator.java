package org.playmore.api.db;

import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.FindOptions;
import io.vertx.ext.mongo.MongoClient;
import io.vertx.ext.mongo.UpdateOptions;
import lombok.extern.log4j.Log4j2;

/**
 * 号段（segment）ID 分配器。
 * <p>
 * <b>解决的问题</b>：直接对 MongoDB 计数器文档逐个 {@code $inc} 发号，会形成单文档写热点，
 * 高并发下吞吐受限、且每个 id 一次 DB 往返。本分配器一次性原子领取一段连续 id（步长 {@code step}），
 * 之后在本地内存逐个分配，仅当段耗尽时再访问一次 DB。
 * <ul>
 *   <li><b>唯一性</b>：依赖 MongoDB {@code findOneAndUpdate($inc)} 的原子性，不同节点领取的段互不重叠</li>
 *   <li><b>高性能</b>：每 {@code step} 个 id 才一次 DB 调用（如 step=1000 → DB 调用降低 1000 倍）</li>
 *   <li><b>高可用</b>：依赖 MongoDB 副本集（Replica Set）的高可用；分配器本身无单点</li>
 *   <li><b>代价</b>：进程重启会丢弃当前段未用完的 id（id 不连续，但仍唯一递增），业务可接受</li>
 * </ul>
 * <p>
 * <b>线程模型（两套 API，勿混用）</b>：
 * <ul>
 *   <li>{@link #next()}：同步形态，{@code synchronized} + {@link Future#await}，
 *       <b>含持锁挂起</b>（段耗尽时持 monitor 等 DB，其它竞争者非感知阻塞），
 *       仅可在虚拟线程上下文、且无并发竞争压力的场景使用，
 *       <b>禁止在 Future 回调链中调用</b>（回调 context 不保证是虚拟线程，await 可能直接抛异常）；</li>
 *   <li>{@link #nextAsync()}：异步形态（doc/refactor/43 §6.1），零阻塞、零持锁挂起，
 *       可在任意线程 / Future 回调链中调用，是 loader 场景的唯一合法形态。</li>
 * </ul>
 * 同一实例上 {@code next()} 与 {@code nextAsync()} 混用会产生字段数据竞争（前者持 this-monitor、
 * 后者持 {@code fetchLock}），调用方必须整体二选一。
 *
 * @author playmore
 */
@Log4j2
public class SegmentIdAllocator {

    private final MongoClient client;
    private final String collection;
    private final String counterKey;
    private final long step;

    /** 当前段已分配到的最大 id（含） */
    private long currentMax = 0L;
    /** 下一个待分配 id */
    private long currentId = 1L;

    /** 在途段领取 Future（同一时刻最多一个领取动作在飞，替代 synchronized 的段领取临界区）。 */
    private volatile Future<Void> fetching;
    /** 只保护「本地计数器读写 + 是否发起领取」的纯内存临界区（纳秒级，绝不含挂起）。 */
    private final Object fetchLock = new Object();

    /**
     * @param client     MongoDB 客户端（建议指向高可用副本集）
     * @param collection 计数器集合（如 id_counter）
     * @param counterKey 计数器文档 _id（如 account / role）
     * @param step       号段步长（一次领取的 id 数量）
     */
    public SegmentIdAllocator(MongoClient client, String collection, String counterKey, long step) {
        this.client = client;
        this.collection = collection;
        this.counterKey = counterKey;
        this.step = step <= 0 ? 1000L : step;
    }

    /**
     * 分配下一个 id（阻塞，需在虚拟线程上下文调用）。
     * <p>
     * ⚠️ <b>含持锁挂起</b>：段耗尽时持 monitor 等待 DB 应答，其它并发调用者在 monitor 上
     * 非感知阻塞（占 TaskQueue 名额）。禁止在 Future 回调链 / loader 中调用，
     * 异步场景一律改用 {@link #nextAsync()}（doc/refactor/43 §3.3 硬契约）。
     *
     * @return 全局唯一、单调递增的 id
     */
    public synchronized long next() {
        if (currentId > currentMax) {
            fetchNextSegment();
        }
        return currentId++;
    }

    /**
     * 异步分配下一个 id（零阻塞，可在任意线程 / Future 回调链中调用）。
     * <p>
     * 本地段未耗尽时直接返回已完成 Future（零 IO）；耗尽时挂到在途领取 Future 上，
     * 领取完成后递归取号（极端并发下可能再次耗尽 → 递归重试，{@code compose} 为异步续体无栈溢出风险）。
     *
     * @return 全局唯一、单调递增的 id
     */
    public Future<Long> nextAsync() {
        synchronized (fetchLock) {                    // 纯内存临界区（纳秒级，绝不含挂起）
            if (currentId <= currentMax) {
                return Future.succeededFuture(currentId++);
            }
            if (fetching == null) {
                fetching = doFetchSegment().onComplete(ar -> {
                    synchronized (fetchLock) {
                        fetching = null;
                    }
                });
            }
            Future<Void> inFlight = fetching;
            // 领取完成后递归取号（此时本地段已刷新；极端并发下可能再次耗尽 → 递归重试）
            return inFlight.compose(v -> nextAsync());
        }
    }

    /**
     * 原子领取下一段 id（阻塞，由 {@link #next()} 调用）。
     */
    private void fetchNextSegment() {
        JsonObject doc = PmFuture.await(client.findOneAndUpdateWithOptions(
                collection, buildSegmentQuery(), buildSegmentUpdate(),
                new FindOptions(), buildSegmentOptions()));

        long newMax = doc == null ? step : doc.getLong("seq", step);
        this.currentMax = newMax;
        this.currentId = newMax - step + 1;
        log.info("领取号段, counter: {}, range: [{}, {}]", counterKey, currentId, currentMax);
    }

    /**
     * 异步领取下一段（由 {@link #nextAsync()} 调用），全程 Future 链无阻塞。
     */
    private Future<Void> doFetchSegment() {
        return client.findOneAndUpdateWithOptions(
                        collection, buildSegmentQuery(), buildSegmentUpdate(),
                        new FindOptions(), buildSegmentOptions())
                .map(doc -> {
                    long newMax = doc == null ? step : doc.getLong("seq", step);
                    synchronized (fetchLock) {
                        this.currentMax = newMax;
                        this.currentId = newMax - step + 1;
                    }
                    log.info("领取号段, counter: {}, range: [{}, {}]", counterKey, currentId, currentMax);
                    return null;
                });
    }

    private JsonObject buildSegmentQuery() {
        return new JsonObject().put("_id", counterKey);
    }

    private JsonObject buildSegmentUpdate() {
        return new JsonObject().put("$inc", new JsonObject().put("seq", step));
    }

    private UpdateOptions buildSegmentOptions() {
        return new UpdateOptions().setUpsert(true).setReturningNewDocument(true);
    }
}
