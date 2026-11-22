package org.playmore.api.db;

import io.vertx.core.Future;
import io.vertx.core.Promise;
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
 * <b>线程模型（统一 {@link #nextAsync()} 状态机）</b>：
 * <ul>
 *   <li>所有入口（{@link #next()} 与 {@link #nextAsync()}）统一走同一套单飞状态机；</li>
 *   <li>{@code fetchLock} 内只做纯内存段游标判断与单飞 {@link Promise} 发布，<b>绝不发起 IO 或 await</b>；</li>
 *   <li>DB 调用与 {@code Promise.complete/fail} 一律在锁外完成，消除同 Vert.x Context 下持锁挂起导致的死锁。</li>
 * </ul>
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

    /** 在途段领取 Future（同一时刻最多一个领取动作在飞）。 */
    private Future<Void> fetching;
    /** 只保护「本地计数器读写 + 单飞 Promise 发布/清理」的纯内存临界区（纳秒级，锁内无 IO/await）。 */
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
     * 分配下一个 id（需在虚拟线程上下文调用，内部委托 {@link #nextAsync()} 状态机，无持锁挂起）。
     *
     * @return 全局唯一、单调递增的 id
     */
    public long next() {
        return PmFuture.await(nextAsync());
    }

    /**
     * 异步分配下一个 id（零阻塞，可在任意线程 / Future 回调链中调用）。
     * <p>
     * 本地段未耗尽时直接返回已完成 Future（零 IO）；耗尽时锁内仅发布单飞 {@link Promise}，
     * 锁外发起 DB 领取并完成 Promise，领取完成后递归取号（极端并发下再次耗尽则自动续领下一段）。
     *
     * @return 全局唯一、单调递增的 id
     */
    public Future<Long> nextAsync() {
        Promise<Void> toStart = null;
        Future<Void> waitFuture;
        long prevMax = 0L;
        synchronized (fetchLock) {
            if (currentId <= currentMax) {
                return Future.succeededFuture(currentId++);
            }
            if (fetching == null) {
                toStart = Promise.promise();
                fetching = toStart.future();
                prevMax = currentMax;
            }
            waitFuture = fetching;
        }
        if (toStart != null) {
            startSegmentFetch(toStart, prevMax);
        }
        return waitFuture.compose(v -> nextAsync());
    }

    /**
     * 锁外发起号段领取并在锁外驱动单飞 Promise 完成（支持同步立即完成、异步完成、异常与迟到防护）。
     */
    private void startSegmentFetch(Promise<Void> promise, long prevMax) {
        final Future<JsonObject> dbFuture;
        try {
            dbFuture = client.findOneAndUpdateWithOptions(
                    collection, buildSegmentQuery(), buildSegmentUpdate(),
                    new FindOptions(), buildSegmentOptions());
            if (dbFuture == null) {
                throw new IllegalStateException("findOneAndUpdateWithOptions returned null Future, counter=" + counterKey);
            }
        } catch (Throwable t) {
            synchronized (fetchLock) {
                if (fetching == promise.future()) {
                    fetching = null;
                }
            }
            promise.fail(t);
            return;
        }

        dbFuture.onComplete(ar -> {
            if (ar.failed()) {
                synchronized (fetchLock) {
                    if (fetching == promise.future()) {
                        fetching = null;
                    }
                }
                promise.fail(ar.cause());
                return;
            }
            JsonObject doc = ar.result();
            Long seqVal = doc == null ? null : doc.getLong("seq");
            long newMax = seqVal == null ? prevMax + step : seqVal.longValue();
            long newStart = newMax - step + 1;
            Throwable invalid = null;
            long logStart = 0L;
            long logMax = 0L;
            synchronized (fetchLock) {
                if (fetching == promise.future()) {
                    fetching = null;
                    if (newMax <= currentMax || newStart <= 0L) {
                        invalid = new IllegalStateException("非法或回退号段响应, counter=" + counterKey
                                + ", currentMax=" + currentMax + ", newMax=" + newMax + ", step=" + step);
                    } else {
                        this.currentId = Math.max(this.currentId, newStart);
                        this.currentMax = newMax;
                        logStart = this.currentId;
                        logMax = this.currentMax;
                    }
                }
            }
            if (invalid != null) {
                promise.fail(invalid);
                return;
            }
            if (logMax > 0L) {
                log.info("领取号段, counter: {}, range: [{}, {}]", counterKey, logStart, logMax);
            }
            promise.complete();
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
