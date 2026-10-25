package org.playmore.api.verticle.db;

import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.BulkOperation;
import io.vertx.ext.mongo.MongoClient;
import io.vertx.ext.mongo.MongoClientBulkWriteResult;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.db.fence.FenceRejectionListener;
import org.playmore.api.db.fence.FencedWriteRejectedException;
import org.playmore.api.db.fence.MongoFenceFilter;
import org.playmore.common.lock.FencingToken;
import org.playmore.common.lock.LockScopeId;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.LockMetric;
import org.playmore.common.metrics.impl.MongoDbMetric;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.msg.MongoOperateMsgBuilder;
import org.playmore.common.internal.proto.PbMongoOperateMsg;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * MongoDB 高频写入微批合并聚合器（bulkWrite）。
 * <p>
 * <b>解决的问题</b>：玩家高频存档（{@code PlayerActor} 200ms 节流 tick）会产生大量离散
 * {@code updateOne}，每条都是一次独立网络往返 + 一次 WiredTiger 写 + 一次 oplog 写，
 * 且受 MongoDB 连接池大小限制。3000 在线时这是明确的 DB 写入瓶颈。
 * <p>
 * <b>方案</b>：把同一时间窗口内的 {@code update} 操作按 collection 分组，合并成一次
 * {@link MongoClient#bulkWrite(String, List)}，将 N 次往返压缩为 1 次，显著降低 MongoDB
 * 服务端写压力与连接池占用。
 * <p>
 * <b>触发 flush 的条件</b>（任一满足即 flush）：
 * <ul>
 *   <li>定时 flush：由 {@code MongoDbActor} 的 {@code setPeriodic} 周期驱动（默认 100ms）</li>
 *   <li>单 collection 攒够 {@code maxBatchSize} 条</li>
 *   <li>全局缓冲达到 {@code maxBufferSize}（背压保护，强制 flush）</li>
 * </ul>
 * <p>
 * <b>线程模型与并发正确性</b>：
 * <ul>
 *   <li>本类实例归属单个 {@code MongoDbActor}（默认单实例）的 Verticle Context 线程，
 *       {@link #offer} 与 {@link #flush} 均在该线程串行执行，普通 {@code HashMap} 即线程安全。</li>
 *   <li>{@link #flush} 内 {@code Future.await} 会让出虚拟线程（释放载体平台线程），让出期间
 *       新的 {@link #offer} 会写入「新缓冲」——因此 flush 第一步即 <b>swap</b> 出当前缓冲，
 *       对快照批次做写入，杜绝「写入途中缓冲被并发修改」。</li>
 *   <li>{@code flushing} 标志位防止 await 让出期间的重入 flush。</li>
 * </ul>
 * <p>
 * <b>顺序性约束（重要）</b>：同一文档的连续存档必须按提交顺序落库，否则旧快照会覆盖新快照。
 * 这靠三层配合，缺一层就不成立：
 * <ol>
 *   <li>发送侧 {@link MongoShardRouter} 按文档主键哈希，把同一文档恒定路由到同一分片；</li>
 *   <li>每分片一个独立聚合器实例（地址 {@code database.mongo.bulk_upsert.{shard}}），
 *       同窗口内同一文档的多次更新按入队顺序进同一个 {@code bulkWrite}
 *       （MongoDB 默认 {@code ordered=true}，顺序执行）；</li>
 *   <li>跨窗口与「单条写」之间由 {@link ShardWriteGate} 串行化 ——
 *       本聚合器与 {@code MONGO_OPERATE} 单条路径<b>共用同一个门闸</b>，
 *       所以「微批 flush」与「saveNow 单条写」不会并发写同一文档。</li>
 * </ol>
 * <p>
 * <b>可靠性定位</b>：本路径为 <b>fire-and-forget</b>（高频、低价值的常规脏数据），
 * 但 bulkWrite 最终失败时<b>不再静默丢弃</b>：操作持久化到 {@link BulkUpsertFailureStore}
 * （JSONL WAL，按追加顺序回放、$set 幂等），WAL 超临界水位触发只读保护 + CRITICAL 熔断。
 * 真正的数据可靠性仍由「即时存盘 {@code saveNow}（request+ACK+WAL）」+「停服 ACK 全量存档」
 * 优先保证，这两条强一致路径不经过本聚合器。
 *
 * @author playmore
 */
public class BulkUpsertAggregator {

    private static final Logger log = LogManager.getLogger(BulkUpsertAggregator.class);

    /**
     * 聚合写入的 EventBus 地址<b>前缀</b>（裸字符串，不走 {@code DatabaseEvent} 归并机制）。
     * <p>
     * 实际地址带分片后缀：{@code database.mongo.bulk_upsert.{shard}}，
     * 由 {@link MongoShardRouter#bulkAddress(int)} 统一构造。调用方不要直接用本常量投递。
     */
    public static final String ADDRESS = "database.mongo.bulk_upsert";

    private final MongoClient mongoClient;

    /**
     * 分片写串行化门闸（与单条写路径共用同一实例）。
     */
    private final ShardWriteGate writeGate;

    /** 单 collection 攒够多少条立即 flush。 */
    private final int maxBatchSize;

    /** 全局缓冲条数上限（背压保护），达到立即强制 flush。 */
    private final int maxBufferSize;

    /** bulkWrite 失败时的最大重试次数。 */
    private final int maxRetries;

    /**
     * 最终失败的持久化 WAL（null = 禁用，退回「丢弃 + 告警」旧语义）。
     * <p>超过临界水位后 isReadOnly 置位，{@link #offer} 快速拒绝新异步写。</p>
     */
    private final BulkUpsertFailureStore failureStore;

    private FenceRejectionListener fenceRejectionListener;

    /**
     * 待写入缓冲：collection → 操作列表。
     * <p>仅由所属 Verticle Context 线程访问，普通 HashMap 即可。</p>
     */
    private Map<String, List<PendingOp>> pending = new HashMap<>();

    /** 当前缓冲累计的操作条数。 */
    private int pendingCount = 0;

    /** flush 进行中标志（防止 await 让出期间重入）。 */
    private boolean flushing = false;

    /** 只读拒绝的日志节流（上次打印时间戳，避免 MongoDB 故障期间刷屏）。 */
    private long lastReadOnlyLogMs;

    public BulkUpsertAggregator(Vertx vertx, MongoClient mongoClient,
                                int maxBatchSize, int maxBufferSize, int maxRetries,
                                ShardWriteGate writeGate) {
        this(vertx, mongoClient, maxBatchSize, maxBufferSize, maxRetries, writeGate, null);
    }

    public BulkUpsertAggregator(Vertx vertx, MongoClient mongoClient,
                                int maxBatchSize, int maxBufferSize, int maxRetries,
                                ShardWriteGate writeGate, BulkUpsertFailureStore failureStore) {
        this.mongoClient = mongoClient;
        this.maxBatchSize = Math.max(1, maxBatchSize);
        this.maxBufferSize = Math.max(this.maxBatchSize, maxBufferSize);
        this.maxRetries = Math.max(0, maxRetries);
        this.writeGate = writeGate;
        this.failureStore = failureStore;
    }

    public void setFenceRejectionListener(FenceRejectionListener listener) {
        this.fenceRejectionListener = listener;
    }

    /**
     * 接收一条写操作并入缓冲。
     * <p>仅支持 {@code MONGO_OP_UPDATE_ONE}（玩家存档主力）；其余类型记录告警并忽略
     * （应走 {@code MONGO_OPERATE} 单条路径，不进聚合）。</p>
     * <p>只读保护生效期间（失败 WAL 超临界水位）快速拒绝，避免 WAL 无界增长。</p>
     *
     * @param msg MongoDB 操作消息
     */
    public void offer(PbMongoOperateMsg msg) {
        if (msg == null) {
            return;
        }
        if (isReadOnly()) {
            rejectReadOnly(msg.getCollection());
            return;
        }
        JsonObject query = MongoOperateMsgBuilder.parseQuery(msg);
        JsonObject update = MongoOperateMsgBuilder.parseUpdate(msg);
        if (query == null || update == null) {
            log.warn("bulk upsert 缺少 query/update，已忽略, collection: {}, op: {}",
                    msg.getCollection(), msg.getOperation());
            return;
        }
        offerRaw(msg.getCollection(), query, update);
    }

    /**
     * 直接以 (collection, query, update) 入缓冲。
     * <p>供 WAL 回放路径注入（跳过 proto 解析），与 {@link #offer} 共享全部背压/批量逻辑。</p>
     *
     * @param collection 集合名
     * @param query      更新条件（含 _id）
     * @param update     更新操作（含 $set 等）
     */
    public void offerRaw(String collection, JsonObject query, JsonObject update) {
        offerRaw(collection, query, update, query != null && query.containsKey("ownerEpoch"));
    }

    /**
     * @param fenced true 时 matchedCount 不足会逐条复核，fence 拒绝不进 WAL
     */
    public void offerRaw(String collection, JsonObject query, JsonObject update, boolean fenced) {
        BulkOperation op = BulkOperation.createUpdate(query, update);
        List<PendingOp> ops = pending.computeIfAbsent(collection, k -> new ArrayList<>());
        ops.add(new PendingOp(op, fenced, query));
        pendingCount++;

        // 背压：全局缓冲超限，立即强制 flush
        if (pendingCount >= maxBufferSize) {
            flush();
            return;
        }
        // 单 collection 达批量阈值，立即 flush
        if (ops.size() >= maxBatchSize) {
            flush();
        }
    }

    /** 只读保护是否生效（失败 WAL 超临界水位）。 */
    public boolean isReadOnly() {
        return failureStore != null && failureStore.isReadOnly();
    }

    /** 只读拒绝：计数 + 节流日志（MongoDB 故障期间拒绝量巨大，1s 一条足够定位）。 */
    private void rejectReadOnly(String collection) {
        MetricsManager.increment(MongoDbMetric.READONLY_REJECTED, "collection", collection);
        long now = System.currentTimeMillis();
        if (now - lastReadOnlyLogMs > 1000L) {
            lastReadOnlyLogMs = now;
            log.warn("失败 WAL 超临界水位，异步存档进入只读保护（快速拒绝）, collection: {}；"
                    + "WAL 回放排空后自动恢复", collection);
        }
    }

    /**
     * 将当前缓冲合并写入 MongoDB（按 collection 分组 bulkWrite）。
     * <p>由定时器周期调用，或在 {@link #offer} 中达阈值时触发。</p>
     */
    public void flush() {
        if (flushing || pending.isEmpty()) {
            return;
        }
        flushing = true;
        // swap：先取出当前缓冲快照，后续 await 让出期间的新 offer 写入新缓冲
        Map<String, List<PendingOp>> batch = pending;
        int batchCount = pendingCount;
        pending = new HashMap<>();
        pendingCount = 0;

        long start = System.currentTimeMillis();
        try {
            // 与单条写共用门闸：本批次写入期间，同分片的 saveNow 单条写会排队等待，
            // 避免「微批里的旧值」与「单条写的新值」乱序落库。
            writeGate.runExclusive(() -> {
                for (Map.Entry<String, List<PendingOp>> e : batch.entrySet()) {
                    bulkWriteWithRetry(e.getKey(), e.getValue());
                }
                return null;
            });
            long cost = System.currentTimeMillis() - start;
            MetricsManager.increment(MongoDbMetric.BULK_FLUSH_COUNT);
            // 批量大小分布（看板确认 max-batch-size 定标是否合理）
            MetricsManager.cachedSummary(MongoDbMetric.BULK_BATCH_SIZE).record(batchCount);
            MetricsManager.recordMongoDbDuration("bulk_upsert", "all", cost);
            if (log.isDebugEnabled()) {
                log.debug("bulk flush 完成, 合并条数: {}, 集合数: {}, 耗时: {}ms",
                        batchCount, batch.size(), cost);
            }
        } finally {
            flushing = false;
        }
    }

    /**
     * 对单个 collection 执行 bulkWrite，失败时指数退避重试。
     * <p>退避用 {@code PmFuture.await(vertx.timer)}（Vert.x 感知挂起，让出 TaskQueue 调度名额）；
     * 本方法运行在所属 Verticle 的 TaskQueue 上（裸 consumer / 定时器回调触发），
     * 若用 {@code Thread.sleep} 会占住调度名额阻塞同队后续消息。</p>
     *
     * @param collection 集合名
     * @param ops        该集合的批量操作
     */
    private void bulkWriteWithRetry(String collection, List<PendingOp> pendingOps) {
        List<BulkOperation> ops = new ArrayList<>(pendingOps.size());
        for (PendingOp pendingOp : pendingOps) {
            ops.add(pendingOp.operation);
        }
        int attempt = 0;
        while (true) {
            try {
                MongoClientBulkWriteResult result = PmFuture.await(mongoClient.bulkWrite(collection, ops));
                long matched = result == null ? 0L : result.getMatchedCount();
                if (matched != ops.size()) {
                    recheckFenced(collection, pendingOps, matched);
                }
                MetricsManager.increment(MongoDbMetric.BULK_OPS, "collection", collection);
                if (attempt > 0) {
                    MetricsManager.increment(MongoDbMetric.BULK_RETRY_SUCCESS, "collection", collection);
                }
                return;
            } catch (Throwable t) {
                attempt++;
                if (attempt > maxRetries) {
                    // 重试超限：优先写入失败 WAL（重启/回放重试兜底，禁止静默蒸发）；
                    // WAL 禁用/只读/写失败时退回「丢弃 + ERROR 告警」旧语义
                    MetricsManager.increment(MongoDbMetric.BULK_FLUSH_FAIL, "collection", collection);
                    boolean persisted = false;
                    if (failureStore != null) {
                        try {
                            for (BulkOperation op : ops) {
                                // UPDATE 型操作：filter = query，document = update（vertx-mongo 契约）
                                persisted = failureStore.append(collection, op.getFilter(), op.getDocument())
                                        || persisted;
                            }
                        } catch (Throwable walEx) {
                            log.error("失败 WAL 追加异常: {}", walEx.getMessage());
                        }
                    }
                    if (persisted) {
                        log.error("bulk upsert 最终失败（已持久化到失败 WAL，待回放）, collection: {}, ops: {}, "
                                        + "retries: {}, walBytes: {}, error: {}",
                                collection, ops.size(), attempt - 1,
                                failureStore == null ? -1 : failureStore.sizeBytes(), t.getMessage());
                    } else {
                        log.error("bulk upsert 最终失败（WAL 不可用，已丢弃！依赖 saveNow+WAL+停服全量存档兜底）, "
                                        + "collection: {}, ops: {}, retries: {}, error: {}",
                                collection, ops.size(), attempt - 1, t);
                    }
                    return;
                }
                MetricsManager.increment(MongoDbMetric.BULK_RETRY_ATTEMPT, "collection", collection);
                // 指数退避：Vert.x 感知挂起（让出调度名额），禁止裸 Thread.sleep
                VertxUtil.sleep(Math.min(100L * (1L << (attempt - 1)), 2000L));
            }
        }
    }

    /**
     * matchedCount 不足时，只复核带 fence 标记的 op（docs/refactor/52 §10.5.1）。
     * fence 拒绝记指标并回调，不进失败 WAL。
     */
    private void recheckFenced(String collection, List<PendingOp> pendingOps, long matched) {
        MetricsManager.increment(LockMetric.BULK_RECHECK_TOTAL, "collection", collection);
        log.warn("bulkWrite matchedCount={} ops={}，开始复核 fenced 操作, collection: {}",
                matched, pendingOps.size(), collection);
        for (PendingOp pendingOp : pendingOps) {
            if (!pendingOp.fenced || pendingOp.query == null) {
                continue;
            }
            JsonObject idQuery = identityQuery(pendingOp.query);
            JsonObject fields = new JsonObject()
                    .put("ownerEpoch", 1)
                    .put("lastPermitSeq", 1)
                    .put("lockLeaseAt", 1)
                    .put("businessVersion", 1);
            JsonObject doc = PmFuture.await(mongoClient.findOne(collection, idQuery, fields));
            FencingToken token = tokenFromQuery(pendingOp.query);
            FencedWriteRejectedException.Reason reason = MongoFenceFilter.classify(doc, token);
            if (reason == FencedWriteRejectedException.Reason.UNKNOWN && doc != null) {
                continue;
            }
            MetricsManager.increment(LockMetric.STORE_FENCE_REJECTED_TOTAL, "reason", reason.name());
            if (fenceRejectionListener != null) {
                fenceRejectionListener.onRejected(collection, pendingOp.query, reason);
            } else {
                log.warn("fenced bulk write rejected, collection: {}, reason: {}", collection, reason);
            }
        }
    }

    private static JsonObject identityQuery(JsonObject query) {
        if (query.containsKey("_id")) {
            return new JsonObject().put("_id", query.getValue("_id"));
        }
        JsonObject copy = query.copy();
        copy.remove("ownerEpoch");
        copy.remove("lastPermitSeq");
        return copy;
    }

    private static FencingToken tokenFromQuery(JsonObject query) {
        Long epoch = query.getLong("ownerEpoch");
        if (epoch == null) {
            return null;
        }
        long permitSeq = 0L;
        Object permit = query.getValue("lastPermitSeq");
        if (permit instanceof JsonObject nested && nested.containsKey("$lte")) {
            Long v = nested.getLong("$lte");
            permitSeq = v == null ? 0L : v;
        } else if (permit instanceof Number n) {
            permitSeq = n.longValue();
        }
        return new FencingToken(new LockScopeId(0L, epoch, 0L),
                permitSeq, epoch, Long.MAX_VALUE);
    }

    /**
     * 当前缓冲待写条数（供监控 Gauge / 优雅停服判断）。
     */
    public int pendingCount() {
        return pendingCount;
    }

    private record PendingOp(BulkOperation operation, boolean fenced, JsonObject query) {
    }
}
