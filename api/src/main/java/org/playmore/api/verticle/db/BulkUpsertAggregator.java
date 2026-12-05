package org.playmore.api.verticle.db;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.BulkOperation;
import io.vertx.ext.mongo.MongoClient;
import io.vertx.ext.mongo.BulkWriteOptions;
import io.vertx.ext.mongo.MongoClientBulkWriteResult;
import io.vertx.ext.mongo.MongoClientUpdateResult;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.db.fence.FenceRejectionListener;
import org.playmore.api.db.fence.FencedWriteRejectedException;
import org.playmore.api.db.fence.MongoFenceFilter;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.db.BulkUpsertFailureStore.AckStatus;
import org.playmore.api.verticle.db.BulkUpsertFailureStore.AppendReceipt;
import org.playmore.api.verticle.db.BulkUpsertFailureStore.FailureEntry;
import org.playmore.api.verticle.db.BulkUpsertFailureStore.PersistedEntry;
import org.playmore.api.verticle.db.BulkUpsertFailureStore.WriteReceipt;
import org.playmore.api.verticle.msg.MongoOperateMsgBuilder;
import org.playmore.common.attr.AttrUpdateGuard;
import org.playmore.common.internal.proto.PbMongoOperateMsg;
import org.playmore.common.lock.FencingToken;
import org.playmore.common.lock.LockScopeId;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.LockMetric;
import org.playmore.common.metrics.impl.MongoDbMetric;
import org.playmore.common.util.PmFuture;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * MongoDB 高频写入微批合并聚合器（同 key 有序合并 + seq/receipt + 持久化 ACK + Group Force WAL 兜底）。
 * <p>
 * <b>核心语义</b>：
 * <ul>
 *   <li><b>同 key 有序合并</b>：同一 flush 窗口内针对同一 {@code (collection, _id)} 的多次增量更新
 *       按 {@code seq/attrVersion} 顺序原地合并（旧增量字段自动并入新批，保留最新版本号），
 *       从根源杜绝「新版本越过旧增量导致旧字段被版本守卫拒绝丢失」；</li>
 *   <li><b>单条写无竞争吸收</b>：同分片单条写（如 {@code saveNow}）进入 {@link ShardWriteGate} 前，
 *       原子吸收本聚合器中同 key 尚未 flush 的缓冲项并合并字段与回执；已进入 flush 的批次则由
 *       {@link ShardWriteGate} FIFO 链严格保序在单条写之前完成；</li>
 *   <li><b>明确 DURABLE 与 APPLIED 回执</b>：每个提交返回 {@link Future}{@code <WriteReceipt>}，
 *       区分 MongoDB 已提交（{@link AckStatus#APPLIED}）、仅落盘失败 WAL（{@link AckStatus#DURABLE}）、
 *       代际冲突（{@link AckStatus#CONFLICT}）与拒绝/失败（{@link AckStatus#REJECTED}/{@link AckStatus#FAILED}）；</li>
 *   <li><b>WAL 交接不失持久保护</b>：{@link #replayFailureWal()} 直接经 {@link ShardWriteGate} 向 MongoDB
 *       执行回放并校验结果，仅对已证明提交的前缀调用 {@code checkpointUpTo}，绝不在入内存缓冲时提前清空 WAL。</li>
 * </ul>
 *
 * @author playmore
 */
public class BulkUpsertAggregator {

    private static final Logger log = LogManager.getLogger(BulkUpsertAggregator.class);

    /**
     * 聚合写入的 EventBus 地址前缀。
     */
    public static final String ADDRESS = "database.mongo.bulk_upsert";

    private final MongoClient mongoClient;
    private final ShardWriteGate writeGate;
    private final int maxBatchSize;
    private final int maxBufferSize;
    private final int maxRetries;
    private final BulkUpsertFailureStore failureStore;

    private FenceRejectionListener fenceRejectionListener;

    /**
     * 待写入缓冲：collection → (docKey → CoalescedOp)。
     * <p>使用 LinkedHashMap 保持入队顺序，同 key 原地合并。</p>
     */
    private Map<String, LinkedHashMap<String, CoalescedOp>> pending = new HashMap<>();

    /** 当前缓冲累计的唯一文档操作条数。 */
    private int pendingCount = 0;

    /** flush 进行中标志（while 循环排空期间防重入）。 */
    private boolean flushing = false;

    /** 单调递增的分片内提交序号（调用方未显式指定 seq 时自动分配）。 */
    private long localSeqGen = 0L;

    /** 只读拒绝的日志节流。 */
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
     * 接收一条写操作并入缓冲（兼容 fire-and-forget 入口）。
     */
    public void offer(PbMongoOperateMsg msg) {
        submit(msg);
    }

    /**
     * 提交一条写操作并返回持久化回执 Future（seq/receipt + 持久化 ACK）。
     */
    public Future<WriteReceipt> submit(PbMongoOperateMsg msg) {
        if (msg == null) {
            return Future.succeededFuture(new WriteReceipt(0L, 0L, 0L, AckStatus.REJECTED));
        }
        JsonObject query = MongoOperateMsgBuilder.parseQuery(msg);
        JsonObject update = MongoOperateMsgBuilder.parseUpdate(msg);
        if (query == null || update == null) {
            log.warn("bulk upsert 缺少 query/update，已拒绝, collection: {}, op: {}",
                    msg.getCollection(), msg.getOperation());
            return Future.succeededFuture(new WriteReceipt(0L, 0L, 0L, AckStatus.REJECTED));
        }
        long seq = msg.getSeq() > 0L ? msg.getSeq() : extractSeq(update, ++localSeqGen);
        boolean cumulative = msg.getCumulative() || isCumulative(update);
        return submitRaw(msg.getCollection(), query, update, query.containsKey("ownerEpoch"), seq, cumulative);
    }

    /**
     * 直接以 (collection, query, update) 入缓冲。
     */
    public void offerRaw(String collection, JsonObject query, JsonObject update) {
        offerRaw(collection, query, update, query != null && query.containsKey("ownerEpoch"));
    }

    /**
     * @param fenced true 时 matchedCount 不足会逐条复核，fence 拒绝不进 WAL
     */
    public void offerRaw(String collection, JsonObject query, JsonObject update, boolean fenced) {
        long seq = extractSeq(update, ++localSeqGen);
        submitRaw(collection, query, update, fenced, seq, isCumulative(update));
    }

    /**
     * 提交 (collection, query, update, seq) 并返回回执 Future。
     */
    public Future<WriteReceipt> submitRaw(String collection, JsonObject query, JsonObject update,
                                          boolean fenced, long seq, boolean cumulative) {
        long attrVersion = extractAttrVersion(update);
        if (isReadOnly()) {
            rejectReadOnly(collection);
            return Future.succeededFuture(new WriteReceipt(seq, attrVersion, 0L, AckStatus.REJECTED));
        }
        JsonObject cleanUpdate = stripInternalMeta(update);
        String docKey = docKeyOf(query);
        Promise<WriteReceipt> promise = Promise.promise();
        Waiter waiter = new Waiter(seq, attrVersion, promise);

        LinkedHashMap<String, CoalescedOp> collMap = pending.computeIfAbsent(collection, k -> new LinkedHashMap<>());
        CoalescedOp existing = collMap.get(docKey);
        if (existing == null) {
            CoalescedOp created = new CoalescedOp(collection, docKey, query.copy(), cleanUpdate,
                    fenced, seq, attrVersion, cumulative);
            created.waiters.add(waiter);
            collMap.put(docKey, created);
            pendingCount++;
        } else {
            existing.mergeInOrder(query, cleanUpdate, fenced, seq, attrVersion, cumulative, waiter);
        }

        if (pendingCount >= maxBufferSize || collMap.size() >= maxBatchSize) {
            flush();
        }
        return promise.future();
    }

    /**
     * 供同分片同步单条写（如 {@code saveNow}）在进入 {@link ShardWriteGate} 前调用：
     * 原子摘除同一 {@code (collection, _id)} 尚未 flush 的缓冲项，以便调用方将其旧增量字段并入新批，
     * 并在单条写完成后一并触发回执。
     */
    public CoalescedOp drainPendingForKey(String collection, JsonObject query) {
        if (collection == null || query == null || pending.isEmpty()) {
            return null;
        }
        LinkedHashMap<String, CoalescedOp> collMap = pending.get(collection);
        if (collMap == null || collMap.isEmpty()) {
            return null;
        }
        String docKey = docKeyOf(query);
        CoalescedOp removed = collMap.remove(docKey);
        if (removed != null) {
            pendingCount = Math.max(0, pendingCount - 1);
            if (collMap.isEmpty()) {
                pending.remove(collection);
            }
        }
        return removed;
    }

    /** 只读保护是否生效（失败 WAL 超临界水位或已损坏）。 */
    public boolean isReadOnly() {
        return failureStore != null && failureStore.isRejectingWrites();
    }

    /** 只读拒绝：计数 + 节流日志。 */
    private void rejectReadOnly(String collection) {
        MetricsManager.increment(MongoDbMetric.READONLY_REJECTED, "collection", collection);
        long now = System.currentTimeMillis();
        if (now - lastReadOnlyLogMs > 1000L) {
            lastReadOnlyLogMs = now;
            log.warn("失败 WAL 处于只读/损坏保护态，拒绝存档写入, collection: {}；"
                    + "WAL 回放排空且恢复健康后自动解除", collection);
        }
    }

    /**
     * 将当前缓冲合并写入 MongoDB（按 collection 分组 bulkWrite）。
     * <p>若在 {@code writeGate.runExclusive} 挂起期间又有新操作入队，循环继续排空，绝不丢失触发信号。</p>
     */
    public void flush() {
        if (flushing || pending.isEmpty()) {
            return;
        }
        flushing = true;
        try {
            while (!pending.isEmpty()) {
                Map<String, LinkedHashMap<String, CoalescedOp>> batch = pending;
                int batchCount = pendingCount;
                pending = new HashMap<>();
                pendingCount = 0;

                long start = System.currentTimeMillis();
                writeGate.runExclusive(() -> {
                    for (Map.Entry<String, LinkedHashMap<String, CoalescedOp>> e : batch.entrySet()) {
                        if (!e.getValue().isEmpty()) {
                            bulkWriteWithRetry(e.getKey(), new ArrayList<>(e.getValue().values()));
                        }
                    }
                    return null;
                });
                long cost = System.currentTimeMillis() - start;
                MetricsManager.increment(MongoDbMetric.BULK_FLUSH_COUNT);
                MetricsManager.cachedSummary(MongoDbMetric.BULK_BATCH_SIZE).record(batchCount);
                MetricsManager.recordMongoDbDuration("bulk_upsert", "all", cost);
                if (log.isDebugEnabled()) {
                    log.debug("bulk flush 完成, 合并条数: {}, 集合数: {}, 耗时: {}ms",
                            batchCount, batch.size(), cost);
                }
            }
        } finally {
            flushing = false;
        }
    }

    /**
     * 回放失败 WAL 中残留的条目：直接经 {@link ShardWriteGate} 写入 MongoDB 并验证 APPLIED，
     * <b>仅移除已证明提交的前缀</b>，杜绝「交接进内存即删 WAL」导致的断电丢数据。
     *
     * @return 本轮成功确认提交并从 WAL 移除的条目数
     */
    public int replayFailureWal() {
        if (failureStore == null || !failureStore.hasPending() || failureStore.isCorrupted()) {
            return 0;
        }
        return failureStore.replayWithAck(this::replaySingleWalEntry);
    }

    private AckStatus replaySingleWalEntry(PersistedEntry entry) {
        return writeGate.runExclusive(() -> {
            int attempt = 0;
            while (true) {
                try {
                    JsonObject body = UpdateOperators.requireOperators(entry.update());
                    MongoClientUpdateResult res = PmFuture.await(
                            mongoClient.updateCollection(entry.collection(), entry.query(), body));
                    long matched = res == null ? 0L : res.getDocMatched();
                    if (matched > 0L) {
                        return AckStatus.APPLIED;
                    }
                    return classifyZeroMatchOnReplay(entry.collection(), entry.query(), entry.update());
                } catch (Throwable t) {
                    if (isTerminalReplayFailure(t)) {
                        log.error("WAL 回放条目无法按原样重试，将隔离, collection: {}, error: {}",
                                entry.collection(), t.toString());
                        return AckStatus.NON_RETRYABLE;
                    }
                    attempt++;
                    if (attempt > maxRetries) {
                        throw new IllegalStateException("WAL replay updateCollection failed: " + t.getMessage(), t);
                    }
                    VertxUtil.sleep(Math.min(100L * (1L << (attempt - 1)), 2000L));
                }
            }
        });
    }

    private AckStatus classifyZeroMatchOnReplay(String collection, JsonObject query, JsonObject update) {
        JsonObject idQuery = identityQuery(query);
        JsonObject doc = PmFuture.await(mongoClient.findOne(collection, idQuery, PublishedState.projection()));
        long epoch = 0L;
        Long queryEpoch = numberAsLong(query, "ownerEpoch");
        if (queryEpoch != null) {
            epoch = queryEpoch.longValue();
        }
        return switch (org.playmore.common.attr.AttrUpdateGuard.classify(doc, update, epoch)) {
            case APPLIED -> AckStatus.APPLIED;
            case CONFLICT -> AckStatus.CONFLICT;
            // 旧布局吃不下这条增量。留在主 WAL 会永远堵住后面的条目，隔离后由在线玩家的迁移写负责当前内存。
            case NEED_MIGRATION -> AckStatus.NON_RETRYABLE;
            case RETRY -> AckStatus.FAILED;
        };
    }

    private static boolean isTerminalReplayFailure(Throwable error) {
        return error instanceof IllegalArgumentException || PersistWriteClassifier.nonRetryable(error);
    }

    /**
     * 对单个 collection 执行 bulkWrite，失败时指数退避重试；最终结果驱动每条 CoalescedOp 的回执。
     */
    private void bulkWriteWithRetry(String collection, List<CoalescedOp> pendingOps) {
        pendingOps = rejectIllegal(collection, pendingOps);
        if (pendingOps.isEmpty()) {
            return;
        }
        List<BulkOperation> ops = toBulkOps(pendingOps);
        int attempt = 0;
        while (true) {
            try {
                long matched = ops.size();
                if (!ops.isEmpty()) {
                    MongoClientBulkWriteResult result = PmFuture.await(mongoClient.bulkWriteWithOptions(
                            collection, ops, new BulkWriteOptions().setOrdered(false)));
                    matched = result == null ? 0L : result.getMatchedCount();
                }
                settle(collection, pendingOps, java.util.Set.of(), java.util.Set.of(), matched);
                MetricsManager.increment(MongoDbMetric.BULK_OPS, "collection", collection);
                if (attempt > 0) {
                    MetricsManager.increment(MongoDbMetric.BULK_RETRY_SUCCESS, "collection", collection);
                }
                return;
            } catch (Throwable t) {
                PersistWriteClassifier.BulkErrors bulkErrors = PersistWriteClassifier.classifyBulk(t);
                if (bulkErrors != null && !bulkErrors.retryAll()) {
                    java.util.Set<Integer> invalid = new java.util.HashSet<>();
                    java.util.Set<Integer> retryable = new java.util.HashSet<>();
                    for (var entry : bulkErrors.byIndex().entrySet()) {
                        if (entry.getValue() instanceof PersistWriteClassifier.WriteOutcome.Invalid) {
                            invalid.add(entry.getKey());
                        } else if (entry.getValue() instanceof PersistWriteClassifier.WriteOutcome.Retryable) {
                            retryable.add(entry.getKey());
                        }
                    }
                    List<CoalescedOp> retryOps = settle(collection, pendingOps, invalid, retryable,
                            PersistWriteClassifier.matchedCount(t));
                    if (retryOps.isEmpty()) {
                        return;
                    }
                    pendingOps = retryOps;
                    ops = toBulkOps(retryOps);
                    t = bulkErrors.byIndex().values().iterator().next() instanceof PersistWriteClassifier.WriteOutcome.Retryable retry
                            ? retry.cause() : t;
                }
                if (PersistWriteClassifier.nonRetryable(t)) {
                    List<CoalescedOp> open = unfinished(pendingOps);
                    MetricsManager.increment(MongoDbMetric.BULK_FLUSH_FAIL, "collection", collection);
                    log.error("bulk upsert 更新本身非法，不写入失败 WAL, collection: {}, ops: {}, error: {}",
                            collection, open.size(), t.toString());
                    for (CoalescedOp op : open) {
                        op.completeAll(AckStatus.NON_RETRYABLE, 0L);
                    }
                    return;
                }
                attempt++;
                if (attempt > maxRetries) {
                    List<CoalescedOp> open = unfinished(pendingOps);
                    if (open.isEmpty()) {
                        return;
                    }
                    MetricsManager.increment(MongoDbMetric.BULK_FLUSH_FAIL, "collection", collection);
                    AppendReceipt walReceipt = AppendReceipt.failed();
                    if (failureStore != null) {
                        try {
                            List<FailureEntry> entries = new ArrayList<>(open.size());
                            for (CoalescedOp op : open) {
                                entries.add(new FailureEntry(collection, op.query, op.update));
                            }
                            walReceipt = failureStore.appendBatchWithAck(entries);
                        } catch (Throwable walEx) {
                            log.error("失败 WAL 批量追加异常: {}", walEx.getMessage(), walEx);
                        }
                    }
                    if (walReceipt.isDurable()) {
                        log.error("bulk upsert 最终失败（已 Group Force 持久化到分片失败 WAL，状态=DURABLE）, collection: {}, ops: {}, "
                                        + "retries: {}, walSeq: [{}, {}], walBytes: {}, error: {}",
                                collection, open.size(), attempt - 1,
                                walReceipt.firstSeq(), walReceipt.lastSeq(),
                                failureStore == null ? -1 : failureStore.sizeBytes(), t.getMessage());
                        for (CoalescedOp op : open) {
                            op.completeAll(AckStatus.DURABLE, walReceipt.lastSeq());
                        }
                    } else {
                        AckStatus failStatus = walReceipt.status() == AckStatus.REJECTED
                                ? AckStatus.REJECTED : AckStatus.FAILED;
                        log.error("bulk upsert 最终失败且 WAL 未能收下（status={}，绝不伪造成功回执）, "
                                        + "collection: {}, ops: {}, retries: {}, error: {}",
                                failStatus, collection, open.size(), attempt - 1, t);
                        for (CoalescedOp op : open) {
                            op.completeAll(failStatus, 0L);
                        }
                    }
                    return;
                }
                MetricsManager.increment(MongoDbMetric.BULK_RETRY_ATTEMPT, "collection", collection);
                VertxUtil.sleep(Math.min(100L * (1L << (attempt - 1)), 2000L));
            }
        }
    }

    /**
     * 更新文档本身非法时只回绝这一条，不能让它拖住同批其它文档。
     */
    private List<CoalescedOp> rejectIllegal(String collection, List<CoalescedOp> pendingOps) {
        List<CoalescedOp> accepted = new ArrayList<>(pendingOps.size());
        for (CoalescedOp pendingOp : pendingOps) {
            try {
                UpdateOperators.requireOperators(pendingOp.update);
                accepted.add(pendingOp);
            } catch (IllegalArgumentException ex) {
                log.error("bulk upsert 更新含非操作符字段，不写入失败 WAL, collection: {}, id: {}, error: {}",
                        collection, pendingOp.query == null ? null : pendingOp.query.getValue("_id"), ex.getMessage());
                pendingOp.completeAll(AckStatus.NON_RETRYABLE, 0L);
            }
        }
        return accepted;
    }

    private static List<CoalescedOp> unfinished(List<CoalescedOp> pendingOps) {
        List<CoalescedOp> open = new ArrayList<>(pendingOps.size());
        for (CoalescedOp op : pendingOps) {
            if (!op.isCompleted()) {
                open.add(op);
            }
        }
        return open;
    }

    private static List<BulkOperation> toBulkOps(List<CoalescedOp> pendingOps) {
        List<BulkOperation> ops = new ArrayList<>(pendingOps.size());
        for (CoalescedOp pendingOp : pendingOps) {
            JsonObject update = UpdateOperators.requireOperators(pendingOp.update);
            ops.add(BulkOperation.createUpdate(pendingOp.query, update));
        }
        return ops;
    }

    /**
     * 成功分支和出错分支共用。返回还要重试的条；其余已经回执。
     */
    private List<CoalescedOp> settle(String collection, List<CoalescedOp> pendingOps,
                                     java.util.Set<Integer> invalid, java.util.Set<Integer> retryable, long matched) {
        List<BulkWriteSettlement.Decision> decisions = BulkWriteSettlement.decide(
                pendingOps.size(), invalid, retryable, matched);
        List<CoalescedOp> retry = new ArrayList<>();
        List<CoalescedOp> recheck = new ArrayList<>();
        for (int i = 0; i < decisions.size(); i++) {
            CoalescedOp op = pendingOps.get(i);
            switch (decisions.get(i)) {
                case APPLIED -> op.completeAll(AckStatus.APPLIED, 0L);
                case NON_RETRYABLE -> op.completeAll(AckStatus.NON_RETRYABLE, 0L);
                case RETRY -> retry.add(op);
                case RECHECK -> recheck.add(op);
            }
        }
        if (!recheck.isEmpty()) {
            recheckFenced(collection, recheck, Math.max(matched, 0L));
            for (CoalescedOp op : recheck) {
                if (op.resolvedStatus == null) {
                    log.error("bulk 复核无法证明已写入，不记 APPLIED, collection: {}, id: {}",
                            collection, op.query == null ? null : op.query.getValue("_id"));
                    op.completeAll(AckStatus.FAILED, 0L);
                } else {
                    op.completeAll(op.resolvedStatus, 0L);
                }
            }
        }
        return retry;
    }

    /**
     * matchedCount 不足时，复核带 fence 或版本守卫的 op。
     */
    private void recheckFenced(String collection, List<CoalescedOp> pendingOps, long matched) {
        MetricsManager.increment(LockMetric.BULK_RECHECK_TOTAL, "collection", collection);
        log.warn("bulkWrite matchedCount={} ops={}，开始复核操作状态, collection: {}",
                matched, pendingOps.size(), collection);
        for (CoalescedOp pendingOp : pendingOps) {
            if (pendingOp.query == null) {
                continue;
            }
            boolean hasVersionGuard = pendingOp.attrVersion > 0L;
            if (!pendingOp.fenced && !hasVersionGuard) {
                continue;
            }
            try {
                JsonObject idQuery = identityQuery(pendingOp.query);
                JsonObject doc = PmFuture.await(mongoClient.findOne(collection, idQuery, PublishedState.projection()));
                if (pendingOp.fenced) {
                    FencingToken token = tokenFromQuery(pendingOp.query);
                    FencedWriteRejectedException.Reason reason = MongoFenceFilter.classify(doc, token);
                    if (reason != FencedWriteRejectedException.Reason.UNKNOWN || doc == null) {
                        pendingOp.resolvedStatus = AckStatus.CONFLICT;
                        MetricsManager.increment(LockMetric.STORE_FENCE_REJECTED_TOTAL, "reason", reason.name());
                        if (fenceRejectionListener != null) {
                            fenceRejectionListener.onRejected(collection, pendingOp.query, reason);
                        } else {
                            log.warn("fenced bulk write rejected, collection: {}, reason: {}", collection, reason);
                        }
                        continue;
                    }
                }
                if (hasVersionGuard) {
                    long epoch = 0L;
                    Long queryEpoch = numberAsLong(pendingOp.query, "ownerEpoch");
                    if (queryEpoch != null) {
                        epoch = queryEpoch.longValue();
                    }
                    AttrUpdateGuard.Verdict verdict = AttrUpdateGuard.classify(
                            doc, pendingOp.update, epoch);
                    pendingOp.resolvedStatus = switch (verdict) {
                        case APPLIED -> AckStatus.APPLIED;
                        case NEED_MIGRATION, CONFLICT -> AckStatus.CONFLICT;
                        case RETRY -> AckStatus.FAILED;
                    };
                } else {
                    pendingOp.resolvedStatus = AckStatus.APPLIED;
                }
            } catch (Throwable t) {
                log.error("bulk 复核读档失败，不记 APPLIED, collection: {}, id: {}, error: {}",
                        collection, pendingOp.query.getValue("_id"), t.toString());
                pendingOp.resolvedStatus = AckStatus.FAILED;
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
        copy.remove("attrVersion");
        copy.remove("$or");
        return copy;
    }

    private static FencingToken tokenFromQuery(JsonObject query) {
        Long epoch = numberAsLong(query, "ownerEpoch");
        if (epoch == null) {
            return null;
        }
        long permitSeq = 0L;
        Object permit = query.getValue("lastPermitSeq");
        if (permit instanceof JsonObject nested && nested.containsKey("$lte")) {
            Long v = numberAsLong(nested, "$lte");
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

    // ==================== 内部工具与同 key 合并模型 ====================

    private static String docKeyOf(JsonObject query) {
        if (query == null) {
            return "";
        }
        Object id = query.getValue("_id");
        return id != null ? String.valueOf(id) : query.encode();
    }

    private static Long numberAsLong(JsonObject obj, String key) {
        if (obj == null || key == null) {
            return null;
        }
        Object val = obj.getValue(key);
        return val instanceof Number n ? n.longValue() : null;
    }

    private static long extractAttrVersion(JsonObject update) {
        if (update == null) {
            return 0L;
        }
        Long v = numberAsLong(update.getJsonObject("$set"), "attrVersion");
        return v == null ? 0L : v.longValue();
    }

    private static long extractSeq(JsonObject update, long fallback) {
        if (update == null) {
            return fallback;
        }
        Long s = numberAsLong(update, "_seq");
        if (s != null && s > 0L) {
            return s.longValue();
        }
        long ver = extractAttrVersion(update);
        return ver > 0L ? ver : fallback;
    }

    private static JsonObject stripInternalMeta(JsonObject update) {
        if (update == null) {
            return new JsonObject();
        }
        JsonObject copy = update.copy();
        copy.remove("_seq");
        copy.remove("_cumulative");
        return copy;
    }

    private static boolean isCumulative(JsonObject update) {
        return update != null && Boolean.TRUE.equals(update.getBoolean("_cumulative"));
    }

    /**
     * 合并两个增量更新（{@code newer} 覆盖 {@code older} 的同名字段，同时保留 {@code older} 独有的未确认字段）。
     */
    public static JsonObject mergeIncrementalUpdate(JsonObject older, JsonObject newer) {
        if (older == null) {
            return newer == null ? new JsonObject() : stripInternalMeta(newer);
        }
        if (newer == null) {
            return stripInternalMeta(older);
        }
        return org.playmore.common.attr.AttrUpdateMerge.merge(stripInternalMeta(older), stripInternalMeta(newer));
    }

    private record Waiter(long seq, long attrVersion, Promise<WriteReceipt> promise) {
    }

    /**
     * 同一 {@code (collection, docKey)} 在当前微批窗口内的归并操作。
     */
    public static final class CoalescedOp {
        private final String collection;
        private final String docKey;
        private JsonObject query;
        private JsonObject update;
        private boolean fenced;
        private long seq;
        private long attrVersion;
        private boolean cumulative;
        private AckStatus resolvedStatus;
        private boolean completed;
        private final List<Waiter> waiters = new ArrayList<>(2);

        CoalescedOp(String collection, String docKey, JsonObject query, JsonObject update,
                    boolean fenced, long seq, long attrVersion, boolean cumulative) {
            this.collection = collection;
            this.docKey = docKey;
            this.query = query;
            this.update = update;
            this.fenced = fenced;
            this.seq = seq;
            this.attrVersion = attrVersion;
            this.cumulative = cumulative;
        }

        void mergeInOrder(JsonObject incomingQuery, JsonObject incomingUpdate, boolean incomingFenced,
                          long incomingSeq, long incomingVersion, boolean incomingCumulative, Waiter waiter) {
            boolean incomingIsNewer = (incomingVersion > 0L && this.attrVersion > 0L)
                    ? incomingVersion >= this.attrVersion
                    : incomingSeq >= this.seq;
            boolean cumulativeBatch = this.cumulative || incomingCumulative;
            if (cumulativeBatch) {
                // 累计写的新文档已经包含当时的全部脏字段，深度合并会把旧 $unset 和加回的 $set 叠在一起。
                this.cumulative = true;
                if (incomingIsNewer) {
                    this.update = incomingUpdate.copy();
                    if (incomingQuery != null) {
                        this.query = incomingQuery.copy();
                    }
                    this.seq = Math.max(this.seq, incomingSeq);
                    this.attrVersion = Math.max(this.attrVersion, incomingVersion);
                }
            } else if (incomingIsNewer) {
                this.update = mergeIncrementalUpdate(this.update, incomingUpdate);
                if (incomingQuery != null) {
                    this.query = incomingQuery.copy();
                }
                this.seq = Math.max(this.seq, incomingSeq);
                this.attrVersion = Math.max(this.attrVersion, incomingVersion);
            } else {
                // 乱序迟到的旧批次：只补齐新批未包含的旧字段，绝不回退版本号与查询守卫
                JsonObject merged = mergeIncrementalUpdate(incomingUpdate, this.update);
                if (this.attrVersion > 0L) {
                    JsonObject set = merged.getJsonObject("$set");
                    if (set != null) {
                        set.put("attrVersion", this.attrVersion);
                    }
                }
                this.update = merged;
            }
            this.fenced |= incomingFenced;
            if (waiter != null) {
                this.waiters.add(waiter);
            }
        }

        /**
         * 单条写吸收微批时走和 {@link #mergeInOrder} 相同的规则。
         * 任一侧是累计写时整份取较新的那份。
         */
        public JsonObject absorbIncoming(JsonObject incomingUpdate, long incomingSeq, long incomingVersion,
                                         boolean incomingCumulative) {
            mergeInOrder(null, stripInternalMeta(incomingUpdate), this.fenced, incomingSeq, incomingVersion,
                    incomingCumulative, null);
            return update;
        }

        public JsonObject update() {
            return update;
        }

        public JsonObject query() {
            return query;
        }

        public long seq() {
            return seq;
        }

        public long attrVersion() {
            return attrVersion;
        }

        public boolean isCompleted() {
            return completed;
        }

        public void completeAll(AckStatus status, long walSeq) {
            completed = true;
            for (Waiter w : waiters) {
                w.promise().tryComplete(new WriteReceipt(w.seq(), w.attrVersion(), walSeq, status));
            }
        }
    }
}
