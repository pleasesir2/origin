package org.playmore.api.verticle.db.impl;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.MongoClient;
import org.playmore.api.annotation.Subscribe;
import org.playmore.api.db.UpdateGuardMissException;
import org.playmore.api.util.VertxUtil;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.MongoDbMetric;
import org.playmore.api.verticle.BaseMongoActor;
import org.playmore.api.verticle.db.BulkUpsertAggregator;
import org.playmore.api.verticle.db.BulkUpsertFailureStore;
import org.playmore.api.verticle.db.MongoShardRouter;
import org.playmore.api.verticle.db.PersistWriteClassifier;
import org.playmore.api.verticle.db.ShardWriteGate;
import org.playmore.api.verticle.eventbus.event.impl.DatabaseEvent;
import org.playmore.api.verticle.msg.MongoOperateMsgBuilder;
import org.playmore.common.config.AppConfig;
import org.playmore.common.internal.proto.PbMongoOperateMsg;

import java.util.List;

/**
 * MongoDB 数据库操作 Verticle（替代 DynamicDbVerticle + IniDbVerticle）
 * <p>
 * 统一处理所有 MongoDB CRUD 操作，通过 EventBus 接收 {@link PbMongoOperateMsg} 消息。
 * 消息体使用 Protobuf 不可变类型，保证 EventBus 线程安全。
 * 支持跨数据库操作（通过 PbMongoOperateMsg.dbName 指定目标库）。
 * </p>
 *
 * @author zhangpeng
 */
public class MongoDbActor extends BaseMongoActor {

    private static final Logger log = LogManager.getLogger(MongoDbActor.class);

    /**
     * 部署配置里的分片下标键（由 {@code MongoDbComponent} 逐分片部署时注入）。
     */
    public static final String CONFIG_SHARD_INDEX = "shardIndex";

    /**
     * 高频存档微批聚合器（启用时非 null）。
     * <p>仅服务 fire-and-forget 的高频脏数据存档；强一致路径（saveNow/停服 ACK）不经过它。</p>
     */
    private BulkUpsertAggregator bulkAggregator;

    /** 微批定时 flush 定时器 ID（-1 表示未启动）。 */
    private long bulkFlushTimerId = -1;

    /** bulkWrite 最终失败的持久化 WAL（启用微批时非 null）。 */
    private BulkUpsertFailureStore failureStore;

    /** 失败 WAL 周期回放重试定时器 ID（-1 表示未启动）。 */
    private long walRetryTimerId = -1;

    /**
     * 本实例负责的分片下标。
     * <p>决定 EventBus 归并地址后缀（{@link #uniqueAddress()}），发送侧由
     * {@link MongoShardRouter#shardOf} 按文档主键哈希算出同一个值。</p>
     */
    private int shardIndex;

    /**
     * 分片内写串行化门闸。
     * <p>同一文档恒定路由到同一分片（发送侧保证）+ 分片内写串行执行（本门闸保证）
     * = 同一文档严格按提交顺序落库。缺了任何一半都会出现旧版本覆盖新版本。</p>
     */
    private ShardWriteGate writeGate;

    @Override
    public void start() throws Exception {
        try {
            shardIndex = config() != null ? config().getInteger(CONFIG_SHARD_INDEX, 0) : 0;
            writeGate = new ShardWriteGate(shardIndex);
            log.info("[start] start mongo db verticle, shard: {}/{} ...",
                    shardIndex, MongoShardRouter.shardCount());
            super.start();
            initBulkAggregator();
            log.info("[start] start mongo db verticle complete, shard: {}", shardIndex);
        } catch (Exception e) {
            log.error("[start] start mongo db verticle error: {}", e.getMessage(), e);
            System.exit(1);
        }
    }

    /**
     * 归并 consumer 地址后缀 = 分片下标。
     * <p>
     * 于是本实例只监听 {@code {DB_INTERNAL_EVENT}_{shardIndex}}，
     * 发送侧算出同一后缀，实现「同一文档恒定同一实例」。
     * <p>
     * <b>注意</b>：{@code super.start()} 内的 consumer 注册会调用本方法，因此
     * {@link #shardIndex} 必须在 {@code super.start()} <b>之前</b>赋值。
     */
    @Override
    protected String uniqueAddress() {
        return Integer.toString(shardIndex);
    }

    /**
     * 初始化高频存档微批聚合器（按配置开关）。
     * <p>
     * 配置节点 {@code mongodb.bulkUpsert}：
     * <pre>
     * mongodb.bulkUpsert {
     *   enabled = true            # 是否启用微批合并
     *   flush-interval-ms = 100   # 定时 flush 间隔
     *   max-batch-size = 200      # 单 collection 攒够多少条立即 flush
     *   max-buffer-size = 2000    # 全局缓冲上限（背压）
     *   max-retries = 3           # bulkWrite 失败重试次数
     * }
     * </pre>
     * <p>未启用时不注册 consumer，调用方需走原有的 {@code MONGO_OPERATE} 单条路径（回退保险）。</p>
     */
    private void initBulkAggregator() {
        boolean enabled = AppConfig.getBoolean("mongodb.bulkUpsert.enabled", false);
        if (!enabled) {
            log.info("[start] 高频存档微批合并未启用（mongodb.bulkUpsert.enabled=false）");
            return;
        }
        long flushIntervalMs = AppConfig.getLong("mongodb.bulkUpsert.flush-interval-ms", 100L);
        int maxBatchSize = AppConfig.getInt("mongodb.bulkUpsert.max-batch-size", 200);
        int maxBufferSize = AppConfig.getInt("mongodb.bulkUpsert.max-buffer-size", 2000);
        int maxRetries = AppConfig.getInt("mongodb.bulkUpsert.max-retries", 3);

        // 最终失败的分片独占持久化 WAL（重试超限不再静默丢弃；超临界水位或损坏触发只读保护 + CRITICAL）
        failureStore = BulkUpsertFailureStore.fromConfig(shardIndex);

        // 聚合器与单条写共用同一个门闸：否则「微批 flush」与「单条 saveNow」会并发写同一文档，
        // 分片内的顺序保证只覆盖一半路径，等于没有保证。
        bulkAggregator = new BulkUpsertAggregator(vertx, mongoClient, maxBatchSize, maxBufferSize,
                maxRetries, writeGate, failureStore);
        bulkAggregator.setFenceRejectionListener((collection, query, reason) ->
                log.warn("fenced bulk write rejected, collection: {}, reason: {}, query: {}",
                        collection, reason, query));

        // 每分片一个独立聚合地址：同一文档恒定落到同一分片的同一聚合器。
        // 同一文档在窗口内已合并成一条，bulkWrite 按文档并行（ordered=false）。
        String bulkAddress = MongoShardRouter.bulkAddress(shardIndex);
        // 支持 fire-and-forget 与 request-reply（带 seq/receipt + 持久化 ACK）双模式
        vertx.eventBus().<PbMongoOperateMsg>consumer(bulkAddress, msg -> {
            Future<BulkUpsertFailureStore.WriteReceipt> receiptFuture = bulkAggregator.submit(msg.body());
            if (msg.replyAddress() != null) {
                receiptFuture.onComplete(ar -> {
                    if (ar.succeeded() && ar.result() != null) {
                        BulkUpsertFailureStore.WriteReceipt r = ar.result();
                        msg.reply(new JsonObject()
                                .put("seq", r.seq())
                                .put("attrVersion", r.attrVersion())
                                .put("walSeq", r.walSeq())
                                .put("status", r.status().name()));
                    } else {
                        msg.reply(new JsonObject()
                                .put("status", BulkUpsertFailureStore.AckStatus.FAILED.name()));
                    }
                });
            }
        });

        // 定时 flush（与 PlayerActor 200ms tick 解耦，更小的间隔保证延迟可控）
        // 入口级追踪统一由 TracedTimer 包装（每次 flush 一条 root trace）
        bulkFlushTimerId = org.playmore.common.transport.util.TracedTimer.setPeriodic(flushIntervalMs,
                org.playmore.common.transport.util.TimerDefine.MongoBulkFlush, "shard-" + shardIndex,
                id -> bulkAggregator.flush());

        // 启动即回放残留的失败 WAL（直接写 Mongo 验证 APPLIED 后才移除前缀，绝不交接进内存即删 WAL）
        replayFailureWal();

        // 周期回放重试：MongoDB 恢复后自动排空 WAL 并解除只读保护（默认 60s 一次，仅在有积压时做事）
        long walRetryIntervalMs = AppConfig.getLong("mongodb.bulkUpsert.failure-wal.replay-interval-ms", 60_000L);
        if (walRetryIntervalMs > 0) {
            walRetryTimerId = vertx.setPeriodic(walRetryIntervalMs, id -> {
                try {
                    replayFailureWal();
                } catch (Throwable t) {
                    log.error("[wal-replay] 失败 WAL 周期回放异常: {}", t.getMessage());
                }
            });
        }

        log.info("[start] 高频存档微批合并已启用, shard: {}, address: {}, flushInterval: {}ms, "
                        + "maxBatch: {}, maxBuffer: {}, failureWal: {}",
                shardIndex, bulkAddress, flushIntervalMs, maxBatchSize, maxBufferSize,
                failureStore != null);
    }

    /**
     * 回放失败 WAL 中残留的条目（直接经门闸落库并确认 APPLIED 后才 compact 前缀）。
     */
    private void replayFailureWal() {
        if (failureStore == null || !failureStore.hasPending() || bulkAggregator == null) {
            return;
        }
        int replayed = bulkAggregator.replayFailureWal();
        if (replayed > 0) {
            log.info("[wal-replay] 失败 WAL 已确认回放并提交 {} 条（shard={}）", replayed, shardIndex);
        }
    }

    @Override
    public void stop() throws Exception {
        // 优雅停服：先停定时器，再 flush 残留批次（确保停服前缓冲数据落盘），最后关 WAL 与 client
        if (bulkFlushTimerId != -1) {
            vertx.cancelTimer(bulkFlushTimerId);
            bulkFlushTimerId = -1;
        }
        if (walRetryTimerId != -1) {
            vertx.cancelTimer(walRetryTimerId);
            walRetryTimerId = -1;
        }
        if (bulkAggregator != null) {
            try {
                bulkAggregator.flush();
            } catch (Exception e) {
                log.error("[stop] 微批聚合器最终 flush 失败（残留批次将由失败 WAL 兜底）", e);
            }
        }
        if (failureStore != null) {
            failureStore.close();
        }
        super.stop();
    }

    /**
     * 处理 MongoDB 通用操作（insert/update/delete/save，ACK 语义）
     *
     * @param msg MongoDB 操作消息（Protobuf 不可变）
     * @return Boolean.TRUE 操作成功；Boolean.FALSE 不支持的操作类型（失败时抛异常，经重试后仍失败上抛）
     */
    @Subscribe(dbEvent = DatabaseEvent.MONGO_OPERATE)
    public Boolean mongoOperate(PbMongoOperateMsg msg) {
        // 读类操作（count）不需要顺序，放行以免白占门闸
        if (msg.getOperation() == org.playmore.common.internal.proto.PbMongoOperation.MONGO_OP_COUNT) {
            return mongoOperateWithRetry(msg, 3);
        }
        // 同 key 单条写进入门闸前：若微批缓冲中存在同文档尚未 flush 的旧增量，
        // 原子摘除并把旧增量字段合并进本次单条写，避免单条写越过尚未落库的微批。
        BulkUpsertAggregator.CoalescedOp absorbed = null;
        PbMongoOperateMsg effectiveMsg = msg;
        if (bulkAggregator != null
                && msg.getOperation() == org.playmore.common.internal.proto.PbMongoOperation.MONGO_OP_UPDATE_ONE) {
            JsonObject query = MongoOperateMsgBuilder.parseQuery(msg);
            absorbed = bulkAggregator.drainPendingForKey(msg.getCollection(), query);
            if (absorbed != null) {
                JsonObject incomingUpdate = MongoOperateMsgBuilder.parseUpdate(msg);
                JsonObject set = incomingUpdate == null ? null : incomingUpdate.getJsonObject("$set");
                Object versionValue = set == null ? null : set.getValue("attrVersion");
                long incomingVersion = versionValue instanceof Number number ? number.longValue() : 0L;
                boolean incomingCumulative = msg.getCumulative()
                        || (incomingUpdate != null && Boolean.TRUE.equals(incomingUpdate.getBoolean("_cumulative")));
                JsonObject mergedUpdate = absorbed.absorbIncoming(
                        incomingUpdate, msg.getSeq(), incomingVersion, incomingCumulative);
                effectiveMsg = msg.toBuilder()
                        .setUpdate(mergedUpdate.encode())
                        .clearBsonUpdate()
                        .build();
            }
        }
        final BulkUpsertAggregator.CoalescedOp toComplete = absorbed;
        final PbMongoOperateMsg finalMsg = effectiveMsg;
        return writeGate.runExclusive(() -> {
            try {
                Boolean ok = mongoOperateWithRetry(finalMsg, 3);
                if (toComplete != null) {
                    toComplete.completeAll(Boolean.TRUE.equals(ok)
                            ? BulkUpsertFailureStore.AckStatus.APPLIED
                            : BulkUpsertFailureStore.AckStatus.FAILED, 0L);
                }
                return ok;
            } catch (Throwable t) {
                if (toComplete != null) {
                    BulkUpsertFailureStore.AckStatus st = UpdateGuardMissException.matches(t)
                            ? BulkUpsertFailureStore.AckStatus.CONFLICT
                            : PersistWriteClassifier.nonRetryable(t)
                            ? BulkUpsertFailureStore.AckStatus.NON_RETRYABLE
                            : BulkUpsertFailureStore.AckStatus.FAILED;
                    toComplete.completeAll(st, 0L);
                }
                throw t;
            }
        });
    }

    /**
     * 带重试机制的 MongoDB 通用操作
     * <p>
     * 增强DB持久化闭环的可靠性，支持指数退避重试和详细监控
     *
     * @param msg MongoDB 操作消息
     * @param maxRetries 最大重试次数
     * @return Boolean.TRUE 操作成功
     */
    private Boolean mongoOperateWithRetry(PbMongoOperateMsg msg, int maxRetries) {
        long startTime = System.currentTimeMillis();
        String collection = msg.getCollection();
        String operation = msg.getOperation().name().toLowerCase();
        int attempt = 0;

        while (attempt <= maxRetries) {
            try {
                switch (msg.getOperation()) {
                    case MONGO_OP_INSERT_ONE -> insertOne(collection, MongoOperateMsgBuilder.parseDocument(msg));
                    case MONGO_OP_SAVE -> save(collection, MongoOperateMsgBuilder.parseDocument(msg));
                    case MONGO_OP_UPDATE_ONE ->
                            updateOne(collection, MongoOperateMsgBuilder.parseQuery(msg),
                                    MongoOperateMsgBuilder.parseUpdate(msg), msg.getRequireMatch());
                    case MONGO_OP_UPDATE_MANY ->
                            updateMany(collection, MongoOperateMsgBuilder.parseQuery(msg), MongoOperateMsgBuilder.parseUpdate(msg));
                    case MONGO_OP_DELETE_ONE -> deleteOne(collection, MongoOperateMsgBuilder.parseQuery(msg));
                    case MONGO_OP_DELETE_MANY -> deleteMany(collection, MongoOperateMsgBuilder.parseQuery(msg));
                    case MONGO_OP_COUNT -> count(collection, MongoOperateMsgBuilder.parseQuery(msg));
                    default -> {
                        log.error("不支持的 MongoDB 操作类型: {}", msg.getOperation());
                        return Boolean.FALSE;
                    }
                }

                // 记录成功指标
                MetricsManager.increment(MongoDbMetric.OPERATION_SUCCESS, "operation", operation, "collection", collection);
                if (attempt > 0) {
                    MetricsManager.increment(MongoDbMetric.OPERATION_RETRY_SUCCESS, "operation", operation, "collection", collection);
                }

                MetricsManager.recordMongoDbDuration(operation, collection, System.currentTimeMillis() - startTime);
                return Boolean.TRUE;

            } catch (Throwable t) {
                if (UpdateGuardMissException.matches(t)) {
                    if (t instanceof UpdateGuardMissException miss) {
                        throw miss;
                    }
                    throw new UpdateGuardMissException(t.getMessage(), t);
                }
                if (PersistWriteClassifier.nonRetryable(t)) {
                    MetricsManager.increment(MongoDbMetric.OPERATION_FINAL_FAILURE, "operation", operation, "collection", collection);
                    log.error("MongoDB 更新本身非法，不再重试, 操作: {}, 集合: {}, 错误: {}", operation, collection, t.toString());
                    if (t instanceof RuntimeException runtime) {
                        throw runtime;
                    }
                    if (t instanceof Error err) {
                        throw err;
                    }
                    throw new IllegalStateException(t);
                }
                attempt++;

                if (attempt > maxRetries) {
                    // 最终失败
                    MetricsManager.increment(MongoDbMetric.OPERATION_FINAL_FAILURE, "operation", operation, "collection", collection);
                    log.error("MongoDB 操作最终失败, 操作: {}, 集合: {}, 重试次数: {}, 错误: {}", operation, collection, attempt - 1, t);
                    throw t;
                }

                // 记录重试指标
                MetricsManager.increment(MongoDbMetric.OPERATION_RETRY_ATTEMPT, "operation", operation, "collection", collection);
                log.warn("MongoDB 操作重试, 操作: {}, 集合: {}, 重试次数: {}/{}, 错误: {}", operation, collection, attempt, maxRetries, t.getMessage());

                // 指数退避等待：PmFuture.await(vertx.timer) 是 Vert.x 感知挂起（让出 TaskQueue
                // 调度名额），Thread.sleep 会占住调度名额阻塞同队后续消息
                long backoffMs = Math.min(100L * (1L << (attempt - 1)), 5000L); // 最大5秒
                VertxUtil.sleep(backoffMs);
            }
        }
        
        // 理论上不会执行到这里
        return Boolean.FALSE;
    }

    /**
     * 处理 MongoDB 查询操作
     * <p>
     * 应答统一为 JsonObject 包装（EventBus 载荷白名单合规，杜绝 Object 多态返回）：
     * <ul>
     *   <li>findOne: {@code {"found": true, "doc": {...}}} 或 {@code {"found": false}}</li>
     *   <li>find:    {@code {"docs": [...]}}</li>
     *   <li>count:   {@code {"count": 123}}</li>
     * </ul>
     *
     * @param msg MongoDB 操作消息（Protobuf 不可变）
     * @return JsonObject 包装的查询结果
     */
    @Subscribe(dbEvent = DatabaseEvent.MONGO_QUERY)
    public JsonObject mongoQuery(PbMongoOperateMsg msg) {
        long startTime = System.currentTimeMillis();
        String collection = msg.getCollection();
        String operation = msg.getOperation().name().toLowerCase();

        try {
        return switch (msg.getOperation()) {
            case MONGO_OP_FIND_ONE -> {
                JsonObject fields = MongoOperateMsgBuilder.parseFields(msg);
                JsonObject doc = fields != null
                        ? findOne(collection, MongoOperateMsgBuilder.parseQuery(msg), fields)
                        : findOne(collection, MongoOperateMsgBuilder.parseQuery(msg));
                yield doc != null
                        ? new JsonObject().put("found", true).put("doc", doc)
                        : new JsonObject().put("found", false);
            }
            case MONGO_OP_FIND ->
                    new JsonObject().put("docs", find(collection, MongoOperateMsgBuilder.parseQuery(msg)));
            case MONGO_OP_COUNT ->
                    new JsonObject().put("count", count(collection, MongoOperateMsgBuilder.parseQuery(msg)));
            default -> {
                log.error("不支持的 MongoDB 查询类型: {}", msg.getOperation());
                yield null;
            }
        };
        } catch (Throwable t) {
            MetricsManager.increment(MongoDbMetric.OPERATION_ERRORS, "operation", operation, "collection", collection);
            throw t;
        } finally {
            MetricsManager.recordMongoDbDuration(operation, collection, System.currentTimeMillis() - startTime);
        }
    }

    /**
     * 处理 MongoDB 批量操作
     *
     * @param msg MongoDB 操作消息（Protobuf 不可变）
     * @return 实际批量写入的文档数；不支持的批量类型返回 null
     */
    @Subscribe(dbEvent = DatabaseEvent.MONGO_BATCH)
    public Integer mongoBatch(PbMongoOperateMsg msg) {
        if (msg.getOperation() != org.playmore.common.internal.proto.PbMongoOperation.MONGO_OP_BATCH_INSERT) {
            log.error("不支持的 MongoDB 批量操作类型: {}", msg.getOperation());
            return null;
        }
        return writeGate.runExclusive(() -> {
            List<String> documentJsonList = msg.getDocumentsList();
            for (String docJson : documentJsonList) {
                insertOne(msg.getCollection(), new JsonObject(docJson));
            }
            return documentJsonList.size();
        });
    }

    /**
     * 解析目标 MongoClient
     * <p>
     * 如果 msg 中指定了 dbName，则通过 MongoManager 获取对应数据库的客户端；
     * 否则使用默认客户端。
     *
     * @param msg MongoDB 操作消息
     * @return MongoClient 实例
     */
    private MongoClient resolveClient(PbMongoOperateMsg msg) {
        // 当前 BaseMongoActor 已持有默认 mongoClient
        // 跨库操作在后续版本通过 MongoManager 支持
        return mongoClient;
    }
}
