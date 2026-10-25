package org.playmore.api.verticle;

import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.MongoClient;
import io.vertx.ext.mongo.MongoClientUpdateResult;
import io.vertx.ext.mongo.UpdateOptions;
import lombok.Getter;
import lombok.extern.log4j.Log4j2;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.MongoDbMetric;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * MongoDB Verticle 基类（替代 BaseDbVerticle）
 * <p>
 * 使用 Vert.x MongoClient 实现异步 MongoDB 操作，
 * 所有子 Verticle 共享同一个 MongoClient 实例（通过 createShared）。
 * </p>
 *
 * @author zhangpeng
 */
@Log4j2
public abstract class BaseMongoActor extends BaseVerticle {

    @Getter
    protected MongoClient mongoClient;

    @Override
    public void start() throws Exception {
        super.start();
        initMongo();
    }

    @Override
    public void stop() throws Exception {
        if (mongoClient != null) {
            PmFuture.await(mongoClient.close());
            log.info("{} mongo client closed", this.getClass().getSimpleName());
        }
    }

    /**
     * 初始化 MongoDB 客户端
     * <p>
     * 使用 Vert.x 的 createShared 方式创建共享的 MongoClient，
     * 同一个 dataSourceName 下所有 Verticle 共享同一个连接池。
     * <p>
     * 配置从 HOCON 的 mongodb 节点读取：
     * <pre>
     * mongodb {
     *   connection_string = "mongodb://localhost:27017"
     *   db_name = "playmore_game"
     *   maxPoolSize = 50
     *   minPoolSize = 5
     *   maxIdleTimeMS = 300000
     *   connectTimeoutMS = 10000
     *   socketTimeoutMS = 60000
     * }
     * </pre>
     */
    protected void initMongo() {
        JsonObject mongoConfig = loadMongoConfig();
        // 使用 createShared 确保同一 data source name 下只创建一个底层连接池
        mongoClient = MongoClient.createShared(vertx, mongoConfig, mongoDataSourceName());
        log.info("{} MongoDB 客户端初始化完成, db: {}", this.getClass().getSimpleName(),
                mongoConfig.getString("db_name"));
    }

    /**
     * 加载 MongoDB 配置
     * <p>
     * 子类可覆盖此方法以使用不同的配置节点。
     *
     * @return MongoDB 配置 JsonObject
     */
    protected JsonObject loadMongoConfig() {
        return AppConfig.getJsonObject("mongodb");
    }

    /**
     * MongoDB 数据源名称（用于 createShared 的 pool name）
     * <p>
     * 不同的数据源名称会创建不同的连接池。
     * 默认为 "default"，子类可覆盖以隔离连接池。
     *
     * @return 数据源名称
     */
    protected String mongoDataSourceName() {
        return "default";
    }

    // ==================== 便捷操作方法 ====================

    /**
     * 插入单个文档
     *
     * @param collection 集合名称
     * @param document   文档内容
     * @return 插入后的文档 _id
     */
    protected String insertOne(String collection, JsonObject document) {
        return PmFuture.await(mongoClient.save(collection, document));
    }

    /**
     * 根据查询条件查找单个文档
     *
     * @param collection 集合名称
     * @param query      查询条件
     * @return 文档内容，未找到返回 null
     */
    protected JsonObject findOne(String collection, JsonObject query) {
        return PmFuture.await(mongoClient.findOne(collection, query, null));
    }

    /**
     * 根据查询条件查找单个文档（指定返回字段）
     *
     * @param collection 集合名称
     * @param query      查询条件
     * @param fields     返回字段（1=包含，0=排除）
     * @return 文档内容，未找到返回 null
     */
    protected JsonObject findOne(String collection, JsonObject query, JsonObject fields) {
        return PmFuture.await(mongoClient.findOne(collection, query, fields));
    }

    /**
     * 根据查询条件查找多个文档
     *
     * @param collection 集合名称
     * @param query      查询条件
     * @return 文档列表
     */
    protected List<JsonObject> find(String collection, JsonObject query) {
        return PmFuture.await(mongoClient.find(collection, query));
    }

    /**
     * 更新单个文档
     * <p>
     * 0 修改且查询带版本守卫时记 {@code mongodb.optimistic.stale.rejected}
     * （DEBUG 日志——被拒是预期行为，指标增长过快才需要排查乱序源）。
     *
     * @param collection 集合名称
     * @param query      查询条件
     * @param update     更新操作
     */
    protected void updateOne(String collection, JsonObject query, JsonObject update) {
        updateOne(collection, query, update, false);
    }

    /**
     * @param requireMatch 为 true 时，守卫一条都没匹配到抛 {@link org.playmore.api.db.UpdateGuardMissException}，
     *                     不得按成功返回。普通存档传 false：0 修改只记观测。
     */
    protected void updateOne(String collection, JsonObject query, JsonObject update, boolean requireMatch) {
        MongoClientUpdateResult result =
                PmFuture.await(mongoClient.updateCollection(collection, query, update));
        long matched = result == null ? 0L : result.getDocMatched();
        if (requireMatch && matched == 0L) {
            MetricsManager.increment(MongoDbMetric.OPTIMISTIC_STALE_REJECTED, "collection", collection);
            log.error("回放守卫命中 0 行, collection: {}, query: {}", collection, query.encode());
            throw new org.playmore.api.db.UpdateGuardMissException(
                    "回放守卫命中 0 行, collection=" + collection + ", query=" + query.encode());
        }
        if (result != null && result.getDocModified() == 0 && query.containsKey("ownerEpoch")) {
            MetricsManager.increment(MongoDbMetric.OPTIMISTIC_STALE_REJECTED, "collection", collection);
            log.debug("乐观版本条件更新未命中（旧版本被拒或幂等重放）, collection: {}, query: {}",
                    collection, query.encode());
        }
    }

    /**
     * 更新多个文档
     *
     * @param collection 集合名称
     * @param query      查询条件
     * @param update     更新操作
     */
    protected void updateMany(String collection, JsonObject query, JsonObject update) {
        PmFuture.await(mongoClient.updateCollectionWithOptions(collection, query, update,
                new io.vertx.ext.mongo.UpdateOptions().setMulti(true)));
    }

    /**
     * 保存文档（upsert：存在则更新，不存在则插入）。
     * <p>
     * <b>P5 乐观版本条件更新</b>：文档携带 {@code version} 字段且集合在守护名单
     * （{@code mongodb.optimistic-version.collections}，默认为空）内时，
     * 以 {@code {_id, version: {$lt: 文档version}}} 为条件 replace + upsert：
     * <ul>
     *   <li>文档不存在 / 版本更旧 → 正常写入（旧文档缺失 version 字段按 null 处理，恒匹配）；</li>
     *   <li>已存在<b>更新</b>版本 → 条件不命中，upsert 尝试插入撞 _id 唯一索引（E11000）
     *       → 判定为「旧版本写入被拒」，按成功返回（数据库里的数据比本次写入新，拒绝即正确）；</li>
     *   <li>同版本幂等重放 → 同样撞唯一索引 → 按成功返回。</li>
     * </ul>
     * 这是 failover / WAL 回放 / 备份重放等乱序写入场景下「拒绝旧版本覆盖新版本」的最终防线
     * （内存侧状态机 + 同分片串行只覆盖正常路径）。
     *
     * @param collection 集合名称
     * @param document   文档内容（必须包含 _id 字段）
     * @return 文档 _id
     */
    protected String save(String collection, JsonObject document) {
        Object version = document.getValue("version");
        if (version instanceof Number numberVersion && isOptimisticGuardedCollection(collection)) {
            JsonObject query = new JsonObject()
                    .put("_id", document.getValue("_id"))
                    .put("version", new JsonObject().put("$lt", numberVersion.longValue()));
            try {
                PmFuture.await(mongoClient.replaceDocumentsWithOptions(
                        collection, query, document, new UpdateOptions().setUpsert(true)));
                return String.valueOf(document.getValue("_id"));
            } catch (Throwable t) {
                if (isDuplicateKey(t)) {
                    MetricsManager.increment(MongoDbMetric.OPTIMISTIC_STALE_REJECTED, "collection", collection);
                    log.debug("乐观版本条件更新拒绝旧版本写入, collection: {}, _id: {}, docVersion: {}",
                            collection, document.getValue("_id"), numberVersion.longValue());
                    return String.valueOf(document.getValue("_id"));
                }
                throw t;
            }
        }
        return PmFuture.await(mongoClient.save(collection, document));
    }

    // ==================== 乐观版本守护（P5） ====================

    /** 守护集合名单缓存（null = 未解析）。 */
    private static volatile Set<String> optimisticGuardedCollections;

    /**
     * 集合是否启用乐观版本守护（{@code mongodb.optimistic-version.collections}，
     * 逗号分隔，默认空（不守护任何集合）；{@code mongodb.optimistic-version.enabled=false} 总关）。
     */
    private static boolean isOptimisticGuardedCollection(String collection) {
        if (!AppConfig.getBoolean("mongodb.optimistic-version.enabled", true)) {
            return false;
        }
        Set<String> guarded = optimisticGuardedCollections;
        if (guarded == null) {
            String raw = AppConfig.getString("mongodb.optimistic-version.collections", "");
            Set<String> parsed = new HashSet<>();
            for (String name : raw.split(",")) {
                if (!name.isBlank()) {
                    parsed.add(name.trim().toLowerCase(Locale.ROOT));
                }
            }
            optimisticGuardedCollections = guarded = parsed;
        }
        return guarded.contains(collection.toLowerCase(Locale.ROOT));
    }

    /**
     * 判定异常链中是否为 MongoDB 唯一键冲突（E11000）。
     * <p>覆盖 vertx-mongo-client 包装下的 MongoWriteException / MongoBulkWriteException
     * 两种形态，兜底按错误消息 {@code E11000} 识别。</p>
     */
    private static boolean isDuplicateKey(Throwable t) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (cur instanceof com.mongodb.MongoWriteException mwe
                    && mwe.getError() != null && mwe.getError().getCode() == 11000) {
                return true;
            }
            if (cur instanceof com.mongodb.MongoBulkWriteException bwe) {
                return !bwe.getWriteErrors().isEmpty()
                        && bwe.getWriteErrors().stream().allMatch(e -> e.getCode() == 11000);
            }
            String message = cur.getMessage();
            if (message != null && message.contains("E11000")) {
                return true;
            }
            if (cur == cur.getCause()) {
                break; // 自引用环防御
            }
        }
        return false;
    }

    /**
     * 删除单个文档
     *
     * @param collection 集合名称
     * @param query      查询条件
     */
    protected void deleteOne(String collection, JsonObject query) {
        PmFuture.await(mongoClient.removeDocument(collection, query));
    }

    /**
     * 删除多个文档
     *
     * @param collection 集合名称
     * @param query      查询条件
     */
    protected void deleteMany(String collection, JsonObject query) {
        PmFuture.await(mongoClient.removeDocuments(collection, query));
    }

    /**
     * 统计文档数量
     *
     * @param collection 集合名称
     * @param query      查询条件
     * @return 文档数量
     */
    protected long count(String collection, JsonObject query) {
        return PmFuture.await(mongoClient.count(collection, query));
    }
}
