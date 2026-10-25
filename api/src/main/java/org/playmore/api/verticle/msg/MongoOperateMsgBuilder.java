package org.playmore.api.verticle.msg;

import io.vertx.core.json.JsonObject;
import org.playmore.common.internal.proto.PbMongoOperateMsg;
import org.playmore.common.internal.proto.PbMongoOperation;

import java.util.List;

/**
 * MongoDB 操作消息构建工具类
 * <p>
 * 提供静态工厂方法，方便构建 {@link PbMongoOperateMsg}（Protobuf 不可变消息）。
 * 所有 JSON 数据在构建时序列化为 String，保证 EventBus 线程安全。
 * </p>
 *
 * @author zhangpeng
 */
public final class MongoOperateMsgBuilder {

    /**
     * MongoDB 文档主键字段名。分片键取自它——同一文档的所有操作必须落到同一分片，
     * 分片内的写串行化才能保证「后提交的版本不被先提交的版本覆盖」。
     */
    private static final String FIELD_ID = "_id";

    private MongoOperateMsgBuilder() {
    }

    // ==================== 静态工厂方法 ====================

    /**
     * 创建插入操作
     */
    public static PbMongoOperateMsg insertOne(String collection, JsonObject document) {
        return PbMongoOperateMsg.newBuilder()
                .setOperation(PbMongoOperation.MONGO_OP_INSERT_ONE)
                .setCollection(collection)
                .setDocument(document.encode())
                .setShardKey(shardKeyOf(document))
                .build();
    }

    /**
     * 创建保存操作（upsert）
     */
    public static PbMongoOperateMsg save(String collection, JsonObject document) {
        return PbMongoOperateMsg.newBuilder()
                .setOperation(PbMongoOperation.MONGO_OP_SAVE)
                .setCollection(collection)
                .setDocument(document.encode())
                .setShardKey(shardKeyOf(document))
                .build();
    }

    /**
     * 创建查询单条操作
     */
    public static PbMongoOperateMsg findOne(String collection, JsonObject query) {
        return PbMongoOperateMsg.newBuilder()
                .setOperation(PbMongoOperation.MONGO_OP_FIND_ONE)
                .setCollection(collection)
                .setQuery(query.encode())
                .setShardKey(shardKeyOf(query))
                .build();
    }

    /**
     * 创建查询单条操作（指定返回字段）
     */
    public static PbMongoOperateMsg findOne(String collection, JsonObject query, JsonObject fields) {
        return PbMongoOperateMsg.newBuilder()
                .setOperation(PbMongoOperation.MONGO_OP_FIND_ONE)
                .setCollection(collection)
                .setQuery(query.encode())
                .setFields(fields.encode())
                .setShardKey(shardKeyOf(query))
                .build();
    }

    /**
     * 创建查询多条操作
     */
    public static PbMongoOperateMsg find(String collection, JsonObject query) {
        return PbMongoOperateMsg.newBuilder()
                .setOperation(PbMongoOperation.MONGO_OP_FIND)
                .setCollection(collection)
                .setQuery(query.encode())
                .setShardKey(shardKeyOf(query))
                .build();
    }

    /**
     * 创建统计操作
     */
    public static PbMongoOperateMsg count(String collection, JsonObject query) {
        return PbMongoOperateMsg.newBuilder()
                .setOperation(PbMongoOperation.MONGO_OP_COUNT)
                .setCollection(collection)
                .setQuery(query.encode())
                .setShardKey(shardKeyOf(query))
                .build();
    }

    /**
     * 创建更新单条操作
     */
    public static PbMongoOperateMsg updateOne(String collection, JsonObject query, JsonObject update) {
        return PbMongoOperateMsg.newBuilder()
                .setOperation(PbMongoOperation.MONGO_OP_UPDATE_ONE)
                .setCollection(collection)
                .setQuery(query.encode())
                .setUpdate(update.encode())
                .setShardKey(shardKeyOf(query))
                .build();
    }

    /**
     * 待回放写回：守卫命中 0 行时操作失败，调用方不得当成已落库。
     */
    public static PbMongoOperateMsg updateOneRequireMatch(String collection, JsonObject query, JsonObject update) {
        return updateOne(collection, query, update).toBuilder().setRequireMatch(true).build();
    }

    /**
     * 创建更新多条操作
     */
    public static PbMongoOperateMsg updateMany(String collection, JsonObject query, JsonObject update) {
        return PbMongoOperateMsg.newBuilder()
                .setOperation(PbMongoOperation.MONGO_OP_UPDATE_MANY)
                .setCollection(collection)
                .setQuery(query.encode())
                .setUpdate(update.encode())
                .setShardKey(shardKeyOf(query))
                .build();
    }

    /**
     * 创建删除单条操作
     */
    public static PbMongoOperateMsg deleteOne(String collection, JsonObject query) {
        return PbMongoOperateMsg.newBuilder()
                .setOperation(PbMongoOperation.MONGO_OP_DELETE_ONE)
                .setCollection(collection)
                .setQuery(query.encode())
                .setShardKey(shardKeyOf(query))
                .build();
    }

    // ==================== Raw BSON 版本（PR-H：高频写路径零 JSON） ====================

    /**
     * 创建保存操作（BSON 直传版，PR-H）。
     * <p>
     * 文档以 BSON 二进制载荷传输（{@code bson_document} 字段），MongoDbActor 侧
     * {@link org.playmore.common.util.BsonCodec#decode} 直接解码 —— 省去
     * JSON String 的转义编码 + 解析两步。分片键语义与 {@link #save} 完全一致。
     */
    public static PbMongoOperateMsg saveBson(String collection, JsonObject document) {
        return PbMongoOperateMsg.newBuilder()
                .setOperation(PbMongoOperation.MONGO_OP_SAVE)
                .setCollection(collection)
                .setBsonDocument(com.google.protobuf.ByteString.copyFrom(
                        org.playmore.common.util.BsonCodec.encode(document)))
                .setShardKey(shardKeyOf(document))
                .build();
    }

    /**
     * 创建更新单条操作（BSON 直传版，PR-H）。
     * <p>分片键语义与 {@link #updateOne} 一致（_id 十进制字符串）。</p>
     */
    public static PbMongoOperateMsg updateOneBson(String collection, JsonObject query, JsonObject update) {
        return PbMongoOperateMsg.newBuilder()
                .setOperation(PbMongoOperation.MONGO_OP_UPDATE_ONE)
                .setCollection(collection)
                .setBsonQuery(com.google.protobuf.ByteString.copyFrom(
                        org.playmore.common.util.BsonCodec.encode(query)))
                .setBsonUpdate(com.google.protobuf.ByteString.copyFrom(
                        org.playmore.common.util.BsonCodec.encode(update)))
                .setShardKey(shardKeyOf(query))
                .build();
    }

    /**
     * 创建删除单条操作（BSON 直传版，PR-H）。
     * <p>分片键语义与 {@link #deleteOne} 一致。</p>
     */
    public static PbMongoOperateMsg deleteOneBson(String collection, JsonObject query) {
        return PbMongoOperateMsg.newBuilder()
                .setOperation(PbMongoOperation.MONGO_OP_DELETE_ONE)
                .setCollection(collection)
                .setBsonQuery(com.google.protobuf.ByteString.copyFrom(
                        org.playmore.common.util.BsonCodec.encode(query)))
                .setShardKey(shardKeyOf(query))
                .build();
    }

    /**
     * 创建批量插入操作
     */
    public static PbMongoOperateMsg batchInsert(String collection, List<JsonObject> documents) {
        PbMongoOperateMsg.Builder builder = PbMongoOperateMsg.newBuilder()
                .setOperation(PbMongoOperation.MONGO_OP_BATCH_INSERT)
                .setCollection(collection);
        for (JsonObject doc : documents) {
            builder.addDocuments(doc.encode());
        }
        // 批量插入跨多个主键，无单一分片键：路由时按轮询分散
        return builder.build();
    }

    /**
     * 基于已有消息，指定目标数据库（支持跨库操作）
     *
     * @param msg    原始消息
     * @param dbName 数据库名称
     * @return 新的 PbMongoOperateMsg 实例（Protobuf 不可变）
     */
    public static PbMongoOperateMsg withDb(PbMongoOperateMsg msg, String dbName) {
        return msg.toBuilder().setDbName(dbName).build();
    }

    /**
     * 基于已有消息，显式指定分片键（覆盖自动推导结果）。
     * <p>
     * 仅在文档主键无法表达路由意图时使用，希望同一业务分组落到同一分片以减少并发写竞争。
     * <p>
     * <b>约束</b>：同一文档在<b>所有</b>代码路径上必须得到同一分片键。若一处显式指定、
     * 另一处走自动推导，同一文档会被路由到两个分片，写串行化保证失效。
     *
     * @param msg      原始消息
     * @param shardKey 分片键
     * @return 新的 PbMongoOperateMsg 实例
     */
    public static PbMongoOperateMsg withShardKey(PbMongoOperateMsg msg, String shardKey) {
        return msg.toBuilder().setShardKey(shardKey == null ? "" : shardKey).build();
    }

    /**
     * 从 query / document 中提取分片键（文档主键 {@code _id} 的字符串形式）。
     * <p>
     * 主键可能是 Long（roleId / entityId）或 String，统一转成字符串保证同一文档
     * 在任何调用路径下都得到完全相同的键。无 {@code _id} 时返回空串（路由退化为轮询）。
     *
     * @param json query 或 document
     * @return 分片键；无主键时为空串
     */
    private static String shardKeyOf(JsonObject json) {
        if (json == null) {
            return "";
        }
        Object id = json.getValue(FIELD_ID);
        // 主键是查询操作符（如 {_id: {$in: [...]}}）时不具备单文档语义，按无键处理
        if (id == null || id instanceof JsonObject) {
            return "";
        }
        return String.valueOf(id);
    }

    // ==================== JSON 解析辅助方法 ====================

    /**
     * 从 Protobuf 消息中解析 query 字段为 JsonObject
     *
     * @return JsonObject，如果字段为空则返回 null
     */
    public static JsonObject parseQuery(PbMongoOperateMsg msg) {
        // PR-H：BSON 载荷优先（写路径零 JSON）；空则回退 JSON 字符串（旧客户端兼容）
        if (!msg.getBsonQuery().isEmpty()) {
            return org.playmore.common.util.BsonCodec.decode(msg.getBsonQuery().toByteArray());
        }
        return msg.getQuery().isEmpty() ? null : new JsonObject(msg.getQuery());
    }

    /**
     * 从 Protobuf 消息中解析 document 字段为 JsonObject
     * <p>PR-H：BSON 载荷（{@code bson_document}）优先，JSON 字符串兜底。</p>
     *
     * @return JsonObject，如果字段为空则返回 null
     */
    public static JsonObject parseDocument(PbMongoOperateMsg msg) {
        if (!msg.getBsonDocument().isEmpty()) {
            return org.playmore.common.util.BsonCodec.decode(msg.getBsonDocument().toByteArray());
        }
        return msg.getDocument().isEmpty() ? null : new JsonObject(msg.getDocument());
    }

    /**
     * 从 Protobuf 消息中解析 update 字段为 JsonObject
     * <p>PR-H：BSON 载荷（{@code bson_update}）优先，JSON 字符串兜底。</p>
     *
     * @return JsonObject，如果字段为空则返回 null
     */
    public static JsonObject parseUpdate(PbMongoOperateMsg msg) {
        if (!msg.getBsonUpdate().isEmpty()) {
            return org.playmore.common.util.BsonCodec.decode(msg.getBsonUpdate().toByteArray());
        }
        return msg.getUpdate().isEmpty() ? null : new JsonObject(msg.getUpdate());
    }

    /**
     * 从 Protobuf 消息中解析 fields 字段为 JsonObject
     *
     * @return JsonObject，如果字段为空则返回 null
     */
    public static JsonObject parseFields(PbMongoOperateMsg msg) {
        return msg.getFields().isEmpty() ? null : new JsonObject(msg.getFields());
    }
}
