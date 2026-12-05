package org.playmore.api.verticle.db;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import org.playmore.api.db.UpdateGuardMissException;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.db.BulkUpsertFailureStore.AckStatus;
import org.playmore.api.verticle.db.BulkUpsertFailureStore.WriteReceipt;
import org.playmore.api.verticle.msg.MongoOperateMsgBuilder;
import org.playmore.common.config.AppConfig;
import org.playmore.common.internal.proto.PbMongoOperateMsg;

/**
 * MongoDB 写路由 —— 统一按分片有序投递单条与微批增量更新，并提供带 {@code seq/receipt} 的持久化 ACK。
 *
 * @author zhangpeng
 */
public final class MongoWriteRouter {

    /**
     * 是否启用微批合并。配置在启动后不变，缓存避免每次存档都解析一次配置。
     */
    private static volatile Boolean bulkEnabled;

    private MongoWriteRouter() {
    }

    /**
     * 投递一条 fire-and-forget 的存档更新。
     */
    public static void sendAsyncUpdate(PbMongoOperateMsg msg) {
        if (isBulkEnabled()) {
            VertxUtil.sendEvent(MongoShardRouter.bulkAddress(MongoShardRouter.shardOf(msg)), msg);
        } else {
            MongoShardRouter.sendOperate(msg);
        }
    }

    /**
     * 有序提交一条带序号的增量更新，并返回持久化回执 Future
     * （区分 APPLIED / DURABLE / CONFLICT / REJECTED / FAILED / NON_RETRYABLE）。
     *
     * @param msg         MongoDB 更新消息
     * @param seq         调用方单调递增提交序号
     * @param attrVersion 本批对应的属性版本号
     * @return 持久化回执 Future
     */
    public static Future<WriteReceipt> submitAsyncUpdate(PbMongoOperateMsg msg, long seq, long attrVersion) {
        if (msg == null) {
            return Future.succeededFuture(new WriteReceipt(seq, attrVersion, 0L, AckStatus.REJECTED));
        }
        if (isBulkEnabled()) {
            String address = MongoShardRouter.bulkAddress(MongoShardRouter.shardOf(msg));
            return VertxUtil.<JsonObject>futureRequestEvent(address, msg)
                    .map(reply -> parseReceipt(reply, seq, attrVersion))
                    .recover(err -> Future.succeededFuture(classifyError(err, seq, attrVersion)));
        }
        return MongoShardRouter.<Object>futureOperate(msg)
                .map(body -> {
                    if (body instanceof Throwable err) {
                        return classifyError(err, seq, attrVersion);
                    }
                    if (Boolean.TRUE.equals(body)) {
                        return new WriteReceipt(seq, attrVersion, 0L, AckStatus.APPLIED);
                    }
                    return new WriteReceipt(seq, attrVersion, 0L, AckStatus.FAILED);
                })
                .recover(err -> Future.succeededFuture(classifyError(err, seq, attrVersion)));
    }

    private static WriteReceipt parseReceipt(JsonObject reply, long fallbackSeq, long fallbackVersion) {
        if (reply == null) {
            return new WriteReceipt(fallbackSeq, fallbackVersion, 0L, AckStatus.FAILED);
        }
        long rSeq = reply.getLong("seq", fallbackSeq);
        long rVer = reply.getLong("attrVersion", fallbackVersion);
        long walSeq = reply.getLong("walSeq", 0L);
        String statusStr = reply.getString("status", AckStatus.FAILED.name());
        AckStatus status;
        try {
            status = AckStatus.valueOf(statusStr);
        } catch (IllegalArgumentException e) {
            status = AckStatus.FAILED;
        }
        return new WriteReceipt(rSeq, rVer, walSeq, status);
    }

    private static WriteReceipt classifyError(Throwable err, long seq, long attrVersion) {
        if (UpdateGuardMissException.matches(err)) {
            return new WriteReceipt(seq, attrVersion, 0L, AckStatus.CONFLICT);
        }
        if (PersistWriteClassifier.nonRetryable(err)) {
            return new WriteReceipt(seq, attrVersion, 0L, AckStatus.NON_RETRYABLE);
        }
        return new WriteReceipt(seq, attrVersion, 0L, AckStatus.FAILED);
    }

    /**
     * 提交序号写在消息上。不改 update 正文，驱动只接受 {@code $} 操作符。
     */
    public static PbMongoOperateMsg withSeq(PbMongoOperateMsg msg, long seq) {
        if (msg == null || seq <= 0L || msg.getSeq() == seq) {
            return msg;
        }
        return msg.toBuilder().setSeq(seq).build();
    }

    /** 标记这条 update 已是该文档的累计增量。同样只写消息，不写进文档。 */
    public static PbMongoOperateMsg markCumulative(PbMongoOperateMsg msg) {
        if (msg == null || msg.getCumulative()) {
            return msg;
        }
        return msg.toBuilder().setCumulative(true).build();
    }

    private static boolean isBulkEnabled() {
        Boolean enabled = bulkEnabled;
        if (enabled == null) {
            enabled = AppConfig.getBoolean("mongodb.bulkUpsert.enabled", false);
            bulkEnabled = enabled;
        }
        return enabled;
    }

    static void resetBulkEnabledCacheForTest() {
        bulkEnabled = null;
    }
}
