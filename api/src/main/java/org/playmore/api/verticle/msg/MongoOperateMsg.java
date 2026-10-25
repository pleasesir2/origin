package org.playmore.api.verticle.msg;

/**
 * 已废弃：请使用 {@link MongoOperateMsgBuilder} 构建 {@link org.playmore.common.internal.proto.PbMongoOperateMsg}
 * <p>
 * 原 record 类型包含可变字段（JsonObject、List），无法保证 EventBus 线程安全。
 * 已迁移为 Protobuf 消息 PbMongoOperateMsg（完全不可变）。
 * </p>
 *
 * @deprecated 使用 {@link MongoOperateMsgBuilder} + {@link org.playmore.common.internal.proto.PbMongoOperateMsg}
 */
@Deprecated(forRemoval = true)
public final class MongoOperateMsg {
    private MongoOperateMsg() {
        throw new UnsupportedOperationException("已废弃，请使用 MongoOperateMsgBuilder + PbMongoOperateMsg");
    }
}