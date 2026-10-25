package org.playmore.api.verticle.db;

import org.playmore.api.util.VertxUtil;
import org.playmore.common.config.AppConfig;
import org.playmore.common.internal.proto.PbMongoOperateMsg;

/**
 * MongoDB 写路由 —— 决定 fire-and-forget 存档走「单条」还是「微批合并」通道。
 * <p>
 * <b>为什么需要这层</b>：{@link BulkUpsertAggregator} 只在 {@code mongodb.bulkUpsert.enabled=true}
 * 时才注册 consumer。调用方若写死其中一个地址，就会出现两种坏情况之一：
 * 写死聚合地址 → 关闭开关后消息投到无 consumer 的地址被静默丢弃（丢存档）；
 * 写死单条地址 → 开关打开也没有任何流量进入聚合器（合并能力形同虚设）。
 * 因此由本类统一按开关选路，保证「开关即生效」且任何配置下都有消费者。
 * <p>
 * <b>分片</b>：两条通道都按 {@link MongoShardRouter} 的主键哈希分片，
 * 同一文档恒定落到同一分片，配合分片内写串行化保证落库顺序。
 * <p>
 * <b>适用范围</b>：仅高频、低价值的常规脏数据存档（fire-and-forget）。
 * 强一致路径（{@code saveNow} 的 request+ACK、停服全量存档、宕机恢复补写）必须走
 * {@link MongoShardRouter#requestOperate}，不能经过聚合器 —— 聚合器最终失败时只告警不回调。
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
     * <p>
     * 启用微批时进入 {@link BulkUpsertAggregator}（同窗口内按 collection 合并为一次
     * {@code bulkWrite}，把 N 次往返压成 1 次）；未启用时退回单条 {@code MONGO_OPERATE}。
     *
     * @param msg MongoDB 操作消息（应为 {@code MONGO_OP_UPDATE_ONE}）
     */
    public static void sendAsyncUpdate(PbMongoOperateMsg msg) {
        if (isBulkEnabled()) {
            VertxUtil.sendEvent(MongoShardRouter.bulkAddress(MongoShardRouter.shardOf(msg)), msg);
        } else {
            MongoShardRouter.sendOperate(msg);
        }
    }

    private static boolean isBulkEnabled() {
        Boolean enabled = bulkEnabled;
        if (enabled == null) {
            enabled = AppConfig.getBoolean("mongodb.bulkUpsert.enabled", false);
            bulkEnabled = enabled;
        }
        return enabled;
    }
}
