package org.playmore.api.verticle.eventbus.event.impl;


import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.eventbus.event.InternalAddress;
import org.playmore.api.verticle.eventbus.event.InternalEntry;

/**
 * 数据库操作事件（MongoDB）。
 * <p>
 * 归并入口 = {@link EventBusEntry#DB_INTERNAL_EVENT}，<b>实例后缀 = 分片下标</b>。
 * <p>
 * <b>为什么带后缀</b>：不带后缀时多个 {@code MongoDbActor} 实例监听同一地址，
 * EventBus 按 round-robin 分发，同一玩家的连续存档会散到不同实例并发执行，
 * 导致旧版本覆盖新版本。带分片后缀后，同一文档恒定落到同一实例。
 * <p>
 * <b>调用方不要手工拼后缀</b>：统一走
 * {@link org.playmore.api.verticle.db.MongoShardRouter} 的发送入口，
 * 由它按文档主键哈希算出分片，保证所有路径对同一文档得到同一结果。
 *
 * @author zhangpeng
 */
@InternalEntry("DB_INTERNAL_EVENT")
public enum DatabaseEvent implements InternalAddress {
    NONE,

    // ==================== MongoDB 操作事件 ====================

    /**
     * MongoDB 操作（通用 CRUD）
     */
    MONGO_OPERATE,
    /**
     * MongoDB 查询（返回文档结果）
     */
    MONGO_QUERY,
    /**
     * MongoDB 批量操作
     */
    MONGO_BATCH,
    ;

    @Override
    public Address internalEventAddress() {
        return EventBusEntry.DB_INTERNAL_EVENT;
    }

    @Override
    public boolean hasUniqueAddress() {
        return true;
    }
}
