package org.playmore.common.metrics.impl;

import org.playmore.common.metrics.Metric;

/**
 * MongoDB 操作相关指标名称。
 *
 * @author playmore
 */
public enum MongoDbMetric implements Metric {
    /** MongoDB 操作耗时 */
    OPERATION_DURATION("mongodb.operation.duration"),
    /** MongoDB 操作错误计数 */
    OPERATION_ERRORS("mongodb.operation.errors"),
    OPERATION_SUCCESS("mongodb.operation.success"),
    OPERATION_RETRY_SUCCESS("mongodb.operation.retry.success"),
    OPERATION_FINAL_FAILURE("mongodb.operation.final_failure"),
    OPERATION_RETRY_ATTEMPT("mongodb.operation.retry.attempt"),
    BULK_FLUSH_COUNT("mongodb.bulk.flush.count"),
    BULK_OPS("mongodb.bulk.ops"),
    BULK_RETRY_SUCCESS("mongodb.bulk.retry.success"),
    BULK_FLUSH_FAIL("mongodb.bulk.flush.fail"),
    BULK_RETRY_ATTEMPT("mongodb.bulk.retry.attempt"),
    /** 单次微批 flush 的文档数分布（DistributionSummary，用于看板确认批量大小水位） */
    BULK_BATCH_SIZE("mongodb.bulk.batch.size"),
    /** 微批最终失败后写入失败 WAL 的条目数（丢存档风险的第一信号，必须告警） */
    BULK_WAL_APPEND("mongodb.bulk.wal.append"),
    /** 失败 WAL 回放成功的条目数 */
    BULK_WAL_REPLAYED("mongodb.bulk.wal.replayed"),
    /** 失败 WAL 回放失败的条目数 */
    BULK_WAL_REPLAY_FAIL("mongodb.bulk.wal.replay.fail"),
    /** 失败 WAL 中无法按原样重试、已移出主日志的条目数 */
    BULK_WAL_QUARANTINE("mongodb.bulk.wal.quarantine"),
    /** 失败 WAL 文件字节数（Gauge） */
    BULK_WAL_BYTES("mongodb.bulk.wal.bytes"),
    /** 失败 WAL 最老条目年龄（Gauge，毫秒） */
    BULK_WAL_OLDEST_AGE_MS("mongodb.bulk.wal.oldest.age.ms"),
    /** 乐观版本条件更新拒绝的旧版本写入次数（旧版本被拒是预期行为，增长过快需排查乱序源） */
    OPTIMISTIC_STALE_REJECTED("mongodb.optimistic.stale.rejected"),
    /** 异步写因只读保护被快速拒绝的条数（WAL 超限触发的兜底，必须告警） */
    READONLY_REJECTED("mongodb.readonly.rejected");

    private final String name;

    MongoDbMetric(String name) {
        this.name = name;
    }

    @Override
    public String toString() {
        return name;
    }
}
