package org.playmore.api.verticle.db;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoException;
import com.mongodb.MongoWriteException;
import com.mongodb.bulk.BulkWriteError;
import org.playmore.api.db.UpdateGuardMissException;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * 区分「这条 update 本身非法」和「其余都按原样重试」。
 * <p>
 * 只有确定非法的更新码判 {@link WriteOutcome.Invalid}。主从切换、写冲突、选举、中断都是可重试。
 * 不反射，不匹配异常消息。
 */
public final class PersistWriteClassifier {

    /**
     * 按原更新重试不会成功的码：解析/类型/路径/操作符冲突、不可变字段、
     * 文档校验失败（121）、唯一键冲突（11000）、文档过大。
     */
    static final Set<Integer> INVALID_UPDATE = Set.of(
            2, 9, 14, 28, 40, 52, 56, 57, 66, 121, 11000, 10334, 17419);

    private PersistWriteClassifier() {
    }

    public sealed interface WriteOutcome {
        record Applied(long matched) implements WriteOutcome {
        }

        record GuardMiss() implements WriteOutcome {
        }

        record NeedMigration() implements WriteOutcome {
        }

        record Retryable(Throwable cause) implements WriteOutcome {
        }

        record Invalid(int code, Throwable cause) implements WriteOutcome {
        }
    }

    public static boolean nonRetryable(Throwable error) {
        return classify(error) instanceof WriteOutcome.Invalid;
    }

    public static WriteOutcome classify(Throwable error) {
        if (error == null) {
            return new WriteOutcome.Retryable(null);
        }
        if (UpdateGuardMissException.matches(error)) {
            return new WriteOutcome.GuardMiss();
        }
        MongoException mongo = find(error, MongoException.class);
        if (mongo == null || mongo.hasErrorLabel("RetryableWriteError")) {
            return new WriteOutcome.Retryable(error);
        }
        if (mongo instanceof MongoBulkWriteException) {
            return classifyBulkException(error);
        }
        int code = mongo instanceof MongoWriteException write
                ? write.getError().getCode()
                : mongo.getCode();
        if (INVALID_UPDATE.contains(code)) {
            return new WriteOutcome.Invalid(code, error);
        }
        return new WriteOutcome.Retryable(error);
    }

    /**
     * 批量写里每一条都是非法更新时，整批按非法处理。混有可重试条目时仍按可重试，
     * 由 {@link #classifyBulk(Throwable)} 逐条拆开。
     */
    private static WriteOutcome classifyBulkException(Throwable error) {
        BulkErrors errors = classifyBulk(error);
        if (errors == null || errors.retryAll() || errors.byIndex().isEmpty()) {
            return new WriteOutcome.Retryable(error);
        }
        WriteOutcome.Invalid invalid = null;
        for (WriteOutcome outcome : errors.byIndex().values()) {
            if (outcome instanceof WriteOutcome.Invalid one) {
                if (invalid == null) {
                    invalid = one;
                }
            } else {
                return new WriteOutcome.Retryable(error);
            }
        }
        return invalid == null ? new WriteOutcome.Retryable(error) : invalid;
    }

    /**
     * 批量写的逐条结果。返回 null 表示这不是批量写错误，调用方按 {@link #classify(Throwable)} 处理。
     * <p>
     * 没出现在返回表里的下标是成功。只有 write concern 错误时，表为空且 {@code retryAll} 为 true。
     */
    public static BulkErrors classifyBulk(Throwable error) {
        MongoBulkWriteException bulk = find(error, MongoBulkWriteException.class);
        if (bulk == null) {
            return null;
        }
        Map<Integer, WriteOutcome> byIndex = new LinkedHashMap<>();
        for (BulkWriteError one : bulk.getWriteErrors()) {
            int code = one.getCode();
            byIndex.put(one.getIndex(), INVALID_UPDATE.contains(code)
                    ? new WriteOutcome.Invalid(code, error)
                    : new WriteOutcome.Retryable(error));
        }
        boolean retryAll = byIndex.isEmpty() && bulk.getWriteConcernError() != null;
        return new BulkErrors(byIndex, retryAll);
    }

    public record BulkErrors(Map<Integer, WriteOutcome> byIndex, boolean retryAll) {
    }

    /**
     * 批量异常里成功匹配的文档数。异常没带结果时返回 -1，调用方把没报错的条全部复核。
     */
    public static long matchedCount(Throwable error) {
        MongoBulkWriteException bulk = find(error, MongoBulkWriteException.class);
        if (bulk == null || bulk.getWriteResult() == null) {
            return -1L;
        }
        return bulk.getWriteResult().getMatchedCount();
    }

    private static <T extends Throwable> T find(Throwable error, Class<T> type) {
        Throwable current = error;
        while (current != null) {
            if (type.isInstance(current)) {
                return type.cast(current);
            }
            current = current.getCause();
        }
        return null;
    }
}
