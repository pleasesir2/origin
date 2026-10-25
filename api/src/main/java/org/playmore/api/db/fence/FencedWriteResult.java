package org.playmore.api.db.fence;

/**
 * 单条 fenced 写结果。
 */
public record FencedWriteResult(boolean accepted, long matchedCount, FencedWriteRejectedException.Reason reason) {

    public static FencedWriteResult ok(long matchedCount) {
        return new FencedWriteResult(true, matchedCount, null);
    }

    public static FencedWriteResult rejected(FencedWriteRejectedException.Reason reason) {
        return new FencedWriteResult(false, 0L, reason);
    }
}
