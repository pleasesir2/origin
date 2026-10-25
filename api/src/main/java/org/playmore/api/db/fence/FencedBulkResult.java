package org.playmore.api.db.fence;

import java.util.List;

/**
 * 批量 fenced 写汇总。
 */
public record FencedBulkResult(int accepted, int rejected, List<FencedWriteResult> results) {
}
