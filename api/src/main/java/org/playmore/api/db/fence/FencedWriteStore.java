package org.playmore.api.db.fence;

import io.vertx.core.Future;
import org.playmore.common.lock.FencingToken;

import java.util.List;

/**
 * 权威存储 fencing 写入 SPI（docs/refactor/52 §10.5）。业务 DAO 只依赖本接口。
 */
public interface FencedWriteStore {

    Future<FencedWriteResult> update(FencedWriteRequest request);

    Future<FencedBulkResult> bulkUpdate(List<FencedWriteRequest> requests);

    default Future<FencedWriteResult> update(FencedWriteRequest request, FencingToken token) {
        return update(request);
    }
}
