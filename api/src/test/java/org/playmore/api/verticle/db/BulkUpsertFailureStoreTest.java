package org.playmore.api.verticle.db;

import io.vertx.core.json.JsonObject;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * {@link BulkUpsertFailureStore} 单测（P5：微批最终失败不再静默丢弃）。
 * <ul>
 *   <li>追加 → WAL 文件为 JSONL，hasPending/sizeBytes 水位正确；</li>
 *   <li>回放 → 按追加顺序全量回调，成功后自动清空文件；</li>
 *   <li>回放中断（handler 抛异常）→ 文件保留待重试；</li>
 *   <li>只读保护 → append 被拒（快速失败）。</li>
 * </ul>
 */
public class BulkUpsertFailureStoreTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private static JsonObject query(long id) {
        return new JsonObject().put("_id", "role_" + id);
    }

    private static JsonObject update(long id, long version) {
        return new JsonObject().put("$set", new JsonObject()
                .put("level", (int) id)
                .put("revision", version));
    }

    @Test
    public void appendAndReplay_inOrder_thenCleared() throws IOException {
        Path dir = tmp.newFolder("wal1").toPath();
        BulkUpsertFailureStore store = BulkUpsertFailureStore.forTest(dir, Long.MAX_VALUE);

        assertFalse(store.hasPending());
        assertTrue(store.append("role", query(1), update(1, 10)));
        assertTrue(store.append("role", query(2), update(2, 20)));

        assertTrue(store.hasPending());
        assertTrue(store.sizeBytes() > 0);
        assertTrue(store.oldestEntryAgeMs() >= 0);
        assertEquals(Files.size(dir.resolve("bulk-failures.wal")), store.sizeBytes());

        List<String[]> replayed = new ArrayList<>();
        int count = store.replay((c, q, u) -> replayed.add(new String[]{
                c, q.getString("_id"), u.getJsonObject("$set").getInteger("level").toString()}));

        assertEquals(2, count);
        assertEquals(2, replayed.size());
        // 追加顺序回放（顺序即提交顺序：旧值先回放、新值后覆盖）
        assertEquals("role", replayed.get(0)[0]);
        assertEquals("role_1", replayed.get(0)[1]);
        assertEquals("role_2", replayed.get(1)[1]);
        assertEquals(0, Files.size(dir.resolve("bulk-failures.wal")));
        assertFalse(store.hasPending());
        assertEquals(0, store.sizeBytes());
    }

    @Test
    public void replayFails_fileRetainedForRetry() throws IOException {
        Path dir = tmp.newFolder("wal2").toPath();
        BulkUpsertFailureStore store = BulkUpsertFailureStore.forTest(dir, Long.MAX_VALUE);
        store.append("role", query(1), update(1, 10));
        store.append("role", query(2), update(2, 20));
        long bytesBefore = store.sizeBytes();

        // handler 抛异常（模拟 MongoDB 仍不可用）：回放中止，文件保留
        int count = store.replay((c, q, u) -> {
            throw new IllegalStateException("mongo still down");
        });

        assertEquals(0, count);
        assertTrue(store.hasPending());
        assertEquals(bytesBefore, store.sizeBytes());

        // 环境恢复后重放成功：全量清空
        List<String> ids = new ArrayList<>();
        assertEquals(2, store.replay((c, q, u) -> ids.add(q.getString("_id"))));
        assertFalse(store.hasPending());
        assertEquals(0, store.sizeBytes());
    }

    @Test
    public void readOnly_appendRejectedFast() throws IOException {
        Path dir = tmp.newFolder("wal3").toPath();
        BulkUpsertFailureStore store = BulkUpsertFailureStore.forTest(dir, Long.MAX_VALUE);
        store.setReadOnlyForTest(true);

        // 只读保护：异步写快速拒绝（WAL 超临界水位的收缩动作）
        assertFalse(store.append("role", query(1), update(1, 10)));
        assertFalse(store.hasPending());
        assertTrue(store.isReadOnly());
    }

    @Test
    public void criticalThreshold_tripsReadOnly() throws IOException {
        Path dir = tmp.newFolder("wal4").toPath();
        // 临界水位 1 字节：任何追加立即超限 → 只读保护置位（熔断调用在无注册中心环境降级为日志）
        BulkUpsertFailureStore store = BulkUpsertFailureStore.forTest(dir, 1L);
        assertTrue(store.append("role", query(1), update(1, 10)));
        assertTrue(store.isReadOnly());
        // 置位后后续追加快速拒绝
        assertFalse(store.append("role", query(2), update(2, 20)));
    }

    @Test
    public void emptyReplay_noOp() throws IOException {
        Path dir = tmp.newFolder("wal5").toPath();
        BulkUpsertFailureStore store = BulkUpsertFailureStore.forTest(dir, Long.MAX_VALUE);
        assertEquals(0, store.replay((c, q, u) -> {
            throw new AssertionError("空 WAL 不应回调");
        }));
    }
}
