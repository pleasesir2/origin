package org.playmore.api.verticle.db;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.playmore.api.verticle.db.BulkUpsertFailureStore.AckStatus;
import org.playmore.api.verticle.db.BulkUpsertFailureStore.AppendReceipt;
import org.playmore.api.verticle.db.BulkUpsertFailureStore.FailureEntry;
import org.playmore.api.verticle.db.BulkUpsertFailureStore.WriteReceipt;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * {@link BulkUpsertFailureStore} 与 {@link BulkUpsertAggregator} 单测（Item 3 &amp; Item 5）：
 * <ul>
 *   <li>分片独占 Writer：不同分片独立文件，同路径重复独占被拒，close 后可重获；</li>
 *   <li>Group Force：整批追加只调用一次 {@code force(true)}，返回明确 {@code DURABLE} 回执与序号区间；</li>
 *   <li>交接不失保护 &amp; 前缀 Compact：{@code readPending()} 不删文件；中途回放失败或并发追加新记录时，
 *       {@code replay / checkpointUpTo / compactUpTo} 仅移除已证明 {@code APPLIED} 的前缀；</li>
 *   <li>损坏/满水位保护：CRC 损坏或超临界水位时立即置 {@code readOnly/corrupted}，拒绝新变更，禁止伪造成功回执后丢弃；</li>
 *   <li>同 key 有序合并与单条写吸收：旧增量字段必进入新批，{@code drainPendingForKey} 消除微批与单写竞争。</li>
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
                .put("attrVersion", version));
    }

    @Test
    public void appendAndReplay_inOrder_thenCleared() throws IOException {
        Path dir = tmp.newFolder("wal1").toPath();
        try (BulkUpsertFailureStore store = BulkUpsertFailureStore.forTest(dir, Long.MAX_VALUE)) {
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
            assertEquals("role", replayed.get(0)[0]);
            assertEquals("role_1", replayed.get(0)[1]);
            assertEquals("role_2", replayed.get(1)[1]);
            assertEquals(0, Files.size(dir.resolve("bulk-failures.wal")));
            assertFalse(store.hasPending());
            assertEquals(0, store.sizeBytes());
        }
    }

    @Test
    public void replayFails_fileRetainedForRetry() throws IOException {
        Path dir = tmp.newFolder("wal2").toPath();
        try (BulkUpsertFailureStore store = BulkUpsertFailureStore.forTest(dir, Long.MAX_VALUE)) {
            store.append("role", query(1), update(1, 10));
            store.append("role", query(2), update(2, 20));
            long bytesBefore = store.sizeBytes();

            int count = store.replay((c, q, u) -> {
                throw new IllegalStateException("mongo still down");
            });

            assertEquals(0, count);
            assertTrue(store.hasPending());
            assertEquals(bytesBefore, store.sizeBytes());

            List<String> ids = new ArrayList<>();
            assertEquals(2, store.replay((c, q, u) -> ids.add(q.getString("_id"))));
            assertFalse(store.hasPending());
            assertEquals(0, store.sizeBytes());
        }
    }

    @Test
    public void nonRetryableEntryIsQuarantinedWithoutBlockingThePrefix() throws IOException {
        Path dir = tmp.newFolder("wal-quarantine").toPath();
        try (BulkUpsertFailureStore store = BulkUpsertFailureStore.forTest(dir, Long.MAX_VALUE)) {
            store.append("role", query(1), update(1, 10));
            store.append("role", query(2), update(2, 20));
            store.append("role", query(3), update(3, 30));

            int committed = store.replayWithAck(entry -> {
                if ("role_2".equals(entry.query().getString("_id"))) {
                    return AckStatus.NON_RETRYABLE;
                }
                return AckStatus.APPLIED;
            });

            assertEquals(2, committed);
            assertFalse(store.hasPending());
            String dead = Files.readString(dir.resolve("bulk-failures.wal.dead"), StandardCharsets.UTF_8);
            assertTrue(dead.contains("role_2"));
            assertFalse(dead.contains("role_1"));
            assertFalse(dead.contains("role_3"));
        }
    }

    @Test
    public void partialReplayFailureCompactsOnlyProvenCommittedPrefix() throws IOException {
        Path dir = tmp.newFolder("wal-prefix").toPath();
        try (BulkUpsertFailureStore store = BulkUpsertFailureStore.forTest(dir, Long.MAX_VALUE)) {
            store.append("role", query(1), update(1, 10));
            store.append("role", query(2), update(2, 20));
            store.append("role", query(3), update(3, 30));

            // 前两条成功 APPLIED，第三条失败 → 只移除前两条前缀，第三条保留在磁盘上
            AtomicInteger seen = new AtomicInteger();
            int committed = store.replayWithAck(entry -> {
                if (seen.incrementAndGet() <= 2) {
                    return AckStatus.APPLIED;
                }
                return AckStatus.FAILED;
            });

            assertEquals(2, committed);
            assertEquals(2L, store.lastCommittedSeq());
            assertTrue("未提交的后缀必须保留在 WAL 中", store.hasPending());

            List<BulkUpsertFailureStore.PersistedEntry> remaining = store.readPending();
            assertEquals(1, remaining.size());
            assertEquals("role_3", remaining.getFirst().query().getString("_id"));
            assertEquals(3L, remaining.getFirst().seq());

            // 下一轮回放只剩第 3 条
            List<String> secondRun = new ArrayList<>();
            assertEquals(1, store.replay((c, q, u) -> secondRun.add(q.getString("_id"))));
            assertEquals(List.of("role_3"), secondRun);
            assertFalse(store.hasPending());
        }
    }

    @Test
    public void groupForceAppendsBatchWithSingleForceAndDurableAck() throws IOException {
        Path dir = tmp.newFolder("wal-group-force").toPath();
        try (BulkUpsertFailureStore store = BulkUpsertFailureStore.forTest(dir, Long.MAX_VALUE)) {
            List<FailureEntry> batch = List.of(
                    new FailureEntry("role", query(1), update(1, 10)),
                    new FailureEntry("role", query(2), update(2, 20)),
                    new FailureEntry("role", query(3), update(3, 30))
            );
            AppendReceipt receipt = store.appendBatchWithAck(batch);
            assertEquals(AckStatus.DURABLE, receipt.status());
            assertTrue(receipt.isDurable());
            assertEquals(1L, receipt.firstSeq());
            assertEquals(3L, receipt.lastSeq());
            assertEquals(3, receipt.count());
            assertEquals("整批写入应只执行 1 次 force(true)", 1L, store.forceCount());

            // 仅读取（模拟交接前检查）绝不清空 WAL
            assertEquals(3, store.readPending().size());
            assertTrue(store.hasPending());
        }
    }

    @Test
    public void exclusivePerShardWriterPreventsDuplicateOwnership() throws IOException {
        Path dir = tmp.newFolder("wal-exclusive").toPath();
        try (BulkUpsertFailureStore shard0 = BulkUpsertFailureStore.forTest(dir, 0, Long.MAX_VALUE, true);
             BulkUpsertFailureStore shard1 = BulkUpsertFailureStore.forTest(dir, 1, Long.MAX_VALUE, true)) {
            assertTrue(shard0.append("role", query(1), update(1, 10)));
            assertTrue(shard1.append("role", query(2), update(2, 20)));
            assertTrue(Files.exists(dir.resolve("bulk-failures.wal")));
            assertTrue(Files.exists(dir.resolve("bulk-failures-shard-1.wal")));

            // 同一分片文件未关闭前被重复抢占必须抛异常
            assertThrows(IllegalStateException.class,
                    () -> BulkUpsertFailureStore.forTest(dir, 1, Long.MAX_VALUE, true));
        }
        // 关闭后可正常重新打开并恢复
        try (BulkUpsertFailureStore reopened = BulkUpsertFailureStore.forTest(dir, 1, Long.MAX_VALUE, true)) {
            assertEquals(1, reopened.readPending().size());
        }
    }

    @Test
    public void corruptedWalTripsReadOnlyAndRejectsNewMutations() throws IOException {
        Path dir = tmp.newFolder("wal-corrupt").toPath();
        Path walFile;
        try (BulkUpsertFailureStore store = BulkUpsertFailureStore.forTest(dir, Long.MAX_VALUE)) {
            assertTrue(store.append("role", query(1), update(1, 10)));
            walFile = store.walFileForTest();
        }
        // 注入损坏行（破坏 JSON / CRC）
        Files.writeString(walFile, "{\"seq\":2,\"c\":\"role\",\"q\":{\"_id\":\"role_2\"},\"u\":{\"$set\":{\"level\":2}},\"crc\":999999}\n",
                StandardCharsets.UTF_8, StandardOpenOption.APPEND);

        try (BulkUpsertFailureStore reopened = BulkUpsertFailureStore.forTest(dir, 0, Long.MAX_VALUE, false)) {
            assertTrue("检测到 CRC 损坏后必须标记 corrupted", reopened.isCorrupted());
            assertTrue("检测到损坏后必须进入只读拒绝态", reopened.isReadOnly());
            assertTrue(reopened.isRejectingWrites());
            // 损坏态拒绝新变更，绝不伪造成功
            AppendReceipt rejected = reopened.appendWithAck("role", query(3), update(3, 30));
            assertEquals(AckStatus.REJECTED, rejected.status());
            assertFalse(rejected.isDurable());
        } finally {
            org.playmore.api.circuit.CircuitBreaker.reset("test cleanup", "bulk-failure-wal");
        }
    }

    @Test
    public void readOnly_appendRejectedFast() throws IOException {
        Path dir = tmp.newFolder("wal3").toPath();
        try (BulkUpsertFailureStore store = BulkUpsertFailureStore.forTest(dir, Long.MAX_VALUE)) {
            store.setReadOnlyForTest(true);

            assertFalse(store.append("role", query(1), update(1, 10)));
            assertFalse(store.hasPending());
            assertTrue(store.isReadOnly());
        }
    }

    @Test
    public void criticalThreshold_tripsReadOnly() throws IOException {
        Path dir = tmp.newFolder("wal4").toPath();
        try (BulkUpsertFailureStore store = BulkUpsertFailureStore.forTest(dir, 1L)) {
            assertTrue(store.append("role", query(1), update(1, 10)));
            assertTrue(store.isReadOnly());
            assertFalse(store.append("role", query(2), update(2, 20)));
        }
    }

    @Test
    public void emptyReplay_noOp() throws IOException {
        Path dir = tmp.newFolder("wal5").toPath();
        try (BulkUpsertFailureStore store = BulkUpsertFailureStore.forTest(dir, Long.MAX_VALUE)) {
            assertEquals(0, store.replay((c, q, u) -> {
                throw new AssertionError("空 WAL 不应回调");
            }));
        }
    }

    @Test
    public void aggregatorCoalescesSameKeyInOrderAndAbsorbsIntoSingleWrite() {
        ShardWriteGate gate = new ShardWriteGate(0);
        BulkUpsertAggregator aggregator = new BulkUpsertAggregator(
                null, null, 100, 1000, 0, gate, null);

        JsonObject q = new JsonObject().put("_id", 1001L).put("ownerEpoch", 2L);
        JsonObject u1 = new JsonObject().put("$set", new JsonObject()
                .put("functions.RESOURCE.gold", 100L)
                .put("attrVersion", 5L));
        JsonObject u2 = new JsonObject().put("$set", new JsonObject()
                .put("functions.RESOURCE.food", 200L)
                .put("attrVersion", 6L));

        Future<WriteReceipt> r1 = aggregator.submitRaw("role", q, u1, true, 1L, false);
        Future<WriteReceipt> r2 = aggregator.submitRaw("role", q, u2, true, 2L, false);

        assertEquals("同 key 两次增量应合并为 1 条待写项", 1, aggregator.pendingCount());

        // 模拟单条写（saveNow）到达时原子吸收同 key 的微批缓冲项
        BulkUpsertAggregator.CoalescedOp drained = aggregator.drainPendingForKey("role", q);
        assertNotNull(drained);
        assertEquals(0, aggregator.pendingCount());
        JsonObject mergedSet = drained.update().getJsonObject("$set");
        assertEquals("旧增量字段 gold 必须保留在合并批次中", Long.valueOf(100L), mergedSet.getLong("functions.RESOURCE.gold"));
        assertEquals("新增量字段 food 必须合并进同一批次", Long.valueOf(200L), mergedSet.getLong("functions.RESOURCE.food"));
        assertEquals("版本号必须推进到最新", Long.valueOf(6L), mergedSet.getLong("attrVersion"));

        drained.completeAll(AckStatus.APPLIED, 0L);
        assertTrue(r1.succeeded() && r1.result().isApplied());
        assertEquals(1L, r1.result().seq());
        assertTrue(r2.succeeded() && r2.result().isApplied());
        assertEquals(2L, r2.result().seq());
    }

    @Test
    public void nonCumulativeMergeDropsUnsetWhenSetReturns() {
        ShardWriteGate gate = new ShardWriteGate(0);
        BulkUpsertAggregator aggregator = new BulkUpsertAggregator(null, null, 100, 1000, 0, gate, null);
        JsonObject q = new JsonObject().put("_id", 1002L);
        JsonObject older = new JsonObject()
                .put("$unset", new JsonObject().put("items.k3", ""))
                .put("$set", new JsonObject().put("attrVersion", 4L).put("gold", 1L));
        JsonObject newer = new JsonObject()
                .put("$set", new JsonObject()
                        .put("attrVersion", 5L)
                        .put("items.k3", new JsonObject().put("n", 1)));
        aggregator.submitRaw("role", q, older, true, 1L, false);
        aggregator.submitRaw("role", q, newer, true, 2L, false);
        BulkUpsertAggregator.CoalescedOp drained = aggregator.drainPendingForKey("role", q);
        JsonObject update = drained.update();
        assertNull(update.getJsonObject("$unset"));
        assertEquals(Long.valueOf(1L), update.getJsonObject("$set").getLong("gold"));
        assertEquals(1, update.getJsonObject("$set").getJsonObject("items.k3").getInteger("n").intValue());
    }

    @Test
    public void cumulativeAbsorbKeepsOnlyTheNewerUpdate() {
        ShardWriteGate gate = new ShardWriteGate(0);
        BulkUpsertAggregator aggregator = new BulkUpsertAggregator(null, null, 100, 1000, 0, gate, null);
        JsonObject q = new JsonObject().put("_id", 1003L);
        JsonObject older = new JsonObject()
                .put("$unset", new JsonObject().put("items.k3", ""))
                .put("$set", new JsonObject().put("attrVersion", 4L).put("gold", 1L));
        aggregator.submitRaw("role", q, older, true, 1L, true);
        BulkUpsertAggregator.CoalescedOp drained = aggregator.drainPendingForKey("role", q);
        JsonObject newer = new JsonObject()
                .put("$set", new JsonObject()
                        .put("attrVersion", 5L)
                        .put("items.k3", new JsonObject().put("n", 1)))
                .put("_cumulative", true);
        JsonObject update = drained.absorbIncoming(newer, 2L, 5L, true);
        assertNull(update.getJsonObject("$unset"));
        assertNull(update.getJsonObject("$set").getValue("gold"));
        assertEquals(1, update.getJsonObject("$set").getJsonObject("items.k3").getInteger("n").intValue());
        assertEquals(Long.valueOf(5L), update.getJsonObject("$set").getLong("attrVersion"));
    }
}
