package org.playmore.common.wal;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.DataOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * WAL 恢复与 checkpoint 门控的故障回归（P0 修复验证）。
 * <ul>
 *   <li>recover() 部分重放失败时<b>不得</b>写 checkpoint——否则失败记录在下次恢复时被跳过（数据永久丢失）</li>
 *   <li>存在「已写 WAL 未确认落库」批次时，checkpoint 被水位门控跳过</li>
 *   <li>completeBatch（数据确认落库）后 checkpoint 才推进；成功批次级联释放被覆盖的更早失败批次</li>
 *   <li>WalWriteDomain 有界队列满时 fail-fast 背压（不阻塞提交线程）</li>
 * </ul>
 *
 * @author playmore
 */
public class MapDbWalStoreRecoverTest {

    private Path walDir;
    private MapDbWalStore store;

    @Before
    public void setUp() throws IOException {
        walDir = Files.createTempDirectory("playmore-wal-test-");
        store = new MapDbWalStore(walDir);
    }

    @After
    public void tearDown() throws IOException {
        store.close();
        try (var paths = Files.walk(walDir)) {
            paths.sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                    // 清理失败不影响断言
                }
            });
        }
    }

    // ==================== 异步等待桥接（测试线程非 Vert.x 线程） ====================

    private static long awaitSeq(Future<Long> future) throws Exception {
        CompletableFuture<Long> cf = new CompletableFuture<>();
        future.onComplete(ar -> {
            if (ar.succeeded()) {
                cf.complete(ar.result());
            } else {
                cf.completeExceptionally(ar.cause());
            }
        });
        return cf.get(5, TimeUnit.SECONDS);
    }

    private static void awaitVoid(Future<Void> future) throws Exception {
        CompletableFuture<Void> cf = new CompletableFuture<>();
        future.onComplete(ar -> {
            if (ar.succeeded()) {
                cf.complete(null);
            } else {
                cf.completeExceptionally(ar.cause());
            }
        });
        cf.get(5, TimeUnit.SECONDS);
    }

    // ==================== recover：失败不 checkpoint（P0-3） ====================

    @Test
    public void recover_部分重放失败_不得写checkpoint() throws IOException {
        store.writeAheadBatch(List.of(
                new MapDbWalStore.PendingWrite("t", 1L, new JsonObject().put("v", "a"), false)));
        store.writeAheadBatch(List.of(
                new MapDbWalStore.PendingWrite("t", 2L, new JsonObject().put("v", "b"), false)));

        AtomicInteger calls = new AtomicInteger();
        store.setRecoverCallback(new MapDbWalStore.RecoverCallback() {
            @Override
            public void replayPut(String collectionName, JsonObject document) {
                if (calls.incrementAndGet() == 2) {
                    throw new RuntimeException("simulated replay failure");
                }
            }

            @Override
            public void replayDelete(String collectionName, String entityId) {
            }
        });

        int recovered = store.recover();

        assertEquals(1, recovered);
        assertTrue("失败记录必须保持未 checkpoint（下次恢复可重试）", store.checkNeedRecover());
    }

    @Test
    public void recover_全部成功_写checkpoint() throws IOException {
        store.writeAheadBatch(List.of(
                new MapDbWalStore.PendingWrite("t", 1L, new JsonObject().put("v", "a"), false)));
        store.setRecoverCallback(new MapDbWalStore.RecoverCallback() {
            @Override
            public void replayPut(String collectionName, JsonObject document) {
                // 全部成功
            }

            @Override
            public void replayDelete(String collectionName, String entityId) {
            }
        });

        store.recover();

        assertFalse("全部重放成功后应写 checkpoint", store.checkNeedRecover());
    }

    @Test
    public void readSinceLastCheckpoint_截断后仍读到0号段之后的现存段() throws Exception {
        Path dir = Files.createTempDirectory("playmore-wal-gap-");
        try {
            WalRecord record = WalRecord.put(3L, "worldentity:9", new JsonObject().put("hp", 4).encode());
            try (DataOutputStream out = new DataOutputStream(new FileOutputStream(dir.resolve("entity_wal.2.wal").toFile()))) {
                record.writeTo(out);
            }
            WalReader reader = new WalReader(dir, "entity_wal");
            List<WalRecord> records = reader.readSinceLastCheckpoint(0);
            assertEquals(1, records.size());
            assertEquals("worldentity:9", records.get(0).key());
        } finally {
            try (var paths = Files.walk(dir)) {
                paths.sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
                    try {
                        Files.deleteIfExists(p);
                    } catch (IOException ignored) {
                        // 清理失败不影响断言
                    }
                });
            }
        }
    }

    @Test
    public void checkpoint_同步入口同样不绕过未确认批次() throws Exception {
        long seq = awaitSeq(store.writeAheadBatchAsync(List.of(
                new MapDbWalStore.PendingWrite("t", 9L, new JsonObject().put("v", "x"), false))));
        store.checkpoint();
        assertTrue(store.hasOutstandingBatches());
        assertTrue(store.checkNeedRecover());

        store.completeBatch(seq);
        store.checkpoint();
        assertFalse(store.hasOutstandingBatches());
        assertFalse(store.checkNeedRecover());
    }

    // ==================== checkpoint 水位门控（P0-4） ====================

    @Test
    public void checkpoint_存在未确认批次时被门控_确认后推进() throws Exception {
        long seq = awaitSeq(store.writeAheadBatchAsync(List.of(
                new MapDbWalStore.PendingWrite("t", 1L, new JsonObject().put("v", "a"), false))));
        assertTrue("WAL 已写未确认落库，水位登记应存在", store.hasOutstandingBatches());

        awaitVoid(store.checkpointAsync());
        assertTrue("有未确认批次时 checkpoint 不得推进", store.checkNeedRecover());

        store.completeBatch(seq);
        assertFalse(store.hasOutstandingBatches());

        awaitVoid(store.checkpointAsync());
        assertFalse("水位清空后 checkpoint 应推进", store.checkNeedRecover());
    }

    @Test
    public void completeBatch_级联释放被成功批次覆盖的更早失败批次() throws Exception {
        // 批次 A：WAL 已写、DB ACK 失败（不 completeBatch，水位保留）
        awaitSeq(store.writeAheadBatchAsync(List.of(
                new MapDbWalStore.PendingWrite("t", 1L, new JsonObject().put("v", "a1"), false))));
        assertTrue(store.hasOutstandingBatches());

        // 批次 B：重试批次，覆盖 A 的 key（全量 PUT），成功落库
        long seqB = awaitSeq(store.writeAheadBatchAsync(List.of(
                new MapDbWalStore.PendingWrite("t", 1L, new JsonObject().put("v", "a2"), false),
                new MapDbWalStore.PendingWrite("t", 2L, new JsonObject().put("v", "b"), false))));

        store.completeBatch(seqB);

        assertFalse("B 成功覆盖 A 的全部 key，A 应被级联释放", store.hasOutstandingBatches());
    }

    @Test
    public void completeBatch_未覆盖的key不得级联释放() throws Exception {
        // 批次 A：key t:1（失败，保留）
        awaitSeq(store.writeAheadBatchAsync(List.of(
                new MapDbWalStore.PendingWrite("t", 1L, new JsonObject().put("v", "a"), false))));
        // 批次 B：不同 key，成功
        long seqB = awaitSeq(store.writeAheadBatchAsync(List.of(
                new MapDbWalStore.PendingWrite("t", 2L, new JsonObject().put("v", "b"), false))));

        store.completeBatch(seqB);

        assertTrue("B 未覆盖 A 的 key，A 的水位必须保留", store.hasOutstandingBatches());
    }

    // ==================== WalWriteDomain 有界队列背压 ====================

    @Test
    public void walWriteDomain_队列满_fail_fast不阻塞() throws Exception {
        // 容量 2（Disruptor 槽位在事件执行完才释放）：blocking 占槽执行中，queued 占下一个槽，
        // rejected 在环满时必须立即失败（尝试抛入，不阻塞提交线程）
        try (WalWriteDomain domain = new WalWriteDomain("wal-test", 2).start()) {
            java.util.concurrent.CountDownLatch block = new java.util.concurrent.CountDownLatch(1);
            Future<Boolean> blocking = domain.submit(() -> {
                block.await(5, TimeUnit.SECONDS);
                return true;
            });
            // 写线程被阻塞，本任务入队（占满容量 1 的队列）
            Future<Boolean> queued = domain.submit(() -> true);
            // 队列已满：再提交必须 fail-fast，不阻塞提交线程
            Future<Boolean> rejected = domain.submit(() -> true);

            assertFalse("队列满时必须立即失败（背压）", rejected.succeeded());
            assertTrue(rejected.cause() instanceof WalWriteDomain.WalWriteBusyException);
            block.countDown();
            assertTrue(awaitSeqFuture(blocking));
            assertTrue(awaitSeqFuture(queued));
        }
    }

    private static boolean awaitSeqFuture(Future<Boolean> future) throws Exception {
        CompletableFuture<Boolean> cf = new CompletableFuture<>();
        future.onComplete(ar -> {
            if (ar.succeeded()) {
                cf.complete(ar.result());
            } else {
                cf.completeExceptionally(ar.cause());
            }
        });
        return cf.get(5, TimeUnit.SECONDS);
    }
}
