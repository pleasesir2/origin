package org.playmore.gateway.net;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.ServerWebSocket;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * {@link OutboundCoalescer} 单测（P5：出向小包合帧）。
 * <ul>
 *   <li>窗口内多帧合并为单次 writeBinaryMessage（内容按序拼接）；</li>
 *   <li>积压达 max-bytes 立即写出（不等窗口）；</li>
 *   <li>close 后丢弃积压（连接断开语义）；</li>
 *   <li>写出前 writeQueueFull 复查：慢客户端批次丢弃 + 背压回调（记账/踢出）；</li>
 *   <li>背压回调异常不影响写者循环继续消费；</li>
 *   <li>写者在途时新批次入 backlog 接力写出，顺序 = 摘取顺序（单写者保序）；</li>
 *   <li>多线程并发 offer：帧不丢失、单窗口合并为一次写出。</li>
 * </ul>
 * ServerWebSocket 使用 JDK 动态代理伪造（同 VertxWebSocketServerCloseTest 模式）。
 */
public class OutboundCoalescerTest {

    private Vertx vertx;
    private List<Buffer> writes;
    private AtomicBoolean writeQueueFull;
    /** 非 null 时首次 writeBinaryMessage 阻塞等待放行（构造写者在途场景）。 */
    private CountDownLatch blockFirstWrite;
    /** 首次写已进入 fake handler（阻塞生效）的信号。 */
    private CountDownLatch firstWriteStarted;
    private ServerWebSocket ws;

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
        // 写者身份会在多个线程间接力（单写者但非固定线程），用同步列表消除并发可见性疑虑
        writes = java.util.Collections.synchronizedList(new ArrayList<>());
        writeQueueFull = new AtomicBoolean(false);
        firstWriteStarted = new CountDownLatch(1);
        ws = fakeWebSocket();
    }

    @After
    public void tearDown() {
        // 兜底放行可能仍在阻塞的写者，避免 vertx.close join 挂起
        if (blockFirstWrite != null) {
            blockFirstWrite.countDown();
        }
        vertx.close().toCompletionStage().toCompletableFuture().join();
    }

    private ServerWebSocket fakeWebSocket() {
        return (ServerWebSocket) Proxy.newProxyInstance(
                OutboundCoalescerTest.class.getClassLoader(),
                new Class<?>[]{ServerWebSocket.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "writeBinaryMessage" -> {
                            if (blockFirstWrite != null) {
                                firstWriteStarted.countDown();
                                try {
                                    blockFirstWrite.await();
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                }
                                blockFirstWrite = null;
                            }
                            writes.add((Buffer) args[0]);
                            return Future.succeededFuture();
                        }
                        case "writeQueueFull" -> {
                            return writeQueueFull.get();
                        }
                        case "hashCode" -> {
                            return System.identityHashCode(proxy);
                        }
                        case "equals" -> {
                            return proxy == args[0];
                        }
                        case "toString" -> {
                            return "FakeServerWebSocket";
                        }
                        default -> {
                            Class<?> returnType = method.getReturnType();
                            if (returnType == boolean.class) {
                                return false;
                            }
                            if (returnType == int.class) {
                                return 0;
                            }
                            if (returnType == long.class) {
                                return 0L;
                            }
                            return null;
                        }
                    }
                });
    }

    /** 模拟 [totalLen(4)][flag(1)][cmdId(4)][body] 协议帧。 */
    private static Buffer frame(String tag) {
        Buffer body = Buffer.buffer(tag);
        return Buffer.buffer(9 + body.length())
                .appendInt(5 + body.length())
                .appendByte((byte) 1)
                .appendInt(100)
                .appendBuffer(body);
    }

    @Test
    public void windowElapsed_framesMergedIntoSingleWrite() throws Exception {
        OutboundCoalescer coalescer = new OutboundCoalescer(ws, vertx, 20, 32 * 1024);
        coalescer.offer(frame("A"));
        coalescer.offer(frame("B"));
        coalescer.offer(frame("C"));

        // 窗口内未写出：单缓冲积压
        assertEquals(0, writes.size());
        assertEquals(3, coalescer.mergedMsgs());
        assertTrue(coalescer.pendingBytes() > 0);

        // 等待窗口到期（20ms 窗口，150ms 裕量）
        Thread.sleep(150);

        // 合并为单次写出，内容按序拼接
        assertEquals(1, writes.size());
        assertEquals(0, coalescer.pendingBytes());
        String written = writes.get(0).toString();
        assertTrue(written.contains("A"));
        assertTrue(written.contains("B"));
        assertTrue(written.contains("C"));
        assertTrue(written.indexOf("A") < written.indexOf("B"));
        assertTrue(written.indexOf("B") < written.indexOf("C"));
    }

    @Test
    public void reachedMaxBytes_flushedImmediately() {
        // 窗口设大（10s），靠字节上限触发立即写出；单帧 10 字节，上限 12 字节：
        // 第一帧不触发，第二帧累积 20 字节 ≥ 12 → 立即写出（无需等待窗口）
        OutboundCoalescer coalescer = new OutboundCoalescer(ws, vertx, 10_000, 12);
        coalescer.offer(frame("X"));
        assertEquals(0, writes.size());
        coalescer.offer(frame("Y"));
        assertEquals("达到字节上限应立即写出", 1, writes.size());
        assertEquals(0, coalescer.pendingBytes());
        String written = writes.get(0).toString();
        assertTrue(written.contains("X"));
        assertTrue(written.contains("Y"));
    }

    @Test
    public void closed_pendingDropped() throws Exception {
        OutboundCoalescer coalescer = new OutboundCoalescer(ws, vertx, 20, 32 * 1024);
        coalescer.offer(frame("A"));
        coalescer.close();

        // 关闭后窗口到期也不写出（连接已断，积压丢弃）
        Thread.sleep(150);
        assertEquals(0, writes.size());
        // 关闭后的 offer 同样被拒
        coalescer.offer(frame("B"));
        assertEquals(0, writes.size());
        // 关闭后的 offerUrgent 同样被拒（连接已断，关键帧也无处可发）
        coalescer.offerUrgent(frame("U"));
        assertEquals(0, writes.size());
    }

    /**
     * offerUrgent（关键回包路径）：追加进当前积压并<b>立即</b>摘取写出——零窗口等待，
     * 且不插队（先积压的帧在前，urgent 在尾部）。
     */
    @Test
    public void urgentOffer_appendedAndFlushedImmediately() {
        // 窗口 10s：普通 offer 绝不会在窗口内写出，只有 urgent 能触发立即写出
        OutboundCoalescer coalescer = new OutboundCoalescer(ws, vertx, 10_000, 32 * 1024);
        coalescer.offer(frame("A"));
        coalescer.offer(frame("B"));
        assertEquals(0, writes.size());

        coalescer.offerUrgent(frame("CRIT"));

        assertEquals("urgent 应立即写出（不等窗口）", 1, writes.size());
        assertEquals(0, coalescer.pendingBytes());
        String written = writes.get(0).toString();
        // 全局相对顺序：先积压的 A、B 在前，urgent 追加在尾部（不插队）
        assertTrue(written.contains("A") && written.contains("B") && written.contains("CRIT"));
        assertTrue(written.indexOf("A") < written.indexOf("B"));
        assertTrue(written.indexOf("B") < written.indexOf("CRIT"));

        // 无积压时 urgent 单帧也立即写出
        coalescer.offerUrgent(frame("SOLO"));
        assertEquals(2, writes.size());
        assertTrue(writes.get(1).toString().contains("SOLO"));
    }

    /**
     * onWritable 回调（背压恢复的权威判定点）：只在批次<b>真正写出成功</b>时触发；
     * 队列满导致丢弃时不触发。
     * <p>
     * 回归意义：合帧模式下 offer 时的 writeQueueFull 只是入队瞬间快照，若由 offer 侧
     * 清除背压计时，慢客户端的累积时长会被反复清零、永远踢不掉（保护失效）。故清除
     * 时机必须绑定真正写出。
     */
    @Test
    public void writableCallback_firedOnlyOnSuccessfulWrite() {
        java.util.concurrent.atomic.AtomicInteger writable = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicInteger dropped = new java.util.concurrent.atomic.AtomicInteger();
        OutboundCoalescer coalescer = new OutboundCoalescer(ws, vertx, 20, 12,
                64, dropped::incrementAndGet, writable::incrementAndGet);

        // 队列满：AB 批被丢弃 → 只记背压，不算恢复
        writeQueueFull.set(true);
        coalescer.offer(frame("A"));
        coalescer.offer(frame("B"));
        assertEquals(0, writes.size());
        assertEquals(1, dropped.get());
        assertEquals("丢弃时不应视为可写恢复", 0, writable.get());

        // 队列恢复：CD 批写出成功 → 触发恢复回调
        writeQueueFull.set(false);
        coalescer.offer(frame("C"));
        coalescer.offer(frame("D"));
        assertEquals(1, writes.size());
        assertEquals("写成功应触发可写恢复", 1, writable.get());
        assertEquals("恢复后不应新增丢弃", 1, dropped.get());
    }

    /**
     * 写队列溢出保护（max-backlog）：写者滞留期间写队列达上限，最新批次被丢弃；
     * 已入队批次在写者放行后按序写出。
     */
    @Test
    public void backlogOverflow_newestBatchDropped() throws Exception {
        // maxBacklog=1：首批由写者持有（不在队列），队列里再挂 1 批即达上限
        OutboundCoalescer coalescer = new OutboundCoalescer(ws, vertx, 10_000, 12, 1, null, null);
        blockFirstWrite = new CountDownLatch(1);

        Thread offerer = new Thread(() -> {
            coalescer.offer(frame("X")); // 首帧入积压
            coalescer.offer(frame("Y")); // 达量 → 本线程成为写者，写出阻塞在 gate
        });
        offerer.start();
        assertTrue("首写应已进入 fake handler", firstWriteStarted.await(5, java.util.concurrent.TimeUnit.SECONDS));

        // 写者滞留期间：AB 批入队（backlog=1，达上限）
        coalescer.offer(frame("A"));
        coalescer.offer(frame("B"));
        // CD 批摘取时队列已满 → 溢出丢弃
        coalescer.offer(frame("C"));
        coalescer.offer(frame("D"));

        blockFirstWrite.countDown(); // 放行写者 → 写出 XY 批，接力消费 AB 批
        offerer.join(5_000);

        long deadline = System.currentTimeMillis() + 2_000;
        while (writes.size() < 2 && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(2, writes.size());
        String all = writes.get(0).toString() + writes.get(1).toString();
        assertTrue("XY 批与 AB 批应写出", all.contains("X") && all.contains("Y")
                && all.contains("A") && all.contains("B"));
        assertTrue("溢出批次 CD 应被丢弃", !all.contains("C") && !all.contains("D"));
    }

    /**
     * 写出前背压复查：offer 检查通过后、窗口期内出站队列转满（慢客户端），
     * flush 时丢弃整批——不再把积压继续写进 Netty 缓冲，并触发背压回调（慢客户端记账）。
     */
    @Test
    public void writeQueueFullAtFlush_batchDropped() throws Exception {
        java.util.concurrent.atomic.AtomicInteger callbacks = new java.util.concurrent.atomic.AtomicInteger();
        OutboundCoalescer coalescer = new OutboundCoalescer(ws, vertx, 20, 32 * 1024,
                64, callbacks::incrementAndGet, null);
        coalescer.offer(frame("A"));
        coalescer.offer(frame("B"));
        // 模拟窗口期内客户端变慢（offer 侧检查已通过，写出时队列转满）
        writeQueueFull.set(true);

        Thread.sleep(150); // 窗口到期 → flush → 写前复查 → 丢弃

        assertEquals("队列满时应丢弃整批", 0, writes.size());
        assertEquals(0, coalescer.pendingBytes());
        assertEquals("背压回调应被触发（慢客户端记账）", 1, callbacks.get());
    }

    /**
     * 背压回调异常不影响写者循环：回调抛错后后续批次照常写出。
     */
    @Test
    public void backpressureCallbackThrows_writingContinues() {
        OutboundCoalescer coalescer = new OutboundCoalescer(ws, vertx, 20, 12,
                64, () -> { throw new IllegalStateException("kick failed"); }, null);
        writeQueueFull.set(true);
        // AB 批达量 → 写出复查发现队列满 → 丢弃 + 回调抛异常
        coalescer.offer(frame("A"));
        coalescer.offer(frame("B"));
        assertEquals(0, writes.size());

        writeQueueFull.set(false); // 队列恢复
        coalescer.offer(frame("C"));
        coalescer.offer(frame("D")); // CD 批应照常写出（写者循环未被回调异常打断）

        assertEquals("回调异常后写者循环应继续", 1, writes.size());
        String written = writes.get(0).toString();
        assertTrue(written.contains("C") && written.contains("D"));
    }

    /**
     * 单写者保序回归：写者阻塞在首批写出期间，新摘取的批次只能入 backlog；
     * 写者放行后按摘取顺序接力写出（第一批先于第二批）。
     */
    @Test
    public void writerBusy_backlogDrainedInOrder() throws Exception {
        OutboundCoalescer coalescer = new OutboundCoalescer(ws, vertx, 10_000, 12);
        blockFirstWrite = new CountDownLatch(1);

        Thread offerer = new Thread(() -> {
            coalescer.offer(frame("X")); // 首帧入积压
            coalescer.offer(frame("Y")); // 达量 → 本线程成为写者，写出阻塞在 gate
        });
        offerer.start();
        assertTrue("首写应已进入 fake handler", firstWriteStarted.await(5, java.util.concurrent.TimeUnit.SECONDS));

        // 写者在途（阻塞）期间摘取新批次 → 入 backlog 排队
        coalescer.offer(frame("A"));
        coalescer.flush(); // 手动触发摘取（模拟 timer 到期路径）

        blockFirstWrite.countDown(); // 放行写者 → 接力消费 backlog
        offerer.join(5_000);

        // 等待写者接力写出第二批（drainWrites 循环）
        long deadline = System.currentTimeMillis() + 2_000;
        while (writes.size() < 2 && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(2, writes.size());
        String firstBatch = writes.get(0).toString();
        String secondBatch = writes.get(1).toString();
        assertTrue("第一批应为达量摘取的 XY", firstBatch.contains("X") && firstBatch.contains("Y"));
        assertTrue("第二批应为后续摘取的 A", secondBatch.contains("A"));
    }

    /**
     * 保序回归（摘取 + 入队原子性）：生产者顺序 offer seq，另一线程并发 flush 争抢摘取。
     * <p>
     * 若「摘取」与「入队」分处两次加锁，摘走 batchN 的线程被抢占期间，另一线程可摘走并
     * 先入队 batchN+1 → 写出乱序。断言所有写出批次拼接后的 seq 全局单调递增。
     */
    @Test
    public void concurrentTakeAndFlush_globalOrderPreserved() throws Exception {
        int total = 800;
        // 窗口极短 + 字节上限小：让「达量摘取」与「窗口 flush」高频并发争抢
        OutboundCoalescer coalescer = new OutboundCoalescer(ws, vertx, 1, 64);
        AtomicBoolean producing = new AtomicBoolean(true);

        Thread flusher = new Thread(() -> {
            while (producing.get()) {
                coalescer.flush();
                Thread.onSpinWait();
            }
        });
        flusher.start();

        for (int i = 0; i < total; i++) {
            coalescer.offer(frame("s" + String.format("%04d", i)));
        }
        producing.set(false);
        flusher.join(10_000);
        coalescer.flush();
        Thread.sleep(200); // 等待在途写者收尾

        // 按写出顺序拼接：seq 必须全局单调递增（不丢帧、不乱序）
        StringBuilder all = new StringBuilder();
        synchronized (writes) {
            for (Buffer b : writes) {
                all.append(b.toString());
            }
        }
        String concatenated = all.toString();
        int prevIdx = -1;
        for (int i = 0; i < total; i++) {
            int idx = concatenated.indexOf("s" + String.format("%04d", i));
            assertTrue("帧缺失: s" + i, idx >= 0);
            assertTrue("写出乱序: s" + i + " 出现在前一帧之前", idx > prevIdx);
            prevIdx = idx;
        }
    }

    /**
     * 多线程并发 offer（多 gRPC event-loop 场景）：帧不丢失、不达量时单窗口合并为一次写出。
     */
    @Test
    public void concurrentOffers_allMergedInOneWindow() throws Exception {
        int threads = 4;
        int perThread = 50;
        // 窗口放大（500ms）确保全部 offer 落入同一窗口；tag 定宽编号避免 contains 前缀歧义
        OutboundCoalescer coalescer = new OutboundCoalescer(ws, vertx, 500, 32 * 1024);

        Thread[] ts = new Thread[threads];
        for (int t = 0; t < threads; t++) {
            final int idx = t;
            ts[t] = new Thread(() -> {
                for (int i = 0; i < perThread; i++) {
                    coalescer.offer(frame("t" + idx + "m" + String.format("%03d", i)));
                }
            });
            ts[t].start();
        }
        for (Thread t : ts) {
            t.join(10_000);
        }

        // 全部帧落入同一积压（无丢失、无提前达量）
        assertEquals(threads * perThread, coalescer.mergedMsgs());

        Thread.sleep(700); // 等窗口到期合并写出

        assertEquals(1, writes.size());
        String written = writes.get(0).toString();
        for (int t = 0; t < threads; t++) {
            for (int i = 0; i < perThread; i++) {
                assertTrue("帧缺失: t" + t + "m" + i, written.contains("t" + t + "m" + String.format("%03d", i)));
            }
        }
    }
}
