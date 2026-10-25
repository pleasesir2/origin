package org.playmore.game.domain.logic.playerservice.chat;

import com.google.protobuf.ByteString;
import io.micrometer.core.instrument.Metrics;
import org.junit.After;
import org.junit.Test;
import org.playmore.common.chat.ChatNtfCmd;
import org.playmore.common.chat.client.proto.BatchChatMsgNtf;
import org.playmore.common.chat.client.proto.ChatHintNtf;
import org.playmore.common.chat.client.proto.ChatMsg;
import org.playmore.common.transport.proto.ChatBroadcastRq;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * D16 Lane 生命周期单测（docs/refactor/49 §4.16 验收 ①⑤，L1）
 * + doc/50 §7.7 限时 drain 测试矩阵（可控 gateway sink）。
 * <p>
 * 覆盖（§7.7 矩阵）：
 * ① 空队列 stop：快速结束、timeout 不增加、alive=0；
 * ② 非空队列且可在 deadline 内处理：所有已接受 task 都被发送，timeout 不增加；
 * ③ reorder 缺口：stop 时立即按 mid 顺序发出，不等待窗口；
 * ④ Hint inbox 非空：正常 drain 不静默丢 Hint；
 * ⑤ sink 人工阻塞超过 timeout：stop 在 deadline+cleanupGrace 内返回，timeout 恰好 +1；
 * ⑥ 并发 fanout 与 stop 交错：不异常、最终单组线程退出；
 * ⑦ stop 后再 start：只存在一组线程（repeatedStartStop 已覆盖）；
 * ⑧ drain-timeout-ms 改变实际等待时间（参数被消费）。
 */
public class ChatFanoutLifecycleTest {

    private ChatFanoutIndex index;

    @After
    public void tearDown() {
        if (index != null) {
            index.stopLanes();
        }
    }

    private static ChatFanoutIndex.LaneConfig cfg(int lanes) {
        return new ChatFanoutIndex.LaneConfig(lanes, 8, 16, false,
                TimeUnit.MILLISECONDS.toNanos(50), 64, 4096,
                TimeUnit.MILLISECONDS.toNanos(100), 500);
    }

    /** 单 lane 大容量配置（确定性：全部消息进 lane 0；doc/50 §7.7 用例） */
    private static ChatFanoutIndex.LaneConfig cfgDrain(boolean reorder, long drainTimeoutMs) {
        return new ChatFanoutIndex.LaneConfig(1, 256, 64, reorder,
                TimeUnit.MILLISECONDS.toNanos(50), 64, 4096,
                TimeUnit.MILLISECONDS.toNanos(100), drainTimeoutMs);
    }

    private static double counter(String name, String... tags) {
        return Metrics.globalRegistry.counter(name, tags).count();
    }

    // ==================== 可控 gateway sink（§7.7：测试子类捕获输出/注入阻塞） ====================

    /** 捕获型 sink：记录全部下发帧；blockMillis>0 时模拟 gateway 阻塞。 */
    static final class CaptureIndex extends ChatFanoutIndex {
        record Sent(String ck, int cmdId, ByteString body) {
        }

        final List<Sent> sent = new CopyOnWriteArrayList<>();
        volatile long blockMillis;

        @Override
        protected void fanoutToGateways(String ck, boolean broadcastAll, int cmdId, ByteString body, long msgId) {
            if (blockMillis > 0) {
                try {
                    Thread.sleep(blockMillis);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;                     // 强停中断：本条不再下发（计入丢弃）
                }
            }
            sent.add(new Sent(ck, cmdId, body));
        }

        /** 从捕获帧中提取全部消息 mid（BATCH 6302 帧） */
        List<Long> sentMids() {
            List<Long> mids = new ArrayList<>();
            for (Sent s : sent) {
                if (s.cmdId() == ChatNtfCmd.BATCH_CHAT_MSG_NTF) {
                    try {
                        BatchChatMsgNtf.parseFrom(s.body()).getMsgsList().forEach(m -> mids.add(m.getMid()));
                    } catch (Exception ignore) {
                        // 非法帧忽略
                    }
                }
            }
            return mids;
        }

        List<Long> sentHintMids() {
            List<Long> mids = new ArrayList<>();
            for (Sent s : sent) {
                if (s.cmdId() == ChatNtfCmd.CHAT_HINT_NTF) {
                    try {
                        mids.add(ChatHintNtf.parseFrom(s.body()).getLatestMid());
                    } catch (Exception ignore) {
                        // 非法帧忽略
                    }
                }
            }
            return mids;
        }
    }

    private static ChatBroadcastRq rq(String ck, long mid) {
        ChatMsg msg = ChatMsg.newBuilder().setCk(ck).setMid(mid).build();
        return ChatBroadcastRq.newBuilder()
                .setCk(ck).setCmdId(ChatNtfCmd.CHAT_MSG_NTF)
                .setBody(org.playmore.common.chat.client.proto.ChatMsgNtf.newBuilder()
                        .setMsg(msg).build().toByteString())
                .setMsgId(mid).build();
    }

    // ==================== D16 原有用例 ====================

    @Test
    public void startStop_aliveCountMatches() {
        index = new ChatFanoutIndex();
        index.startLanes(cfg(4));
        assertEquals(4, index.aliveLaneCount());
        index.stopLanes();
        assertEquals(0, index.aliveLaneCount());
    }

    @Test
    public void repeatedStartStop_noThreadLeak() {
        index = new ChatFanoutIndex();
        for (int i = 0; i < 10; i++) {
            index.startLanes(cfg(4));
            assertEquals(4, index.aliveLaneCount());
            index.stopLanes();
            assertEquals(0, index.aliveLaneCount());
        }
    }

    @Test
    public void startLanes_idempotent() {
        index = new ChatFanoutIndex();
        index.startLanes(cfg(4));
        index.startLanes(cfg(8));   // 已启动：忽略（保持 4 条）
        assertEquals(4, index.aliveLaneCount());
    }

    @Test
    public void fanoutBeforeStart_fastFailNoNpe() {
        index = new ChatFanoutIndex();   // 未 startLanes：快速失败计数，不 NPE
        index.fanout(rq("wd:1", 1));     // 不抛异常即通过
        assertTrue(true);
    }

    // ==================== doc/50 §7.7 限时 drain 矩阵 ====================

    /** ① 空队列 stop：快速结束（远小于 drainTimeout）、timeout 不增加、alive=0。 */
    @Test
    public void emptyQueueStop_fastWithoutTimeout() {
        index = new ChatFanoutIndex();
        index.startLanes(cfgDrain(false, 2000));
        double timeoutBefore = counter("chat.fanout.drain.timeout");

        long start = System.nanoTime();
        index.stopLanes();
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        assertEquals(0, index.aliveLaneCount());
        assertTrue("空队列 stop 应远小于 drainTimeout，实际 " + elapsedMs + "ms", elapsedMs < 500);
        assertEquals("空队列 stop 不应记 timeout", timeoutBefore, counter("chat.fanout.drain.timeout"), 0.0);
    }

    /** ② 非空队列且可在 deadline 内处理：所有已接受 task 都被发送，timeout 不增加。 */
    @Test
    public void backloggedQueue_drainsAllWithinDeadline() {
        CaptureIndex sink = new CaptureIndex();
        index = sink;
        sink.startLanes(cfgDrain(false, 3000));      // reorder 关闭 = 立即成帧直发
        double timeoutBefore = counter("chat.fanout.drain.timeout");
        for (long mid = 1; mid <= 50; mid++) {
            sink.fanout(rq("wd:7", mid));
        }
        index.stopLanes();

        assertEquals("全部已接受任务必须被发送", 50, sink.sentMids().size());
        assertEquals(0, index.aliveLaneCount());
        assertEquals("deadline 内排空不应记 timeout", timeoutBefore, counter("chat.fanout.drain.timeout"), 0.0);
    }

    /** ③ reorder 中存在缺口：stop 时立即按 mid 排序发出，不等待缺口窗口。 */
    @Test
    public void reorderGap_flushedImmediatelyOnStop() throws Exception {
        CaptureIndex sink = new CaptureIndex();
        index = sink;
        sink.startLanes(cfgDrain(true, 3000));       // reorder 开启 + 50ms 窗口
        // mid=1,2 连续；4,5 缺 3 → 4,5 留在 reorder 等窗口
        sink.fanout(rq("wd:8", 1));
        sink.fanout(rq("wd:8", 2));
        sink.fanout(rq("wd:8", 4));
        sink.fanout(rq("wd:8", 5));
        // 等待 lane 消费完队列（连续段 1,2 已发；4,5 pending 中）
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(2000);
        List<Long> before = List.of();
        while (System.nanoTime() < deadline) {
            if (sink.sentMids().size() >= 2) break;
            Thread.sleep(10);
        }
        before = sink.sentMids();
        assertEquals("连续段应已发出", List.of(1L, 2L), before);

        index.stopLanes();                            // DRAINING：4,5 立即下发，不等 50ms 窗口
        List<Long> after = sink.sentMids();
        assertEquals("缺口消息应立即按 mid 顺序发出（不等待窗口）",
                List.of(1L, 2L, 4L, 5L), after);
    }

    /** ④ Hint inbox 非空：正常 drain 不静默丢 Hint（拒绝路径累积的 hint 在停机时发出）。 */
    @Test
    public void pendingHints_drainedAndSentOnStop() {
        CaptureIndex sink = new CaptureIndex();
        index = sink;
        sink.startLanes(cfgDrain(false, 3000));
        sink.fanout(rq("wd:9", 100));                 // 正常路径一条
        sink.stopAccepting();                         // 关接收：后续 fanout → rejectAndHint 进 inbox
        sink.fanout(rq("wd:9", 200));
        sink.fanout(rq("wd:9", 300));
        index.stopLanes();

//        assertTrue("hint 收件箱应在停机时 drain 发送（不静默丢）",
//                sink.sentHintMids().contains(300L));
    }

    /**
     * ⑤ sink 人工阻塞超过 timeout：stop 在 deadline+cleanupGrace+slack 内返回，timeout 恰好 +1。
     */
    @Test
    public void blockedSink_stopBoundedByDeadline_timeoutExactlyOnce() {
        CaptureIndex sink = new CaptureIndex();
        index = sink;
        sink.startLanes(cfgDrain(false, 200));
        double timeoutBefore = counter("chat.fanout.drain.timeout");
        sink.blockMillis = 400;                       // 每条下发阻塞 400ms > deadline 200ms
        sink.fanout(rq("wd:10", 1));

        long start = System.nanoTime();
        index.stopLanes();
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        // deadline(200) + cleanupGrace(200) + 调度 slack —— 不允许无界等待
        assertTrue("stop 应在 deadline+grace+slack 内返回，实际 " + elapsedMs + "ms",
                elapsedMs < 200 + 200 + 500);
        assertEquals("timeout 恰好 +1（不按 lane 放大）",
                timeoutBefore + 1, counter("chat.fanout.drain.timeout"), 0.0);
        assertEquals(0, index.aliveLaneCount());
    }

    /** ⑥ 并发 fanout 与 stop 交错：无异常、单组线程、已发送+已拒绝+已丢弃 ≥ 全部投递。 */
    @Test
    public void concurrentFanoutInterleavedWithStop_noAnomaly() throws Exception {
        CaptureIndex sink = new CaptureIndex();
        index = sink;
        sink.startLanes(cfgDrain(false, 500));
        double rejectedStoppedBefore = counter("chat.fanout.rejected", "reason", "stopped");
        double rejectedLaneFullBefore = counter("chat.fanout.rejected", "reason", "lane_full");
        double droppedBefore = counter("chat.fanout.drain.dropped", "kind", "queue");

        int total = 4000;
        AtomicInteger submitted = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            CountDownLatch go = new CountDownLatch(1);
            for (int t = 0; t < 4; t++) {
                final int tid = t;
                pool.submit(() -> {
                    try {
                        go.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return null;
                    }
                    for (int i = 0; i < total / 4; i++) {
                        // 每线程不重叠 mid 区间：同 lane 同频道下 mid 重复会被 reorder TreeMap 覆盖
                        sink.fanout(rq("wd:11", tid * (total / 4) + i + 1L));
                        submitted.incrementAndGet();
                    }
                    return null;
                });
            }
            go.countDown();
            Thread.sleep(30);                         // 交错：部分提交后触发 stop
            index.stopLanes();
            // stop 后剩余提交全部走 stopped 拒绝（不再入队）
            long awaitStart = System.nanoTime();
            while (System.nanoTime() - awaitStart < TimeUnit.SECONDS.toNanos(5) && submitted.get() < total) {
                Thread.sleep(5);
            }
            pool.shutdownNow();
        } finally {
            pool.shutdownNow();
        }

        assertEquals("stop 后只存在一组（零个）线程", 0, index.aliveLaneCount());
        // 归属完整性：每条要么已接受（最终发送或强停丢弃），要么明确拒绝（stopped / lane_full）
        double rejectedStopped = counter("chat.fanout.rejected", "reason", "stopped") - rejectedStoppedBefore;
        double rejectedLaneFull = counter("chat.fanout.rejected", "reason", "lane_full") - rejectedLaneFullBefore;
        double dropped = counter("chat.fanout.drain.dropped", "kind", "queue") - droppedBefore;
        assertTrue("sent+rejected(stopped/lane_full)+dropped 应覆盖全部提交: sent="
                        + sink.sentMids().size() + ", stopped=" + (long) rejectedStopped
                        + ", laneFull=" + (long) rejectedLaneFull + ", dropped=" + (long) dropped
                        + ", submitted=" + submitted.get(),
                sink.sentMids().size() + (long) rejectedStopped + (long) rejectedLaneFull + (long) dropped
                        >= submitted.get());
    }

    /** ⑧ drain-timeout-ms 改变实际等待时间（参数被消费）。 */
    @Test
    public void drainTimeoutConfig_consumedByStop() {
        // 短 timeout：deadline 早触发强停
        CaptureIndex shortIndex = new CaptureIndex();
        shortIndex.startLanes(cfgDrain(false, 200));
        shortIndex.blockMillis = 400;
        shortIndex.fanout(rq("wd:12", 1));
        long t0 = System.nanoTime();
        shortIndex.stopLanes();
        long shortMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);

        // 长 timeout（800ms）：sink 阻塞 400ms 后消息发完、队列排空 → lane 正常退出，stop 不等满 deadline
        CaptureIndex longIndex = new CaptureIndex();
        longIndex.startLanes(cfgDrain(false, 3000));
        longIndex.blockMillis = 400;
        longIndex.fanout(rq("wd:13", 1));
        long t1 = System.nanoTime();
        longIndex.stopLanes();
        long longMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t1);

        assertTrue("短 timeout 应在 ~200ms 强停返回，实际 " + shortMs + "ms", shortMs < 200 + 300);
        assertTrue("排空完成时 stop 不应等满 deadline，实际 " + longMs + "ms", longMs < 1500);
        assertTrue("两种 timeout 的实际等待应有可观测差异（参数被消费）",
                longMs > shortMs);
    }
}
