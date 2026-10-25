package org.playmore.game.domain.logic.playerservice.chat;

import com.google.protobuf.ByteString;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.common.chat.ChatNtfCmd;
import org.playmore.common.chat.client.proto.BatchChatMsgNtf;
import org.playmore.common.chat.client.proto.ChatHintNtf;
import org.playmore.common.chat.client.proto.ChatMsg;
import org.playmore.common.chat.client.proto.ChatMsgNtf;
import org.playmore.common.transport.proto.ChatBroadcastRq;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;

/**
 * D2 reorder 状态机单测（docs/refactor/49 §4.2 验收 ①~⑥，L1 直驱：同步确定性）。
 * <p>
 * 覆盖：① 3,1,2 同批一帧序 1,2,3；② 缺口窗口内扣留 + 补投立即放行且无 Hint；
 * ③ 窗口超时强制下发 + Hint；④ pending 超限立即 flush（cause=overflow）；
 * ⑤ 频道数超限淘汰前 pending 已下发；⑥ enabled=false 等价旧行为。
 */
public class ChatFanoutReorderTest {

    /** 捕获输出口（覆写扇出出口，绕开 gateway client） */
    static final class CapturingIndex extends ChatFanoutIndex {
        final List<Captured> sent = new ArrayList<>();

        record Captured(String ck, int cmdId, ByteString body) {
        }

        @Override
        protected void fanoutToGateways(String ck, boolean broadcastAll, int cmdId, ByteString body, long msgId) {
            sent.add(new Captured(ck, cmdId, body));
        }

        List<Long> midsOfLastFrame() {
            Captured last = sent.getLast();
            assertEquals(ChatNtfCmd.BATCH_CHAT_MSG_NTF, last.cmdId());
            List<Long> mids = new ArrayList<>();
            for (ChatMsg m : parse(last.body()).getMsgsList()) {
                mids.add(m.getMid());
            }
            return mids;
        }

        List<Long> batchMids(int idx) {
            Captured c = sent.get(idx);
            List<Long> mids = new ArrayList<>();
            for (ChatMsg m : parse(c.body()).getMsgsList()) {
                mids.add(m.getMid());
            }
            return mids;
        }

        int hintCount() {
            return (int) sent.stream().filter(c -> c.cmdId() == ChatNtfCmd.CHAT_HINT_NTF).count();
        }
    }

    private CapturingIndex index;
    private ChatFanoutIndex.LaneState st;
    private static final String CK = "wd:1001";

    @Before
    public void setUp() {
        index = new CapturingIndex();
        index.configForTest(new ChatFanoutIndex.LaneConfig(16, 512, 64, true,
                TimeUnit.MILLISECONDS.toNanos(200), 4, 4096,
                TimeUnit.MILLISECONDS.toNanos(100), 2000));
        index.startLanesForTest();   // 建队列与 Hint 收件箱（不启 lane 线程）
        st = new ChatFanoutIndex.LaneState();
    }

    @After
    public void tearDown() {
        index.stopLanes();
    }

    private static ChatFanoutIndex.FanoutTask task(long mid) {
        ChatMsg msg = ChatMsg.newBuilder().setCk(CK).setMid(mid).setUid(10_000 + mid).build();
        ChatMsgNtf ntf = ChatMsgNtf.newBuilder().setMsg(msg).build();
        return new ChatFanoutIndex.FanoutTask(ChatBroadcastRq.newBuilder()
                .setCk(CK).setCmdId(ChatNtfCmd.CHAT_MSG_NTF)
                .setBody(ntf.toByteString()).setMsgId(msg.getUid()).setMid(mid).build(),
                System.nanoTime());
    }

    private void ingest(long... mids) {
        List<ChatFanoutIndex.FanoutTask> batch = new ArrayList<>();
        for (long m : mids) {
            batch.add(task(m));
        }
        index.ingest(st, batch);
    }

    /** 验收 ①：3,1,2 同批 ⇒ 一帧、顺序 1,2,3 */
    @Test
    public void sameBatch_reordered_singleFrame() {
        ingest(3, 1, 2);
        index.emitReady(st, System.nanoTime());
        assertEquals(1, index.sent.size());
        assertEquals(List.of(1L, 2L, 3L), index.midsOfLastFrame());
    }

    /** 验收 ②：1 发出后 3（缺 2）窗口内扣留；补投 2 后立即发 2,3 且无 Hint */
    @Test
    public void gap_holdsBack_then_flushesWithoutHint() {
        long t0 = System.nanoTime();
        ingest(1);
        index.emitReady(st, t0);
        assertEquals(1, index.sent.size());

        ingest(3);                                   // 缺 2
        index.emitReady(st, t0 + TimeUnit.MILLISECONDS.toNanos(50));   // 窗口内：不发
        assertEquals(1, index.sent.size());

        ingest(2);                                   // 补投
        index.emitReady(st, t0 + TimeUnit.MILLISECONDS.toNanos(60));
        assertEquals(2, index.sent.size());
        assertEquals(List.of(2L, 3L), index.midsOfLastFrame());
        assertEquals("补投路径不发 Hint", 0, index.hintCount());
    }

    /** 验收 ③：1、3 后静默 ⇒ 超时发 3 且 Hint(3)，expectedMid=4 */
    @Test
    public void gap_timeout_flushesWithHint() {
        long t0 = System.nanoTime();
        ingest(1);
        index.emitReady(st, t0);
        ingest(3);
        index.emitReady(st, t0 + TimeUnit.MILLISECONDS.toNanos(50));   // 起算 deadline
        assertEquals(1, index.sent.size());

        index.flushExpired(st, t0 + TimeUnit.MILLISECONDS.toNanos(300));   // 超窗
        assertEquals(2, index.sent.size());
        assertEquals(List.of(3L), index.midsOfLastFrame());
        // Hint 由 flushHints 出口下发（pendingHints → 6303 单帧）
        index.flushHints(0, st, t0 + TimeUnit.MILLISECONDS.toNanos(400));
        assertEquals(1, index.hintCount());
        ChatHintNtf hint = parseHint(
                index.sent.stream().filter(c -> c.cmdId() == ChatNtfCmd.CHAT_HINT_NTF).findFirst().orElseThrow().body());
        assertEquals(3L, hint.getLatestMid());
        // expectedMid 推进到 4：后续 2 迟到即丢弃（消息帧数不变；sent 含 1 条 Hint 帧）
        ingest(2);
        index.emitReady(st, t0 + TimeUnit.MILLISECONDS.toNanos(500));
        long batchFrames = index.sent.stream()
                .filter(c -> c.cmdId() == ChatNtfCmd.BATCH_CHAT_MSG_NTF).count();
        assertEquals("迟到旧 mid 丢弃", 2L, batchFrames);
    }

    /** 验收 ④：pending 达上限 ⇒ 立即 flush（未到窗口也发） */
    @Test
    public void pending_overflow_flushesImmediately() {
        long t0 = System.nanoTime();
        ingest(1);
        index.emitReady(st, t0);
        // max-pending=4：5,6,7,8 全部悬置（缺 2..4）
        ingest(5, 6, 7, 8);
        index.emitReady(st, t0 + TimeUnit.MILLISECONDS.toNanos(10));
        assertEquals("超限前扣留", 1, index.sent.size());
        index.flushExpired(st, t0 + TimeUnit.MILLISECONDS.toNanos(20));   // 未到 200ms 窗口
        assertEquals("overflow 强制下发", 2, index.sent.size());
        assertEquals(List.of(5L, 6L, 7L, 8L), index.midsOfLastFrame());
        index.flushHints(0, st, t0 + TimeUnit.MILLISECONDS.toNanos(30));
        assertEquals(1, index.hintCount());
    }

    /** 验收 ⑤：频道数超限 ⇒ 淘汰前 pending 已下发（不丢消息） */
    @Test
    public void lru_evict_flushesPending() {
        index.configForTest(new ChatFanoutIndex.LaneConfig(16, 512, 64, true,
                TimeUnit.MILLISECONDS.toNanos(10_000), 64, 2,   // max-channels=2
                TimeUnit.MILLISECONDS.toNanos(100), 2000));
        long t0 = System.nanoTime();
        // 频道 A（wd:2002）：发 1 后清空（无 pending，LRU 最旧）
        ingest2("wd:2002", 1);
        index.emitReady(st, t0);
        assertEquals(1, index.sent.size());
        // 频道 B（wd:5005）：发 1 后悬置 3（缺 2）⇒ 持有 pending
        ingest2("wd:5005", 1);
        ingest2("wd:5005", 3);
        index.emitReady(st, t0);
        assertEquals(2, index.sent.size());
        // 频道 C（wd:6006）：发 1 —— size=3 超限，evictIdle 淘汰 LRU 最旧
        //（wd:2002 无 pending：直接移除；wd:5005 仍保留）
        ingest2("wd:6006", 1);
        index.emitReady(st, t0);
        index.evictIdle(st, t0);
        assertEquals(3, index.sent.size());
        // 频道 D（wd:7007）：再次超限 ⇒ 淘汰的 LRU 最旧是 wd:5005（有 pending）⇒ 先下发再移除
        ingest2("wd:7007", 1);
        index.emitReady(st, t0);
        index.evictIdle(st, t0);
        assertEquals("带 pending 的频道被淘汰时 pending 已下发", 5, index.sent.size());
        assertEquals(List.of(3L), index.midsOfLastFrame());
    }

    /** 验收 ⑥：reorder.enabled=false ⇒ 行为等价改造前（批内 mid 排序后立即发，fanoutMerged 语义） */
    @Test
    public void reorderDisabled_behavesLikeLegacy() {
        index.configForTest(new ChatFanoutIndex.LaneConfig(16, 512, 64, false,
                0, 64, 4096, TimeUnit.MILLISECONDS.toNanos(100), 2000));
        ingest(3, 1, 2);
        index.emitReady(st, System.nanoTime());
        assertEquals(1, index.sent.size());
        // 改造前 fanoutMerged 对批内 msgs.sort(mid)：升序立即发（无缺口等待）
        assertEquals("关闭重排 = 批内排序立即发（等价 fanoutMerged）", List.of(1L, 2L, 3L),
                index.midsOfLastFrame());
    }

    /** 迟到重复 mid 丢弃（ingest 侧 expectedMid 裁决） */
    @Test
    public void lateDuplicate_dropped() {
        long t0 = System.nanoTime();
        ingest(1, 2, 3);
        index.emitReady(st, t0);
        assertEquals(List.of(1L, 2L, 3L), index.midsOfLastFrame());
        ingest(2);                                     // 迟到旧 mid
        index.emitReady(st, t0);
        assertEquals(1, index.sent.size());            // 无新帧
    }

    private void ingest2(String ck, long mid) {
        ChatMsg msg = ChatMsg.newBuilder().setCk(ck).setMid(mid).setUid(20_000 + mid).build();
        ChatMsgNtf ntf = ChatMsgNtf.newBuilder().setMsg(msg).build();
        index.ingest(st, List.of(new ChatFanoutIndex.FanoutTask(ChatBroadcastRq.newBuilder()
                .setCk(ck).setCmdId(ChatNtfCmd.CHAT_MSG_NTF)
                .setBody(ntf.toByteString()).setMsgId(msg.getUid()).setMid(mid).build(),
                System.nanoTime())));
    }

    /** 解析辅助（parseFrom 抛受检异常的桥） */
    static BatchChatMsgNtf parse(ByteString body) {
        try {
            return BatchChatMsgNtf.parseFrom(body);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    static ChatHintNtf parseHint(ByteString body) {
        try {
            return ChatHintNtf.parseFrom(body);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
