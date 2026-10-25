package org.playmore.game.domain.logic.playerservice.chat;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.common.chat.ChatNtfCmd;
import org.playmore.common.chat.client.proto.ChatHintNtf;
import org.playmore.common.chat.client.proto.ChatMsg;
import org.playmore.common.chat.client.proto.ChatMsgNtf;
import org.playmore.common.transport.proto.ChatBroadcastRq;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * D1 lane 拒绝 → 合并 Hint 单测（docs/refactor/49 §4.1.3 验收 ①，L1）。
 * <p>
 * lane 容量设 2 灌 10 条同频道消息 ⇒ 恰好 1 条 6303 且 latestMid = 最大丢弃 mid。
 * 覆盖：合并语义（连续丢 N 条只发 1 条 Hint）、老 chat 无 mid 字段时 body 兜底解析。
 */
public class ChatFanoutHintTest {

    private ChatFanoutReorderTest.CapturingIndex index;

    @Before
    public void setUp() {
        index = new ChatFanoutReorderTest.CapturingIndex();
        index.configForTest(new ChatFanoutIndex.LaneConfig(1, 2, 64, true,
                TimeUnit.MILLISECONDS.toNanos(50), 64, 4096,
                TimeUnit.MILLISECONDS.toNanos(100), 2000));
        // 只建队列/收件箱，不启动 lane 线程：手动建（startLanes 会启动真线程产生竞态）
        index.startLanesForTest();
    }

    @After
    public void tearDown() {
        index.stopLanes();
    }

    private static ChatBroadcastRq rq(long mid, boolean withMidField) {
        ChatMsg msg = ChatMsg.newBuilder().setCk("wd:1001").setMid(mid).setUid(mid).build();
        ChatMsgNtf ntf = ChatMsgNtf.newBuilder().setMsg(msg).build();
        ChatBroadcastRq.Builder b = ChatBroadcastRq.newBuilder()
                .setCk("wd:1001").setCmdId(ChatNtfCmd.CHAT_MSG_NTF)
                .setBody(ntf.toByteString()).setMsgId(mid);
        if (withMidField) {
            b.setMid(mid);
        }
        return b.build();
    }

    /** lane 容量 2 灌 10 条 ⇒ 队列收 2 条、拒 8 条 ⇒ 收件箱合并出 1 条 Hint(latestMid=10) */
    @Test
    public void laneFull_mergedHint_exactlyOne() {
        for (long mid = 1; mid <= 10; mid++) {
            index.fanout(rq(mid, true));
        }
        // 手动驱动 lane 线程等价逻辑：drain 收件箱 → 合并 → flushHints
        ChatFanoutIndex.LaneState st = new ChatFanoutIndex.LaneState();
        index.flushHints(0, st, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(200));

        List<ChatFanoutReorderTest.CapturingIndex.Captured> hints = index.sent.stream()
                .filter(c -> c.cmdId() == ChatNtfCmd.CHAT_HINT_NTF).toList();
        assertEquals("连续丢弃合并为恰好 1 条 Hint", 1, hints.size());
        ChatHintNtf hint = ChatFanoutReorderTest.parseHint(hints.getFirst().body());
        assertEquals("wd:1001", hint.getCk());
        assertEquals("latestMid = 最大丢弃 mid", 10L, hint.getLatestMid());
    }

    /** 老 chat 未设 mid 字段：rejectAndHint 从 body 解析 mid 兜底 */
    @Test
    public void legacyBodyMid_fallbackParse() {
        for (long mid = 1; mid <= 5; mid++) {
            index.fanout(rq(mid, false));
        }
        ChatFanoutIndex.LaneState st = new ChatFanoutIndex.LaneState();
        index.flushHints(0, st, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(200));
        List<ChatFanoutReorderTest.CapturingIndex.Captured> hints = index.sent.stream()
                .filter(c -> c.cmdId() == ChatNtfCmd.CHAT_HINT_NTF).toList();
        assertEquals(1, hints.size());
        assertEquals(5L, ChatFanoutReorderTest.parseHint(hints.getFirst().body()).getLatestMid());
    }

    /** 队列内 2 条正常消费路径（fanout → lane 队列 → 指标计数），验证接收成功不产生 Hint */
    @Test
    public void accepted_noHint() {
        index.fanout(rq(1, true));
        index.fanout(rq(2, true));
        ChatFanoutIndex.LaneState st = new ChatFanoutIndex.LaneState();
        index.flushHints(0, st, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(200));
        assertTrue("接收成功不产生 Hint", index.sent.stream()
                .noneMatch(c -> c.cmdId() == ChatNtfCmd.CHAT_HINT_NTF));
    }
}
