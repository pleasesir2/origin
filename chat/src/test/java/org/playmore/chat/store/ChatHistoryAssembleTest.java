package org.playmore.chat.store;

import org.junit.Test;
import org.playmore.chat.store.ChatChannelStore.ChatMsgData;
import org.playmore.chat.store.ChatChannelStore.HistoryResult;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * 历史页组装语义 L1 测试（评审二轮 P1：assemble / assembleBefore 的裁剪与 hasMore）。
 * <p>覆盖：首页取末尾 limit、增量取头部 limit、hasMore=有裁掉、
 * 向前翻页查满 hasMore 保守 true、空页语义。
 */
public class ChatHistoryAssembleTest {

    private static ChatMsgData msg(long mid) {
        return new ChatMsgData(mid, 10_000 + mid, 100L, "n" + mid, "c" + mid, 1, "", mid * 1000);
    }

    private static List<ChatMsgData> range(long from, long to) {
        List<ChatMsgData> out = new ArrayList<>();
        for (long m = from; m <= to; m++) {
            out.add(msg(m));
        }
        return out;
    }

    @Test
    public void latestPage_keepsTail() {
        // sinceMid=0 首页：100 条取末尾 50（最新）
        HistoryResult r = ChatChannelStore.assemble(range(1, 100), 50, 0);
        assertEquals(50, r.msgs().size());
        assertEquals(51L, r.oldestMid());
        assertEquals(100L, r.latestMid());
        assertTrue("有裁掉 ⇒ hasMore", r.hasMore());
    }

    @Test
    public void incrementPage_keepsHead() {
        // sinceMid>0 增量：取头部 limit（最早增量，游标推进）
        HistoryResult r = ChatChannelStore.assemble(range(11, 100), 20, 10);
        assertEquals(20, r.msgs().size());
        assertEquals(11L, r.oldestMid());
        assertEquals(30L, r.latestMid());
        assertTrue(r.hasMore());
    }

    @Test
    public void underLimit_noMore() {
        HistoryResult r = ChatChannelStore.assemble(range(1, 10), 50, 0);
        assertEquals(10, r.msgs().size());
        assertFalse("未裁切 ⇒ 无更早", r.hasMore());
        assertEquals(1L, r.oldestMid());
        assertEquals(10L, r.latestMid());
    }

    @Test
    public void emptyPage_zeroCursors() {
        HistoryResult r = ChatChannelStore.assemble(List.of(), 50, 0);
        assertTrue(r.msgs().isEmpty());
        assertFalse(r.hasMore());
        assertEquals(0L, r.oldestMid());
        assertEquals(0L, r.latestMid());
    }

    /** beforeMid 翻页：查满 limit ⇒ hasMore 保守 true（再翻一次拿空页即到底） */
    @Test
    public void beforePage_full_meansMaybeMore() {
        HistoryResult r = ChatChannelStore.assembleBefore(range(1, 20), 20);
        assertEquals(20, r.msgs().size());
        assertTrue(r.hasMore());
        assertEquals(1L, r.oldestMid());
        assertEquals(20L, r.latestMid());
    }

    @Test
    public void beforePage_partial_meansDone() {
        HistoryResult r = ChatChannelStore.assembleBefore(range(1, 5), 20);
        assertEquals(5, r.msgs().size());
        assertFalse("未查满 ⇒ 已到最早", r.hasMore());
    }
}
