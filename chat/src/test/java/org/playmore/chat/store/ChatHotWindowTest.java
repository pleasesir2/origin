package org.playmore.chat.store;

import org.junit.Test;
import org.playmore.chat.store.ChatChannelStore.ChatMsgData;
import org.playmore.chat.store.ChatChannelStore.HistoryResult;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class ChatHotWindowTest {

    @Test
    public void latestPageAndIncrementalStayInsideTheRing() {
        ChatHotWindow window = new ChatHotWindow(3);
        window.append(msg(1));
        window.append(msg(2));
        window.append(msg(3));
        window.append(msg(4));

        HistoryResult latest = window.page(0, 2);
        assertEquals(List.of(3L, 4L), latest.msgs().stream().map(ChatMsgData::mid).toList());
        assertTrue(latest.hasMore());

        HistoryResult incremental = window.page(3, 10);
        assertEquals(List.of(4L), incremental.msgs().stream().map(ChatMsgData::mid).toList());
    }

    @Test
    public void gapBeforeTheRingIsNotServedFromMemory() {
        ChatHotWindow window = new ChatHotWindow(2);
        window.seed(List.of(msg(8), msg(9), msg(10)));
        assertNull(window.page(5, 10));
        assertEquals(10L, window.page(0, 1).latestMid());
    }

    @Test
    public void duplicateMidIsIgnored() {
        ChatHotWindow window = new ChatHotWindow(4);
        window.append(msg(2));
        window.append(msg(2));
        window.append(msg(1));
        assertEquals(1, window.size());
        assertEquals(2L, window.page(0, 10).latestMid());
    }

    private static ChatMsgData msg(long mid) {
        return new ChatMsgData(mid, mid, 1L, "n", "c", 1, "{}", mid);
    }
}
