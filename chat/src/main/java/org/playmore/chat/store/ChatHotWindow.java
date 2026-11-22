package org.playmore.chat.store;

import org.playmore.chat.store.ChatChannelStore.ChatMsgData;
import org.playmore.chat.store.ChatChannelStore.HistoryResult;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * 频道热窗。只保留最近 {@code capacity} 条，按 mid 升序读取。
 * <p>
 * 单写者追加。{@code sinceMid} 落在窗口左缘之前的缺口时返回 null，调用方改走 Redis / Mongo。
 */
public final class ChatHotWindow {

    private final int capacity;
    private final ChatMsgData[] ring;
    private int size;
    private int next;
    private long newest = -1L;

    public ChatHotWindow(int capacity) {
        if (capacity < 1) {
            throw new IllegalArgumentException("capacity");
        }
        this.capacity = capacity;
        this.ring = new ChatMsgData[capacity];
    }

    public synchronized int size() {
        return size;
    }

    /** 用一次热态读取灌满窗口（升序或乱序均可，只留 mid 最大的 capacity 条）。 */
    public synchronized void seed(List<ChatMsgData> msgs) {
        if (msgs == null || msgs.isEmpty()) {
            return;
        }
        List<ChatMsgData> ordered = new ArrayList<>(msgs);
        ordered.sort(Comparator.comparingLong(ChatMsgData::mid));
        int from = Math.max(0, ordered.size() - capacity);
        size = 0;
        next = 0;
        newest = -1L;
        for (int i = from; i < ordered.size(); i++) {
            appendUnlocked(ordered.get(i));
        }
    }

    /** mid 不大于窗口最新值的重复追加忽略。 */
    public synchronized void append(ChatMsgData msg) {
        if (msg == null) {
            return;
        }
        appendUnlocked(msg);
    }

    /**
     * @return 窗口能覆盖这次读取时的一页；覆盖不了返回 null
     */
    public synchronized HistoryResult page(long sinceMid, int limit) {
        if (size == 0 || limit < 1) {
            return null;
        }
        List<ChatMsgData> all = ascending();
        if (sinceMid > 0) {
            if (all.getFirst().mid() > sinceMid + 1) {
                return null;
            }
            List<ChatMsgData> newer = new ArrayList<>();
            for (ChatMsgData msg : all) {
                if (msg.mid() > sinceMid) {
                    newer.add(msg);
                }
            }
            all = newer;
        }
        return ChatChannelStore.assemble(all, limit, sinceMid);
    }

    private void appendUnlocked(ChatMsgData msg) {
        if (newest >= 0 && msg.mid() <= newest) {
            return;
        }
        ring[next] = msg;
        next = (next + 1) % capacity;
        if (size < capacity) {
            size++;
        }
        newest = msg.mid();
    }

    private List<ChatMsgData> ascending() {
        List<ChatMsgData> all = new ArrayList<>(size);
        int start = size < capacity ? 0 : next;
        for (int i = 0; i < size; i++) {
            all.add(ring[(start + i) % capacity]);
        }
        return all;
    }
}
