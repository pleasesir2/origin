package org.playmore.common.chat;

import java.util.Arrays;
import java.util.Collection;

/**
 * cell 到 chat 节点的稳定分配。
 * <p>
 * 存活 serverId 升序后，{@code cell % n} 取主。同一份存活列表在所有节点上算出同一个主，
 * 节点增减只移动取模落点变化的 cell。
 */
public final class ChatCellAssignment {

    private ChatCellAssignment() {
    }

    /**
     * @param cell       cell 下标，从 0 起
     * @param liveSorted 升序且去重的存活 serverId；空表返回 0
     */
    public static int ownerOf(int cell, int[] liveSorted) {
        if (liveSorted == null || liveSorted.length == 0 || cell < 0) {
            return 0;
        }
        return liveSorted[cell % liveSorted.length];
    }

    /** 去重并升序。非正 id 丢弃。 */
    public static int[] sorted(Collection<Integer> ids) {
        if (ids == null || ids.isEmpty()) {
            return new int[0];
        }
        int[] raw = new int[ids.size()];
        int n = 0;
        for (Integer id : ids) {
            if (id != null && id > 0) {
                raw[n++] = id;
            }
        }
        if (n == 0) {
            return new int[0];
        }
        raw = Arrays.copyOf(raw, n);
        Arrays.sort(raw);
        int w = 1;
        for (int i = 1; i < raw.length; i++) {
            if (raw[i] != raw[w - 1]) {
                raw[w++] = raw[i];
            }
        }
        return w == raw.length ? raw : Arrays.copyOf(raw, w);
    }
}
