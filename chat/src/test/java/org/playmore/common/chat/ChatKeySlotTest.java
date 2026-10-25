package org.playmore.common.chat;

import org.junit.Test;

import java.util.HashSet;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/**
 * D6 键布局单测（docs/refactor/49 §4.6 / §12.7）。
 * <p>覆盖：① cell 布局 4 key（meta/stream/idem/arch）hash tag 完全一致（Cluster 同 slot）；
 * ② legacy 布局与 doc/44 旧代码逐字节等价；③ 用户域 key 统一 {u:roleId} tag；
 * ④ fnv1a32 与迁移脚本（§12.5）逐位一致（向量校验）；⑤ cell 号分布覆盖全部 cell。
 */
public class ChatKeySlotTest {

    private static final String CK = "wd:1001";
    private static final int CELLS = 32;

    @Test
    public void cellLayout_channelKeys_shareSameHashTag() {
        String meta = ChatKeys.channelMeta(CK, CELLS, true);
        String stream = ChatKeys.channelStream(CK, CELLS, true);
        String idem = ChatKeys.idem(CK, 12345L, "c-abc", CELLS, true);
        String arch = ChatKeys.archiveStreamOf(CK, CELLS, true);
        String rebuild = ChatKeys.rebuildLock(CK, CELLS, true);

        String cell = "{c" + ChatKeys.cellOf(CK, CELLS) + "}";
        assertTrue(meta + " 应含 cell tag", meta.contains(cell));
        assertTrue(stream.contains(cell));
        assertTrue(idem.contains(cell));
        assertTrue(arch.contains(cell));
        assertTrue(rebuild.contains(cell));
        assertEquals("chat:{c" + ChatKeys.cellOf(CK, CELLS) + "}:ch:wd:1001:m", meta);
        assertEquals("chat:{c" + ChatKeys.cellOf(CK, CELLS) + "}:ch:wd:1001:s", stream);
        assertEquals("chat:{c" + ChatKeys.cellOf(CK, CELLS) + "}:idem:12345:c-abc", idem);
        assertEquals("chat:{c" + ChatKeys.cellOf(CK, CELLS) + "}:arch", arch);
    }

    @Test
    public void legacyLayout_byteCompatibleWithDoc44() {
        assertEquals("chat:ch:{wd:1001}:m", ChatKeys.channelMeta(CK, CELLS, false));
        assertEquals("chat:ch:{wd:1001}:s", ChatKeys.channelStream(CK, CELLS, false));
        assertEquals("chat:idem:12345:c-abc", ChatKeys.idem(CK, 12345L, "c-abc", CELLS, false));
        assertEquals("chat:arch", ChatKeys.archiveStreamOf(CK, CELLS, false));
        assertEquals("chat:rate:123:wd", ChatKeys.rate(123L, "wd", false));
        assertEquals("chat:mute:123", ChatKeys.mute(123L, false));
        assertEquals("chat:plist:123", ChatKeys.plist(123L, false));
        assertEquals("chat:blk:123", ChatKeys.block(123L, false));
    }

    @Test
    public void userDomainKeys_shareUserRoleTag() {
        assertTrue(ChatKeys.rate(123L, "wd", true).startsWith("chat:{u:123}:rate:"));
        assertEquals("chat:{u:123}:mute", ChatKeys.mute(123L, true));
        assertEquals("chat:{u:123}:plist", ChatKeys.plist(123L, true));
        assertEquals("chat:{u:123}:blk", ChatKeys.block(123L, true));
    }

    /** fnv1a32 向量校验（与 §12.5 Python 复刻逐位一致；空串 = FNV_OFFSET） */
    @Test
    public void fnv1a32_referenceVectors() {
        assertEquals(0x811c9dc5, ChatKeys.fnv1a32(""));
        // "a" = 0xe40c292c（FNV-1a 标准向量）
        assertEquals(0xe40c292c, ChatKeys.fnv1a32("a"));
        // "foobar" = 0xbf9cf968（FNV-1a 标准向量）
        assertEquals(0xbf9cf968, ChatKeys.fnv1a32("foobar"));
    }

    /** cell 号掩码语义：(hash & 0x7fffffff) & (cells-1) ∈ [0, cells) 且非负 */
    @Test
    public void cellOf_alwaysInRange() {
        for (int cells : new int[]{1, 2, 8, 32, 1024}) {
            for (String ck : new String[]{"wd:1", "pm:100-200", "al:9", "rg:3", "sy:0", "cs:5", "x", "wd:999999"}) {
                int cell = ChatKeys.cellOf(ck, cells);
                assertTrue("cell ∈ [0," + cells + ")", cell >= 0 && cell < cells);
            }
        }
    }

    /** 同 cell 频道的 arch key 与按 cell 号反查一致（ChatArchiveActor 轮询口径） */
    @Test
    public void archiveStreamCell_consistentWithCkRouting() {
        int cell = ChatKeys.cellOf(CK, CELLS);
        assertEquals(ChatKeys.archiveStreamOf(CK, CELLS, true), ChatKeys.archiveStreamCell(cell, true));
        assertNotEquals(ChatKeys.archiveStreamOf(CK, CELLS, true),
                ChatKeys.archiveStreamCell((cell + 1) % CELLS, true));
    }

    /** cell 分布：大量频道应覆盖全部 cell（哈希均匀性粗校验） */
    @Test
    public void cellDistribution_coversAllCells() {
        Set<Integer> used = new HashSet<>();
        for (int i = 0; i < 32 * 40; i++) {
            used.add(ChatKeys.cellOf("wd:" + i, 32));
        }
        assertEquals("32 cell 应全覆盖", 32, used.size());
    }

    /** 非法 cells（非 2 的幂 / 越界）快速失败 */
    @Test(expected = IllegalArgumentException.class)
    public void cellOf_rejectsNonPowerOfTwo() {
        ChatKeys.cellOf("wd:1", 33);
    }

    @Test(expected = IllegalArgumentException.class)
    public void cellOf_rejectsZero() {
        ChatKeys.cellOf("wd:1", 0);
    }
}
