package org.playmore.chat.verticle;

import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertNull;

/**
 * pm:{lo}-{hi} 参与者解析 L1（评审二轮 P1：chat_msg.pr 多键索引字段的解析正确性）。
 */
public class ChatArchivePmPairTest {

    @Test
    public void parsesWellFormed() {
        assertArrayEquals(new long[]{1001, 2002}, ChatArchiveActor.parsePmPair("pm:1001-2002"));
        assertArrayEquals(new long[]{1, 2}, ChatArchiveActor.parsePmPair("pm:1-2"));
    }

    @Test
    public void rejectsMalformed() {
        assertNull(ChatArchiveActor.parsePmPair("pm:"));           // 无成员
        assertNull(ChatArchiveActor.parsePmPair("pm:1001"));       // 无分隔符
        assertNull(ChatArchiveActor.parsePmPair("pm:1001-"));      // 缺 hi
        assertNull(ChatArchiveActor.parsePmPair("pm:-2002"));      // 缺 lo
        assertNull(ChatArchiveActor.parsePmPair("pm:a-b"));        // 非数字
        assertNull(ChatArchiveActor.parsePmPair("pm:0-1"));        // 0 非法 roleId
        assertNull(ChatArchiveActor.parsePmPair("wd:1001"));       // 非 pm 前缀（调用方已过滤，防御）
    }
}
