package org.playmore.chat.component;

import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * 历史游标边界校验 L1（评审二轮 P2：互斥与负数显式拒绝）。
 */
public class ChatCursorValidationTest {

    @Test
    public void bothPositive_isIllegal() {
        assertTrue("sinceMid 与 beforeMid 同传 >0 ⇒ 互斥非法",
                ChatMessageSinkImpl.cursorInvalid(10, 20));
    }

    @Test
    public void negative_isIllegal() {
        assertTrue(ChatMessageSinkImpl.cursorInvalid(-1, 0));
        assertTrue(ChatMessageSinkImpl.cursorInvalid(0, -1));
        assertTrue(ChatMessageSinkImpl.cursorInvalid(-5, -3));
    }

    @Test
    public void legalCombinations() {
        assertFalse(ChatMessageSinkImpl.cursorInvalid(0, 0));      // 首页
        assertFalse(ChatMessageSinkImpl.cursorInvalid(10, 0));     // 增量
        assertFalse(ChatMessageSinkImpl.cursorInvalid(0, 20));     // 向前翻页
    }
}
