package org.playmore.gateway.net;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * {@link ConnectionContext} 关闭状态单测：markClosed 一次性、closeInitiator 首写获胜。
 */
public class ConnectionContextCloseTest {

    @Test
    public void markClosedShouldOnlySucceedOnce() {
        ConnectionContext connCtx = new ConnectionContext(null);

        assertTrue(connCtx.markClosed());
        assertFalse(connCtx.markClosed());
        assertTrue(connCtx.isClosed());
    }

    @Test
    public void closeInitiatorShouldBeFirstWriteWins() {
        ConnectionContext connCtx = new ConnectionContext(null);
        assertNull(connCtx.getCloseInitiator());

        // 服务端主动关闭先标记 → 后续客户端标记不覆盖
        assertTrue(connCtx.markCloseInitiator(ConnectionContext.CloseInitiator.SERVER, "server kick"));
        assertFalse(connCtx.markCloseInitiator(ConnectionContext.CloseInitiator.CLIENT, "客户端断开/网络异常"));

        assertEquals(ConnectionContext.CloseInitiator.SERVER, connCtx.getCloseInitiator());
        assertEquals("server kick", connCtx.getCloseReason());
    }

    @Test
    public void clientCloseShouldBeMarkedWhenServerDidNotMarkFirst() {
        ConnectionContext connCtx = new ConnectionContext(null);

        assertTrue(connCtx.markCloseInitiator(ConnectionContext.CloseInitiator.CLIENT, "客户端断开/网络异常"));
        assertFalse(connCtx.markCloseInitiator(ConnectionContext.CloseInitiator.SERVER, "server kick"));

        assertEquals(ConnectionContext.CloseInitiator.CLIENT, connCtx.getCloseInitiator());
    }
}
