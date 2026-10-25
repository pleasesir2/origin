package org.playmore.game.domain.logic.playerservice.chat;

import org.junit.Before;
import org.junit.Test;
import org.playmore.common.msg.ChannelId;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * 断连时 {@link ChatFanoutIndex#removeOnDisconnect} 必须清订阅，且顶号不得误删新连接。
 */
public class ChatFanoutIndexDisconnectTest {

    private static final long ROLE_ID = 1001L;
    private static final ChannelId OLD = new ChannelId("conn-old", 1);
    private static final ChannelId NEW = new ChannelId("conn-new", 1);

    private ChatFanoutIndex index;

    @Before
    public void setUp() {
        index = new ChatFanoutIndex();
    }

    @Test
    public void disconnect_clearsRoomAndRoleMapping() {
        index.updateSubscribe(ROLE_ID, OLD, List.of("wd:1"), List.of());

        index.removeOnDisconnect(OLD);

        assertFalse("断连后房间索引不得残留", index.hasConn(OLD));
        assertFalse("断连后 role→channel 不得残留", index.hasRoleChannel(ROLE_ID, OLD));
    }

    @Test
    public void kickReplace_lateDisconnectMustNotDropNewConn() {
        index.updateSubscribe(ROLE_ID, OLD, List.of("wd:1"), List.of());
        index.updateSubscribe(ROLE_ID, NEW, List.of("wd:1"), List.of());
        index.removeChannel(OLD);

        index.removeOnDisconnect(OLD);

        assertFalse(index.hasConn(OLD));
        assertTrue("顶号后旧连接迟到断连不得摘新连接", index.hasConn(NEW));
        assertTrue(index.hasRoleChannel(ROLE_ID, NEW));
    }

    @Test
    public void disconnect_doesNotScanAwayOtherRoles() {
        ChannelId other = new ChannelId("conn-other", 2);
        index.updateSubscribe(ROLE_ID, OLD, List.of("wd:1"), List.of());
        index.updateSubscribe(2002L, other, List.of("wd:1"), List.of());

        index.removeOnDisconnect(OLD);

        assertFalse(index.hasRoleChannel(ROLE_ID, OLD));
        assertTrue(index.hasConn(other));
        assertTrue(index.hasRoleChannel(2002L, other));
    }

    @Test
    public void gatewayOffline_onlyTouchesThatGatewaysConnections() {
        ChannelId gw1a = new ChannelId("a", 1);
        ChannelId gw1b = new ChannelId("b", 1);
        ChannelId gw2 = new ChannelId("c", 2);
        index.updateSubscribe(1L, gw1a, List.of("wd:1"), List.of());
        index.updateSubscribe(2L, gw1b, List.of("wd:1", "sys:1"), List.of());
        index.updateSubscribe(3L, gw2, List.of("wd:1"), List.of());

        List<ChatFanoutIndex.RoleChannel> victims = index.removeGatewayAndCollect(1);

        assertEquals(2, victims.size());
        assertFalse(index.hasConn(gw1a));
        assertFalse(index.hasConn(gw1b));
        assertFalse(index.hasRoleChannel(1L, gw1a));
        assertFalse(index.hasRoleChannel(2L, gw1b));
        assertTrue(index.hasConn(gw2));
        assertTrue(index.hasRoleChannel(3L, gw2));
    }

    @Test
    public void emptyChannel_isNoOp() {
        index.updateSubscribe(ROLE_ID, OLD, List.of("wd:1"), List.of());

        index.removeOnDisconnect(new ChannelId("", 1));
        index.removeOnDisconnect(null);

        assertTrue(index.hasConn(OLD));
        assertTrue(index.hasRoleChannel(ROLE_ID, OLD));
    }
}
