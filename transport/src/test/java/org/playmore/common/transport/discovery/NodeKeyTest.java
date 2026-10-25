package org.playmore.common.transport.discovery;

import org.junit.Test;
import org.playmore.common.transport.proto.ServerType;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;

public class NodeKeyTest {

    @Test
    public void shouldNormalizeGroupAndAllowZeroServerId() {
        NodeKey nodeKey = new NodeKey(ServerType.GAME, " ", 0);

        assertEquals(ServiceInstance.DEFAULT_GROUP, nodeKey.group());
        assertEquals(0, nodeKey.serverId());
    }

    @Test
    public void shouldIncludeServerTypeAndGroupInIdentity() {
        NodeKey game = new NodeKey(ServerType.GAME, "default", 1);
        NodeKey gateway = new NodeKey(ServerType.GATEWAY, "default", 1);
        NodeKey grayGame = new NodeKey(ServerType.GAME, "gray", 1);

        assertNotEquals(game, gateway);
        assertNotEquals(game, grayGame);
    }

    @Test
    public void shouldRejectInvalidIdentity() {
        assertThrows(IllegalArgumentException.class,
                () -> new NodeKey(ServerType.SERVER_TYPE_UNSPECIFIED, "default", 1));
        assertThrows(IllegalArgumentException.class,
                () -> new NodeKey(ServerType.GAME, "default", -1));
    }
}
