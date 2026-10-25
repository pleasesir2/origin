package org.playmore.common.transport.grpc;

import org.junit.Test;
import org.playmore.common.transport.discovery.NodeKey;
import org.playmore.common.transport.proto.ServerType;

import static org.junit.Assert.assertEquals;

public class EtcdServiceRegistryTest {

    @Test
    public void shouldParseCompleteNodeKeyAndAllowZeroServerId() {
        NodeKey nodeKey = EtcdServiceRegistry.parseNodeKeyFromKey(
                "/playmore/services/chat/gray/0");

        assertEquals(ServerType.CHAT, nodeKey.serverType());
        assertEquals("gray", nodeKey.group());
        assertEquals(0, nodeKey.serverId());
    }
}
