package org.playmore.common.transport.grpc;

import org.junit.Test;
import org.playmore.common.transport.discovery.NodeKey;
import org.playmore.common.transport.proto.ServerType;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class EtcdServiceRegistryTest {

    @Test
    public void shouldParseCompleteNodeKeyAndAllowZeroServerId() {
        NodeKey nodeKey = EtcdServiceRegistry.parseNodeKeyFromKey(
                "/playmore/services/chat/gray/0");

        assertEquals(ServerType.CHAT, nodeKey.serverType());
        assertEquals("gray", nodeKey.group());
        assertEquals(0, nodeKey.serverId());
    }

    @Test
    public void shouldAcceptOnlyOneTerminalForTheCurrentEpoch() {
        EtcdServiceRegistry.WatchGeneration generation = new EtcdServiceRegistry.WatchGeneration();
        long epoch = generation.current();

        assertTrue(generation.acceptTerminal(epoch));
        assertFalse(generation.acceptTerminal(epoch));
    }

    @Test
    public void shouldRejectStaleEpochWithoutReleasingTheChain() {
        EtcdServiceRegistry.WatchGeneration generation = new EtcdServiceRegistry.WatchGeneration();
        long epoch = generation.current();
        assertTrue(generation.acceptTerminal(epoch));

        long next = generation.replace();
        assertFalse(generation.isCurrent(epoch));
        assertTrue(generation.isCurrent(next));
        assertFalse(generation.acceptTerminal(epoch));
        assertFalse(generation.acceptTerminal(next));
    }

    @Test
    public void shouldRearmAfterReplaceAndDisarm() {
        EtcdServiceRegistry.WatchGeneration generation = new EtcdServiceRegistry.WatchGeneration();
        long epoch = generation.current();
        assertTrue(generation.tryArm());

        long next = generation.replace();
        generation.disarm();

        assertFalse(generation.isCurrent(epoch));
        assertTrue(generation.isCurrent(next));
        assertTrue(generation.acceptTerminal(next));
        assertFalse(generation.tryArm());
    }
}
