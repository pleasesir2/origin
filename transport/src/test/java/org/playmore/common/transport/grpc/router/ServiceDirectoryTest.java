package org.playmore.common.transport.grpc.router;

import org.junit.Test;
import org.playmore.common.transport.discovery.NodeKey;
import org.playmore.common.transport.discovery.ServiceMetadataKeys;
import org.playmore.common.transport.proto.ServerType;

import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

public class ServiceDirectoryTest {
    @Test
    public void shouldPublishStableImmutableSnapshots() {
        ServiceDirectory directory = new ServiceDirectory();
        RouteNode gray = node("gray", 2, Map.of(ServiceMetadataKeys.VERSION, "1.0"));
        RouteNode first = node("default", 1, Map.of(ServiceMetadataKeys.tag("zone"), "a"));
        EndpointSnapshot before = directory.snapshot();

        directory.upsert(gray);
        EndpointSnapshot snapshot = directory.upsert(first);

        assertEquals(0, before.byKey().size());
        assertEquals(first.nodeKey(), snapshot.direct(first.nodeKey()).nodeKey());
        assertEquals(1, snapshot.candidates("default", null, Map.of("zone", "a")).size());
        assertNull(snapshot.direct(new NodeKey(ServerType.GAME, "default", 9)));
    }

    private static RouteNode node(String group, int id, Map<String, String> metadata) {
        NodeKey key = new NodeKey(ServerType.GAME, group, id);
        return new RouteNode(key, metadata);
    }
}
