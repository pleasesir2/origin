package org.playmore.common.transport.grpc.router;

import org.junit.Test;
import org.playmore.common.transport.discovery.NodeKey;
import org.playmore.common.transport.proto.ServerType;

import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class LoadBalancerTest {
    @Test
    public void shouldRejectUnknownAlgorithm() {
        assertThrows(IllegalArgumentException.class, () -> LoadBalancerFactory.create("direct"));
        assertThrows(IllegalArgumentException.class, () -> LoadBalancerFactory.create("unknown"));
    }

    @Test
    public void consistentHashShouldRemainStableAfterSnapshotPublication() {
        RouteNode first = node(1);
        RouteNode second = node(2);
        EndpointSnapshot snapshot = EndpointSnapshot.of(List.of(first, second));
        ConsistentHashRouteStrategy balancer = new ConsistentHashRouteStrategy();
        balancer.onSnapshot(snapshot);
        AffinityKey key = new AffinityKey("role-100");

        NodeKey selected = balancer.select(snapshot.candidates("default", null, Map.of()), key).nodeKey();

        assertEquals(selected,
                balancer.select(snapshot.candidates("default", null, Map.of()), key).nodeKey());
    }

    private static RouteNode node(int id) {
        NodeKey key = new NodeKey(ServerType.GAME, "default", id);
        return new RouteNode(key, Map.of());
    }
}
