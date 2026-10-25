package org.playmore.common.transport.grpc.router;

import org.junit.Test;
import org.playmore.common.transport.discovery.NodeKey;
import org.playmore.common.transport.grpc.health.HealthChecker;
import org.playmore.common.transport.proto.ServerType;

import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;

public class HealthRoutingModesTest {

    @Test
    public void directAnyAndAllShouldExcludeUnhealthyNode() {
        HealthChecker health = new HealthChecker(1, 10);
        RouteNode failed = node(1);
        RouteNode healthy = node(2);
        health.recordFailure(failed.nodeKey());

        assertFalse(health.tryAcquire(failed.nodeKey()));

        List<RouteNode> candidates = List.of(failed, healthy).stream()
                .filter(node -> health.isAvailable(node.nodeKey()))
                .toList();
        RouteNode any = new RoundRobinRouteStrategy().select(candidates, null);
        assertEquals(healthy.nodeKey(), any.nodeKey());

        List<RouteTarget> all = candidates.stream()
                .filter(node -> health.tryAcquire(node.nodeKey()))
                .map(node -> new RouteTarget(node.nodeKey()))
                .toList();
        assertEquals(List.of(healthy.nodeKey()), all.stream().map(RouteTarget::nodeKey).toList());
    }

    @Test
    public void consistentHashShouldSelectOnlyFromHealthyCandidates() {
        HealthChecker health = new HealthChecker(1, 10);
        RouteNode failed = node(1);
        RouteNode healthy = node(2);
        health.recordFailure(failed.nodeKey());
        List<RouteNode> candidates = List.of(failed, healthy).stream()
                .filter(node -> health.isAvailable(node.nodeKey()))
                .toList();

        RouteNode target = new ConsistentHashRouteStrategy().select(candidates, new AffinityKey("role-100"));

        assertNotNull(target);
        assertEquals(healthy.nodeKey(), target.nodeKey());
    }

    private static RouteNode node(int serverId) {
        NodeKey key = new NodeKey(ServerType.GAME, "default", serverId);
        return new RouteNode(key, Map.of());
    }
}
