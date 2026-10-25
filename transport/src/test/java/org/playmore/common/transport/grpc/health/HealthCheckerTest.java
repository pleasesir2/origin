package org.playmore.common.transport.grpc.health;

import org.junit.Test;
import org.playmore.common.transport.discovery.NodeKey;
import org.playmore.common.transport.proto.ServerType;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class HealthCheckerTest {

    @Test
    public void shouldIsolateSameIdByServerTypeAndGroup() {
        HealthChecker checker = new HealthChecker(1, 10);
        NodeKey game = new NodeKey(ServerType.GAME, "default", 1);
        NodeKey gateway = new NodeKey(ServerType.GATEWAY, "default", 1);
        NodeKey grayGame = new NodeKey(ServerType.GAME, "gray", 1);

        checker.recordFailure(game);

        assertFalse(checker.isHealthy(game));
        assertTrue(checker.isHealthy(gateway));
        assertTrue(checker.isHealthy(grayGame));
    }

    @Test
    public void shouldRemoveOnlyExactNodeState() {
        HealthChecker checker = new HealthChecker(1, 10);
        NodeKey defaultGame = new NodeKey(ServerType.GAME, "default", 1);
        NodeKey grayGame = new NodeKey(ServerType.GAME, "gray", 1);
        checker.recordFailure(defaultGame);
        checker.recordFailure(grayGame);

        checker.removeNode(defaultGame);

        assertTrue(checker.isHealthy(defaultGame));
        assertFalse(checker.isHealthy(grayGame));
    }

    @Test
    public void shouldRecoverOnlyAfterSuccessfulHalfOpenProbe() {
        HealthChecker checker = new HealthChecker(1, 10);
        NodeKey nodeKey = new NodeKey(ServerType.GAME, "default", 1);
        checker.recordFailure(nodeKey);

        checker.openHalfOpenWindow();

        assertEquals(HealthChecker.HealthState.HALF_OPEN, checker.getState(nodeKey));
        assertTrue(checker.tryAcquire(nodeKey));
        assertFalse(checker.tryAcquire(nodeKey));
        checker.recordSuccess(nodeKey);
        assertEquals(HealthChecker.HealthState.HEALTHY, checker.getState(nodeKey));
    }

    @Test
    public void shouldReopenCircuitAfterFailedHalfOpenProbe() {
        HealthChecker checker = new HealthChecker(1, 10);
        NodeKey nodeKey = new NodeKey(ServerType.GAME, "default", 1);
        checker.recordFailure(nodeKey);
        checker.openHalfOpenWindow();
        assertTrue(checker.tryAcquire(nodeKey));

        checker.recordFailure(nodeKey);

        assertEquals(HealthChecker.HealthState.UNHEALTHY, checker.getState(nodeKey));
        assertFalse(checker.isAvailable(nodeKey));
    }
}
