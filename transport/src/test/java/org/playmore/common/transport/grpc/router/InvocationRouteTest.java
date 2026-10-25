package org.playmore.common.transport.grpc.router;

import org.junit.Test;
import org.playmore.common.transport.proto.RouteScope;
import org.playmore.common.transport.proto.ServerType;

import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class InvocationRouteTest {
    @Test
    public void shouldRoundTripStrongTypedRoute() {
        InvocationRoute route = RpcRoutes.direct(ServerType.GAME, 0,
                "gray", "1.2.0", Map.of("zone", "a"), "role-1");

        InvocationRoute restored = InvocationRoute.fromProto(route.toProto());

        assertEquals(route, restored);
        assertEquals(RouteScope.ROUTE_SCOPE_DIRECT, route.toProto().getScope());
    }

    @Test
    public void shouldRejectIllegalCombinations() {
        ServiceSelector selector = ServiceSelector.of(ServerType.GAME);
        assertThrows(IllegalArgumentException.class,
                () -> new InvocationRoute(selector, RouteMode.DIRECT, null, null));
        assertThrows(IllegalArgumentException.class,
                () -> new InvocationRoute(selector, RouteMode.ANY, 1, null));
    }
}
