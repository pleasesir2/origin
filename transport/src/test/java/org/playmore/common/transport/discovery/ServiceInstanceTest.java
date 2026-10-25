package org.playmore.common.transport.discovery;

import org.junit.Test;
import org.playmore.common.transport.proto.ServerType;

import java.util.Map;

import static org.junit.Assert.assertEquals;

public class ServiceInstanceTest {

    @Test
    public void shouldRoundTripCompleteProviderMetadataWithJsonLibrary() {
        ServiceInstance source = ServiceInstance.builder()
                .serverType(ServerType.GAME)
                .serverId(0)
                .group("gray")
                .host("127.0.0.1")
                .port(9000)
                .metadata(Map.of(
                        ServiceMetadataKeys.VERSION, "1.2.0",
                        ServiceMetadataKeys.WEIGHT, "100",
                        ServiceMetadataKeys.tag("zone"), "a",
                        ServiceMetadataKeys.capability("RpcGameService"), "true"))
                .build();

        ServiceInstance restored = ServiceInstance.fromJson(source.toJson());

        assertEquals(source.getServerType(), restored.getServerType());
        assertEquals(source.getServerId(), restored.getServerId());
        assertEquals(source.getGroup(), restored.getGroup());
        assertEquals(source.getHost(), restored.getHost());
        assertEquals(source.getPort(), restored.getPort());
        assertEquals(source.getMetadata(), restored.getMetadata());
    }
}
