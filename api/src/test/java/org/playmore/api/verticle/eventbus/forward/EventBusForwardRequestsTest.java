package org.playmore.api.verticle.eventbus.forward;

import com.google.protobuf.Any;
import com.google.protobuf.StringValue;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
import org.playmore.common.internal.proto.EventBusForwardRq;
import org.playmore.common.transport.EventBusForwardCmd;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.transport.proto.RpcRequest;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * 直通转发：请求构造 + 白名单校验（不启 Vert.x）。
 */
public class EventBusForwardRequestsTest {

    @Before
    public void setUp() {
        EventBusForwardRegistry.clear();
    }

    @After
    public void tearDown() {
        EventBusForwardRegistry.clear();
    }

    @Test
    public void castPacksNestedAnyAndForwardCmd() throws Exception {
        StringValue payload = StringValue.of("hello");
        PbChannelId channel = PbChannelId.newBuilder()
                .setChannelId("c1")
                .setGatewayServerId(7)
                .build();

        RpcRequest request = EventBusForwardRequests.cast(
                PlayerEvent.DO_SOMETHING, "10001", payload, 10001L, channel, true);

        assertEquals(EventBusForwardCmd.EVENT_BUS_FORWARD_RQ, request.getCmdId());
        assertEquals(10001L, request.getRoleId());
        assertEquals("c1", request.getChannelId().getChannelId());

        EventBusForwardRq forward = EventBusForwardRq.parseFrom(TransportBody.of(request));
        assertEquals("DO_SOMETHING", forward.getEventAddress());
        assertEquals("10001", forward.getTargetId());
        assertTrue(forward.getMustDeliver());
        assertFalse(forward.getReply());
        assertEquals("hello", forward.getPayload().unpack(StringValue.class).getValue());
        // type_url 由 Any.pack 自动写入，无需单独的 payload_type 字段
        assertTrue(forward.getPayload().getTypeUrl().endsWith("google.protobuf.StringValue"));
    }

    @Test
    public void registryMatchesTypeUrlFromAny() {
        EventBusForwardRegistry.register(PlayerEvent.DO_SOMETHING, StringValue.class);

        Any packed = Any.pack(StringValue.of("x"));
        EventBusForwardRegistry.Route route =
                EventBusForwardRegistry.lookup("DO_SOMETHING", packed);
        assertNotNull(route);
        assertEquals(PlayerEvent.DO_SOMETHING, route.address());
        assertEquals(StringValue.class, route.payloadClass());

        // 未登记的地址
        assertNull(EventBusForwardRegistry.lookup("ROLE_LOG_OUT", packed));
        // 未登记的类型
        assertNull(EventBusForwardRegistry.lookup("DO_SOMETHING", Any.pack(
                com.google.protobuf.Int64Value.of(1))));
    }
}
