package org.playmore.common.transport.util;

import com.google.protobuf.ByteString;
import org.junit.Test;
import org.playmore.common.constant.SocketStatus;
import org.playmore.common.transport.TransportCmd;
import org.playmore.common.transport.proto.GatewayMessage;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcRouteMeta;
import org.playmore.common.transport.proto.ServerType;

import java.nio.ByteBuffer;

import static org.junit.Assert.assertEquals;

/**
 * {@link CmdPeek} 单元测试：验证按字段号直读与整包 {@code RpcRequest.parseFrom} 结果严格一致。
 */
public class CmdPeekTest {

    @Test
    public void peekCmdIdAndRoleIdMatchFullParse() throws Exception {
        byte[] largeBody = new byte[4096];
        for (int i = 0; i < largeBody.length; i++) {
            largeBody[i] = (byte) (i & 0xFF);
        }

        RpcRequest request = RpcRequest.newBuilder()
                .setRoleId(9876543210123L)
                .setFromServerId(3)
                .setChannelId(PbChannelId.newBuilder().setChannelId("ch-001").setGatewayServerId(2).build())
                .setCloseStatus(0)
                .setCmdFlag(1)
                .setCmdId(6003)
                .setAccountId(555666L)
                .setRouteMeta(RpcRouteMeta.newBuilder().setServerType(ServerType.GAME).setTargetServerId(1).build())
                .setBody(ByteString.copyFrom(largeBody))
                .build();

        byte[] raw = request.toByteArray();
        ByteString rawBs = request.toByteString();

        assertEquals(6003, CmdPeek.peekCmdId(raw));
        assertEquals(6003, CmdPeek.peekCmdId(rawBs));
        assertEquals(6003, CmdPeek.peekCmdId(ByteBuffer.wrap(raw)));
        assertEquals(9876543210123L, CmdPeek.peekRoleId(raw));
        assertEquals(9876543210123L, CmdPeek.peekRoleId(rawBs));

        CmdPeek.RouteHeader header = CmdPeek.peekRouteHeader(raw);
        assertEquals(6003, header.cmdId());
        assertEquals(6003, header.effectiveCmdId());
        assertEquals(9876543210123L, header.roleId());
        assertEquals(0, header.closeStatus());
        assertEquals(3, header.fromServerId());
    }

    @Test
    public void closeStatusNormalizationInRouteHeader() throws Exception {
        RpcRequest closingReq = RpcRequest.newBuilder()
                .setRoleId(10001L)
                .setFromServerId(2)
                .setCloseStatus(SocketStatus.CLIENT_CLOSING)
                .build();

        CmdPeek.RouteHeader header = CmdPeek.peekRouteHeader(closingReq.toByteArray());
        assertEquals(0, header.cmdId());
        assertEquals(SocketStatus.CLIENT_CLOSING, header.closeStatus());
        assertEquals(TransportCmd.CLIENT_CLOSING_NTF, header.effectiveCmdId());
    }

    @Test
    public void emptyOrDefaultInputReturnsZero() throws Exception {
        assertEquals(0, CmdPeek.peekCmdId((byte[]) null));
        assertEquals(0, CmdPeek.peekCmdId(new byte[0]));
        assertEquals(0L, CmdPeek.peekRoleId(ByteString.EMPTY));
        CmdPeek.RouteHeader empty = CmdPeek.peekRouteHeader(new byte[0]);
        assertEquals(0, empty.cmdId());
        assertEquals(0L, empty.roleId());
    }

    @Test
    public void gatewayMessageCmdIdPeekMatches() throws Exception {
        GatewayMessage gw = GatewayMessage.newBuilder()
                .setRoleId(10001L)
                .setCmdId(5302)
                .setBody(ByteString.copyFromUtf8("payload"))
                .build();

        assertEquals(5302, CmdPeek.peekGatewayCmdId(gw.toByteArray()));
        assertEquals(5302, CmdPeek.cmdIdOf(gw));
        assertEquals(10001L, CmdPeek.roleIdOf(gw));
    }
}
