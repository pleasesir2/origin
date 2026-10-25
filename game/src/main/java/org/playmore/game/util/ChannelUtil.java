package org.playmore.game.util;

import org.playmore.common.msg.ChannelId;
import org.playmore.common.transport.proto.PbChannelId;

public class ChannelUtil {

    public static ChannelId toChannelId(PbChannelId pb) {
        return new ChannelId(pb.getChannelId(), pb.getGatewayServerId());
    }
}
