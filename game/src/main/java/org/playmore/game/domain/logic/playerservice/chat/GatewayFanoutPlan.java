package org.playmore.game.domain.logic.playerservice.chat;

import org.playmore.common.msg.ChannelId;
import org.playmore.common.transport.proto.PbChannelId;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 一个频道按网关冻好的收件人列表。订阅变化前重复用于每一条下发。
 */
final class GatewayFanoutPlan {

    final int epoch;
    final Map<Integer, List<PbChannelId>> byGateway;

    private GatewayFanoutPlan(int epoch, Map<Integer, List<PbChannelId>> byGateway) {
        this.epoch = epoch;
        this.byGateway = byGateway;
    }

    static GatewayFanoutPlan of(Collection<ChannelId> connections) {
        return of(0, connections);
    }

    static GatewayFanoutPlan of(int epoch, Collection<ChannelId> connections) {
        Map<Integer, List<PbChannelId>> grouped = new HashMap<>();
        if (connections != null) {
            for (ChannelId connection : connections) {
                if (connection == null) {
                    continue;
                }
                grouped.computeIfAbsent(connection.gatewayServerId(), key -> new ArrayList<>())
                        .add(PbChannelId.newBuilder()
                                .setChannelId(connection.channelId())
                                .setGatewayServerId(connection.gatewayServerId())
                                .build());
            }
        }
        grouped.replaceAll((key, value) -> List.copyOf(value));
        return new GatewayFanoutPlan(epoch, Map.copyOf(grouped));
    }
}
