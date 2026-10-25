package org.playmore.common.metrics.impl;

import org.playmore.common.metrics.Metric;

/**
 * 网关业务相关指标名称。
 *
 * @author playmore
 */
public enum GatewayMetric implements Metric {
    /** 网关连接数 */
    CONNECTIONS_ACTIVE("gateway.connections.active"),
    /** 网关消息吞吐 */
    MESSAGES_THROUGHPUT("gateway.messages.throughput"),
    /** 网关限流丢弃计数 */
    MESSAGES_RATE_LIMITED("gateway.messages.rate.limited"),
    /** 网关离线事件（tag: result=applied/deduped）（doc/49 D3） */
    OFFLINE_EVENT("gateway.offline.event"),
    /** 网关离线触发的玩家下线通知条数（doc/49 D3） */
    OFFLINE_NOTIFIED("gateway.offline.notified"),
    /** 服务下线通知刷掉的连接数（tag: server_type/server_id，见 NotifyServerOffline） */
    SERVER_OFFLINE_KICKED("gateway.server.offline.kicked"),
    /** etcd 对账发现 game 节点缺失计数（tag: server_id，见 GameNodeWatchComponent） */
    ETCD_GAME_NODE_MISSING("gateway.etcd.game.node.missing"),
    /** game 节点缺失超阈值刷掉的连接数（tag: server_id，见 GameNodeWatchComponent） */
    ETCD_GAME_NODE_MISSING_KICKED("gateway.etcd.game.node.missing.kicked"),
    /** 连接断开计数（tag: initiator=server/client，见 VertxWebSocketServerComponent） */
    CONNECTION_CLOSE("gateway.connection.close"),
    /** 慢客户端被踢计数（出站积压超阈值，见 VertxWebSocketServerComponent） */
    SLOW_CLIENT_KICKED("gateway.slow_client.kicked"),
    /** 出站队列满丢弃的消息数（见 VertxWebSocketServerComponent / OutboundCoalescer） */
    OUTBOUND_DROPPED("gateway.outbound.dropped"),
    /** 断连控制请求计数（tag: reason/gateway，见 GateNetComponent） */
    DISCONNECT_REQUEST("gateway.disconnect.request"),
    /** 断连控制结果计数（tag: result/reason/gateway，见 GateNetComponent） */
    DISCONNECT_RESULT("gateway.disconnect.result"),
    /** 出向合帧批次写出结果（tag: outcome=written/dropped/error/overflow，见 OutboundCoalescer） */
    COALESCE_FLUSH("gateway.coalesce.flush"),
    /** 出向合帧累计合并的消息数（平均合并帧数 = rate(merged)/rate(flush)，见 OutboundCoalescer） */
    COALESCE_MERGED_MSGS("gateway.coalesce.merged.msgs");

    private final String name;

    GatewayMetric(String name) {
        this.name = name;
    }

    @Override
    public String toString() {
        return name;
    }

    /** doc/49 §7.2：补齐与 ChatMetric 对齐的 metricName()（此前仅重写 toString） */
    @Override
    public String metricName() {
        return name;
    }
}
