package org.playmore.common.metrics.impl;

import org.playmore.common.metrics.Metric;

/**
 * RPC 处理相关指标名称。
 *
 * @author playmore
 */
public enum RpcMetric implements Metric {
    /** RPC handler 协议绑定异常计数 */
    HANDLER_BIND_ERROR("rpc.handler.bind_error"),

    // ======================== 命令路由器（doc/refactor/48 §16.4） ========================

    /** 未知 cmdId 丢弃计数（mode: cast / call） */
    ROUTER_UNKNOWN_CMD("rpc.router.unknown_cmd"),
    /** 未知 closeStatus 归一化失败计数（status 标签为状态值） */
    ROUTER_UNKNOWN_CLOSE_STATUS("rpc.router.unknown_close_status"),

    // ======================== Provider 虚拟线程执行域（doc/refactor/47） ========================
    // 标签仅允许低基数：service / method / reason，
    // 禁止 roleId、channelKey、traceId 和请求内容作为 tag。

    /** 业务体在虚拟线程的执行耗时（编排层 Future 最终完成，不含回包网络写出） */
    EXECUTION_DURATION("rpc.provider.execution.duration"),
    /** 排队等待耗时（入队 → 开始执行；不混入业务执行耗时） */
    EXECUTION_QUEUE_WAIT("rpc.provider.execution.queue.wait"),
    /** 当前 active 数（已进入虚拟线程，含执行中与 await I/O；瞬时值采样） */
    EXECUTION_ACTIVE("rpc.provider.execution.active"),
    /** 当前显式队列排队数（瞬时值采样） */
    EXECUTION_QUEUED("rpc.provider.execution.queued"),
    /** 执行域拒绝计数（reason: overload / queue-timeout / draining / shutdown） */
    EXECUTION_REJECTED("rpc.provider.execution.rejected"),

    // ======================== Client 调用侧（doc/refactor/55 §9.2） ========================
    // 标签仅允许低基数：interface / method / callType / result。

    /** CLIENT 逻辑调用耗时分布（含 failover 重试，interface/method/callType 标签） */
    CLIENT_DURATION("rpc.client.duration"),
    /** CLIENT 逻辑调用次数（interface/method/callType/result 标签） */
    CLIENT_TOTAL("rpc.client.total"),

    // ======================== 治理配置缓存（doc/refactor/55 §15.2） ========================
    // 低频事件计数：仅慢路径（首次解析 / 配置变更后重解析）触发，热路径不计数。

    /** 方法治理快照重解析次数（interface 标签；首次调用 + 配置版本变更） */
    GOVERNANCE_RESOLVE("rpc.governance.resolve");

    private final String name;

    RpcMetric(String name) {
        this.name = name;
    }

    @Override
    public String toString() {
        return name;
    }
}
