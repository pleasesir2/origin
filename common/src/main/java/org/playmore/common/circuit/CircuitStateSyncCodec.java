package org.playmore.common.circuit;

import org.playmore.common.framework.proto.CircuitStateSyncNtf;

/**
 * 熔断状态同步消息的编解码（account 编码 / game 解码的单一真相来源）。
 * <p>
 * 线格式：{@code CircuitStateSyncNtf} proto（cmdId=9102，信封是 {@code RpcRequest.body}）。
 * {@code lastTripMillis} 充当逻辑时钟，接收方按 newest-wins 幂等应用——
 * 周期性重广播与即时广播乱序到达时结果一致；本地（如 watchdog）更新的状态不会被过期广播覆盖。
 * <p>
 * 2026-10-18 全服统一 body 模式：旧 {@code Any(StringValue(JSON))} 滚动升级回退分支已删除。
 *
 * @param level          过载等级名（{@code NORMAL / DEGRADED / CRITICAL}，对应 api 模块 OverloadLevel）
 * @param reason         最近一次翻转原因（可空）
 * @param lastTripMillis 最近一次翻转时间（毫秒，0 表示从未翻转）
 * @param source         本次广播触发源（gm-trip / gm-reset / periodic 等，仅用于日志观测）
 * @author playmore
 */
public record CircuitStateSyncCodec(String level, String reason, long lastTripMillis, String source) {

    /**
     * 编码为 {@link CircuitStateSyncNtf} proto（信封写入由 {@code TransportBody.write} 负责）。
     */
    public static CircuitStateSyncNtf encode(String level, String reason, long lastTripMillis, String source) {
        return CircuitStateSyncNtf.newBuilder()
                .setLevel(level)
                .setReason(reason == null ? "" : reason)
                .setLastTripMillis(lastTripMillis)
                .setSource(source == null ? "" : source)
                .build();
    }

    /**
     * 从 proto 解码。
     */
    public static CircuitStateSyncCodec of(CircuitStateSyncNtf rq) {
        return new CircuitStateSyncCodec(rq.getLevel(), rq.getReason(), rq.getLastTripMillis(), rq.getSource());
    }
}
