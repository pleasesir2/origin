package org.playmore.common.metrics.impl;

import org.playmore.common.metrics.Metric;

/**
 * etcd 服务注册与发现相关指标名称。
 * <p>
 * 覆盖三类事件：
 * <ul>
 *   <li><b>Watch 重连</b>：Watch 长连接断线后的指数退避重连（attempt / success / failure / persistent_failure）</li>
 *   <li><b>注册自愈</b>：KeepAlive 流断开或 lease 失效后的重新注册（attempt / success / failure / persistent_failure）</li>
 *   <li><b>目录对账</b>：全量拉取失败、幽灵节点剔除、自身 key 缺失补注册</li>
 * </ul>
 * <p>
 * 注：重连与自愈均为<b>无限退避重试</b>（封顶 30s），不存在"放弃"终态；
 * {@code persistent_failure} 表示连续失败已越过告警阈值，仍在重试中。
 *
 * @author playmore
 */
public enum EtcdMetric implements Metric {
    /** etcd Watch 重连尝试计数（含自动重连） */
    WATCH_RECONNECT_ATTEMPT("etcd.registry.watch.reconnect.attempt"),
    /** etcd Watch 重连成功计数 */
    WATCH_RECONNECT_SUCCESS("etcd.registry.watch.reconnect.success"),
    /** etcd Watch 重连失败计数 */
    WATCH_RECONNECT_FAILURE("etcd.registry.watch.reconnect.failure"),
    /** etcd Watch 连续重连失败已越过告警阈值（仍在无限退避重试中） */
    WATCH_RECONNECT_PERSISTENT_FAILURE("etcd.registry.watch.reconnect.persistent_failure"),

    /** etcd 注册自愈尝试计数（KeepAlive 断开后重新 grant+put） */
    REGISTER_RECOVER_ATTEMPT("etcd.registry.register.recover.attempt"),
    /** etcd 注册自愈成功计数 */
    REGISTER_RECOVER_SUCCESS("etcd.registry.register.recover.success"),
    /** etcd 注册自愈失败计数 */
    REGISTER_RECOVER_FAILURE("etcd.registry.register.recover.failure"),
    /** etcd 注册自愈连续失败已越过告警阈值（仍在无限退避重试中） */
    REGISTER_RECOVER_PERSISTENT_FAILURE("etcd.registry.register.recover.persistent_failure"),

    /** etcd 目录全量拉取失败（Watch 未建立或对账轮次失败） */
    DIRECTORY_SYNC_FAILURE("etcd.registry.directory.sync.failure"),
    /** etcd 目录对账剔除的幽灵节点数（断线期间已下线但本地残留） */
    DIRECTORY_STALE_EVICTED("etcd.registry.directory.stale_evicted"),
    /** etcd 对账发现自身 key 缺失并补注册（外部误删 / lease 被外部 revoke） */
    REGISTER_RECONCILE_REPAIR("etcd.registry.register.reconcile.repair");

    private final String name;

    EtcdMetric(String name) {
        this.name = name;
    }

    @Override
    public String toString() {
        return name;
    }
}
