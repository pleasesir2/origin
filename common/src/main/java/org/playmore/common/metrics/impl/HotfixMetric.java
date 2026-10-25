package org.playmore.common.metrics.impl;

import org.playmore.common.metrics.Metric;

/**
 * Java 热更平台相关指标名称。
 *
 * @author playmore
 */
public enum HotfixMetric implements Metric {
    /** 进程内编译耗时 */
    COMPILE_DURATION("hotfix.compile.duration"),
    /** 编译失败计数 */
    COMPILE_FAILED("hotfix.compile.failed"),
    /** apply 耗时 */
    APPLY_DURATION("hotfix.apply.duration"),
    /** 撤销耗时 */
    REVERT_DURATION("hotfix.revert.duration"),
    /** 逐类生效计数（tag: mode=retransform/subclass/failed） */
    CLASS_APPLY("hotfix.class.apply"),
    /** 对账补齐次数（tag: action=apply/revert/skip） */
    RECONCILE("hotfix.reconcile"),
    /** 待确认补丁数（gauge） */
    PENDING_CONFIRM("hotfix.pending.confirm");

    private final String name;

    HotfixMetric(String name) {
        this.name = name;
    }

    @Override
    public String toString() {
        return name;
    }
}
