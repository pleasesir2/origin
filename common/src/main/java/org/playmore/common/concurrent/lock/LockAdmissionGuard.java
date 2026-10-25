package org.playmore.common.concurrent.lock;

/**
 * 本地锁准入 SPI（doc/54 §3.1/D54-2 替代 {@code LockOwnerDiscipline}）。
 * <p>
 * 默认 {@link #ALLOW_LOCAL}：进程内互斥工具，不做 owner 裁决——
 * 唯一 owner 由业务路由/激活系统保证（D54-1）。
 * 未来双活拓扑另行安装 admission 插件，不得在默认语义上静默改变。
 */
@FunctionalInterface
public interface LockAdmissionGuard {

    /**
     * @param namespace 锁命名空间
     * @param longIdentity long 形态 key（无则为 0）
     * @param stringIdentity string 形态 key（无则为 null）
     * @return 准入裁决；{@code null} 视为 {@link LockAdmissionDecision#allow()}
     */
    LockAdmissionDecision check(LockNamespace namespace, long longIdentity, String stringIdentity);

    /** 默认守卫：一律放行（进程内互斥，无 owner 裁决）。 */
    LockAdmissionGuard ALLOW_LOCAL = (ns, longId, strId) -> LockAdmissionDecision.allow();
}
