package org.playmore.common.concurrent.lock;

/**
 * namespace 运行期能力聚合（doc/54 §3.2）：
 * 调优（tuning）与准入（admissionGuard）/fence（fenceIssuer）分离。
 * <p>
 * 默认生产 profile：{@code admissionGuard = ALLOW_LOCAL}、{@code fenceIssuer = NO_FENCE}、
 * {@code token = 0}（doc/54 D54-1/D54-3——进程内互斥，owner 由业务路由保证）。
 */
public record LockNamespaceProfile(
        LockNamespace namespace,
        LockNamespaceTuning tuning,
        LockAdmissionGuard admissionGuard,
        LockFenceIssuer fenceIssuer) {

    public LockNamespaceProfile {
        if (tuning == null) {
            tuning = LockNamespaceTuning.DEFAULT;
        }
        if (admissionGuard == null) {
            admissionGuard = LockAdmissionGuard.ALLOW_LOCAL;
        }
        if (fenceIssuer == null) {
            fenceIssuer = LockFenceIssuer.NO_FENCE;
        }
    }

    public static LockNamespaceProfile localDefault(LockNamespace namespace, LockNamespaceTuning tuning) {
        return new LockNamespaceProfile(namespace, tuning, LockAdmissionGuard.ALLOW_LOCAL, LockFenceIssuer.NO_FENCE);
    }

    public static LockNamespaceProfile localDefault(LockNamespace namespace) {
        return localDefault(namespace, LockNamespaceTuning.DEFAULT);
    }
}
