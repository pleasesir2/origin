package org.playmore.common.concurrent.lock;

/**
 * 锁命名空间契约（与 Metric / Address 同一收口风格，doc/54 §3.2 简化）。
 * <p>
 * 各模块用枚举实现，启动期注册到 allowlist；{@code lock.conf} 中未声明的 namespace 注册即 fail-fast。
 * <p>
 * <b>已删除</b>（doc/54 D54-2/D54-3）：{@code fencePolicy()} / {@code ownerKind()}——
 * 协程锁是进程内互斥工具（唯一 owner 由业务路由保证），fence/owner 扩展经
 * {@link LockNamespaceProfile}（{@link LockFenceIssuer} / {@link LockAdmissionGuard} SPI）另行安装。
 *
 * @author playmore
 */
public interface LockNamespace {

    /** 稳定字符串 id（指标 tag / 配置 key / header 编码），非 ordinal。 */
    String id();

    /** 进程内稠密索引（{@link CoroutineLockKey#hashCode} 用），注册期分配。 */
    int index();

    /** 预构造常量，热路径零分配。 */
    default CoroutineLockOptions defaultOptions() {
        return CoroutineLockOptions.DEFAULT;
    }

    /** 与 {@link #defaultOptions()} 相同。 */
    default CoroutineLockOptions coroutineOptions() {
        return defaultOptions();
    }
}
