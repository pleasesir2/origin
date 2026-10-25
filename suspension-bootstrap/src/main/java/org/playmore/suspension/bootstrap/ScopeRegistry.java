package org.playmore.suspension.bootstrap;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * 当前虚拟线程的作用域栈与跨 carrier 活动作用域索引。
 * <p>
 * 常规 park 路径在目标虚拟线程上下文执行，通过 {@link ThreadLocal} O(1) 读取；
 * JEP 491 的 monitor/Object.wait freeze 路径在 carrier 上下文执行，通过
 * {@link ConcurrentHashMap} 按目标 Thread O(1) 定位状态。
 * <p>
 * 相比旧实现的“全局活动计数 + 跨线程扫描 ThreadLocalMap”，本实现：
 * <ul>
 *   <li>没有所有 CPU 竞争同一 AtomicInteger 的缓存行争用；</li>
 *   <li>afterYield 不再线性扫描目标线程的 ThreadLocalMap；</li>
 *   <li>不依赖 JDK 内部 ThreadLocalMap 字段与模块开放。</li>
 * </ul>
 * Map 仅包含被采样且作用域仍活动的虚拟线程，最外层关闭时立即 remove。
 *
 * @author playmore
 */
public final class ScopeRegistry {

    private static final ThreadLocal<ScopeState> CURRENT = new ThreadLocal<>();

    /**
     * carrier 上下文查询索引。key 是活动虚拟线程，value 是最内层作用域。
     * 未采样线程不会进入该 Map。
     */
    private static final ConcurrentMap<Thread, ScopeState> ACTIVE_VIRTUAL_THREADS =
            new ConcurrentHashMap<>();

    private ScopeRegistry() {
    }

    /**
     * 读取当前线程最内层作用域状态。park/sleep 热路径唯一的线程本地读取。
     */
    public static ScopeState current() {
        return CURRENT.get();
    }

    /**
     * 设置当前线程最内层作用域；传 null 时彻底移除。
     * 同步维护 carrier 上下文所需的虚拟线程索引。
     */
    public static void set(ScopeState state) {
        Thread thread = Thread.currentThread();
        if (state == null) {
            CURRENT.remove();
            if (thread.isVirtual()) {
                ACTIVE_VIRTUAL_THREADS.remove(thread);
            }
        } else {
            CURRENT.set(state);
            if (thread.isVirtual()) {
                ACTIVE_VIRTUAL_THREADS.put(thread, state);
            }
        }
    }

    /**
     * carrier 上下文按目标虚拟线程读取最内层作用域。
     * 空 Map 路径只需一次 CHM table 空判；无需全局原子计数门闩。
     */
    public static ScopeState activeScope(Thread virtualThread) {
        return ACTIVE_VIRTUAL_THREADS.get(virtualThread);
    }
}
