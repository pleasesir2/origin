package org.playmore.api.handler;

/**
 * Actor 无关 RPC Handler 标记接口（doc/refactor/48 §6.6，P2）。
 * <p>
 * 显式声明该 Handler <b>允许</b>绑定到 {@code VirtualHandlerRoute}（有界虚拟线程执行域）：
 * <ul>
 *   <li>不读取 / 写入任何 Actor 的内存状态（不调用 {@code VertxUtil.actor()}）；</li>
 *   <li>不要求同 roleId / sceneId / entityId 的 mailbox 串行；</li>
 *   <li>共享状态由 Redis Lua / Mongo 唯一索引 / CAS / 幂等键等并发安全机制保护；</li>
 *   <li>允许并发、允许在不同虚拟线程执行；</li>
 *   <li>需要 {@code PmFuture.await()} 时仅在受控虚拟线程中调用。</li>
 * </ul>
 * 用途：
 * <ul>
 *   <li>virtual route 的显式 opt-in（启动期 fail-fast，未标记直接绑定失败）；</li>
 *   <li>ArchUnit 可定位所有虚拟 Handler（结构上锁）；</li>
 *   <li>Code Review 一眼识别并发语义。</li>
 * </ul>
 * <p>
 * <b>禁止</b>把所有非 Player Handler 自动视为 Actor 无关 —— 迁移必须逐个声明、逐个审查。
 *
 * @author playmore
 */
public interface ActorIndependentRpcHandler {
}
