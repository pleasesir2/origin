/**
 * 全局服务作用域业务包（Global Scope）。
 * <p>
 * <b>线程模型</b>：本包下的所有类均在全局 {@code GlobalVerticle} 的单一 Context 上单线程串行执行，
 * 本包内部的类之间可以自由共享可变成员变量。
 * <p>
 * <b>典型职责</b>：
 * <ul>
 *   <li>全服广播、公告、跨天时钟</li>
 *   <li>其他不隶属于某个玩家的全局业务</li>
 * </ul>
 * <p>
 * <b>隔离规则</b>（由 {@code ScopeIsolationProcessor} 在编译期强制）：
 * <ul>
 *   <li>❌ 禁止 import {@code org.playmore.game.domain.logic.playerservice.*} 下的任何类型</li>
 *   <li>❌ 禁止将本包内的可变对象作为 EventBus 消息载荷发送到其他作用域</li>
 *   <li>✅ 允许 import {@code org.playmore.game.domain.logic.shared.*} 下的线程安全组件</li>
 * </ul>
 *
 * @author zhangpeng
 */
package org.playmore.game.domain.logic.globalservice;
