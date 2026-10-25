/**
 * 玩家作用域业务包（Player Scope）。
 * <p>
 * <b>线程模型</b>：本包下的所有类均在 {@code PlayerActor} 的虚拟线程 / Context 中单线程串行执行，
 * 本包内部的类之间可以自由持有、共享、引用彼此的成员变量（包括可变状态），
 * 因为它们运行在同一个 Actor 任务队列上。
 * <p>
 * <b>隔离规则</b>（由 {@code ScopeIsolationProcessor} 在编译期强制）：
 * <ul>
 *   <li>❌ 禁止 import {@code org.playmore.game.domain.logic.globalservice.*} 下的任何类型</li>
 *   <li>❌ 禁止将本包内的可变对象作为 EventBus 消息载荷发送到其他作用域</li>
 *   <li>✅ 允许 import {@code org.playmore.game.domain.logic.shared.*} 下的线程安全组件</li>
 *   <li>✅ 允许 import {@code common} / {@code api} / Protobuf 生成类等基础设施</li>
 * </ul>
 * <p>
 * <b>对外通讯</b>：跨作用域交互必须通过 EventBus（send/publish/request），
 * 传递的消息载荷只能是基本类型、String、Protobuf Message 或不可变记录（record）。
 *
 * @author zhangpeng
 */
package org.playmore.game.domain.logic.playerservice;
