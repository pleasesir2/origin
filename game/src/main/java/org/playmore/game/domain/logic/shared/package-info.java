/**
 * 跨作用域共享组件包（Shared Scope）。
 * <p>
 * <b>线程模型</b>：本包下的类在多个 Verticle / 虚拟线程间共享访问，
 * 每个类<b>必须自行保证线程安全</b>（不可变、并发容器、同步原语等）。
 * <p>
 * <b>典型职责</b>：
 * <ul>
 *   <li>在线玩家索引（{@link org.playmore.game.domain.logic.shared.PlayerManagerComponent}）</li>
 *   <li>全局统计 / 指标聚合</li>
 *   <li>跨 Verticle 的只读配置表</li>
 * </ul>
 * <p>
 * <b>使用规则</b>（由 {@code ScopeIsolationProcessor} 在编译期强制）：
 * <ul>
 *   <li>本包内类的所有字段必须为 {@code final}，且类型必须为<b>不可变</b>或<b>线程安全并发容器</b></li>
 *   <li>本包内禁止出现非并发容器的可变字段（{@code HashMap}、{@code ArrayList} 等）</li>
 *   <li>允许被 {@code playerservice} / {@code globalservice} 直接 {@code @Inject} 使用</li>
 *   <li>禁止 import 任何业务作用域（{@code playerservice} / {@code globalservice}）下的类型</li>
 * </ul>
 *
 * @author zhangpeng
 */
package org.playmore.game.domain.logic.shared;
