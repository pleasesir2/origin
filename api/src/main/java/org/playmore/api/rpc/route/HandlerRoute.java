package org.playmore.api.rpc.route;

import org.playmore.api.rpc.dispatch.RpcDispatchTarget;
import org.playmore.api.rpc.dispatch.RpcHandlerBinding;

/**
 * Handler 命名路由 —— 「这条消息在哪里、怎么执行」的启动期声明与目标绑定器
 * （doc/refactor/48 §6.3，P2）。
 * <p>
 * 每条 {@code @CmdHandler} 通过 {@code route} 属性关联一个路由名；
 * {@code AbstractRpcDispatcherComponent.freeze()} 时按名查到本接口实现并调用
 * {@link #bind(RpcHandlerBinding)}，得到<b>最终的不可变</b> {@link RpcDispatchTarget}
 * 放入冻结分发表。运行期 {@code RpcCmdRouter} 只见 target 虚调用，不再看到本对象
 * —— 这不是运行期策略 SPI，而是启动期工厂。
 * <p>
 * 现有实现：
 * <ul>
 *   <li>{@link EventBusHandlerRoute}：Actor 亲和 / 激活 / mailbox 串行
 *       （EventBus 投递 {@code RpcCmdEnvelope} 到目标 Actor）；</li>
 *   <li>{@link VirtualHandlerRoute}：Actor 无关 / 允许并发
 *       （有界虚拟线程执行域直接执行，显式 opt-in）。</li>
 * </ul>
 * 扩展方式：新增一种 cmd 执行位置时不改 Router / 查表算法，
 * 实现 {@code bind(...)} 组装新的 route 即可；只有出现至少两个真实用例时才新增公共目标类型。
 * <p>
 * <b>为什么用命名路由而不是枚举</b>：chat 等服务未来要加自己的路由，
 * 用枚举就得改 api 模块并让所有服务重新编译；命名路由让各服务在自己的
 * Module/Component 里注册，api 不感知具体域。代价是丢失编译期校验 ——
 * 由启动期 fail-fast 补偿（freeze 发现未注册的 route 直接抛异常，进程起不来）。
 * <p>
 * <b>注册约定</b>：路由由「部署方」注册（如 login 由 LoginActor 部署器在
 * deployVerticle 成功回调里注册），使「未部署」等价于「路由未注册」→ 启动期 fail-fast，
 * 而不是运行期静默丢消息。
 *
 * @author playmore
 */
public interface HandlerRoute {

    /**
     * 路由名（{@code @CmdHandler(route = "...")} 引用的标识）。
     *
     * @return 路由名，如 "player" / "login" / "ops"
     */
    String name();

    /**
     * 启动期绑定：为冻结 binding 生成分发目标（只在 freeze 调用，运行期不可达）。
     * <p>
     * 实现可在此校验 Handler 是否适用于该执行域（fail-fast 中断启动）；
     * 返回的 target 不可变、可被多线程并发调用。
     *
     * @param binding 冻结的 Handler 元数据
     * @return 最终分发目标（不得返回 null）
     */
    RpcDispatchTarget bind(RpcHandlerBinding binding);
}
