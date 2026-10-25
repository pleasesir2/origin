package org.playmore.api.annotation;

import java.lang.annotation.*;

/**
 * 命令处理器注解 —— 自动注册 Handler 到 RPC Dispatcher
 * <p>
 * 标注在 BaseRpcHandler 子类上，启动时由本服务的 {@code AbstractRpcDispatcherComponent}
 * 子类（game 的 {@code GameRpcDispatcherComponent} / chat 的 {@code ChatRpcDispatcherComponent}）
 * 自动扫描并注册。无需手动调用 dispatcher.register()。
 * <p>
 * 使用示例：
 * <pre>
 *   {@literal @}CmdHandler(rqCmd = 1101, rsCmd = 1102)
 *   public class BeginGameHandler extends BasePlayerHandler&lt;GamePb.BeginGameRs&gt; {
 *       ...
 *   }
 * </pre>
 *
 * @author zhangpeng
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface CmdHandler {
    /**
     * 请求命令ID
     */
    int rqCmd();

    /**
     * 响应命令ID
     */
    int rsCmd() default 0;

    /**
     * 命名路由（{@code HandlerRouteRegistry} 中注册的路由名）。
     * <p>
     * 决定「这条消息在哪个线程、哪个 Actor 上执行」：
     * <ul>
     *   <li>{@code "player"}（缺省）：客户端业务消息 → PlayerActor 虚拟线程（必达激活）</li>
     *   <li>{@code "player-transient"}：玩家域但不值得激活的消息（如断线通知）</li>
     *   <li>{@code "login"}：无玩家上下文的登录消息 → LoginActor</li>
     *   <li>{@code "ops"}：运维控制面 → OpsActor 虚拟线程</li>
     *   <li>{@code "broadcast"}：广播域（如网关下线）</li>
     * </ul>
     * 路由名在启动期冻结分发表时校验（未注册直接抛异常，fail-fast），并一次性解析为对象引用，
     * 运行期不再有字符串查表。
     */
    String route() default "player";
}
