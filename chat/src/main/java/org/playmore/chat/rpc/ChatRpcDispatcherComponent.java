package org.playmore.chat.rpc;

import com.google.inject.Inject;
import org.playmore.api.rpc.dispatch.AbstractRpcDispatcherComponent;
import org.playmore.api.rpc.route.HandlerRoute;
import org.playmore.chat.component.ChatVirtualExecutionComponent;
import org.playmore.chat.rpc.route.ChatHandlerRoutes;
import org.playmore.common.component.AutoBind;

import java.util.List;

/**
 * 聊天服的 RPC 命令分发器 —— 与 {@code GameRpcDispatcherComponent} 同形，
 * 只声明「扫哪个包、注册哪些路由」。
 * <p>
 * 装上本组件后 chat 即拥有完整分发链：框架直通（EventBus 转发等，由
 * {@code RpcDispatchHooks} 自动带入）+ 业务 {@code @CmdHandler}（{@code route = "chat-virtual"}）
 * 经 {@code VirtualCmdHandlerTarget} 直接投递有界虚拟线程执行域。
 *
 * @author zhangpeng
 */
@AutoBind
public class ChatRpcDispatcherComponent extends AbstractRpcDispatcherComponent {

    private final ChatVirtualExecutionComponent virtualExecution;

    @Inject
    public ChatRpcDispatcherComponent(ChatVirtualExecutionComponent virtualExecution) {
        this.virtualExecution = virtualExecution;
    }

    @Override
    public String name() {
        return "chat-rpc-dispatcher";
    }

    @Override
    protected String[] scanPackages() {
        return new String[]{"org.playmore.chat"};
    }

    @Override
    protected List<HandlerRoute> routes() {
        return List.of(ChatHandlerRoutes.chatVirtual(virtualExecution.domain()));
    }
}
