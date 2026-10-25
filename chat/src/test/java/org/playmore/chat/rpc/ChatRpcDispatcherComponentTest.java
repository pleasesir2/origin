package org.playmore.chat.rpc;

import com.google.protobuf.Parser;
import org.junit.After;
import org.junit.Test;
import org.playmore.api.rpc.RpcCmdExecutor;
import org.playmore.api.rpc.dispatch.CmdDispatchTable;
import org.playmore.api.rpc.dispatch.RpcCmdRouter;
import org.playmore.api.rpc.dispatch.RpcDispatchTarget;
import org.playmore.api.rpc.dispatch.VirtualCmdHandlerTarget;
import org.playmore.api.rpc.route.HandlerRouteRegistry;
import org.playmore.chat.component.ChatVirtualExecutionComponent;
import org.playmore.common.protocol.ProtocolMessages;
import org.playmore.common.transport.ChatRpcCmd;

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * {@link ChatRpcDispatcherComponent} 扫描与冻结测试：
 * 验证 6 个 Chat RPC Handler 全部注册到 {@link ProtocolMessages}、绑定 {@link VirtualCmdHandlerTarget}。
 */
public class ChatRpcDispatcherComponentTest {

    private static final int[] CHAT_RQ_CMDS = {
            ChatRpcCmd.CHAT_PUBLISH_RQ,
            ChatRpcCmd.CHAT_HISTORY_RQ,
            ChatRpcCmd.CHAT_SESSIONS_RQ,
            ChatRpcCmd.CHAT_READ_RQ,
            ChatRpcCmd.CHAT_BLOCK_RQ,
            ChatRpcCmd.CHAT_BLOCK_LIST_RQ
    };

    private ChatRpcDispatcherComponent dispatcher;

    @After
    public void tearDown() {
        if (dispatcher != null) {
            dispatcher.stop();
        }
        HandlerRouteRegistry.clear();
        RpcCmdExecutor.clearResolver();
        RpcCmdRouter.install(CmdDispatchTable.frameworkOnly());
    }

    @Test
    public void allSixChatHandlersRegisteredAndBoundToVirtualTarget() {
        for (int cmdId : CHAT_RQ_CMDS) {
            Parser<?> rqParser = ProtocolMessages.parser(cmdId);
            Parser<?> rsParser = ProtocolMessages.parser(cmdId + 1);
            assertNotNull("ProtocolMessages 必须注册 rqCmd=" + cmdId, rqParser);
            assertNotNull("ProtocolMessages 必须注册 rsCmd=" + (cmdId + 1), rsParser);
        }

        ChatVirtualExecutionComponent exec = new ChatVirtualExecutionComponent();
        dispatcher = new ChatRpcDispatcherComponent(exec);
        dispatcher.start();
        dispatcher.afterStart();

        CmdDispatchTable table = RpcCmdRouter.table();
        for (int cmdId : CHAT_RQ_CMDS) {
            RpcDispatchTarget target = table.get(cmdId);
            assertNotNull("cmdId=" + cmdId + " 应已注册到 ChatRpcDispatcherComponent 分发表", target);
            assertTrue("cmdId=" + cmdId + " 分发目标必须为 VirtualCmdHandlerTarget",
                    target instanceof VirtualCmdHandlerTarget);
        }
    }
}
