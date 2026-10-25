package org.playmore.api.rpc.dispatch;

import io.vertx.core.Future;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * {@link AbstractRpcCommandSink} 单元测试（doc/refactor/48 §17.1 P0 验收）。
 * <p>
 * 收敛语义：子类（chat / game / 任何服务）的通用 {@code cast/call} 必须统一经
 * {@link RpcCmdRouter} 分发 —— 修复「chat 空 cast 吞 EVENT_BUS_FORWARD_RQ /
 * 未知 cmd call 伪成功」的历史缺口：
 * <ul>
 *   <li>cast → Router.route（未注册 cmd 告警丢弃，已注册投递到 target）；</li>
 *   <li>call → Router.call（未注册 cmd 返回 failed future，不再伪成功）；</li>
 *   <li>方法为 final：子类无法再 override 绕过 Router（编译期保证）。</li>
 * </ul>
 */
public class AbstractRpcCommandSinkTest {

    /** 计数 target：记录 cast/call 命中次数 */
    private static final class CountingTarget implements RpcDispatchTarget {
        final AtomicInteger castCount = new AtomicInteger();
        final AtomicInteger callCount = new AtomicInteger();
        volatile RpcRequest lastCast;

        @Override
        public void cast(RpcRequest request) {
            castCount.incrementAndGet();
            lastCast = request;
        }

        @Override
        public Future<RpcResponse> call(RpcRequest request) {
            callCount.incrementAndGet();
            return Future.succeededFuture(RpcResponse.newBuilder().setCode(200).build());
        }
    }

    /** 测试 Sink：继承公共入口 */
    private static final class TestSink extends AbstractRpcCommandSink {
    }

    private CountingTarget target;

    @Before
    public void setUp() {
        target = new CountingTarget();
        CmdDispatchTable.Builder builder = CmdDispatchTable.builder();
        builder.handler(1101, "TestHandler", target);
        RpcCmdRouter.install(builder.build());
    }

    @After
    public void tearDown() {
        RpcCmdRouter.install(CmdDispatchTable.frameworkOnly());
    }

    @Test
    public void castRoutesThroughRouter() {
        new TestSink().cast(RpcRequest.newBuilder().setCmdId(1101).setRoleId(10001).build());

        assertEquals("cast 应经 Router 命中目标", 1, target.castCount.get());
        assertEquals(10001, target.lastCast.getRoleId());
    }

    @Test
    public void callRoutesThroughRouter() throws Exception {
        Future<RpcResponse> future = new TestSink().call(
                RpcRequest.newBuilder().setCmdId(1101).setRoleId(10001).build());

        assertEquals("call 应经 Router 命中目标", 1, target.callCount.get());
        RpcResponse response = future.toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(200, response.getCode());
    }

    @Test
    public void callFailsFastForUnknownCmd() throws Exception {
        Future<RpcResponse> future = new TestSink().call(
                RpcRequest.newBuilder().setCmdId(9999).build());

        CompletableFuture<Throwable> failure = new CompletableFuture<>();
        future.onFailure(failure::complete);
        Throwable t = failure.get(5, TimeUnit.SECONDS);
        assertTrue(t.getMessage().contains("9999"));
    }

    /** cast 未知 cmd：告警丢弃（fire-and-forget 无回包可表达失败），不抛异常 */
    @Test
    public void castDropsUnknownCmdWithoutThrowing() {
        new TestSink().cast(RpcRequest.newBuilder().setCmdId(9999).build());
        assertEquals(0, target.castCount.get());
    }
}
