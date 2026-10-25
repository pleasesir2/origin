package org.playmore.chat.component;

import lombok.extern.log4j.Log4j2;
import org.playmore.common.component.AutoBind;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.transport.grpc.execution.RpcExecutionSettings;
import org.playmore.common.transport.grpc.execution.RpcVirtualExecutionDomain;
import org.playmore.common.util.VertxHolder;

/**
 * chat Provider 虚拟线程执行域组件（doc/refactor/47 裁决：跳转决策在业务 Provider）
 * <p>
 * chat 是唯一需要 {@code PmFuture.await()} 顺序编排的 Provider（编排层 await 风格，
 * doc/refactor/47 §5）：gRPC 网络 I/O 仍在 EventLoop（代理层直调契约方法，零额外跳转），
 * {@code ChatMessageSinkImpl} 在方法入口把任务提交到本域的
 * {@link RpcVirtualExecutionDomain}（thread-per-task 虚拟线程池）。
 * <p>
 * 停机序（{@code GrpcTransportComponent.stop} 先关 gRPC Server 停止接收新请求）：
 * 本组件 stop 时 draining → 拒绝排队 → 宽限等待 in-flight（编排层 await）完成。
 * <p>
 * <b>必须经 Guice 单例注入</b>（对标 {@code RedisManagerComponent}）：
 * ComponentManager 经 {@code injector.getInstance()} 启动的是本实例，
 * {@code ChatMessageSinkImpl} 构造注入的必须是<b>同一实例</b>，否则域未 start。
 *
 * @author zhangpeng
 */
@Log4j2
@AutoBind
public class ChatVirtualExecutionComponent implements ComponentLifecycle {

    private final RpcVirtualExecutionDomain domain =
            new RpcVirtualExecutionDomain(RpcExecutionSettings.load());

    /** 供 ChatMessageSinkImpl 构造注入（Guice 单例，与组件启动为同一实例） */
    public RpcVirtualExecutionDomain domain() {
        return domain;
    }

    @Override
    public String name() {
        return "chat-virtual-execution";
    }

    @Override
    public void start() {
        domain.start(VertxHolder.vertx);
        log.info("[start] ==================== {} 组件启动完成====================", name());
    }

    @Override
    public void stop() {
        domain.shutdown();
        log.info("[stop] ==================== {} 组件停止完成====================", name());
    }
}
