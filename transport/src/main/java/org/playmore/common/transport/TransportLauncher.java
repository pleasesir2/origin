package org.playmore.common.transport;

/**
 * 传输层基础设施接口（纯生命周期管理）
 * <p>
 * 只负责传输层基础设施的启动和关闭（gRPC Server/Client、etcd 注册发现等），
 * 不包含任何业务方法。业务调用通过各 ServiceProxy 单例直接完成。
 * <p>
 * 设计原则：
 * <ul>
 *   <li>上层业务直接注入官方生成的 {@code XxxClient} 契约接口调用 rpc 方法</li>
 *   <li>TransportLauncher 只在启动/停服阶段使用</li>
 *   <li>支持通过 Guice 注入不同实现，实现传输层可插拔切换</li>
 * </ul>
 *
 * @author zhangpeng
 */
public interface TransportLauncher {

    /**
     * 启动传输层服务（启动 gRPC Server / 建立连接 / Watch 远端目录等）
     *
     * @throws Exception 启动失败时抛出异常
     */
    void start() throws Exception;

    /**
     * 对外发布：注册自身到 etcd（服务发现可见）。
     * <p>
     * 与 {@link #start()} 分离：由组件层在<b>所有组件 start 完成</b>后统一调用，
     * 节点对服务发现可见即代表全组件就绪，避免其他节点把 RPC 流量打到半就绪进程。
     * 默认空实现（不支持延迟注册的传输层可保持 start() 内注册）。
     *
     * @throws Exception 注册失败时抛出异常（fail-fast 中断启动）
     */
    default void registerSelf() throws Exception {
    }

    /**
     * 关闭传输层服务（关闭连接、释放资源）
     */
    void shutdown();
}
