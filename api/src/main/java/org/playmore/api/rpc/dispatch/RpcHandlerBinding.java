package org.playmore.api.rpc.dispatch;

import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import org.playmore.api.handler.BaseFutureHandler;
import org.playmore.api.handler.BaseRpcHandler;
import org.playmore.common.transport.proto.RpcRequest;

import java.util.Objects;
import java.util.function.Supplier;

/**
 * 一个 Handler 在启动期解析完成后、运行期只读的全部元数据（doc/refactor/48 §6.2，P1）。
 * <p>
 * 由 {@code AbstractRpcDispatcherComponent.freeze()} 构建并冻结，承载：
 * <ul>
 *   <li>cmd 元数据（rqCmd / rsCmd / handlerName）；</li>
 *   <li>Handler 类型与工厂（每请求新实例，<b>在目标执行线程创建</b>）；</li>
 *   <li>注册期按 rqCmd 绑定的请求 Parser（{@code ProtocolMessages} 编译期映射，零反射）；</li>
 *   <li>{@link #callCapable()}：是否具备 request/reply 回包能力
 *       （启动期按 {@code BaseFutureHandler.class.isAssignableFrom(handlerType)} 计算）。</li>
 * </ul>
 * EventBus 目标与虚拟线程目标共用同一份 Handler 构造规则（{@link #create}），
 * 避免两套创建逻辑漂移；虚拟目标持有 binding 后不再按 cmdId 查第二张 handler 表。
 * <p>
 * <b>约束</b>：全字段 final、构造后不可变；不保存 Guice Injector / ClassGraph ClassInfo /
 * 反射 Method；仅在本进程冻结表与虚拟目标中持有，<b>不得发送到 EventBus</b>。
 *
 * @author playmore
 */
public final class RpcHandlerBinding {

    private final int rqCmd;
    private final int rsCmd;
    private final String handlerName;
    private final Class<? extends BaseRpcHandler> handlerType;
    private final Supplier<? extends BaseRpcHandler> factory;
    private final Parser<? extends Message> requestParser;
    private final boolean callCapable;

    /**
     * @param rqCmd         请求 cmdId
     * @param rsCmd         响应 cmdId（写进 handler 供回包）
     * @param handlerName   handler 类名（启动日志 / 冲突报错用）
     * @param handlerType   handler 类型（启动期泛型校验 / 执行域资格校验用）
     * @param factory       handler 工厂（每次请求新实例；在目标线程调用）
     * @param requestParser 注册期绑定的请求 Parser（null = 不解析请求，零成本）
     */
    public RpcHandlerBinding(int rqCmd, int rsCmd, String handlerName,
                             Class<? extends BaseRpcHandler> handlerType,
                             Supplier<? extends BaseRpcHandler> factory,
                             Parser<? extends Message> requestParser) {
        this.rqCmd = rqCmd;
        this.rsCmd = rsCmd;
        this.handlerName = Objects.requireNonNull(handlerName, "handlerName");
        this.handlerType = Objects.requireNonNull(handlerType, "handlerType");
        this.factory = Objects.requireNonNull(factory, "factory");
        this.requestParser = requestParser;
        this.callCapable = BaseFutureHandler.class.isAssignableFrom(handlerType);
    }

    /**
     * 在<b>目标执行线程</b>构造并初始化 Handler 实例（每请求一个）。
     * <p>
     * 只负责构造和字段注入（cmd 元数据 + packet + parser），不读取当前线程上下文 ——
     * Actor 上下文由 {@code RpcCmdExecutor} 在 create 之后显式注入。
     *
     * @param request 已归一化的请求
     * @return 初始化完毕的 Handler 实例
     */
    public BaseRpcHandler create(RpcRequest request) {
        BaseRpcHandler handler = factory.get();
        handler.initCmd(rqCmd, rsCmd);
        handler.setPacket(request);
        handler.bindParser(requestParser);
        return handler;
    }

    public int rqCmd() {
        return rqCmd;
    }

    public int rsCmd() {
        return rsCmd;
    }

    public String handlerName() {
        return handlerName;
    }

    public Class<? extends BaseRpcHandler> handlerType() {
        return handlerType;
    }

    /**
     * 是否具备 request/reply 回包能力（{@code BaseFutureHandler} 系）。
     * <p>
     * call 路径到非 Future Handler 必须明确失败（failed Future），禁止 null 伪装成功。
     */
    public boolean callCapable() {
        return callCapable;
    }
}
