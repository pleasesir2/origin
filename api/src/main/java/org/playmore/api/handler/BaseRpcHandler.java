package org.playmore.api.handler;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import io.opentelemetry.api.trace.*;
import io.opentelemetry.context.Scope;
import lombok.Getter;
import lombok.Setter;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.config.AppConfig;
import org.playmore.common.player.PlayerEntity;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.RpcMetric;
import org.playmore.common.protocol.ProtocolNames;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.grpc.tracing.OTelInitializer;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.util.ProtoLogSanitizer;
import org.playmore.common.util.ExceptionUtil;
import org.playmore.common.util.MdcUtil;
import org.playmore.common.util.NumberUtil;

/**
 * RPC Handler 基类
 * <p>
 * 全链路直传 {@link RpcRequest}（Protobuf 生成类），消除 POJO 转换。
 * <p>
 * 统一使用 {@link RpcRequest} 承载回包（含 code 返回码），
 * 不再依赖 {@code BasePb.Base} 作为中间层。
 * <p>
 * <b>注意</b>：脏数据的客户端推送不在 Handler 层处理，
 * 而是由 PlayerActor 的定时 tick 统一收集和推送。
 * 这样无论数据变更来自 Handler、定时器、其他玩家操作还是系统事件，
 * 都能被统一捕获和推送。
 *
 * @author zhangpeng
 */

public abstract class BaseRpcHandler implements Runnable {

    private static final Logger log = LogManager.getLogger(BaseRpcHandler.class);

    /**
     * 请求日志追踪id
     */
    protected String traceId;
    /**
     * handler创建时间
     */
    protected long startTime;
    /**
     * 请求的 RpcRequest（来自 gRPC 的原始 proto 消息）
     */
    @Setter
    protected RpcRequest packet;
    protected Throwable ex;

    /**
     * 返回码（统一承载原 BasePb.Base.code 的职责）
     * <p>
     * 0 = 未设置（默认），200 = 成功，其他 = 业务错误码（{@link org.playmore.api.exception.GameError}）
     */
    @Getter
    protected int rsCode;

    protected int rqCmd;
    protected int rsCmd;
    @Setter
    protected PlayerEntity playerActor;

    /**
     * 请求 PB 的 Parser（注册期按 rqCmd 从 {@code ProtocolMessages} 绑定，运行期只读）。
     * <p>
     * {@code null} 表示本 handler 不绑定请求解析（框架私有 cmd / 空 message 协议），
     * 此时 {@link #rqMessage()} 恒为 null、全程零解析成本。
     */
    private Parser<? extends Message> rqParser;

    /**
     * 框架层解析好的请求 PB（{@link #bindRequest()} 在 actionBefore 末尾填充，
     * 无 payload 时为默认实例，永不在绑定后保持 null）。
     */
    private Message rqMessage;

    /**
     * OTel Handler Span（SERVER 端，在 actionBefore 中创建，onCompletion 中结束）
     */
    private Span handlerSpan;
    private Scope handlerScope;

    /**
     * Handler Span 开关缓存（外部化：{@code observability.tracing-policy.handler-span-enabled}，
     * 默认开）。高频协议压测时可整关——链路传播不受影响（出站注入从上游激活的
     * Context 取值，不依赖本 Span），仅少一层 Handler 粒度的观测。
     * 不用 static final 初始化：单测不加载 application.conf，防 ExceptionInInitializerError。
     */
    private static volatile Boolean handlerSpanEnabled;

    private static boolean handlerSpanEnabled() {
        Boolean cached = handlerSpanEnabled;
        if (cached == null) {
            cached = AppConfig.getBoolean("observability.tracing-policy.handler-span-enabled", true);
            handlerSpanEnabled = cached;
        }
        return cached;
    }

    public BaseRpcHandler() {
        startTime = System.currentTimeMillis();
    }

    /**
     * handler 执行
     */
    @Override
    public void run() {
        try {
            try {
                actionBefore();
                // 请求 PB 解析下沉到框架层：在目标 Actor 线程、异常保护区 + OTel span 内执行。
                // 坏包 → ex → handleInvokeThrowable → rsCode → onCompletion() 正常回错误码包
                bindRequest();
            } catch (Throwable t) {
                this.ex = t;
            }

            if (ex == null) {
                try {
                    action();
                } catch (Throwable t) {
                    ex = t;
                }
            }

            if (ex != null) {
                try {
                    handleInvokeThrowable(ex);
                } catch (Throwable t) {
                    ExceptionUtil.analysisThrowable(getClass(), t);
                }
            }

            try {
                onCompletion();
            } catch (Throwable t) {
                ExceptionUtil.analysisThrowable(getClass(), t);
            }
        } finally {
            // 结束 OTel Handler Span
            endHandlerSpan();
            MdcUtil.clear();
        }
    }

    /**
     * 逻辑执行前
     * <p>
     * traceId 只从 MDC 读取（由上游链路传播而来：gRPC SERVER Span → EventBus headers →
     * Disruptor Context 快照逐级恢复）；无上游链路时保持为空，<b>不生成伪 traceId</b>
     * （伪 ID 在追踪后端永远查不到，见文档 §5.3）。
     */
    protected void actionBefore() {
        // 只读获取（上游已恢复到 MDC；无链路时为 null，日志无 trace 关联但语义真实）
        traceId = MdcUtil.currentTraceId();
        if (traceId != null) {
            MdcUtil.putTraceId(traceId);
        }
        // 设置 roleId 到 MDC，方便日志追踪
        if (playerActor != null && playerActor.getRoleId() > 0) {
            MdcUtil.putRoleId(playerActor.getRoleId());
        } else if (packet != null && packet.getRoleId() > 0) {
            MdcUtil.putRoleId(packet.getRoleId());
        }

        // 创建 OTel Handler Span（SERVER 端，表示 Handler 处理过程）
        startHandlerSpan();
    }

    /**
     * 创建 OTel Handler Span
     * <p>
     * 直接继承<b>当前激活的</b> OTel Context（上游 SERVER / EventBus 传播链路已由
     * 框架恢复到当前线程），当前无活跃链路时 SDK 自动创建独立 root Span。
     * <p>
     * 禁止用 traceId 字符串 + 非法 spanId 手工重建 remote parent（旧实现）——
     * parent 的 spanId 无效会导致后端链路树断裂 / 渲染异常，见
     * doc/refactor/opentelemetry-tracing-unification-plan.md §5.3 / §9.3。
     */
    private void startHandlerSpan() {
        if (!OTelInitializer.isEnabled() || !handlerSpanEnabled()) {
            return;
        }
        try {
            Tracer tracer = OTelInitializer.getTracer();
            String handlerName = getClass().getSimpleName();
            var spanBuilder = tracer.spanBuilder("Handler/" + handlerName)
                    .setSpanKind(SpanKind.SERVER)
                    .setAttribute("handler.class", getClass().getName())
                    .setAttribute("handler.cmd_id", rqCmd);

            if (playerActor != null && playerActor.getRoleId() > 0) {
                spanBuilder.setAttribute("player.role_id", playerActor.getRoleId());
            }

            handlerSpan = spanBuilder.startSpan();
            handlerScope = handlerSpan.makeCurrent();

            // 同步 OTel traceId/spanId 到 MDC（确保日志中的 traceId 与 Jaeger 一致）
            OTelInitializer.syncMdcFromContext();
        } catch (Exception e) {
            // 追踪失败不影响业务
            log.error("创建 Handler Span 失败: {}", e.getMessage(), e);
        }
    }

    /**
     * 结束 OTel Handler Span
     */
    private void endHandlerSpan() {
        if (handlerSpan == null) {
            return;
        }
        try {
            if (ex != null) {
                handlerSpan.setStatus(StatusCode.ERROR, ex.getMessage());
                handlerSpan.recordException(ex);
            } else {
                handlerSpan.setStatus(StatusCode.OK);
            }
            handlerSpan.setAttribute("handler.rs_code", rsCode);
            handlerSpan.setAttribute("handler.duration_ms", System.currentTimeMillis() - startTime);
            handlerSpan.end();
        } finally {
            if (handlerScope != null) {
                handlerScope.close();
            }
        }
    }

    protected void onCompletion() {
        long roleId = playerActor == null ? 0 : playerActor.getRoleId();
        log.info("rsCmd={}, code={}, roleId={}", rsCmd, rsCode, roleId);
    }

    public void initCmd(int rqCmd, int rsCmd) {
        this.rqCmd = rqCmd;
        this.rsCmd = rsCmd;
    }

    /**
     * 注册期绑定请求 Parser（由分发器在目标线程 {@code create()} 时注入，仅一次字段赋值）。
     *
     * @param parser cmdId 对应的 Parser；{@code null} 表示不绑定（零解析成本）
     */
    public final void bindParser(Parser<? extends Message> parser) {
        this.rqParser = parser;
    }

    /**
     * 解析请求 PB 到 {@link #rqMessage}（在 {@code actionBefore()} 末尾调用）。
     * <p>
     * 零反射：Parser 来自 {@code ProtocolMessages.parser(cmdId)} 的编译期映射；
     * 线格式解包统一走 {@link TransportBody}（v2 body 线格式）。
     * 永不给 null：无 body 时 {@code parseFrom(ByteString.EMPTY)} 返回默认实例。
     *
     * @throws InvalidProtocolBufferException 坏包（由 {@code run()} 的既有 try 捕获折算成错误码）
     */
    protected final void bindRequest() throws InvalidProtocolBufferException {
        if (rqParser == null) {
            // 无字段协议（如 ClientClosingNtf）无体可解，也记一条收包明细
            log.info("[cs-in] 收到消息: cmdId={}, roleId={}, rq=<空协议>", ProtocolNames.tag(rqCmd), roleIdOfPacket());
            return;
        }
        try {
            rqMessage = rqParser.parseFrom(TransportBody.of(packet));
        } catch (InvalidProtocolBufferException | RuntimeException e) {
            MetricsManager.increment(RpcMetric.HANDLER_BIND_ERROR, "cmdId", String.valueOf(rqCmd));
            throw e;
        }
        // 收包明细：打印脱敏后的请求 PB 内容，与 [cs-out] 发出消息 / gRPC 层日志对账
        // （安全审计 issue 3：BeginGameRq 等协议含 token 字段，禁止全文入日志）
        // INFO 关闭时 safeLog 遍历脱敏零执行（与 [grpc-out]/[grpc-in] 调用点守卫一致）
        if (log.isInfoEnabled()) {
            log.info("[cs-in] 收到消息: cmdId={}, roleId={}, rq={}", ProtocolNames.tag(rqCmd), roleIdOfPacket(),
                    ProtoLogSanitizer.safeLog(rqMessage));
        }
    }

    private long roleIdOfPacket() {
        return packet != null ? packet.getRoleId() : 0;
    }

    /**
     * 框架层已解析的请求 PB（仅当注册期绑定了 Parser 时非 null）。
     */
    protected final Message rqMessage() {
        return rqMessage;
    }

    /**
     * 执行结果
     */
    protected abstract void action() throws Throwable;

    /**
     * 处理报错
     */
    protected abstract void handleInvokeThrowable(Throwable t);
}
