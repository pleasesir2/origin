package org.playmore.common.util;


import org.apache.logging.log4j.ThreadContext;

/**
 * MDC 上下文工具类
 * <p>
 * 统一管理日志 MDC 中的 trace_id、span_id 和 role_id，
 * 配合 Log4j2 PatternLayout 中的 %X{trace_id} %X{span_id} %X{role_id} 实现结构化日志。
 * <p>
 * <b>模块边界</b>：本类为纯 MDC 操作（零 OTel 依赖，留 core 供全栈使用）。
 * OTel 桥接（从 Span 同步 traceId/spanId、定时器入口 root trace）在 transport 模块的
 * {@code OTelInitializer}（{@code syncMdcFromContext} / {@code beginRootTrace} / {@code TraceScope}）。
 * <p>
 * <b>traceId 唯一真相源</b>是 OTel SpanContext，MDC 只是派生视图：本类<b>只读只写</b>，
 * 不提供任何 traceId 生成方法（禁止伪 traceId，见
 * doc/refactor/opentelemetry-tracing-unification-plan.md §5.3 / §9.2）。
 * 旧 {@code MDCUtils} 已删除，职责统一到本类。
 *
 * @author zhangpeng
 */
public class MdcUtil {
    public static final String TRACE_ID = "trace_id";
    public static final String SPAN_ID = "span_id";
    public static final String ROLE_ID = "role_id";

    /**
     * 获取当前 MDC 中的 traceId（可能为 null）
     * <p>
     * 用于跨 EventBus 传播：发送端捕获当前 traceId，消费端恢复。
     * <b>只读，不生成新值</b>——traceId 唯一真相源是 OTel SpanContext（见
     * doc/refactor/opentelemetry-tracing-unification-plan.md §5.3，
     * 禁止生成后端永远查不到的伪 traceId；无链路时 MDC 保持为空）。
     */
    public static String currentTraceId() {
        return ThreadContext.get(TRACE_ID);
    }

    /**
     * 设置 traceId 到 MDC
     */
    public static void putTraceId(String traceId) {
        ThreadContext.put(TRACE_ID, traceId);
    }

    /**
     * 设置 spanId 到 MDC
     */
    public static void putSpanId(String spanId) {
        ThreadContext.put(SPAN_ID, spanId);
    }

    /**
     * 获取当前 MDC 中的 roleId（可能为 null）
     */
    public static String getRoleId() {
        return ThreadContext.get(ROLE_ID);
    }

    /**
     * 设置 roleId 到 MDC
     */
    public static void putRoleId(long roleId) {
        ThreadContext.put(ROLE_ID, String.valueOf(roleId));
    }

    /**
     * 设置 roleId 到 MDC（字符串形式）
     */
    public static void putRoleId(String roleId) {
        ThreadContext.put(ROLE_ID, roleId);
    }

    /**
     * 清除所有 MDC 上下文
     */
    public static void clear() {
        ThreadContext.clearAll();
    }
}
