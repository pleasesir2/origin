package org.playmore.common.transport.grpc.execution;

/**
 * RPC 虚拟执行线程的只读上下文（doc/refactor/47 §5.1）
 * <p>
 * 执行域在虚拟线程进入业务前 {@link #enter}，业务编排层入口调用
 * {@link #requireVirtual()} 断言自身运行在框架虚拟线程执行域 ——
 * 该断言用于<b>捕获框架回归</b>（有人把 Provider 路径改回 EventLoop / 自建 executor），
 * 不是方法级配置开关。
 *
 * @author zhangpeng
 */
public final class RpcExecutionContext {

    private static final ThreadLocal<RpcExecutionContext> CURRENT = new ThreadLocal<>();

    private final RpcRequestContextSnapshot snapshot;
    private final String fullMethodName;

    private RpcExecutionContext(RpcRequestContextSnapshot snapshot, String fullMethodName) {
        this.snapshot = snapshot;
        this.fullMethodName = fullMethodName;
    }

    /** 执行域专用：业务体执行前进入（业务代码不得调用） */
    public static void enter(RpcRequestContextSnapshot snapshot, String fullMethodName) {
        CURRENT.set(new RpcExecutionContext(snapshot, fullMethodName));
    }

    /** 执行域专用：业务体执行后无条件退出（业务代码不得调用） */
    public static void exit() {
        CURRENT.remove();
    }

    /** 当前虚拟线程正在处理的 RPC 上下文（不在执行域线程上时为 null） */
    public static RpcExecutionContext current() {
        return CURRENT.get();
    }

    /** 当前请求的入站快照（trace / roleId），可能为 null */
    public RpcRequestContextSnapshot snapshot() {
        return snapshot;
    }

    /** 正在处理的完整方法名（如 {@code playmore.chat.RpcChatService/Publish}） */
    public String fullMethodName() {
        return fullMethodName;
    }

    /**
     * 断言当前处于虚拟线程执行域（编排层入口调用）。
     * <p>
     * 违例即抛 {@link IllegalStateException}：说明框架回归（Provider 未走执行域、
     * 或业务在 EventLoop / 自建线程上直接调用了编排层）—— await 代码落到
     * EventLoop 会直接阻塞网络线程，必须 fail-fast。
     */
    public static void requireVirtual() {
        Thread current = Thread.currentThread();
        if (!current.isVirtual()) {
            throw new IllegalStateException(
                    "当前方法必须运行在 RPC 虚拟线程执行域（doc/refactor/47 §5.1），实际线程: "
                            + current.getName() + "（virtual=false）");
        }
    }
}
