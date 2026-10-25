package org.playmore.api.rpc.dispatch;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.verticle.eventbus.forward.EventBusForwardHook;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 框架内置直通钩子清单 —— 每个服务的 {@link CmdDispatchTable} 都以它为种子。
 * <p>
 * 这里是「新增一条框架直通」的<b>唯一改动点</b>：登记一次，game / chat / 未来任何
 * 新服务的分发链自动生效。改造前的形态是各服务 {@code *RpcCmdRouter} 里各写一遍
 * {@code if (EventBusForwardHook.tryCast(request)) return;} —— 新服务漏抄那一行
 * 不会编译报错，只会运行期静默拒绝转发。
 * <p>
 * <b>写时机</b>：类初始化 + 启动期。运行期只读（{@link CopyOnWriteArrayList} 保证可见性）；
 * 分发表在启动期一次性冻结，之后 {@link #register} 不会影响已构建的表。
 *
 * @author zhangpeng
 */
public final class RpcDispatchHooks {

    private static final Logger log = LogManager.getLogger(RpcDispatchHooks.class);

    private static final List<RpcDispatchHook> HOOKS = new CopyOnWriteArrayList<>();

    static {
        // 内置钩子清单（新增框架直通只需在此追加一行）
        register(EventBusForwardHook.INSTANCE);
    }

    private RpcDispatchHooks() {
    }

    /**
     * 登记一条框架直通钩子（启动期调用）。
     *
     * @param hook 钩子实现
     * @throws IllegalStateException 同一 cmdId 已被其它钩子占用
     */
    public static void register(RpcDispatchHook hook) {
        for (RpcDispatchHook exist : HOOKS) {
            if (exist.cmdId() == hook.cmdId()) {
                throw new IllegalStateException("框架直通钩子 cmdId 冲突: " + hook.cmdId()
                        + ", 已有: " + exist.name() + ", 新: " + hook.name());
            }
        }
        HOOKS.add(hook);
        log.info("登记框架直通钩子: {} → cmdId: {}", hook.name(), hook.cmdId());
    }

    /**
     * 当前全部内置钩子（构建分发表用）。
     */
    public static List<RpcDispatchHook> all() {
        return List.copyOf(HOOKS);
    }
}
