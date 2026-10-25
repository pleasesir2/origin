package org.playmore.api.rpc.dispatch;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * cmdId → {@link RpcDispatchTarget} 的冻结分发表，一个服务一张，启动期构建、运行期只读。
 * <p>
 * <b>为什么是一张表而不是「钩子链 + 业务表」</b>：框架直通与业务 cmd 都是「按 cmdId 选一个目标」，
 * 差别只在目标的实现。合成一张表后，传输线程上每条消息只有一次 {@link FrozenIntMap#get(int)}
 * （零装箱、无字符串哈希）；每加一个框架钩子也不会给业务消息增加一次 if。
 * <p>
 * <b>fail-fast</b>：业务 cmd 与框架钩子撞 cmdId 会在构建时抛异常。协议号是生成的，
 * 撞号属于配置错误 —— 启动期崩溃优于运行期「转发被当成业务消息投给 PlayerActor」。
 *
 * @author zhangpeng
 */
public final class CmdDispatchTable {

    private static final Logger log = LogManager.getLogger(CmdDispatchTable.class);

    private final FrozenIntMap<RpcDispatchTarget> targets;
    private final int hookCount;
    private final int handlerCount;

    private CmdDispatchTable(FrozenIntMap<RpcDispatchTarget> targets, int hookCount, int handlerCount) {
        this.targets = targets;
        this.hookCount = hookCount;
        this.handlerCount = handlerCount;
    }

    /**
     * 新建构建器（已预置 {@link RpcDispatchHooks} 的全部框架直通钩子）。
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * 只含框架直通钩子的表 —— 服务未安装业务分发表时的缺省值。
     * <p>
     * 让「新服务什么都没接」也能正确处理 EventBus 直通转发，而不是静默丢弃。
     */
    public static CmdDispatchTable frameworkOnly() {
        return builder().build();
    }

    /**
     * 查表。
     *
     * @param cmdId 请求 cmdId
     * @return 分发目标；未注册返回 null
     */
    public RpcDispatchTarget get(int cmdId) {
        return targets.get(cmdId);
    }

    public int size() {
        return targets.size();
    }

    public int hookCount() {
        return hookCount;
    }

    public int handlerCount() {
        return handlerCount;
    }

    /**
     * 分发表构建器（启动期使用，非线程安全）。
     */
    public static final class Builder {

        private final Map<Integer, RpcDispatchTarget> entries = new LinkedHashMap<>();
        private final Map<Integer, String> owners = new HashMap<>();
        private int hookCount;
        private int handlerCount;

        private Builder() {
            for (RpcDispatchHook hook : RpcDispatchHooks.all()) {
                put(hook.cmdId(), hook, "框架直通钩子 " + hook.name());
                hookCount++;
            }
        }

        /**
         * 追加一条业务 cmd 分发目标（doc/refactor/48 §6.1，P2：只认
         * {@code (rqCmd, handlerName, RpcDispatchTarget)} 三元组，不感知 target 具体类型）。
         *
         * @param rqCmd       请求 cmdId
         * @param handlerName handler 名（冲突报错 / 启动日志用）
         * @param target      路由 bind 出的最终分发目标（EventBus / Virtual / ...）
         * @return this
         */
        public Builder handler(int rqCmd, String handlerName, RpcDispatchTarget target) {
            if (target == null) {
                throw new IllegalStateException("handler 目标不能为 null: rqCmd=" + rqCmd
                        + ", handler=" + handlerName);
            }
            put(rqCmd, target, "@CmdHandler " + handlerName);
            handlerCount++;
            return this;
        }

        /**
         * 追加一条服务私有的直通钩子（仅本服务生效；通用钩子请登记到 {@link RpcDispatchHooks}）。
         *
         * @param hook 钩子实现
         * @return this
         */
        public Builder hook(RpcDispatchHook hook) {
            put(hook.cmdId(), hook, "直通钩子 " + hook.name());
            hookCount++;
            return this;
        }

        /**
         * 冻结成只读表。
         */
        public CmdDispatchTable build() {
            CmdDispatchTable table = new CmdDispatchTable(FrozenIntMap.of(entries), hookCount, handlerCount);
            log.info("构建 cmd 分发表完成: 共 {} 条（框架直通 {} + 业务 cmd {}）",
                    table.size(), hookCount, handlerCount);
            return table;
        }

        private void put(int cmdId, RpcDispatchTarget target, String owner) {
            if (cmdId == 0) {
                throw new IllegalStateException("cmdId 不能为 0: " + owner);
            }
            RpcDispatchTarget prev = entries.putIfAbsent(cmdId, target);
            if (prev != null) {
                throw new IllegalStateException("cmdId 冲突: " + cmdId
                        + ", 已有: " + owners.get(cmdId) + ", 新: " + owner);
            }
            owners.put(cmdId, owner);
        }
    }
}
