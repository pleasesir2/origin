package org.playmore.api.verticle.eventbus.event.impl;

import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.eventbus.event.InternalAddress;
import org.playmore.api.verticle.eventbus.event.InternalEntry;

/**
 * Java 热更平台事件。
 * <p>
 * 归并入口 = {@link EventBusEntry#HOTFIX_INTERNAL_EVENT}，无实例后缀（单实例 HotfixActor，
 * 引擎内部有全局串行锁，子类降级路径会改 consumer 注册表，必须串行）。
 *
 * @author playmore
 */
@InternalEntry("HOTFIX_INTERNAL_EVENT")
public enum HotfixEvent implements InternalAddress {

    NONE,

    /**
     * 进程内编译源码（payload: JSON {sources:{fqcn:source}}）
     */
    COMPILE,

    /**
     * 应用补丁（payload: JSON {patchId, expectBuildId, dryRun, artifacts:[...]}）
     */
    APPLY,

    /**
     * 撤销补丁（payload: JSON {patchId}）
     */
    REVERT,

    /**
     * 查询节点 build 指纹与已生效补丁（payload: JSON {}）
     */
    QUERY,
    ;

    @Override
    public Address internalEventAddress() {
        return EventBusEntry.HOTFIX_INTERNAL_EVENT;
    }

    @Override
    public boolean hasUniqueAddress() {
        return false;
    }
}
