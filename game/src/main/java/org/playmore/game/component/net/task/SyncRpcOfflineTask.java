package org.playmore.game.component.net.task;

import lombok.Getter;
import org.playmore.api.account.AccountRoleDto;
import org.playmore.api.disruptor.task.impl.AsyncTask;


/**
 * @ClassName SyncRpcOfflineTask
 * @Description: 离线同步任务（使用 Vert.x 集群 EventBus）
 * @Author: Administrator
 * @CreateDate: 2025/8/3 22:41
 * @UpdateUser: 更新人
 * @UpdateDate: 2025/8/3 22:41
 * @UpdateRemark: 更新的信息
 * @Version: 1.0
 */
public class SyncRpcOfflineTask extends AsyncTask {

    @Getter
    private final long uniqueId;
    @Getter
    private final long roleId;
    private final int mapServerId;
    @Getter
    private final AccountRoleDto dto;

    public SyncRpcOfflineTask(long uniqueId, long roleId, int mapServerId, AccountRoleDto dto) {
        super(System.currentTimeMillis());
        this.uniqueId = uniqueId;
        this.roleId = roleId;
        this.mapServerId = mapServerId;
        this.dto = dto;
    }

    @Override
    protected void actionBefore(Object... args) {
    }

    @Override
    protected void onCompletion() {
    }

    @Override
    protected void action() throws Exception {
        // TODO: 通过 gRPC 通知目标服务器玩家离线（待 P1 子Agent 2.2 实现）
    }

}
