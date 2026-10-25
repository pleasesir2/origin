package org.playmore.gateway.component;

import org.junit.Test;
import org.playmore.common.transport.discovery.NodeKey;
import org.playmore.common.transport.discovery.ServiceInstance;
import org.playmore.common.transport.proto.ServerType;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * {@link GameNodeWatchComponent} 缺失防抖逻辑单测。
 * <p>
 * 不依赖 etcd / Vert.x：通过包私有回调入口驱动状态，覆写 {@code kickGameServer}
 * 拦截踢人动作（真实路径经 GateExecutorComponent 异步执行，不在本测试范围）。
 */
public class GameNodeWatchComponentTest {

    private static NodeKey gameNodeKey(int serverId) {
        return new NodeKey(ServerType.GAME, "default", serverId);
    }

    private static GameNodeWatchComponent newComponent(List<Integer> kicked) {
        return new GameNodeWatchComponent(null, null) {
            @Override
            void kickGameServer(int gameServerId) {
                kicked.add(gameServerId);
            }
        };
    }

    @Test
    public void missingBelowThresholdShouldNotKick() {
        List<Integer> kicked = new ArrayList<>();
        GameNodeWatchComponent component = newComponent(kicked);
        component.handleNodeRemoved(gameNodeKey(1));

        component.checkMissing(Set.of(), 3);
        component.checkMissing(Set.of(), 3);

        assertTrue(kicked.isEmpty());
    }

    @Test
    public void missingReachingThresholdShouldKickOnce() {
        List<Integer> kicked = new ArrayList<>();
        GameNodeWatchComponent component = newComponent(kicked);
        component.handleNodeRemoved(gameNodeKey(1));

        component.checkMissing(Set.of(), 3);
        component.checkMissing(Set.of(), 3);
        component.checkMissing(Set.of(), 3);

        assertEquals(List.of(1), kicked);

        // 计数已达阈值并移除：后续对账不重复踢
        component.checkMissing(Set.of(), 3);
        assertEquals(List.of(1), kicked);
    }

    @Test
    public void recoveryShouldResetMissingCount() {
        List<Integer> kicked = new ArrayList<>();
        GameNodeWatchComponent component = newComponent(kicked);
        component.handleNodeRemoved(gameNodeKey(1));

        component.checkMissing(Set.of(), 3);
        component.checkMissing(Set.of(), 3);
        // 节点恢复上线：清零
        component.handleNodeAdded(ServiceInstance.builder().serverId(1).build());
        component.checkMissing(Set.of(), 3);

        // 节点再次消失（新的 onNodeRemoved 事件）：重新计数，仍需连续 3 轮才踢
        component.handleNodeRemoved(gameNodeKey(1));
        component.checkMissing(Set.of(), 3);
        component.checkMissing(Set.of(), 3);

        assertTrue(kicked.isEmpty());

        component.checkMissing(Set.of(), 3);
        assertEquals(List.of(1), kicked);
    }

    @Test
    public void nodeAliveSnapshotShouldClearCount() {
        List<Integer> kicked = new ArrayList<>();
        GameNodeWatchComponent component = newComponent(kicked);
        component.handleNodeRemoved(gameNodeKey(1));

        // 对账快照中节点仍存活（如幽灵剔除误判后被其他 Watch 任务回填）：清零不踢
        component.checkMissing(Set.of(1), 3);
        component.checkMissing(Set.of(), 3);
        component.checkMissing(Set.of(), 3);

        assertTrue(kicked.isEmpty());
    }

    @Test
    public void otherGameServerShouldNotBeAffected() {
        List<Integer> kicked = new ArrayList<>();
        GameNodeWatchComponent component = newComponent(kicked);
        component.handleNodeRemoved(gameNodeKey(1));
        component.handleNodeRemoved(gameNodeKey(2));

        // game-1 连续 3 轮缺失被踢；game-2 仅 2 轮不受影响
        component.checkMissing(Set.of(), 3);
        component.checkMissing(Set.of(2), 3);
        component.checkMissing(Set.of(), 3);

        assertEquals(List.of(1), kicked);
    }
}
