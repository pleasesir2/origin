package org.playmore.game.domain.logic.playerservice.chat;

import org.junit.Test;
import org.playmore.common.msg.ChannelId;
import org.playmore.common.transport.proto.PbChannelId;

import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ChatFanoutPlanTest {

    @Test
    public void channelsAreGroupedByGatewayAndFrozen() {
        GatewayFanoutPlan plan = GatewayFanoutPlan.of(List.of(
                new ChannelId("a", 2),
                new ChannelId("b", 2),
                new ChannelId("c", 5)));
        Map<Integer, List<PbChannelId>> grouped = plan.byGateway;
        assertEquals(2, grouped.size());
        assertEquals(List.of("a", "b"), grouped.get(2).stream().map(PbChannelId::getChannelId).toList());
        assertEquals(5, grouped.get(5).getFirst().getGatewayServerId());
    }

    @Test
    public void worldBudgetLetsTheFirstSecondThroughThenHints() {
        WorldPushBudget budget = new WorldPushBudget();
        assertTrue(budget.admit(20, 1_000L, 50));
        assertTrue(budget.admit(30, 2_000L, 50));
        assertFalse(budget.admit(1, 3_000L, 50));
        assertTrue(budget.admit(1, 1_000_000_000L + 3_000L, 50));
    }

    @Test
    public void unsetRateDoesNotLimit() {
        WorldPushBudget budget = new WorldPushBudget();
        assertTrue(budget.admit(1000, 1L, 0));
    }
}
