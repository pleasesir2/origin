package org.playmore.api.lock;

import org.junit.Test;
import org.playmore.common.concurrent.lock.CoroutineLockDiagnostics;

import java.util.List;

import static org.junit.Assert.assertTrue;

public class LockDiagTest {

    @Test
    public void renderIncludesCountsAndWaitForGraph() {
        CoroutineLockDiagnostics diagnostics = new CoroutineLockDiagnostics(
                2, 1, 0,
                List.of(new CoroutineLockDiagnostics.WaiterStat("PLAYER_ASSET", "abcd", "write", 12L, "L1")),
                List.of(new CoroutineLockDiagnostics.HoldStat("PLAYER_ASSET", "abcd", "write", 40L, "L1")),
                List.of(new CoroutineLockDiagnostics.EntryStat("PLAYER_ASSET", "abcd", 1, 0, true)),
                "wait-for: empty");
        String text = LockDiag.render(diagnostics);
        assertTrue(text.contains("keys=2"));
        assertTrue(text.contains("PLAYER_ASSET/abcd"));
        assertTrue(text.contains("wait-for: empty"));
    }

    @Test
    public void unboundProcessRendersHint() {
        assertTrue(LockDiag.render(8).contains("未绑定"));
    }
}
