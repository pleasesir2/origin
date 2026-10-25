package org.playmore.benchmark.lock;

import io.vertx.core.Vertx;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;
import org.playmore.common.concurrent.lock.CoroutineLock;
import org.playmore.common.concurrent.lock.CoroutineLocks;
import org.playmore.common.concurrent.lock.CoroutineLockHold;
import org.playmore.common.concurrent.lock.CoroutineLockKey;
import org.playmore.common.lock.CoroutineLineage;
import org.playmore.common.lock.CoroutineLineages;
import org.playmore.common.lock.LockScopeId;
import org.playmore.game.lock.GameLockNamespace;

import java.util.concurrent.TimeUnit;

/**
 * 无竞争读/写/重入快路径（docs/refactor/53 §21.2）。
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(value = 1, jvmArgs = {"-Xms256m", "-Xmx256m"})
public class LockFastPathBench {

    private Vertx vertx;
    private CoroutineLock<CoroutineLockKey> locks;

    @Setup(Level.Trial)
    public void setup() {
        vertx = Vertx.vertx();
        locks = CoroutineLocks.create(vertx);
        CoroutineLineages.current();
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        locks.close();
        vertx.close();
    }

    @Benchmark
    public void writeGetClose(Blackhole bh) {
        try (CoroutineLockHold hold = locks.lockWrite(GameLockNamespace.PLAYER_ASSET, 1L)) {
            bh.consume(hold.isHeld());
        }
    }

    @Benchmark
    public void writeReentrantGetClose(Blackhole bh) {
        try (CoroutineLockHold outer = locks.lockWrite(GameLockNamespace.PLAYER_ASSET, 2L);
             CoroutineLockHold inner = locks.lockWrite(GameLockNamespace.PLAYER_ASSET, 2L)) {
            bh.consume(inner.reentrant());
            bh.consume(outer.isHeld());
        }
    }

    @Benchmark
    public void readGetClose(Blackhole bh) {
        try (CoroutineLockHold hold = locks.lockRead(GameLockNamespace.PLAYER_ASSET, 3L)) {
            bh.consume(hold.isHeld());
        }
    }

    /** §21.1 lineage 换装档（§9.5 回环重入的换装成本）。 */
    @Benchmark
    public void lineageSwapRestore(Blackhole bh) {
        CoroutineLineage next = CoroutineLineage.root(new LockScopeId(1, 1, 1));
        CoroutineLineages.LineageState prev = CoroutineLineages.swap(next);
        bh.consume(CoroutineLineages.currentOrNull());
        CoroutineLineages.restoreState(prev);
    }
}
