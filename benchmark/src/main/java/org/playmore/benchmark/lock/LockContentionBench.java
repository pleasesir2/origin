package org.playmore.benchmark.lock;

import io.vertx.core.Vertx;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Group;
import org.openjdk.jmh.annotations.GroupThreads;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.playmore.common.concurrent.lock.CoroutineLock;
import org.playmore.common.concurrent.lock.CoroutineLocks;
import org.playmore.common.concurrent.lock.CoroutineLockHold;
import org.playmore.common.concurrent.lock.CoroutineLockKey;
import org.playmore.common.lock.CoroutineLineages;
import org.playmore.game.lock.GameLockNamespace;

import java.util.concurrent.TimeUnit;

/**
 * 读写混合竞争（docs/refactor/53 §21.2）。
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(value = 1, jvmArgs = {"-Xms256m", "-Xmx256m"})
public class LockContentionBench {

    @Param({"0", "50", "90"})
    public int readPercent;

    private Vertx vertx;
    private CoroutineLock<CoroutineLockKey> locks;

    @Setup(Level.Trial)
    public void setup() {
        vertx = Vertx.vertx();
        locks = CoroutineLocks.create(vertx);
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        locks.close();
        vertx.close();
    }

    @Benchmark
    @Group("mix")
    @GroupThreads(4)
    public void mixed() {
        CoroutineLineages.current();
        boolean read = (Thread.currentThread().threadId() % 100) < readPercent;
        try (CoroutineLockHold hold = read
                ? locks.lockRead(GameLockNamespace.PLAYER_ASSET, 1L)
                : locks.lockWrite(GameLockNamespace.PLAYER_ASSET, 1L)) {
            hold.isHeld();
        }
    }
}
