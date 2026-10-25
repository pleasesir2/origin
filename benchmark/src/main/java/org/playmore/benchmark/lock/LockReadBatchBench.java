package org.playmore.benchmark.lock;

import io.vertx.core.Vertx;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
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
import org.playmore.common.concurrent.lock.CoroutineLockOptions;
import org.playmore.common.lock.CoroutineLineages;
import org.playmore.game.lock.GameLockNamespace;

import java.util.concurrent.TimeUnit;

/**
 * {@code read-batch-max} 吞吐曲线（docs/refactor/53 §21.2）。
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Thread)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
public class LockReadBatchBench {

    @Param({"1", "8", "64", "256"})
    public int readBatchMax;

    private Vertx vertx;
    private CoroutineLock<CoroutineLockKey> locks;
    private CoroutineLockOptions options;

    @Setup(Level.Trial)
    public void setup() {
        vertx = Vertx.vertx();
        locks = CoroutineLocks.create(vertx);
        options = CoroutineLockOptions.builder().readBatchMax(readBatchMax).build();
        CoroutineLineages.current();
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        locks.close();
        vertx.close();
    }

    @Benchmark
    public void readWithBatch() {
        try (CoroutineLockHold hold = locks.lockRead(GameLockNamespace.PLAYER_ASSET, 7L, options)) {
            hold.isHeld();
        }
    }
}
