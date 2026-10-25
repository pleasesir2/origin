package org.playmore.benchmark.lock;

import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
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
import org.playmore.common.concurrent.lock.CoroutineLock;
import org.playmore.common.concurrent.lock.CoroutineLocks;
import org.playmore.common.concurrent.lock.CoroutineLockHold;
import org.playmore.common.concurrent.lock.CoroutineLockKey;
import org.playmore.common.lock.CoroutineLineages;
import org.playmore.game.lock.GameLockNamespace;

import java.util.concurrent.TimeUnit;

/**
 * 持锁 await 期间的消息吞吐代理（docs/refactor/53 §21.2 / G4）。
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Thread)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
public class ActorThroughputBench {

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
    public String holdAndAwaitTimer() {
        try (CoroutineLockHold hold = locks.lockWrite(GameLockNamespace.PLAYER_ASSET, 9L)) {
            hold.isHeld();
            return PmFuture.await(vertx.timer(1).map(v -> "ok"));
        }
    }
}
