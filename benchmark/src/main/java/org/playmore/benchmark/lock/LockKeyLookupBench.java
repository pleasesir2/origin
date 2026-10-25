package org.playmore.benchmark.lock;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;
import org.playmore.common.concurrent.lock.CoroutineLockKey;
import org.playmore.game.lock.GameLockNamespace;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * key 查找对照：{@link CoroutineLockKey} vs {@link HashMap}（docs/refactor/53 §21.2）。
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1)
public class LockKeyLookupBench {

    private final Map<CoroutineLockKey, Integer> map = new HashMap<>();
    private CoroutineLockKey key;

    @Setup
    public void setup() {
        key = CoroutineLockKey.of(GameLockNamespace.PLAYER_ASSET, 42L);
        map.put(key, 1);
    }

    @Benchmark
    public void hashMapGet(Blackhole bh) {
        bh.consume(map.get(key));
    }

    @Benchmark
    public void keyHash(Blackhole bh) {
        bh.consume(key.hashCode());
    }
}
