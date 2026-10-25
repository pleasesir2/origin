package org.playmore.benchmark;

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
import org.playmore.api.cache.multilevel.MultiLevelCache;
import org.playmore.api.cache.multilevel.TierSpec;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * 多级缓存读/写热路径基准：以裸 {@link ConcurrentHashMap#get} 为下限参照。
 * <p>
 * 运行：{@code java -jar benchmark/target/benchmarks.jar MultiLevelCacheBenchmark -t 1}
 * （多线程争用用 {@code -t 4}）。
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Benchmark)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1, jvmArgs = {"-Xms1g", "-Xmx1g"})
public class MultiLevelCacheBenchmark {

    private static final int SIZE = 1 << 16;
    private static final int MASK = SIZE - 1;

    private Long[] keys;
    private String[] values;
    private ConcurrentHashMap<Long, String> map;
    private TierSpec<Long, String> offline;
    private MultiLevelCache<Long, String> cache;

    @Setup(Level.Trial)
    public void setup() {
        keys = new Long[SIZE];
        values = new String[SIZE];
        map = new ConcurrentHashMap<>(SIZE * 2);
        offline = TierSpec.<Long, String>priority("offline").maxWeight(SIZE * 2L);
        cache = MultiLevelCache.<Long, String>builder()
                .name("bench")
                .addTier(TierSpec.pinned("online"))
                .addTier(offline)
                .addTier(TierSpec.<Long, String>lru("cold").maxWeight(SIZE))
                .build();
        for (int i = 0; i < SIZE; i++) {
            keys[i] = (long) i * 7919L;
            values[i] = "deployment-" + i;
            map.put(keys[i], values[i]);
            cache.put(keys[i], values[i], offline);
        }
        cache.maintainNow();
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        cache.close();
    }

    /** 每线程独立游标：奇数步长遍历全部 key，避免顺序访问的缓存局部性偏差。 */
    @State(Scope.Thread)
    public static class Cursor {
        private int i = ThreadLocalRandom.current().nextInt(SIZE);

        int next() {
            i = (i + 40503) & MASK;
            return i;
        }
    }

    @Benchmark
    public String chmGet(Cursor c) {
        return map.get(keys[c.next()]);
    }

    @Benchmark
    public String getIfPresent(Cursor c) {
        return cache.getIfPresent(keys[c.next()]);
    }

    @Benchmark
    public void putExisting(Cursor c) {
        int i = c.next();
        cache.put(keys[i], values[i], offline);
    }
}
