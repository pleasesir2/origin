package org.playmore.benchmark;

import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.playmore.common.wal.WalReader;
import org.playmore.common.wal.WalRecord;
import org.playmore.common.wal.WalWriter;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * WAL 写入微基准 —— <b>接入真实 {@link WalWriter} / {@link WalReader}</b>。
 * <p>
 * <b>本次改造（T7）</b>：此前本类为 {@code [PLACEHOLDER]}，仅用 {@code byte[]} + CRC32
 * 模拟写入行为，输出数字不代表真实 WAL 性能——而 WAL 是「宕机零丢失」四层防护的地基，
 * 占位状态等于该能力从未被验证。现改为直接调用真实组件，在临时目录上做真实文件 IO。
 * <p>
 * <b>达标线</b>（压测方案阶段 1）：
 * <ul>
 *   <li>{@code walSingleWrite}（含 fsync）p99 &lt; 5ms —— 单条写入是存档路径的同步开销上限</li>
 *   <li>{@code walBatchWrite10} 吞吐应显著高于 10× 单条（批量合并 fsync 的收益）</li>
 *   <li>{@code walRecordSerialize} 应在亚微秒级（纯 CPU 序列化，不含 IO）</li>
 * </ul>
 * <p>
 * <b>注意</b>：写入基准使用 {@link Mode#SampleTime} 以获得 p99 分位数，
 * 而非仅看平均吞吐——WAL 的风险在<b>长尾</b>（fsync 抖动），平均值会掩盖问题。
 * <p>
 * 运行方式：
 * <pre>
 *   mvn -pl benchmark package -DskipTests
 *   java -jar benchmark/target/benchmarks.jar WalWriteBenchmark
 * </pre>
 *
 * @author playmore
 */
@State(Scope.Thread)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1, jvmArgs = {"-Xms512m", "-Xmx512m"})
public class WalWriteBenchmark {

    /** 典型玩家存档 value 大小（约 512 字节）。 */
    private static final int VALUE_SIZE = 512;

    private Path walDir;
    private WalWriter writer;
    private String value;
    private long counter;

    /** 供恢复基准使用的预写目录（含 1000 条记录）。 */
    private Path recoveryDir;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        walDir = Files.createTempDirectory("playmore-wal-bench-");
        writer = new WalWriter(walDir, "bench");

        // 构造约 512 字节的 value（模拟一条玩家增量存档）
        byte[] raw = new byte[VALUE_SIZE];
        ThreadLocalRandom.current().nextBytes(raw);
        StringBuilder sb = new StringBuilder(VALUE_SIZE);
        for (byte b : raw) {
            // 映射到可打印字符，避免编码膨胀影响可比性
            sb.append((char) ('a' + Math.abs(b % 26)));
        }
        value = sb.toString();

        // 预写一份用于恢复基准的 WAL
        recoveryDir = Files.createTempDirectory("playmore-wal-recovery-");
        try (WalWriter pre = new WalWriter(recoveryDir, "bench")) {
            for (int i = 0; i < 1000; i++) {
                pre.write(WalRecord.put(pre.nextTxnId(), "role:" + i, value));
            }
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        if (writer != null) {
            writer.close();
        }
        deleteRecursively(walDir);
        deleteRecursively(recoveryDir);
    }

    // ==================== 真实写入（含 fsync） ====================

    /**
     * 基准：真实单条 WAL 写入（含 fsync）。
     * <p>用 SampleTime 取分位数——WAL 的风险在长尾 fsync 抖动，平均值会掩盖问题。
     */
    @Benchmark
    @BenchmarkMode(Mode.SampleTime)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    public void walSingleWrite(Blackhole bh) throws IOException {
        long offset = writer.write(WalRecord.put(writer.nextTxnId(), "role:" + (counter++), value));
        bh.consume(offset);
    }

    /**
     * 基准：真实批量写入 10 条（验证批量合并 fsync 的收益）。
     */
    @Benchmark
    @BenchmarkMode(Mode.SampleTime)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    public void walBatchWrite10(Blackhole bh) throws IOException {
        WalRecord[] batch = new WalRecord[10];
        for (int i = 0; i < batch.length; i++) {
            batch[i] = WalRecord.put(writer.nextTxnId(), "role:" + (counter++), value);
        }
        writer.writeBatch(batch);
        bh.consume(batch);
    }

    /**
     * 基准：checkpoint 写入（截断点，宕机恢复的起始标记）。
     */
    @Benchmark
    @BenchmarkMode(Mode.SampleTime)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    public void walCheckpoint(Blackhole bh) throws IOException {
        bh.consume(writer.writeCheckpoint());
    }

    // ==================== 纯序列化（不含 IO） ====================

    /**
     * 基准：WAL 记录序列化（纯 CPU，不含文件 IO）。
     * <p>用于把「序列化开销」与「fsync 开销」区分开，定位瓶颈归属。
     */
    @Benchmark
    @BenchmarkMode(Mode.Throughput)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    public void walRecordSerialize(Blackhole bh) throws IOException {
        WalRecord record = WalRecord.put(1L, "role:1001", value);
        java.io.ByteArrayOutputStream bos = new java.io.ByteArrayOutputStream(VALUE_SIZE + 64);
        try (java.io.DataOutputStream out = new java.io.DataOutputStream(bos)) {
            record.writeTo(out);
        }
        bh.consume(bos.size());
    }

    // ==================== 恢复吞吐 ====================

    /**
     * 基准：WAL 恢复读取（1000 条记录全量回放）。
     * <p>
     * 这是宕机恢复时间的直接决定因素：恢复慢意味着停机窗口长。
     */
    @Benchmark
    @BenchmarkMode(Mode.SampleTime)
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    public void walRecoveryRead1000(Blackhole bh) {
        WalReader reader = new WalReader(recoveryDir, "bench");
        List<WalRecord> records = reader.readAll(0);
        bh.consume(records.size());
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (var paths = Files.walk(dir)) {
            paths.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                    // 基准清理失败不影响结果
                }
            });
        }
    }

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(WalWriteBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }
}
