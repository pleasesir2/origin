package org.playmore.benchmark.net;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.ServerWebSocket;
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
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;
import org.playmore.gateway.net.OutboundCoalescer;

import java.lang.reflect.Proxy;
import java.util.concurrent.TimeUnit;

/**
 * 出向合帧器微基准（gateway OutboundCoalescer）。
 * <p>
 * 目标：量化合帧收益的核心数字——每帧一次 writeBinaryMessage（直写）vs 多帧合并一次
 * （合帧），以及锁内追加路径的单帧开销（单线程 vs 4 线程竞争）。
 * <p>
 * 稳态设计：合帧器全 fork 共享单实例，每 128 帧（32KB @257B）由 max-bytes 触发摘取
 * 写出后 pending 清空、timer 被取消，循环往复——测的是生产稳态（任意时刻至多 1 个
 * 活跃 timer、写路径按 1/128 频率穿插在 offer 路径中）。
 * <p>
 * ServerWebSocket 用 JDK 动态代理伪造（同 OutboundCoalescerTest 模式）：write 只入
 * 计数器并返回成功 Future，模拟「Vert.x 写 = 入 Netty 出站队列」的快路径，不计真实
 * syscall（真实收益 = 每帧一次 write+flush 系统调用，见合帧器 javadoc 的场景论证）。
 * <p>
 * 运行：{@code java -jar target/benchmarks.jar OutboundCoalesceBench}
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Benchmark)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(value = 1, jvmArgs = {"-Xms256m", "-Xmx256m"})
public class OutboundCoalesceBench {

    /** 单帧 body 大小：典型下行小包 ~256B。 */
    @Param({"256"})
    public int frameBytes;

    /** 窗口取 1 小时：确保摘取全部由 max-bytes 触发（timer 不掺和），且起后必被摘取取消。 */
    private static final long WINDOW_MS = 3_600_000L;

    private Vertx vertx;
    private ServerWebSocket fakeWs;
    private Buffer frame;
    private OutboundCoalescer coalescer;
    @SuppressWarnings("unused")
    private long writeCount;

    @Setup(Level.Trial)
    public void setup() {
        vertx = Vertx.vertx();
        writeCount = 0;
        fakeWs = fakeWebSocket();
        // 模拟 [totalLen(4)][flag(1)][cmdId(4)][body] 协议帧
        Buffer body = Buffer.buffer(new byte[frameBytes]);
        frame = Buffer.buffer(9 + body.length())
                .appendInt(5 + body.length())
                .appendByte((byte) 1)
                .appendInt(100)
                .appendBuffer(body);
        coalescer = new OutboundCoalescer(fakeWs, vertx, WINDOW_MS, 32 * 1024, 64, null, null);
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        coalescer.close();
        vertx.close();
    }

    /**
     * 直写基线：每帧一次 writeBinaryMessage（合帧关闭时的行为）。
     * <p>作为对照——合帧路径（{@link #coalescedOffer}）的均值应显著低于本方法
     * （帧封装 + 32KB 拷贝被 128 帧摊薄）。</p>
     */
    @Benchmark
    public void directWrite(Blackhole bh) {
        fakeWs.writeBinaryMessage(frame);
        bh.consume(frame);
    }

    /**
     * 合帧全路径：offer 一帧（锁 + 追加），每 128 帧达量摘取写一次（稳态穿插）。
     */
    @Benchmark
    public void coalescedOffer(Blackhole bh) {
        coalescer.offer(frame);
        bh.consume(coalescer);
    }

    /**
     * 锁竞争：4 线程并发 offer 同一合帧器（多 game server 路由到同一连接的场景）。
     * 与 {@link #coalescedOffer} 对比得锁竞争增量。
     */
    @Benchmark
    @Threads(4)
    public void contendedOffer(Blackhole bh) {
        coalescer.offer(frame);
        bh.consume(coalescer);
    }

    private ServerWebSocket fakeWebSocket() {
        return (ServerWebSocket) Proxy.newProxyInstance(
                OutboundCoalesceBench.class.getClassLoader(),
                new Class<?>[]{ServerWebSocket.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "writeBinaryMessage" -> {
                            writeCount++;
                            return Future.succeededFuture();
                        }
                        case "writeQueueFull" -> {
                            return false;
                        }
                        case "hashCode" -> {
                            return System.identityHashCode(proxy);
                        }
                        case "equals" -> {
                            return proxy == args[0];
                        }
                        case "toString" -> {
                            return "FakeServerWebSocket";
                        }
                        default -> {
                            Class<?> returnType = method.getReturnType();
                            if (returnType == boolean.class) {
                                return false;
                            }
                            if (returnType == int.class) {
                                return 0;
                            }
                            if (returnType == long.class) {
                                return 0L;
                            }
                            return null;
                        }
                    }
                });
    }
}
