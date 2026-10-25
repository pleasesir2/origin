package org.playmore.common.concurrent.lock;

import io.vertx.core.Vertx;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.playmore.common.lock.CoroutineLineage;
import org.playmore.common.lock.CoroutineLineages;
import org.playmore.common.lock.LockScopeId;

import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * CH-01/02/03 混沌长稳（docs/refactor/53 §24.3）。时长默认 15s（CI 冒烟），
 * 全量长稳：{@code mvn test -Dtest=CoroutineLockChaosTest
 * -Dplaymore.chaos.durationMillis=600000}（10 分钟）。
 * <ul>
 *   <li>CH-01：N lineage × K key 随机读写（90/10）+ 随机 await，无死锁、无泄漏</li>
 *   <li>CH-02：随机 close 顺序（随机读写混合）泄漏计数恒零</li>
 *   <li>CH-03：随机 kill（短 queueTimeout 超时模拟）后 entry 收敛、无遗留持有</li>
 * </ul>
 */
public class CoroutineLockChaosTest {

    private static final long DURATION_MILLIS =
            Long.getLong("playmore.chaos.durationMillis", 15_000L);
    private static final int LINEAGES = Integer.getInteger("playmore.chaos.lineages", 64);
    private static final int KEYS = Integer.getInteger("playmore.chaos.keys", 32);

    /** 混沌测试专用域（doc/54 后仅 id/index）。 */
    enum ChaosNs implements LockNamespace {
        CHAOS;

        private final int index = LockNamespaces.nextIndex();

        @Override
        public String id() {
            return "CHAOS";
        }

        @Override
        public int index() {
            return index;
        }
    }

    private static Vertx vertx;
    private static StripedCoroutineLock locks;

    @BeforeClass
    public static void setUp() {
        vertx = Vertx.vertx();
        locks = CoroutineLocks.create(vertx);
    }

    @AfterClass
    public static void tearDown() {
        locks.close();
        vertx.close();
    }

    /** CH-01：并发随机读写（90/10）+ 随机短暂 await；结束时全部收敛。 */
    @Test
    public void ch01RandomAcquireReleaseNoDeadlock() throws Exception {
        runChaos(0.9, true, false);
    }

    /** CH-02：读写各半随机竞争，泄漏计数恒零。 */
    @Test
    public void ch02RandomCloseOrderNoLeak() throws Exception {
        runChaos(0.5, false, false);
    }

    /** CH-03：随机 kill（queueTimeout 极短超时模拟）后 entry 收敛。 */
    @Test
    public void ch03RandomKillConverges() throws Exception {
        runChaos(0.5, false, true);
    }

    private void runChaos(double readRatio, boolean randomAwait, boolean randomKill)
            throws Exception {
        AtomicBoolean stop = new AtomicBoolean();
        AtomicLong ops = new AtomicLong();
        AtomicLong timeouts = new AtomicLong();
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        int workers = Math.min(8, LINEAGES);
        CountDownLatch done = new CountDownLatch(workers);
        for (int w = 0; w < workers; w++) {
            int workerId = w;
            Thread t = new Thread(() -> {
                Random rnd = new Random(0xC0FFEE + workerId);
                try {
                    while (!stop.get()) {
                        int lineageSeq = rnd.nextInt(LINEAGES) + 1;
                        long key = rnd.nextInt(KEYS);
                        boolean read = ThreadLocalRandom.current().nextDouble() < readRatio;
                        try (CoroutineLineages.Scope s = CoroutineLineages.activate(
                                CoroutineLineage.root(new LockScopeId(workerId + 1, 1, lineageSeq)))) {
                            // doc/54 D54-5：randomKill 模式改用显式 deadline 模拟随机 kill
                            LockAcquireDeadline deadline = randomKill
                                    ? LockAcquireDeadline.after(java.time.Duration.ofMillis(5 + rnd.nextInt(30)))
                                    : LockAcquireDeadline.UNBOUNDED;
                            try (CoroutineLockHold h = read
                                    ? locks.lockRead(ChaosNs.CHAOS, key, deadline)
                                    : locks.lockWrite(ChaosNs.CHAOS, key, deadline)) {
                                if (randomAwait && rnd.nextInt(8) == 0) {
                                    Thread.sleep(1 + rnd.nextInt(3));
                                }
                                ops.incrementAndGet();
                            }
                        } catch (CoroutineLockRejectedException e) {
                            // randomKill 模式下 QUEUE_TIMEOUT 是预期噪声（模拟 kill）
                            if (randomKill
                                    && e.reason() == CoroutineLockRejectedException.Reason.QUEUE_TIMEOUT) {
                                timeouts.incrementAndGet();
                            } else {
                                errors.add(e);
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            break;
                        } catch (Throwable ex) {
                            errors.add(ex);
                        }
                    }
                } finally {
                    done.countDown();
                }
            }, "chaos-" + workerId);
            t.setDaemon(true);
            t.start();
        }
        Thread.sleep(DURATION_MILLIS);
        stop.set(true);
        assertTrue("worker 未全部收敛（疑似死锁）", done.await(30, TimeUnit.SECONDS));

        // 收敛断言：全部 key 空闲、无遗留持有（三防线之外的第一道观察）
        for (long k = 0; k < KEYS; k++) {
            assertEquals("key " + k + " 泄漏持有", 0, locks.holdCount(ChaosNs.CHAOS, k));
        }
        // doc/54 §7.4：INV54-3/4/5/6/8 不变式对账——队列计数漂移会表现为偶发 hang，比死锁更难查，
        // 混沌每轮结束后必须全量校验
        List<String> violations = locks.invariantViolations();
        assertTrue("INV54 不变式被破坏: " + violations, violations.isEmpty());
        assertTrue("执行期出现非预期异常: " + (errors.isEmpty() ? "" : errors.get(0)),
                errors.isEmpty());
        assertTrue("应至少有操作量（检查测试有效性）", ops.get() > 100);
        System.out.printf("[chaos] ops=%d timeouts=%d durationMs=%d workers=%d%n",
                ops.get(), timeouts.get(), DURATION_MILLIS, workers);
    }
}
