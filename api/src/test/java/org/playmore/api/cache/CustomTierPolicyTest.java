package org.playmore.api.cache;

import org.junit.Test;
import org.playmore.api.cache.multilevel.CacheNode;
import org.playmore.api.cache.multilevel.IntrusiveDeque;
import org.playmore.api.cache.multilevel.MultiLevelCache;
import org.playmore.api.cache.multilevel.TierPolicy;
import org.playmore.api.cache.multilevel.TierSpec;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;

/**
 * 包外实现 {@link TierPolicy}：本类不在 multilevel 包内，能编译即证明 SPI 对业务开放。
 */
public class CustomTierPolicyTest {

    /** FIFO + 按值长度记账：忽略访问，先进先出。 */
    static final class FifoBytesPolicy implements TierPolicy<String, String> {
        private final IntrusiveDeque<String, String> deque = new IntrusiveDeque<>();

        @Override
        public long weigh(String key, String value) {
            return value.length();
        }

        @Override
        public void onEnter(CacheNode<String, String> node) {
            deque.addLast(node);
        }

        @Override
        public void onAccess(CacheNode<String, String> node) {
            // FIFO 不因访问调整次序
        }

        @Override
        public void onUpdate(CacheNode<String, String> node) {
            // FIFO 不因写入调整次序
        }

        @Override
        public void onLeave(CacheNode<String, String> node) {
            deque.remove(node);
        }

        @Override
        public CacheNode<String, String> selectVictim() {
            return deque.peekFirst();
        }
    }

    @Test
    public void customPolicyPlugsInWithOwnOrderAndWeigher() {
        CopyOnWriteArrayList<String> evicted = new CopyOnWriteArrayList<>();
        TierSpec<String, String> online = TierSpec.pinned("online");
        TierSpec<String, String> fifo = TierSpec.of("fifo", FifoBytesPolicy::new).maxWeight(10);
        MultiLevelCache<String, String> cache = MultiLevelCache.<String, String>builder()
                .name("t-custom")
                .executor(r -> { })
                .maintenanceInterval(Duration.ZERO)
                .addTier(online)
                .addTier(fifo)
                .evictionListener((k, v, c) -> evicted.add(k))
                .build();

        cache.put("a", "aaaa", fifo);
        cache.put("b", "bbbb", fifo);
        cache.put("c", "cc", fifo);
        cache.maintainNow();
        cache.getIfPresent("a");                     // FIFO 下访问不保命
        cache.put("d", "d", fifo);                   // 4 + 4 + 2 + 1 = 11 > 10
        cache.maintainNow();

        assertEquals(List.of("a"), evicted);
        assertNull(cache.peek("a"));
        assertEquals(7L, cache.tierSize(fifo));
        assertSame(fifo, cache.tierOf("d"));
        cache.close();
    }
}
