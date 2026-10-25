package org.playmore.api.lock;

import io.vertx.core.MultiMap;
import io.vertx.core.eventbus.DeliveryOptions;
import org.playmore.common.lock.LockContexts;
import org.playmore.common.lock.LockPropagation;
import org.playmore.common.transport.lock.LockContextHeaders;

import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 进程内 EventBus request/reply 的 lock 本地引用（docs/refactor/52 §9.3）。
 * 不进 {@code buildOptionsWithTrace()} 默认路径。
 */
public final class LockHeaderCodec {

    private static final AtomicLong NEXT = new AtomicLong();
    private static final ConcurrentHashMap<Long, Entry> LOCAL = new ConcurrentHashMap<>();

    private LockHeaderCodec() {
    }

    public static void inject(DeliveryOptions options) {
        if (options == null) {
            return;
        }
        LockPropagation current = LockContexts.current();
        if (current == null) {
            // 「存在必转发」（docs/53 §9.5）：裸持锁任务发出的进程内 request/reply
            // 也携带 HINT_ONLY hint，回环消费方可凭 hint 读重入（写重入须 permit）
            current = LockContexts.hintFromCurrentLineage();
            if (current == null) {
                return;
            }
        }
        long id = NEXT.incrementAndGet();
        LOCAL.put(id, new Entry(current, System.currentTimeMillis() + 60_000L));
        options.addHeader(LockContextHeaders.LOCAL_REF, Long.toString(id));
    }

    public static LockPropagation take(MultiMap headers) {
        if (headers == null) {
            return null;
        }
        String ref = headers.get(LockContextHeaders.LOCAL_REF);
        if (ref == null || ref.isEmpty()) {
            return null;
        }
        try {
            Entry entry = LOCAL.remove(Long.parseLong(ref));
            return entry == null ? null : entry.propagation;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    public static void sweep(long nowMillis) {
        LOCAL.entrySet().removeIf(e -> e.getValue().expireAtMillis <= nowMillis);
    }

    private record Entry(LockPropagation propagation, long expireAtMillis) {
    }
}
