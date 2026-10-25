package org.playmore.account.service;

import com.google.inject.Singleton;
import lombok.extern.log4j.Log4j2;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.config.AppConfig;
import org.playmore.common.util.JwtUtil;
import org.playmore.common.util.TurPle;
import org.playmore.common.util.VertxHolder;

import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Token 预生成池。
 * <p>
 * {@link JwtUtil#createToken()} 内部需做 RSA 密钥对生成（CPU 密集，单次约毫秒级），
 * 若在每个注册/登录请求中现场生成，会成为账号服高并发下的吞吐瓶颈。
 * <p>
 * 本池在后台（{@code executeBlocking}，不占用 EventLoop）批量预生成 token，
 * 请求时直接 {@link #acquire()} 取用（O(1)，无 RSA 开销）。池空时退化为同步生成（兜底）。
 * <p>
 * 注意：token 与 accountId 的绑定在签发时写入 Redis，与 token 本身的生成解耦，
 * 因此预生成不影响账号关联的正确性。
 *
 * @author playmore
 */
@Singleton
@Log4j2
public class TokenPoolComponent implements ComponentLifecycle {

    /** 预生成的 (privateKey, token) 队列 */
    private final Queue<TurPle<String, String>> pool = new ConcurrentLinkedQueue<>();

    /** 目标容量 */
    private final int capacity;
    /** 单次补充批量 */
    private final int batch;
    /** 是否正在补充（避免并发重复补充） */
    private final AtomicBoolean refilling = new AtomicBoolean(false);
    /** 定时补充 timer ID */
    private long refillTimerId = -1;

    public TokenPoolComponent() {
        this.capacity = AppConfig.getInt("account.token-pool.capacity", 512);
        this.batch = AppConfig.getInt("account.token-pool.refill-batch", 64);
    }

    @Override
    public String name() {
        return "token-pool";
    }

    /**
     * 组件启动：预热 + 定时补充。需在 {@code VertxHolder.init} 之后调用。
     */
    @Override
    public void start() {
        tryRefill();
        // 入口级追踪统一由 TracedTimer 包装（每次补充一条 root trace）
        refillTimerId = org.playmore.common.transport.util.TracedTimer.setPeriodic(
                1000, org.playmore.common.transport.util.TimerDefine.TokenRefill, id -> tryRefill());
        log.info("[start] TokenPoolComponent 启动, capacity: {}, batch: {}", capacity, batch);
    }

    /**
     * 组件停止：取消定时补充
     */
    @Override
    public void stop() {
        if (refillTimerId != -1) {
            VertxHolder.vertx.cancelTimer(refillTimerId);
            refillTimerId = -1;
        }
        log.info("[stop] ==================== {} 组件停止完成====================", name());
    }

    /**
     * 取一个预生成 token；池空时同步生成兜底。
     *
     * @return (privateKey, token)
     */
    public TurPle<String, String> acquire() {
        TurPle<String, String> t = pool.poll();
        if (t == null) {
            // 池空兜底：直接生成（持续打满时退化为同步生成，保证可用性）
            try {
                t = JwtUtil.createToken();
            } catch (Exception e) {
                throw new RuntimeException("生成 token 失败", e);
            }
        }
        // 低水位触发异步补充
        if (pool.size() < capacity / 2) {
            tryRefill();
        }
        return t;
    }

    private void tryRefill() {
        if (!refilling.compareAndSet(false, true)) {
            return;
        }
        // CAS 成功后再计算 need，避免使用过时快照导致 overfill
        int need = capacity - pool.size();
        if (need <= 0) {
            refilling.set(false);
            return;
        }
        int gen = Math.min(need, batch);
        VertxHolder.vertx.executeBlocking(() -> {
            for (int i = 0; i < gen; i++) {
                pool.offer(JwtUtil.createToken());
            }
            return null;
        }, false).onComplete(ar -> {
            refilling.set(false);
            if (ar.failed()) {
                log.error("token 池补充失败", ar.cause());
            }
        });
    }
}
