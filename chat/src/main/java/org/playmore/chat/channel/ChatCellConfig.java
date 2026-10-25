package org.playmore.chat.channel;

import lombok.extern.log4j.Log4j2;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.common.config.AppConfig;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Cell 键布局配置缓存 + 启动期一致性校验（doc/refactor/49 D6 / §4.16）。
 * <p>
 * <b>为什么必须启动期校验</b>：{@code chat.cell.count} 变更等同数据迁移 —— 若两个 chat 实例
 * （或 game 与 chat）用了不同的 cell 数，同一频道会被路由到不同 cell，mid 分裂且不可自愈。
 * 约定：首个实例把自己的 cell 数写入 Redis 指纹 {@code chat:cfg:cell-count}，
 * 后续实例启动时对不上即 fail-fast（设计上不允许带病运行）。
 * <p>
 * {@code chat.cell.enabled=false}（legacy 一键回滚）时跳过指纹校验 —— legacy 布局无 cell 语义。
 *
 * @author playmore
 */
@Log4j2
public final class ChatCellConfig {

    /** Redis 集群 cell 数指纹 key（实例间一致性契约） */
    public static final String CELL_COUNT_FINGERPRINT_KEY = "chat:cfg:cell-count";

    private ChatCellConfig() {
    }

    /** 是否启用 cell 键布局（默认 true；game 侧必须同值） */
    public static boolean enabled() {
        return AppConfig.getBoolean("chat.cell.enabled", true);
    }

    /** cell 总数（2 的幂，默认 32；变更等同数据迁移，启动期与指纹校验） */
    public static int cells() {
        int cells = AppConfig.getInt("chat.cell.count", 32);
        if (Integer.bitCount(cells) != 1 || cells < 1 || cells > 1024) {
            throw new IllegalStateException("chat.cell.count 必须为 2 的幂且 ∈[1,1024]，当前: " + cells);
        }
        return cells;
    }

    /**
     * 启动期一致性校验（fail-fast）：与 Redis 指纹 {@code chat:cfg:cell-count} 比对。
     * <ul>
     *   <li>指纹不存在 ⇒ 写入本地值（首个实例播种）；</li>
     *   <li>指纹 ≠ 本地值 ⇒ 抛 {@link IllegalStateException}（进程拒绝启动）；</li>
     *   <li>写入失败 ⇒ 抛异常（校验必须成功才允许对外服务，宁可拒绝启动）。</li>
     * </ul>
     *
     * @param redis Redis 组件（调用方保证已就绪）
     */
    public static void verifyOrFailFast(RedisManagerComponent redis) {
        if (!enabled()) {
            return;
        }
        int cells = cells();
        CountDownLatch latch = new CountDownLatch(1);
        final String[] fingerprint = {null};
        final Throwable[] error = {null};
        redis.get(CELL_COUNT_FINGERPRINT_KEY).onComplete(ar -> {
            if (ar.succeeded()) {
                fingerprint[0] = ar.result();
            } else {
                error[0] = ar.cause();
            }
            latch.countDown();
        });
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("cell 指纹校验超时（Redis 不可达则拒绝启动）");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("cell 指纹校验被中断", e);
        }
        if (error[0] != null) {
            throw new IllegalStateException("cell 指纹读取失败（拒绝启动）", error[0]);
        }
        String fp = fingerprint[0];
        if (fp == null || fp.isEmpty()) {
            // 首个实例：播种指纹（SET 常规写即可，无需 NX —— 并发播种写入的是相同约定值）
            CountDownLatch setLatch = new CountDownLatch(1);
            final Throwable[] setError = {null};
            redis.getApi().set(java.util.List.of(CELL_COUNT_FINGERPRINT_KEY, String.valueOf(cells)))
                    .onComplete(ar -> {
                        if (ar.failed()) {
                            setError[0] = ar.cause();
                        }
                        setLatch.countDown();
                    });
            try {
                if (!setLatch.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("cell 指纹播种超时");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("cell 指纹播种被中断", e);
            }
            if (setError[0] != null) {
                throw new IllegalStateException("cell 指纹播种失败", setError[0]);
            }
            log.info("[cell-config] 指纹播种完成 chat:cfg:cell-count={}", cells);
            return;
        }
        int remote = Integer.parseInt(fp.trim());
        if (remote != cells) {
            throw new IllegalStateException(String.format(
                    "chat.cell.count=%d 与集群指纹 chat:cfg:cell-count=%d 不一致 —— 变更 cell 数等同数据迁移，"
                            + "请先按 doc/49 §10 SOP 演练后再改配置（拒绝启动，防 mid 分裂）", cells, remote));
        }
        log.info("[cell-config] 一致性校验通过 chat:cfg:cell-count={}", cells);
    }
}
