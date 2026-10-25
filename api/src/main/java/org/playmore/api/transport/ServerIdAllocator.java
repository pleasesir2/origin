package org.playmore.api.transport;

import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.Lease;
import io.etcd.jetcd.lease.LeaseKeepAliveResponse;
import io.etcd.jetcd.op.Cmp;
import io.etcd.jetcd.op.CmpTarget;
import io.etcd.jetcd.op.Op;
import io.etcd.jetcd.options.PutOption;
import io.etcd.jetcd.support.CloseableClient;
import io.grpc.stub.StreamObserver;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.config.AppConfig;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * serverId 解析器（显式配置优先 + etcd 租约抢占自动分配，doc/refactor/44 P0 多实例地基）。
 * <p>
 * serverId 是「实例身份」的唯一锚点，被三处消费：<br>
 * ① etcd 注册 key（同 id 互相覆盖注册，静默错误）；<br>
 * ② 归档消费者名 {@code arch-{serverId}}（同名互抢消息）；<br>
 * ③ {@code ChatMsgIdGenerator} 雪花节点位（同 id 的 uid 撞）。
 * <p>
 * 解析规则：
 * <ul>
 *   <li>{@code transport.server-id >= 0}：显式配置直用（运维强控逃生门）；</li>
 *   <li>{@code transport.server-id = -1}（默认，auto）：etcd 租约抢占 ——
 *       在 {@code {namespace}/server-id/{type}/{id}} 上以事务（NOT_EXISTS）逐个抢占
 *       id 1..63（marker 记录的历史 id 优先抢回，观测稳定），key 挂 10s 租约，
 *       keepalive 常驻续期；<b>实例宕机 → 租约过期 → id 自动回池</b>。</li>
 * </ul>
 * <p>
 * <b>为什么是 etcd 而不是 Redis</b>：serverId 的第一消费点就是 etcd 服务注册，
 * 分配与注册同一协调体系；etcd Raft 强一致无「无持久化回退」窗口；租约天然解决
 * 死实例 id 回收（Redis owner key 需 SETNX 兜底且永不回收）。
 * <p>
 * <b>时序约束</b>：本类在 Guice configure 阶段（createTransportLauncher）被调用，
 * 早于 VertxHolder / EtcdServiceRegistry / RedisManagerComponent 初始化 ——
 * 自建独立 jetcd Client（一条 gRPC 长连接，keepalive 需要它常驻到进程退出）。
 * <p>
 * <b>失败语义</b>：auto 模式下 etcd 不可达 → 抛异常 fail-fast
 *（chat 注册服务本就强依赖 etcd，此时启动无意义）。
 *
 * @author playmore
 */
public final class ServerIdAllocator {

    private static final Logger log = LogManager.getLogger(ServerIdAllocator.class);

    /** 可抢占 id 上限（雪花节点位 6bit=64 槽，id=0 保留「未设置」语义不用） */
    private static final int MAX_ID = 63;

    private static volatile Integer resolved;

    /** 常驻 etcd 连接（keepalive 依赖长连接，进程退出即断 → 租约过期回收 id） */
    private static volatile Client etcdClient;
    private static volatile CloseableClient keepAliveClient;
    private static volatile long leaseId = -1;

    private ServerIdAllocator() {
    }

    /**
     * 解析本实例 serverId（幂等，结果静态缓存；首次调用完成分配）。
     */
    public static int serverId() {
        Integer value = resolved;
        if (value == null) {
            synchronized (ServerIdAllocator.class) {
                if (resolved == null) {
                    resolved = resolve();
                }
                value = resolved;
            }
        }
        return value;
    }

    private static int resolve() {
        int configured = AppConfig.getInt("transport.server-id", -1);
        if (configured >= 0) {
            log.info("[server-id] 显式配置: {}", configured);
            return configured;
        }

        // auto：etcd 租约抢占（marker 记录的历史 id 优先抢回）
        Path marker = markerPath();
        Integer preferred = readMarker(marker);
        int allocated = allocateFromEtcd(preferred);
        writeMarker(marker, allocated);
        log.info("[server-id] etcd 租约抢占成功: {} (lease={}, marker: {})",
                allocated, leaseId, marker);
        return allocated;
    }

    private static Path markerPath() {
        String configured = AppConfig.getString("transport.node-id-file", "");
        String name = configured.isEmpty()
                ? "node-id-" + AppConfig.getInt("transport.grpc.port", 50060) + ".marker"
                : configured;
        return Path.of(name);
    }

    private static Integer readMarker(Path marker) {
        try {
            if (Files.exists(marker)) {
                return Integer.parseInt(Files.readString(marker, StandardCharsets.UTF_8).trim());
            }
        } catch (Exception e) {
            log.warn("[server-id] marker 读取失败（忽略优先候选）: {}", marker, e);
        }
        return null;
    }

    private static void writeMarker(Path marker, int serverId) {
        try {
            Files.writeString(marker, String.valueOf(serverId), StandardCharsets.UTF_8);
        } catch (Exception e) {
            // marker 仅是「重启优先抢回原 id」的优化，写失败不阻断启动
            log.warn("[server-id] marker 写入失败（重启将重新抢占）: {}", marker, e);
        }
    }

    /**
     * etcd 租约抢占：grant lease → 逐 id 事务抢占（marker 历史值优先）→ keepalive 常驻。
     * <p>
     * 抢占事务：{@code if version(key) == 0 then put(key, tag, lease)} ——
     * NOT_EXISTS 语义保证同一 id 只被一个实例持有（etcd 强一致，无回退窗口）。
     */
    private static int allocateFromEtcd(Integer preferred) {
        String serverType = AppConfig.getString("transport.server-type", "chat");
        String endpoints = AppConfig.getString("transport.etcd.endpoints", "http://127.0.0.1:2379");
        String namespace = AppConfig.getString("transport.etcd.namespace", "/playmore");
        long ttl = AppConfig.getInt("transport.etcd.lease-ttl-seconds", 10);
        String instanceTag = "host-unknown:" + UUID.randomUUID().toString().substring(0, 8);

        try {
            Client client = Client.builder().endpoints(endpoints.split(",")).build();
            etcdClient = client;

            // 1. 租约（实例活着期间由 keepalive 续期；宕机后 TTL 到期 id 自动回池）
            Lease leaseClient = client.getLeaseClient();
            leaseId = leaseClient.grant(ttl).get(10, TimeUnit.SECONDS).getID();

            // 2. 抢占候选序列：marker 历史值优先（重启抢回原 id，观测稳定），然后 1..63
            ByteSequence tag = ByteSequence.from(instanceTag, StandardCharsets.UTF_8);
            PutOption putOption = PutOption.builder().withLeaseId(leaseId).build();
            int first = (preferred != null && preferred >= 1 && preferred <= MAX_ID) ? preferred : -1;
            for (int attempt = 0; attempt <= MAX_ID; attempt++) {
                int candidate = attempt == 0 ? first : attempt;
                if (candidate < 1) {
                    continue;   // 首轮无 marker / 越界值跳过
                }
                ByteSequence key = ByteSequence.from(
                        namespace + "/server-id/" + serverType + "/" + candidate,
                        StandardCharsets.UTF_8);
                boolean seized = client.getKVClient().txn()
                        .If(new Cmp(key, Cmp.Op.EQUAL, CmpTarget.version(0)))
                        .Then(Op.put(key, tag, putOption))
                        .commit()
                        .get(5, TimeUnit.SECONDS)
                        .isSucceeded();
                if (seized) {
                    startKeepAlive(leaseClient, ttl);
                    addShutdownHook();
                    return candidate;
                }
                if (attempt == 0 && first > 0) {
                    log.info("[server-id] 历史 id {} 已被其他实例持有（抢占新 id）", first);
                }
            }
            throw new IllegalStateException("[server-id] 无可用 id（1.." + MAX_ID + " 全被占用）");
        } catch (IllegalStateException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("[server-id] etcd 租约抢占失败（fail-fast）: " + endpoints, e);
        }
    }

    /**
     * keepalive 常驻续期：失败仅告警（占位丢失只影响新实例分配正确性，不影响本实例运行；
     * 与 EtcdServiceRegistry 的完整自愈不同，此处不重建 —— serverId 运行期不可变，
     * 换 id 反而破坏 uid 节点位稳定性）。
     */
    private static void startKeepAlive(Lease leaseClient, long ttlSeconds) {
        keepAliveClient = leaseClient.keepAlive(leaseId, new StreamObserver<>() {
            @Override
            public void onNext(LeaseKeepAliveResponse response) {
                // 续期成功（静默）
            }

            @Override
            public void onError(Throwable t) {
                log.error("[server-id] 租约续期失败（id 占位将过期，新实例可能抢占同一 id）: {}", t.getMessage());
            }

            @Override
            public void onCompleted() {
                log.error("[server-id] 租约续期流结束（id 占位将过期，新实例可能抢占同一 id）");
            }
        });
    }

    /** 优雅退出立即回收 id（kill -9 场景靠租约 TTL 兜底） */
    private static void addShutdownHook() {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                if (etcdClient != null && leaseId >= 0) {
                    etcdClient.getLeaseClient().revoke(leaseId).get(2, TimeUnit.SECONDS);
                }
            } catch (Exception ignore) {
                // 兜底由租约 TTL 完成
            } finally {
                if (keepAliveClient != null) {
                    keepAliveClient.close();
                }
                if (etcdClient != null) {
                    etcdClient.close();
                }
            }
        }, "server-id-release"));
    }

    /** 观测：当前解析结果（未解析返回 -1） */
    public static int current() {
        Integer value = resolved;
        return value == null ? -1 : value;
    }
}
