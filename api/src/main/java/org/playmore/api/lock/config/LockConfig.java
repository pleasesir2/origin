package org.playmore.api.lock.config;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.playmore.common.concurrent.lock.LockNamespace;
import org.playmore.common.concurrent.lock.UpgradePolicy;
import org.playmore.common.config.AppConfig;
import org.playmore.common.lock.LockRole;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * {@code lock.conf} 不可变解析结果（docs/refactor/52 §15 → doc/54 §6.1 精简）。
 * 热路径不读 HOCON。
 * <p>
 * <b>已删除</b>（doc/54 D54-2/D54-3/D54-5）：{@code owner-directory}（Coordinator 域）、
 * namespace 级 {@code owner}/{@code fence}/{@code queue-timeout-millis}/{@code max-hold-millis}
 * ——协程锁是进程内互斥工具，owner 由业务路由保证，等待预算由业务经
 * {@code LockAcquireDeadline} 显式传入。遗留键一律启动期 fail-fast。
 */
public final class LockConfig {

    private static final LockConfig DEFAULTS = defaults();
    private static volatile LockConfig INSTANCE = DEFAULTS;

    /** doc/54 §6.1：出现即启动失败的遗留键（防止「改错配置文件还在静默跑」）。 */
    private static final List<String> REJECTED_KEYS = List.of(
            "queue-timeout-millis", "queue-timeout-ms",
            "action-deadline-millis",
            "owner-directory", "nested-owner-select",
            "fence", "owner", "allow-orphan-reconcile",
            // 写授权机制（HMAC capability 签发验签）已删除——玩家数据写永远在归属节点（§1.3）
            "capability", "active-key-id", "active-secret",
            "previous-key-id", "previous-secret", "clock-skew-millis");

    private final boolean enabled;
    private final LockRole role;
    private final LocalSettings local;
    private final Map<String, NamespaceSpec> namespaces;
    private final ReentryHintSettings reentryHint;
    private final ScopeSettings scope;
    private final StoreAnchorSettings storeAnchor;
    private final boolean nestedTransferEnabled;
    private final DefaultsSettings defaults;

    private LockConfig(boolean enabled, LockRole role, LocalSettings local,
                       Map<String, NamespaceSpec> namespaces,
                       ReentryHintSettings reentryHint, ScopeSettings scope,
                       StoreAnchorSettings storeAnchor,
                       boolean nestedTransferEnabled, DefaultsSettings defaults) {
        this.enabled = enabled;
        this.role = role;
        this.local = local;
        this.namespaces = Collections.unmodifiableMap(namespaces);
        this.reentryHint = reentryHint;
        this.scope = scope;
        this.storeAnchor = storeAnchor;
        this.nestedTransferEnabled = nestedTransferEnabled;
        this.defaults = defaults == null ? DefaultsSettings.defaults() : defaults;
    }

    public static LockConfig get() {
        return INSTANCE;
    }

    /** 启动期：从已加载的 {@link AppConfig} 解析；无 {@code lock} 段则用默认值。 */
    public static void initialize() {
        Config root = AppConfig.getConfig();
        if (root != null && root.hasPath("lock")) {
            INSTANCE = parse(root.getConfig("lock"));
        } else {
            INSTANCE = DEFAULTS;
        }
    }

    /** 测试：直接注入一份配置。 */
    public static void initializeForTest(LockConfig config) {
        INSTANCE = config == null ? DEFAULTS : config;
    }

    public static void resetForTest() {
        INSTANCE = DEFAULTS;
    }

    public static LockConfig parse(Config lock) {
        Objects.requireNonNull(lock, "lock");
        rejectLegacyKeys(lock);
        boolean enabled = getBool(lock, "enabled", false);
        LockRole role = parseRole(getString(lock, "role", "DISABLED"));
        LocalSettings local = LocalSettings.parse(lock.hasPath("local") ? lock.getConfig("local") : ConfigFactory.empty());
        Map<String, NamespaceSpec> namespaces = parseNamespaces(
                lock.hasPath("namespaces") ? lock.getConfig("namespaces") : ConfigFactory.empty());
        ReentryHintSettings hint = ReentryHintSettings.parse(
                lock.hasPath("reentry-hint") ? lock.getConfig("reentry-hint") : ConfigFactory.empty());
        ScopeSettings scope = ScopeSettings.parse(
                lock.hasPath("scope") ? lock.getConfig("scope") : ConfigFactory.empty());
        StoreAnchorSettings store = StoreAnchorSettings.parse(
                lock.hasPath("store-anchor") ? lock.getConfig("store-anchor") : ConfigFactory.empty());
        boolean nested = getBool(lock, "nested-transfer-enabled", false);
        DefaultsSettings defaults = DefaultsSettings.parse(
                lock.hasPath("defaults") ? lock.getConfig("defaults") : ConfigFactory.empty());
        return new LockConfig(enabled, role, local, namespaces, hint, scope, store, nested,
                defaults);
    }

    /** doc/54 §6.1：遗留键 fail-fast（配置静默失效是分布式排障最贵的一类问题）。递归检查整棵 lock 树。 */
    private static void rejectLegacyKeys(Config lock) {
        checkLegacyKeys(lock, "");
    }

    private static void checkLegacyKeys(Config c, String path) {
        for (String key : c.root().keySet()) {
            String full = path.isEmpty() ? key : path + "." + key;
            if (REJECTED_KEYS.contains(key)) {
                throw new IllegalStateException("lock." + full + " 已随 doc/54 退役（fence/owner/queue-timeout 域删除）："
                        + "请改用 LockAcquireDeadline（业务显式等待预算）/ core tuning 配置，详见 docs/refactor/54");
            }
            if (c.root().get(key) instanceof com.typesafe.config.ConfigObject) {
                checkLegacyKeys(c.getConfig(key), full);
            }
        }
    }

    public static LockConfig defaults() {
        return new LockConfig(false, LockRole.DISABLED, LocalSettings.defaults(), Map.of(),
                ReentryHintSettings.defaults(), ScopeSettings.defaults(),
                StoreAnchorSettings.defaults(), false,
                DefaultsSettings.defaults());
    }

    private static final java.util.concurrent.ConcurrentHashMap<String, LockNamespace>
            REGISTERED = new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * 对照 {@code namespaces {}} allowlist 注册模块枚举；未声明即 fail-fast（doc/54 §6.1）。
     * 注册同时写入 byId 索引（{@link #namespaceById}）。
     */
    public void register(LockNamespace... namespacesToRegister) {
        for (LockNamespace ns : namespacesToRegister) {
            NamespaceSpec spec = namespaces.get(ns.id());
            if (spec == null) {
                throw new IllegalStateException("LockNamespace " + ns.id()
                        + " 未在 lock.conf namespaces {} 声明");
            }
            REGISTERED.put(ns.id(), ns);
        }
    }

    /**
     * 按稳定 id 反解已注册 namespace。
     */
    public LockNamespace namespaceById(String id) {
        return REGISTERED.get(id);
    }

    public boolean enabled() {
        return enabled;
    }

    public LockRole role() {
        return role;
    }

    public LocalSettings local() {
        return local;
    }

    public Map<String, NamespaceSpec> namespaces() {
        return namespaces;
    }

    public ReentryHintSettings reentryHint() {
        return reentryHint;
    }

    public ScopeSettings scope() {
        return scope;
    }

    public StoreAnchorSettings storeAnchor() {
        return storeAnchor;
    }

    public boolean nestedTransferEnabled() {
        return nestedTransferEnabled;
    }

    public DefaultsSettings defaultsSettings() {
        return defaults;
    }

    private static LockRole parseRole(String raw) {
        try {
            return LockRole.valueOf(raw.trim().toUpperCase());
        } catch (RuntimeException e) {
            throw new IllegalStateException("lock.role 非法: " + raw);
        }
    }

    private static Map<String, NamespaceSpec> parseNamespaces(Config ns) {
        Map<String, NamespaceSpec> map = new LinkedHashMap<>();
        for (String key : ns.root().keySet()) {
            map.put(key, NamespaceSpec.parse(key, ns.getConfig(key)));
        }
        return map;
    }

    static boolean getBool(Config c, String path, boolean dft) {
        return c.hasPath(path) ? c.getBoolean(path) : dft;
    }

    static int getInt(Config c, String path, int dft) {
        return c.hasPath(path) ? c.getInt(path) : dft;
    }

    static long getLong(Config c, String path, long dft) {
        return c.hasPath(path) ? c.getLong(path) : dft;
    }

    static String getString(Config c, String path, String dft) {
        return c.hasPath(path) ? c.getString(path) : dft;
    }

    /**
     * core 容量调优（doc/54 §6.1：不含 queue-timeout——等待预算由业务显式传入）。
     */
    public record LocalSettings(int maxPendingPerKey, int maxPendingGlobal, int maxActiveKeys,
                                long holdWarnMillis, boolean captureStack) {
        static LocalSettings parse(Config c) {
            return new LocalSettings(
                    getInt(c, "max-pending-per-key", 256),
                    getInt(c, "max-pending-global", 65536),
                    getInt(c, "max-active-keys", 100000),
                    getLong(c, "hold-warn-millis", 2000L),
                    getBool(c, "capture-stack", false));
        }

        static LocalSettings defaults() {
            return parse(ConfigFactory.empty());
        }
    }

    public record DefaultsSettings(UpgradePolicy upgradePolicy, boolean blockingAllowed, boolean fair,
                                  int readBatchMax, long readBatchWindowMillis, int stripeCount,
                                  boolean readBatchWindowRelaxesFairness, int maxSharedPermits) {
        static DefaultsSettings parse(Config c) {
            UpgradePolicy policy = parseUpgrade(c);
            boolean fair = getBool(c, "fair", true);
            long window = getLong(c, "read-batch-window-ms", 0L);
            boolean relax = window > 0 && !fair;
            return new DefaultsSettings(
                    policy,
                    getBool(c, "blocking-allowed", true),
                    fair,
                    getInt(c, "read-batch-max", 64),
                    window,
                    getInt(c, "stripe-count", 0),
                    relax,
                    getInt(c, "max-shared-permits", 16));
        }

        static DefaultsSettings defaults() {
            return parse(ConfigFactory.empty());
        }
    }

    /**
     * namespace 级静态 tuning（doc/54 §6.1：仅保留策略调优，业务等待预算不在此）。
     */
    public record NamespaceSpec(String id, UpgradePolicy upgradePolicy, boolean blockingAllowed) {
        static NamespaceSpec parse(String id, Config c) {
            return new NamespaceSpec(
                    id,
                    parseUpgrade(c),
                    getBool(c, "blocking-allowed", true));
        }
    }

    private static UpgradePolicy parseUpgrade(Config c) {
        String raw = getString(c, "upgrade-policy", "forbid");
        UpgradePolicy policy = UpgradePolicy.parse(raw);
        if (policy == UpgradePolicy.RESERVE) {
            throw new IllegalStateException("upgrade-policy = reserve 未实现，见 docs/refactor/53 §8.2");
        }
        return policy;
    }

    public record ReentryHintSettings(boolean signed, int maxBranchDepth) {
        static ReentryHintSettings parse(Config c) {
            return new ReentryHintSettings(getBool(c, "signed", false), getInt(c, "max-branch-depth", 8));
        }

        static ReentryHintSettings defaults() {
            return parse(ConfigFactory.empty());
        }
    }

    public record ScopeSettings(long maxHoldMillis, long permitTtlMillis, long orphanWaitMillis,
                                String sameScopeMode, int maxQueuedSections) {
        static ScopeSettings parse(Config c) {
            return new ScopeSettings(
                    getLong(c, "max-hold-millis", 30_000L),
                    getLong(c, "permit-ttl-millis", 3_000L),
                    getLong(c, "orphan-wait-millis", 5_000L),
                    getString(c, "same-scope-mode", "SAFE_OWNER_SERIALIZED"),
                    getInt(c, "max-queued-sections", 64));
        }

        static ScopeSettings defaults() {
            return parse(ConfigFactory.empty());
        }
    }

    public record StoreAnchorSettings(boolean enabled, long leaseTtlMillis, long renewIntervalMillis,
                                      long acquireTimeoutMillis) {
        static StoreAnchorSettings parse(Config c) {
            return new StoreAnchorSettings(
                    getBool(c, "enabled", true),
                    getLong(c, "lease-ttl-millis", 15_000L),
                    getLong(c, "renew-interval-millis", 5_000L),
                    getLong(c, "acquire-timeout-millis", 2_000L));
        }

        static StoreAnchorSettings defaults() {
            return parse(ConfigFactory.empty());
        }
    }
}
