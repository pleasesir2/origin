package org.playmore.api.verticle.eventbus.event;

import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public interface Address {

    String SPLICING_SYMBOL = "_";

    /**
     * 返回 Address 的唯一名称标识
     * <p>
     * 所有 Address 实现均为枚举类型，此方法由枚举的 {@link Enum#name()} 自动实现。
     * 用于 EventBus Headers 中传递事件地址标识，以及反向映射缓存的 key。
     *
     * @return Address 的名称（枚举常量名）
     */
    String name();

    /**
     * 返回 EventBus 地址字符串（缓存版本）
     * <p>
     * 首次调用时计算并缓存，后续调用直接返回缓存值。
     * 格式：{枚举类名小写}_{枚举常量名小写}，如 "gameevent_exc_player_event"
     *
     * @return 缓存的地址字符串
     */
    default String getAddress() {
        return AddressCache.CACHE.computeIfAbsent(this, addr ->
                addr.getClass().getSimpleName().toLowerCase(Locale.ROOT)
                        + SPLICING_SYMBOL
                        + addr.toString().toLowerCase(Locale.ROOT));
    }

    default boolean hasUniqueAddress() {
        return true;
    }

    /**
     * 地址字符串缓存（枚举常量 → 地址字符串）
     * <p>
     * 所有 Address 实现均为枚举，枚举常量数量有限且不可变，
     * 使用 ConcurrentHashMap 保证线程安全，内存开销可忽略。
     */
    final class AddressCache {
        private static final Map<Address, String> CACHE = new ConcurrentHashMap<>();

        private AddressCache() {
        }
    }

    // ==================== 动态地址（热更场景专用） ====================

    /**
     * 动态地址注册/解析工具（非枚举），用于热更场景中运行时创建<b>全新事件</b>的地址。
     * <p>
     * 由于 Java 枚举不能在运行时新增常量，子类热更新增的 {@code @ExternalSubscribe} 方法
     * 若要订阅一个「全新事件」（枚举中不存在的），无法引用新的枚举值。本工具通过字符串
     * 地址绕过此限制。
     * <p>
     * <b>两种语义（由声明方选择，而非一律归并）</b>：
     * <ul>
     *   <li><b>归并</b>（{@link DynamicInternalAddress}）：实现 {@link InternalAddress}，携带一个
     *       「归并入口」（如 {@code EventBusEntry.PLAYER_INTERNAL_EVENT}）。发送端 {@code sendEvent}
     *       识别 {@code InternalAddress} → 投递到 {@code 归并入口_roleId}，事件名写入
     *       {@code eventAddress} header；接收端归并 consumer 从 header 还原地址后经
     *       {@code dispatchExternalRoute} 命中。适用于「定向发给某个 Actor 实例」的事件。</li>
     *   <li><b>广播</b>（{@link DynamicBroadcastAddress}）：实现 {@link BroadcastAddress}，
     *       无实例后缀、无归并入口。发送端 {@code publishEvent} → publish 到共享地址
     *       {@code getAddress()}；每个在线 Verticle 实例注册独立 consumer 接收
     *       （{@code appendExternalRoute} 走广播分支，publish 管理指令通知在线实例注册）。
     *       适用于「一对多、不区分实例」的事件。</li>
     * </ul>
     * <p>
     * 二者共享同一注册表（{@code name → Address}），{@link #resolve(String)} 统一取回；
     * 发送端凭 {@code instanceof} marker 自动路由，无需感知具体类型。
     * <p>
     * <b>使用场景</b>：仅限热更框架内部使用，业务代码不应直接创建。
     * <p>
     * <b>线程安全</b>：所有实现均为不可变对象，字段全部 final。
     */
    final class DynamicAddress {

        /**
         * 全局动态地址注册表（name → Address），跨归并/广播共享，防止重复创建
         */
        private static final Map<String, Address> REGISTRY = new ConcurrentHashMap<>();

        private DynamicAddress() {
        }

        /**
         * 注册或获取一个<b>归并语义</b>的动态事件地址（幂等）。
         *
         * @param prefix        地址前缀（如 "hotfix"）
         * @param name          地址名称（会自动转大写作为 name()）
         * @param internalEntry 所属域的归并入口地址（如 {@code EventBusEntry.PLAYER_INTERNAL_EVENT}），
         *                      决定该事件被投递到哪个 Actor 域的归并 consumer
         * @return 归并语义的动态地址（实现 {@link InternalAddress}）
         */
        public static InternalAddress registerInternal(String prefix, String name, Address internalEntry) {
            String upperName = name.toUpperCase(Locale.ROOT);
            return (InternalAddress) REGISTRY.computeIfAbsent(upperName, k -> {
                String full = prefix.toLowerCase(Locale.ROOT) + SPLICING_SYMBOL + name.toLowerCase(Locale.ROOT);
                DynamicInternalAddress addr = new DynamicInternalAddress(upperName, full, internalEntry);
                AddressCache.CACHE.put(addr, full);
                return addr;
            });
        }

        /**
         * 注册或获取一个<b>广播语义</b>的动态事件地址（幂等）。
         *
         * @param prefix 地址前缀（如 "hotfix"）
         * @param name   地址名称（会自动转大写作为 name()）
         * @return 广播语义的动态地址（实现 {@link BroadcastAddress}）
         */
        public static BroadcastAddress registerBroadcast(String prefix, String name) {
            String upperName = name.toUpperCase(Locale.ROOT);
            return (BroadcastAddress) REGISTRY.computeIfAbsent(upperName, k -> {
                String full = prefix.toLowerCase(Locale.ROOT) + SPLICING_SYMBOL + name.toLowerCase(Locale.ROOT);
                DynamicBroadcastAddress addr = new DynamicBroadcastAddress(upperName, full);
                AddressCache.CACHE.put(addr, full);
                return addr;
            });
        }

        /**
         * 根据名称查找已注册的动态地址（归并/广播统一查询）。
         *
         * @param name 地址名称（大小写不敏感）
         * @return 动态地址（可能是归并或广播语义），未找到返回 null
         */
        public static Address resolve(String name) {
            return REGISTRY.get(name.toUpperCase(Locale.ROOT));
        }
    }

    /**
     * 归并语义的动态地址（热更专用）。发送端 {@code sendEvent}/{@code requestEvent} 识别
     * {@link InternalAddress} → 经 {@link #internalEventAddress()} 投递到目标域归并 consumer。
     */
    final class DynamicInternalAddress implements InternalAddress {

        private final String addressName;
        private final String fullAddress;
        private final Address internalEntry;

        DynamicInternalAddress(String addressName, String fullAddress, Address internalEntry) {
            this.addressName = addressName;
            this.fullAddress = fullAddress;
            this.internalEntry = internalEntry;
        }

        @Override
        public String name() {
            return addressName;
        }

        @Override
        public String getAddress() {
            return fullAddress;
        }

        @Override
        public Address internalEventAddress() {
            return internalEntry;
        }

        @Override
        public String toString() {
            return addressName;
        }

        @Override
        public int hashCode() {
            return addressName.hashCode();
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof DynamicInternalAddress other)) {
                return false;
            }
            return addressName.equals(other.addressName);
        }
    }

    /**
     * 广播语义的动态地址（热更专用）。发送端 {@code publishEvent} → publish 到共享地址
     * {@link #getAddress()}；每个在线实例注册独立 consumer 接收。
     */
    final class DynamicBroadcastAddress implements BroadcastAddress {

        private final String addressName;
        private final String fullAddress;

        DynamicBroadcastAddress(String addressName, String fullAddress) {
            this.addressName = addressName;
            this.fullAddress = fullAddress;
        }

        @Override
        public String name() {
            return addressName;
        }

        @Override
        public String getAddress() {
            return fullAddress;
        }

        @Override
        public String toString() {
            return addressName;
        }

        @Override
        public int hashCode() {
            return addressName.hashCode();
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof DynamicBroadcastAddress other)) {
                return false;
            }
            return addressName.equals(other.addressName);
        }
    }
}
