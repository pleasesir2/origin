package org.playmore.common.transport.discovery;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import io.vertx.core.json.JsonObject;
import lombok.NoArgsConstructor;
import org.playmore.common.transport.proto.ServerType;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * 服务节点实例信息
 * <p>
 * 描述一个注册到服务发现中心的节点的完整元数据。
 * <p>
 * 支持 <b>Group 分组</b>（对标 Dubbo group），用于环境隔离、灰度发布等场景：
 * <ul>
 *   <li>同一 etcd 集群内，不同 group 的节点互不可见</li>
 *   <li>Consumer 配置 group 后，只会发现和连接匹配 group 的 Provider 节点</li>
 *   <li>group 默认值为 "default"，向后兼容</li>
 * </ul>
 * <p>
 * etcd Key 格式：{@code /namespace/services/{serverType}/{group}/{serverId}}
 *
 * @author zhangpeng
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ServiceInstance {

    /**
     * 默认分组名
     */
    public static final String DEFAULT_GROUP = "default";

    /**
     * 服务器ID（如 Game 的 serverId、Gateway 的 gatewayId）
     */
    private int serverId;

    /**
     * 服务类型（proto 枚举，GAME / GATEWAY / CHAT / ...）
     * <p>
     * etcd key 与 JSON 序列化使用小写枚举短名（如 "game"），见 {@link ServerTypes}。
     */
    private ServerType serverType;

    /**
     * gRPC Server 监听地址
     */
    private String host;

    /**
     * gRPC Server 监听端口
     */
    private int port;

    /**
     * 服务分组（对标 Dubbo group，用于环境隔离/灰度发布）
     * <p>
     * 典型值："default"、"gray"、"canary"、"dev"、"test"、"prod"
     */
    @Builder.Default
    private String group = DEFAULT_GROUP;

    /**
     * 扩展元数据（预留，用于 version、weight、tags 等未来扩展）
     * <p>
     * 常用 key：
     * <ul>
     *   <li>{@code version} —— 接口版本（如 "1.0.0"）</li>
     *   <li>{@code weight} —— 节点权重（如 "100"）</li>
     *   <li>{@code tags} —— 标签（如 "zone-a,high-priority"）</li>
     * </ul>
     */
    @Builder.Default
    private Map<String, String> metadata = new HashMap<>();

    /**
     * 生成 etcd 存储的 Key
     * <p>
     * 格式：/namespace/services/{serverType}/{group}/{serverId}
     * <p>
     * group 维度使得 etcd 前缀 Watch 天然支持分组过滤：
     * <ul>
     *   <li>Watch {@code /playmore/services/game/default/} → 只感知 default 分组的 game 节点</li>
     *   <li>Watch {@code /playmore/services/game/gray/} → 只感知 gray 分组的 game 节点</li>
     * </ul>
     *
     * @param namespace 命名空间前缀（如 "/playmore"）
     * @return etcd Key 路径
     */
    public String toEtcdKey(String namespace) {
        String g = (group == null || group.isBlank()) ? DEFAULT_GROUP : group;
        return namespace + "/services/" + ServerTypes.toEtcdName(serverType) + "/" + g + "/" + serverId;
    }

    /**
     * 序列化为 JSON（存储到 etcd 的 Value）
     * <p>
     * 包含完整节点身份、group 和 metadata 字段。
     */
    public String toJson() {
        return new JsonObject()
                .put("serverId", serverId)
                .put("serverType", ServerTypes.toEtcdName(serverType))
                .put("host", host)
                .put("port", port)
                .put("group", NodeKey.normalizeGroup(group))
                .put("metadata", metadata == null ? Map.of() : metadata)
                .encode();
    }

    /**
     * 从 etcd JSON 值反序列化完整节点信息。
     */
    public static ServiceInstance fromJson(String json) {
        JsonObject value = new JsonObject(json);
        JsonObject metadataValue = value.getJsonObject("metadata", new JsonObject());
        Map<String, String> metadata = new HashMap<>();
        metadataValue.forEach(entry -> metadata.put(entry.getKey(), String.valueOf(entry.getValue())));
        return ServiceInstance.builder()
                .serverId(value.getInteger("serverId"))
                .serverType(ServerTypes.fromConfig(value.getString("serverType")))
                .host(value.getString("host"))
                .port(value.getInteger("port"))
                .group(NodeKey.normalizeGroup(value.getString("group")))
                .metadata(metadata)
                .build();
    }

    /**
     * 注册前校验并规范化完整节点身份与扩展属性。
     */
    public void validateAndNormalize() {
        if (serverId < 0) {
            throw new IllegalArgumentException("serverId 不能小于 0: " + serverId);
        }
        if (serverType == null || serverType == ServerType.SERVER_TYPE_UNSPECIFIED
                || serverType == ServerType.UNRECOGNIZED) {
            throw new IllegalArgumentException("必须指定有效 serverType: " + serverType);
        }
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("host 不能为空");
        }
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("port 超出有效范围: " + port);
        }
        group = NodeKey.normalizeGroup(group);
        metadata = metadata == null ? new HashMap<>() : new HashMap<>(metadata);
    }

    /**
     * 获取不可变的 metadata 视图
     */
    public Map<String, String> getMetadataView() {
        return metadata != null ? Collections.unmodifiableMap(metadata) : Collections.emptyMap();
    }

    @Override
    public String toString() {
        String g = (group != null && !DEFAULT_GROUP.equals(group)) ? "[" + group + "]" : "";
        String type = (serverType == null) ? "?" : ServerTypes.toEtcdName(serverType);
        return type + g + "-" + serverId + "@" + host + ":" + port;
    }
}
