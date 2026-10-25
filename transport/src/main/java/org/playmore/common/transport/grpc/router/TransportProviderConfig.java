package org.playmore.common.transport.grpc.router;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import com.typesafe.config.Config;
import org.playmore.common.config.AppConfig;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 传输层 Provider（gRPC Server 端）配置加载器
 * <p>
 * 从各模块的 application.conf 中读取 {@code transport.providers} 配置段。
 * 该段为 <b>以 provider 名为 key 的对象</b>（不是数组），由
 * {@code transport-generated.conf} 自 {@code playmore.rpc} 生成：
 * <pre>
 * # game/transport-generated.conf（生成物）
 * transport {
 *   providers {
 *     RpcGameService {
 *       grpc-class = "org.playmore.common.transport.proto.RpcGameServiceGrpcService"
 *       impl       = "org.playmore.common.transport.grpc.provider.RpcGameServiceProvider"
 *     }
 *   }
 * }
 * </pre>
 * <p>
 * <b>为何用对象而非数组</b>：HOCON 数组不能按元素合并，人工 {@code transport.conf}
 * 一旦重写 {@code providers} 就会整段覆盖生成物；对象则天然深合并 —— 人工文件只需
 * 写同名 key 即可覆盖个别字段（如临时把 impl 指向调试实现）。
 * <p>
 * {@code grpc-class}：vertx-grpc 官方生成的服务端绑定类（{@code *GrpcService}，含 {@code all()} 与服务描述）<br>
 * {@code impl}：实现了契约接口的类（Provider 骨架或手写 {@code Rpc*ServiceProvider}，不写回包代码）<br>
 * 框架通过 {@code ProviderFutureProxyFactory} 对其包装，自动完成回包与 trace 提取。
 *
 * @author zhangpeng
 */
public final class TransportProviderConfig {

    private static final Logger log = LogManager.getLogger(TransportProviderConfig.class);


    private static final String PROVIDERS_PATH = "transport.providers";

    private TransportProviderConfig() {
    }

    /**
     * Provider 配置项（不可变数据类）
     *
     * @param name          provider 名（配置 key，来自 playmore.rpc 的 provider 声明）
     * @param grpcClassName proto 生成的服务端绑定类全限定名（如 "...RpcGameServiceGrpcService"）
     * @param implName      契约接口实现类全限定名
     */
    public record ProviderEntry(String name, String grpcClassName, String implName) {
        @Override
        public String toString() {
            return name + ": " + grpcClassName + " → " + implName;
        }
    }

    /**
     * 从当前模块的 application.conf 加载 Provider 配置
     * <p>
     * 读取 {@code transport.providers} 对象。每个模块只声明自己作为 gRPC Server 暴露的服务。
     * key 按字典序遍历，保证注册顺序与日志输出稳定可比对。
     *
     * @return Provider 配置列表（不可变）
     */
    public static List<ProviderEntry> load() {
        if (!AppConfig.hasPath(PROVIDERS_PATH)) {
            log.info("未找到 Provider 配置: {}", PROVIDERS_PATH);
            return Collections.emptyList();
        }

        Config providersCfg = AppConfig.getSubConfig(PROVIDERS_PATH);
        List<String> names = new ArrayList<>(providersCfg.root().keySet());
        Collections.sort(names);

        List<ProviderEntry> entries = new ArrayList<>(names.size());
        for (String name : names) {
            Config cfg = providersCfg.getConfig(name);
            String grpcClassName = cfg.getString("grpc-class");
            String implName = cfg.getString("impl");
            entries.add(new ProviderEntry(name, grpcClassName, implName));
        }

        String serverType = AppConfig.getString("transport.server-type", "unknown");
        log.info("加载 Provider 配置完成, serverType={}, 服务数={}, 详情: {}", serverType, entries.size(), entries);

        return Collections.unmodifiableList(entries);
    }
}
