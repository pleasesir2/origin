package org.playmore.codegen;

import org.playmore.codegen.RpcDslParser.*;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.stream.Collectors;

/**
 * RPC 传输层代码生成器
 * <p>
 * 读取 {@code playmore.rpc} DSL 文件，自动生成：
 * <ul>
 *   <li>{@code transport.proto} — gRPC 消息 + service 定义</li>
 *   <li>{@code *Provider.java} — Provider 分发骨架（仅 dispatch≠none；none 由业务手写 {@code Rpc*ServiceProvider} 实现契约接口）</li>
 *   <li>{@code *Sink.java} — 业务分发接口（Provider 骨架构造注入，业务在所属模块实现并 Guice 绑定）</li>
 * </ul>
 * <p>
 * 契约接口（{@code RpcXxxService}）由 {@link RpcVertxStubGenerator} 按 playmore.rpc 自持生成
 * （4.5 降级后 vertx-grpc protoc 插件已退役，产物随仓库提交），
 * 不再生成任何类型别名接口（旧 gen.grpc 别名包与 GrpcServiceAliasGenerator 已退役）。
 * <p>
 * 由 {@code generate.bat} 调用。
 *
 * @author AUTO-GENERATED INFRASTRUCTURE
 */
public class RpcCodeGenerator {

    /** 生成文件头部标注 */
    private static final String GENERATED_HEADER =
            "// ⚠️ 自动生成代码 — 禁止手动修改！\n" +
            "// 源文件: playmore.rpc\n" +
            "// 生成器: RpcCodeGenerator\n";

    /** Provider 实现类的包名 */
    private static final String PROVIDER_PACKAGE = "org.playmore.common.transport.grpc.provider";

    /** 业务 Sink 接口的包名（Provider 分发层契约，业务实现并 Guice 绑定） */
    private static final String SINK_PACKAGE = "org.playmore.common.transport.grpc.sink";

    /**
     * 产物落盘位置的 DSL option 名与默认值（模块三分后全部落在 playmore-transport）。
     * <p>
     * 再拆模块时只改 {@code playmore.rpc} 顶部的两行 option，生成器代码零改动。
     */
    private static final String OPT_PROTO_OUT = "proto_out";
    private static final String DEFAULT_PROTO_OUT = "transport/src/main/proto/transport.proto";
    private static final String OPT_JAVA_OUT_ROOT = "java_out_root";
    private static final String DEFAULT_JAVA_OUT_ROOT = "transport/src/main/java";

    /** 解析 java 源码根（DSL option 覆盖 → 默认 transport 模块） */
    private static String javaOutRoot(RpcSchema schema) {
        return schema.options().getOrDefault(OPT_JAVA_OUT_ROOT, DEFAULT_JAVA_OUT_ROOT);
    }

    /** 按包名解析输出目录 */
    private static Path packageDir(RpcSchema schema, String projectRoot, String javaPackage) {
        return Paths.get(projectRoot, javaOutRoot(schema) + "/" + javaPackage.replace('.', '/'));
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("Usage: RpcCodeGenerator <projectRoot>");
            System.exit(1);
        }

        String projectRoot = args[0];
        Path rpcFile = Paths.get(projectRoot, "common/src/main/resources/playmore.rpc");

        if (!Files.exists(rpcFile)) {
            System.out.println("[RpcGen] playmore.rpc 文件不存在，跳过: " + rpcFile);
            return;
        }

        System.out.println("[RpcGen] 解析 playmore.rpc ...");
        RpcSchema schema = RpcDslParser.parse(rpcFile);

        System.out.println("[RpcGen] 解析完成:");
        System.out.println("  - 消息: " + schema.messages().size());
        System.out.println("  - 服务: " + schema.services().size());
        System.out.println("  - Provider: " + schema.providers().size());
        System.out.println("  - Consumer: " + schema.consumers().size());

        // 1. 生成 transport.proto
        generateTransportProto(schema, projectRoot);

        // 1.5 生成 4.5 自持 RPC 绑定类（Rpc*Service / Rpc*ServiceClient /
        // Rpc*ServiceGrpcService / Rpc*ServiceGrpcClient → transport/src/main/java/.../proto/）
        RpcVertxStubGenerator.generate(schema, projectRoot);

        // 2. 生成 Provider 实现骨架
        generateProviderImpls(schema, projectRoot);

        // 2.5 生成业务 Sink 接口（Provider 分发层：骨架构造注入，业务在所属模块实现并 Guice 绑定）
        generateSinkInterfaces(schema, projectRoot);

        // 3. 生成各模块 transport-generated.conf（providers / consumers 治理配置）
        generateTransportConf(schema, projectRoot);

        // 4. 生成各模块 TransportSinkModule（Guice 绑定，消除手写 bind）
        generateSinkModules(schema, projectRoot);

        // 5. 生成接口地图 docs/rpc-catalog.md
        generateRpcCatalog(schema, projectRoot);

        System.out.println("[RpcGen] 代码生成完成!");
    }

    // ======================== 1. 生成 transport.proto ========================

    private static void generateTransportProto(RpcSchema schema, String projectRoot) throws IOException {
        StringBuilder sb = new StringBuilder();

        // 文件头
        sb.append("// ⚠️ 自动生成代码 — 禁止手动修改！\n");
        sb.append("// 源文件: playmore.rpc\n");
        sb.append("// 生成器: RpcCodeGenerator\n\n");

        sb.append("syntax = \"proto3\";\n\n");

        // package
        String protoPackage = schema.options().getOrDefault("proto_package", "playmore.transport");
        sb.append("package ").append(protoPackage).append(";\n\n");

        // imports
        for (String imp : schema.imports()) {
            sb.append("import \"").append(imp).append("\";\n");
        }
        if (!schema.imports().isEmpty()) sb.append("\n");

        // java options
        String javaPackage = schema.options().getOrDefault("java_package", "org.playmore.common.transport.proto");
        String javaOuterClass = schema.options().getOrDefault("java_outer_class", "TransportProto");
        sb.append("option java_package = \"").append(javaPackage).append("\";\n");
        sb.append("option java_outer_classname = \"").append(javaOuterClass).append("\";\n");
        sb.append("option java_multiple_files = true;\n\n");

        // 枚举定义
        if (!schema.enums().isEmpty()) {
            sb.append("// ==================== 枚举定义 ====================\n\n");
            for (EnumDef enumDef : schema.enums()) {
                appendCommentLines(sb, "", enumDef.comment());
                sb.append("enum ").append(enumDef.name()).append(" {\n");
                for (EnumValueDef value : enumDef.values()) {
                    sb.append("  ").append(value.name()).append(" = ").append(value.number()).append(";");
                    if (value.comment() != null) {
                        sb.append("  // ").append(value.comment());
                    }
                    sb.append("\n");
                }
                sb.append("}\n\n");
            }
        }

        // 消息定义
        sb.append("// ==================== 消息定义 ====================\n\n");
        for (MessageDef msg : schema.messages()) {

            // 注释（可能为多行，逐行输出）
            appendCommentLines(sb, "", msg.comment());
            sb.append("message ").append(msg.name()).append(" {\n");

            // 字段
            for (FieldDef field : msg.fields()) {
                sb.append("  ");
                if (field.repeated()) sb.append("repeated ");
                if (field.optional()) sb.append("optional ");
                sb.append(field.type()).append(" ").append(field.name()).append(" = ").append(field.number()).append(";");
                if (field.comment() != null) {
                    sb.append("  // ").append(field.comment());
                }
                sb.append("\n");
            }

            // oneof
            for (OneofDef oneof : msg.oneofs()) {
                sb.append("\n  oneof ").append(oneof.name()).append(" {\n");
                for (FieldDef field : oneof.fields()) {
                    sb.append("    ").append(field.type()).append(" ").append(field.name())
                            .append(" = ").append(field.number()).append(";");
                    if (field.comment() != null) {
                        sb.append("  // ").append(field.comment());
                    }
                    sb.append("\n");
                }
                sb.append("  }\n");
            }

            // reserved
            for (ReservedDef res : msg.reserveds()) {
                if (!res.numbers().isEmpty()) {
                    sb.append("  reserved ").append(res.numbers().stream()
                            .map(String::valueOf).collect(Collectors.joining(", "))).append(";\n");
                }
                if (!res.names().isEmpty()) {
                    sb.append("  reserved ").append(res.names().stream()
                            .map(n -> "\"" + n + "\"").collect(Collectors.joining(", "))).append(";\n");
                }
            }

            sb.append("}\n\n");
        }

        // 服务定义
        sb.append("// ==================== gRPC 服务定义 ====================\n\n");
        for (ServiceDef svc : schema.services()) {
            appendCommentLines(sb, "", svc.comment());
            sb.append("service ").append(svc.name()).append(" {\n");
            for (RpcMethodDef method : svc.methods()) {
                if (method.comment() != null && !method.comment().isEmpty()) {
                    sb.append("  // ").append(method.comment()).append("\n");
                }
                sb.append("  rpc ").append(method.name()).append("(").append(method.requestType())
                        .append(") returns (").append(method.responseType()).append(");\n");
            }
            sb.append("}\n\n");
        }

        // 写入文件
        Path protoFile = Paths.get(projectRoot,
                schema.options().getOrDefault(OPT_PROTO_OUT, DEFAULT_PROTO_OUT));
        Files.createDirectories(protoFile.getParent());
        Files.writeString(protoFile, sb.toString(), StandardCharsets.UTF_8);
        System.out.println("[RpcGen] 已生成: " + protoFile);
    }

    // ======================== 2. 生成 Provider 实现骨架 ========================

    private static void generateProviderImpls(RpcSchema schema, String projectRoot) throws IOException {
        Path outputDir = packageDir(schema, projectRoot, PROVIDER_PACKAGE);
        Files.createDirectories(outputDir);

        for (ProviderDef provider : schema.providers()) {
            ServiceDef service = findService(schema, provider.serviceName());
            if (service == null) {
                System.err.println("[RpcGen] 警告: Provider " + provider.name() + " 引用的服务 "
                        + provider.serviceName() + " 未找到，跳过");
                continue;
            }

            // 后缀词表：XxxProvider = Provider 骨架（服务端），禁止万能的 Impl 后缀
            String implClassName = provider.name() + "Provider";
            Path outputFile = outputDir.resolve(implClassName + ".java");

            // 全部 dispatch = "none"（如 Groovy / Hotfix）：不生成占位骨架。
            // 业务在 api 等模块手写 Rpc*ServiceProvider 直接实现契约接口，
            // 并由 playmore.rpc 的 provider.impl 指向它（后缀同为 Provider，见 AGENTS.md §4）。
            // 若历史上曾生成过空壳，这里顺带删除以免残留。
            if (!hasSink(service)) {
                if (Files.deleteIfExists(outputFile)) {
                    System.out.println("[RpcGen] 已删除无用占位 Provider: " + outputFile);
                } else {
                    System.out.println("[RpcGen] 跳过占位 Provider（dispatch=none，由手写 Rpc*ServiceProvider 实现）: "
                            + provider.name() + " / " + provider.module());
                }
                continue;
            }

            String aliasClassName = provider.serviceName();
            String javaPackage = schema.options().getOrDefault("java_package", "org.playmore.common.transport.proto");

            StringBuilder sb = new StringBuilder();
            sb.append(GENERATED_HEADER).append("\n");
            sb.append("package ").append(PROVIDER_PACKAGE).append(";\n\n");

            Set<String> importTypes = new LinkedHashSet<>();
            importTypes.add("io.vertx.core.Future");
            // 契约接口为 vertx-grpc 官方生成物（Future 风格，与消息类型同包）
            importTypes.add(javaPackage + "." + aliasClassName);
            importTypes.add("com.google.inject.Inject");
            importTypes.add(SINK_PACKAGE + "." + aliasClassName + "Sink");

            // 收集方法中用到的消息类型
            for (RpcMethodDef method : service.methods()) {
                importTypes.add(javaPackage + "." + method.requestType());
                importTypes.add(javaPackage + "." + method.responseType());
            }

            for (String imp : importTypes) {
                sb.append("import ").append(imp).append(";\n");
            }
            sb.append("\n");

            // 类 Javadoc
            sb.append("/**\n");
            sb.append(" * ").append(provider.serviceName()).append(" Provider 实现骨架（自动生成）\n");
            sb.append(" * <p>\n");
            sb.append(" * 纯分发骨架：构造注入业务 Sink（").append(aliasClassName)
                    .append("Sink）并逐方法委托，\n");
            sb.append(" * 不含任何业务逻辑；业务在所属模块实现 Sink 接口并以 Guice 绑定\n");
            sb.append(" * （绑定缺失时启动期即失败）。fire-and-forget 方法返回 null，\n");
            sb.append(" * 由 ProviderFutureProxyFactory 自动补 EmptyResponse。\n");
            sb.append(" * <p>\n");
            sb.append(" * 模块: ").append(provider.module()).append("\n");
            sb.append(" *\n");
            sb.append(" * @author AUTO-GENERATED by RpcCodeGenerator\n");
            sb.append(" */\n");

            sb.append("public class ").append(implClassName).append(" implements ").append(aliasClassName).append(" {\n\n");

            sb.append("    private final ").append(aliasClassName).append("Sink sink;\n\n");
            sb.append("    @Inject\n");
            sb.append("    public ").append(implClassName).append("(").append(aliasClassName)
                    .append("Sink sink) {\n");
            sb.append("        this.sink = sink;\n");
            sb.append("    }\n\n");

            // 方法实现
            for (RpcMethodDef method : service.methods()) {
                String methodName = toLowerCamelCase(method.name());
                String reqType = method.requestType();
                String respType = method.responseType();

                sb.append("    @Override\n");
                sb.append("    public Future<").append(respType).append("> ").append(methodName)
                        .append("(").append(reqType).append(" request) {\n");

                if (!"none".equals(method.dispatch())) {
                    if (method.reply()) {
                        sb.append("        return sink.").append(methodName).append("(request);\n");
                    } else {
                        sb.append("        sink.").append(methodName).append("(request);\n");
                        sb.append("        return null; // fire-and-forget：EmptyResponse 由工厂自动补包\n");
                    }
                } else {
                    // 同服务内个别方法可为 none（极少见）：仍保持空实现，避免误委托 Sink
                    sb.append("        // dispatch=none：整类由 provider.impl 指向的手写 Rpc*ServiceProvider 覆盖时不会走到这里\n");
                    sb.append("        return null;\n");
                }

                sb.append("    }\n\n");
            }

            sb.append("}\n");

            Files.writeString(outputFile, sb.toString(), StandardCharsets.UTF_8);
            System.out.println("[RpcGen] 已生成 Provider: " + outputFile);
        }
    }

    // ======================== 2.5 生成业务 Sink 接口 ========================

    /**
     * 生成业务 Sink 接口（Provider 分发层契约）
     * <p>
     * 每个「存在 dispatch != \"none\" 方法」的 service 生成一个 {@code RpcXxxServiceSink}：
     * 方法与 rpc 一一对应，{@code reply = true} 返回 {@code Future<Resp>}（业务负责回包），
     * 否则为 {@code void}（fire-and-forget，骨架返回 null 由工厂自动补包）。
     * 业务在 Provider 所在模块实现该接口并以 Guice 绑定（缺失绑定启动期即失败），
     * 取代原 {@code GrpcMessageDispatcher} 全局单例注册表。
     */
    private static void generateSinkInterfaces(RpcSchema schema, String projectRoot) throws IOException {
        String javaPackage = schema.options().getOrDefault("java_package", "org.playmore.common.transport.proto");
        for (ServiceDef service : schema.services()) {
            if (!hasSink(service)) {
                continue;
            }
            String sinkClassName = service.name() + "Sink";

            StringBuilder sb = new StringBuilder();
            sb.append(GENERATED_HEADER).append("\n");
            sb.append("package ").append(SINK_PACKAGE).append(";\n\n");

            Set<String> importTypes = new LinkedHashSet<>();
            if (service.methods().stream().anyMatch(RpcMethodDef::reply)) {
                importTypes.add("io.vertx.core.Future");
            }
            for (RpcMethodDef method : service.methods()) {
                if ("none".equals(method.dispatch())) {
                    continue;
                }
                importTypes.add(javaPackage + "." + method.requestType());
                if (method.reply()) {
                    importTypes.add(javaPackage + "." + method.responseType());
                }
            }
            for (String imp : importTypes) {
                sb.append("import ").append(imp).append(";\n");
            }
            sb.append("\n");

            sb.append("/**\n");
            sb.append(" * ").append(service.name()).append(" 业务分发接口（自动生成）\n");
            sb.append(" * <p>\n");
            sb.append(" * Provider 骨架（").append(service.name()).append("Provider）构造注入本接口并逐方法委托；\n");
            sb.append(" * 业务在 Provider 所在模块实现本接口，并在 {@code playmore.rpc} 的\n");
            sb.append(" * {@code provider.sink} 声明实现类 FQCN —— Guice 绑定由生成的\n");
            sb.append(" * {@code TransportSinkModule} 提供，<b>不要手写</b>\n");
            sb.append(" * {@code bind(").append(sinkClassName).append(".class).to(...)}；\n");
            sb.append(" * sink 未声明时生成期即失败。方法约定：\n");
            sb.append(" * <ul>\n");
            sb.append(" *   <li>{@code void} 方法 —— fire-and-forget，无需回包</li>\n");
            sb.append(" *   <li>{@code Future} 方法 —— 业务负责完成回包（可异步）</li>\n");
            sb.append(" * </ul>\n");
            sb.append(" *\n");
            sb.append(" * @author AUTO-GENERATED by RpcCodeGenerator\n");
            sb.append(" */\n");
            sb.append("public interface ").append(sinkClassName).append(" {\n\n");

            for (RpcMethodDef method : service.methods()) {
                if ("none".equals(method.dispatch())) {
                    continue;
                }
                String methodName = toLowerCamelCase(method.name());
                if (method.reply()) {
                    sb.append("    Future<").append(method.responseType()).append("> ")
                            .append(methodName).append("(").append(method.requestType()).append(" request);\n\n");
                } else {
                    sb.append("    void ").append(methodName).append("(")
                            .append(method.requestType()).append(" request);\n\n");
                }
            }

            sb.append("}\n");

            Path outputDir = packageDir(schema, projectRoot, SINK_PACKAGE);
            Files.createDirectories(outputDir);
            Path outputFile = outputDir.resolve(sinkClassName + ".java");
            Files.writeString(outputFile, sb.toString(), StandardCharsets.UTF_8);
            System.out.println("[RpcGen] 已生成 Sink 接口: " + outputFile);
        }
    }

    // ======================== 3. 生成 transport-generated.conf ========================

    /** 生成配置文件的头部标注（HOCON 用 # 注释） */
    private static final String GENERATED_CONF_HEADER =
            "# ⚠️ 自动生成 — 禁止手动修改！\n"
                    + "# 源文件: playmore.rpc\n"
                    + "# 生成器: RpcCodeGenerator\n"
                    + "#\n"
                    + "# 由同目录 transport.conf 通过 include \"transport-generated.conf\" 引入。\n"
                    + "# providers / consumers 采用「以名字为 key 的对象」而非数组 —— HOCON 数组无法\n"
                    + "# 按元素合并，对象则天然深合并：人工 transport.conf 里写同名 key 即可覆盖\n"
                    + "# 任意字段（方法级治理、环境化超时等），生成物无需重写。\n";

    /**
     * 生成各模块的 {@code transport-generated.conf}。
     * <p>
     * DSL 已掌握 provider（module / service / impl）与 consumer（module / service / 治理默认值）
     * 的全部信息，此处直接落成配置，消除「同一事实在 DSL 与 transport.conf 各写一遍」。
     */
    private static void generateTransportConf(RpcSchema schema, String projectRoot) throws IOException {
        // module → provider / consumer 列表（LinkedHashMap 保序，产物稳定可 diff）
        Map<String, List<ProviderDef>> providersByModule = new LinkedHashMap<>();
        Map<String, List<ConsumerDef>> consumersByModule = new LinkedHashMap<>();

        for (ProviderDef p : schema.providers()) {
            requireNonBlank(p.module(), "provider " + p.name() + " 缺少 module");
            providersByModule.computeIfAbsent(p.module(), k -> new ArrayList<>()).add(p);
        }
        for (ConsumerDef c : schema.consumers()) {
            requireNonBlank(c.module(), "consumer " + c.name() + " 缺少 module");
            consumersByModule.computeIfAbsent(c.module(), k -> new ArrayList<>()).add(c);
        }

        Set<String> modules = new LinkedHashSet<>();
        modules.addAll(providersByModule.keySet());
        modules.addAll(consumersByModule.keySet());

        for (String module : modules) {
            StringBuilder sb = new StringBuilder();
            sb.append(GENERATED_CONF_HEADER).append("\n");
            sb.append("transport {\n\n");

            // ---- providers ----
            List<ProviderDef> providers = providersByModule.getOrDefault(module, List.of());
            sb.append("  # 本节点暴露的 gRPC 服务（key = playmore.rpc 的 provider 名）\n");
            if (providers.isEmpty()) {
                sb.append("  providers {}\n\n");
            } else {
                sb.append("  providers {\n");
                for (ProviderDef p : providers) {
                    ServiceDef service = requireService(schema, p.serviceName(), "provider " + p.name());
                    sb.append("    ").append(p.name()).append(" {\n");
                    sb.append("      grpc-class = \"").append(grpcBindingClass(schema, service.name())).append("\"\n");
                    sb.append("      impl       = \"").append(resolveProviderImpl(p, service)).append("\"\n");
                    sb.append("    }\n");
                }
                sb.append("  }\n\n");
            }

            // ---- consumers ----
            List<ConsumerDef> consumers = consumersByModule.getOrDefault(module, List.of());
            sb.append("  # 本节点作为 gRPC Client 调用的接口（key = 目标 service 名）\n");
            sb.append("  # 方法级治理覆盖请写在人工 transport.conf 的同名 key 下\n");
            if (consumers.isEmpty()) {
                sb.append("  consumers {}\n");
            } else {
                sb.append("  consumers {\n");
                for (ConsumerDef c : consumers) {
                    ServiceDef service = requireService(schema, c.serviceName(), "consumer " + c.name());
                    List<String> targets = c.providers();
                    if (targets.isEmpty()) {
                        throw new IllegalStateException("[RpcGen] consumer " + c.name() + " 的 providers 不能为空");
                    }
                    sb.append("    ").append(service.name()).append(" {\n");
                    sb.append("      grpc-class   = \"").append(grpcOuterClass(schema, service.name())).append("\"\n");
                    sb.append("      providers    = [")
                            .append(targets.stream().map(t -> "\"" + t + "\"").collect(Collectors.joining(", ")))
                            .append("]\n");
                    sb.append("      group        = \"").append(c.group()).append("\"\n");
                    sb.append("      load-balance = \"").append(c.loadBalance()).append("\"\n");
                    sb.append("      cluster      = \"").append(c.cluster()).append("\"\n");
                    sb.append("      timeout      = ").append(c.timeout()).append("\n");
                    sb.append("      retries      = ").append(c.retries()).append("\n");
                    sb.append("    }\n");
                }
                sb.append("  }\n");
            }

            sb.append("}\n");

            Path outputFile = Paths.get(projectRoot, module + "/src/main/resources/transport-generated.conf");
            Files.createDirectories(outputFile.getParent());
            Files.writeString(outputFile, sb.toString(), StandardCharsets.UTF_8);
            System.out.println("[RpcGen] 已生成传输配置: " + outputFile);
        }
    }

    // ======================== 4. 生成 Guice Sink 绑定 Module ========================

    /**
     * 生成各模块的 {@code TransportSinkModule}（Guice 绑定 {@code XxxSink → XxxSinkImpl}）。
     * <p>
     * 绑定关系来自 DSL 的 {@code provider.sink}，缺失时在<b>生成期</b>报错，
     * 早于原先的启动期 Guice 绑定缺失，也消除了业务 Module 里的手写 {@code bind}。
     */
    private static void generateSinkModules(RpcSchema schema, String projectRoot) throws IOException {
        Map<String, List<ProviderDef>> sinkProvidersByModule = new LinkedHashMap<>();

        for (ProviderDef p : schema.providers()) {
            ServiceDef service = requireService(schema, p.serviceName(), "provider " + p.name());
            if (!hasSink(service)) {
                continue;
            }
            if (p.sink().isBlank()) {
                throw new IllegalStateException("[RpcGen] provider " + p.name() + " 的 service "
                        + service.name() + " 存在 dispatch != none 的方法，必须声明 sink = \"...\"（业务实现类 FQCN）");
            }
            sinkProvidersByModule.computeIfAbsent(p.module(), k -> new ArrayList<>()).add(p);
        }

        for (Map.Entry<String, List<ProviderDef>> e : sinkProvidersByModule.entrySet()) {
            String module = e.getKey();
            List<ProviderDef> providers = e.getValue();
            String javaPackage = "org.playmore." + module + ".module";

            StringBuilder sb = new StringBuilder();
            sb.append(GENERATED_HEADER).append("\n");
            sb.append("package ").append(javaPackage).append(";\n\n");

            Set<String> importTypes = new LinkedHashSet<>();
            importTypes.add("com.google.inject.AbstractModule");
            importTypes.add("com.google.inject.Singleton");
            for (ProviderDef p : providers) {
                importTypes.add(SINK_PACKAGE + "." + p.serviceName() + "Sink");
                importTypes.add(p.sink());
            }
            for (String imp : importTypes) {
                sb.append("import ").append(imp).append(";\n");
            }
            sb.append("\n");

            sb.append("/**\n");
            sb.append(" * ").append(module).append(" 模块的 gRPC Sink 绑定（自动生成）\n");
            sb.append(" * <p>\n");
            sb.append(" * 绑定关系来自 {@code playmore.rpc} 的 {@code provider.sink} 声明：\n");
            sb.append(" * Provider 骨架构造注入 Sink 接口，此处把接口绑到业务实现类。\n");
            sb.append(" * 在业务 Module 中 {@code install(new TransportSinkModule())} 即可，\n");
            sb.append(" * 不要手写 {@code bind(XxxSink.class).to(...)}。\n");
            sb.append(" *\n");
            sb.append(" * @author AUTO-GENERATED by RpcCodeGenerator\n");
            sb.append(" */\n");
            sb.append("public final class TransportSinkModule extends AbstractModule {\n\n");
            sb.append("    @Override\n");
            sb.append("    protected void configure() {\n");
            for (ProviderDef p : providers) {
                sb.append("        bind(").append(p.serviceName()).append("Sink.class).to(")
                        .append(simpleName(p.sink())).append(".class).in(Singleton.class);\n");
            }
            sb.append("    }\n");
            sb.append("}\n");

            Path outputFile = Paths.get(projectRoot,
                    module + "/src/main/java/" + javaPackage.replace('.', '/') + "/TransportSinkModule.java");
            Files.createDirectories(outputFile.getParent());
            Files.writeString(outputFile, sb.toString(), StandardCharsets.UTF_8);
            System.out.println("[RpcGen] 已生成 Guice 绑定: " + outputFile);
        }
    }

    // ======================== 5. 生成接口地图 rpc-catalog.md ========================

    /**
     * 生成 {@code docs/rpc-catalog.md}：跨进程 RPC 的全量接口地图。
     * <p>
     * 与 {@code docs/protocol-catalog.json}（客户端 cmdId 账本）形成对照：
     * 一份看客户端协议，一份看跨进程 RPC。
     */
    private static void generateRpcCatalog(RpcSchema schema, String projectRoot) throws IOException {
        StringBuilder sb = new StringBuilder();
        sb.append("<!-- ⚠️ 自动生成 — 禁止手动修改！源文件: playmore.rpc / 生成器: RpcCodeGenerator -->\n\n");
        sb.append("# 跨进程 RPC 接口地图\n\n");
        sb.append("> 本文件由 `generate.bat` 从 `playmore.rpc` 生成，是**跨进程 gRPC** 的唯一索引。\n");
        sb.append("> 客户端协议（cmdId）见 `docs/protocol-catalog.json`；进程内 Actor 消息见 `AGENTS.md §1`。\n\n");

        int methodCount = schema.services().stream().mapToInt(s -> s.methods().size()).sum();
        sb.append("统计：**").append(schema.services().size()).append(" 个 service / ")
                .append(methodCount).append(" 个方法 / ")
                .append(schema.providers().size()).append(" 个 Provider / ")
                .append(schema.consumers().size()).append(" 个 Consumer**\n\n");

        // ---- 方法表 ----
        sb.append("## 方法一览\n\n");
        sb.append("| Service | 方法 | 请求 → 响应 | dispatch | reply | Provider 模块:端口 | Sink / 实现 |\n");
        sb.append("|---|---|---|---|---|---|---|\n");
        for (ServiceDef service : schema.services()) {
            List<ProviderDef> owners = schema.providers().stream()
                    .filter(p -> p.serviceName().equals(service.name()))
                    .toList();
            String deployment = owners.isEmpty() ? "—" : owners.stream()
                    .map(p -> p.module() + ":" + p.port())
                    .collect(Collectors.joining(" / "));
            String impls = owners.isEmpty() ? "—" : owners.stream()
                    .map(p -> simpleName(hasSink(service) ? p.sink() : resolveProviderImpl(p, service)))
                    .distinct()
                    .collect(Collectors.joining(" / "));
            for (RpcMethodDef m : service.methods()) {
                sb.append("| `").append(service.name()).append("` | `").append(m.name()).append("` | `")
                        .append(m.requestType()).append(" → ").append(m.responseType()).append("` | `")
                        .append(m.dispatch().isEmpty() ? "—" : m.dispatch()).append("` | ")
                        .append(m.reply()).append(" | ").append(deployment).append(" | `")
                        .append(impls).append("` |\n");
            }
        }
        sb.append("\n");

        // ---- Consumer 治理表 ----
        sb.append("## Consumer 治理默认值\n\n");
        sb.append("> 方法级覆盖写在各模块人工维护的 `transport.conf`（HOCON 深合并），不在本表。\n\n");
        sb.append("| 调用方模块 | 目标 Service | Provider serverType | group | 负载均衡 | 容错 | 超时(ms) | 重试 |\n");
        sb.append("|---|---|---|---|---|---|---|---|\n");
        for (ConsumerDef c : schema.consumers()) {
            sb.append("| ").append(c.module()).append(" | `").append(c.serviceName()).append("` | ")
                    .append(String.join(", ", c.providers())).append(" | ").append(c.group()).append(" | ")
                    .append(c.loadBalance()).append(" | ").append(c.cluster()).append(" | ")
                    .append(c.timeout()).append(" | ").append(c.retries()).append(" |\n");
        }
        sb.append("\n");

        // ---- 业务开发者需要认识的名字 ----
        sb.append("## 每个 Service 的三个名字\n\n");
        sb.append("> 业务代码只允许引用这三类；`*ServiceService` / `*GrpcService` / `*GrpcClient` 是底层绑定，禁止直接引用（`GrpcBindingArchTest` 上锁）。\n\n");
        sb.append("| Service | 契约（调用签名来源） | 我要实现的 | 我要调用的 |\n");
        sb.append("|---|---|---|---|\n");
        for (ServiceDef service : schema.services()) {
            sb.append("| `").append(service.name()).append("` | `").append(service.name()).append("` | ")
                    .append(hasSink(service) ? "`" + service.name() + "Sink`" : "（手写 Provider 实现）")
                    .append(" | `").append(service.name()).append("Client` |\n");
        }
        sb.append("\n");

        // ---- IDE 类层次阅读指南 ----
        sb.append("## IDE 里那一串类是什么（层次阅读指南）\n\n");
        sb.append("在 IDE 里打开任一契约接口（如 `RpcHotfixService`）的「类型层次」，会看到一串类。\n");
        sb.append("它们由 `RpcVertxStubGenerator` 从 `playmore.rpc` 自持生成（4.5 降级后 vertx-grpc protoc 插件已退役），\n");
        sb.append("位于 `transport/src/main/java/org/playmore/common/transport/proto/` 并随仓库提交\n");
        sb.append("（**手动生成物：改 playmore.rpc 后跑 generate.bat 更新，构建期不重新生成**），分为两条互不交叉的支路：\n\n");
        sb.append("```\n");
        sb.append("RpcHotfixService                          ← 契约接口（业务 implements 它）\n");
        sb.append("├── RpcHotfixServiceClient                ← 【调用侧入口】业务注入它\n");
        sb.append("└── RpcHotfixServiceProvider              ← 【服务端实现】生成骨架或手写，api/业务模块\n");
        sb.append("RpcHotfixServiceGrpcClient                ← ServiceMethod 常量载体（consumer 的 grpc-class 指它；\n");
        sb.append("                                            框架只反射读常量，从不实例化）\n");
        sb.append("RpcHotfixServiceGrpcService               ← 服务端绑定类（provider 的 grpc-class 指它）\n");
        sb.append("```\n\n");
        sb.append("| 你要做什么 | 用哪个类 | 所在位置 |\n");
        sb.append("|---|---|---|\n");
        sb.append("| 实现 RPC 服务 | `XxxSink` 实现类（`dispatch=none` 时手写 `Rpc*ServiceProvider` 直接 implements 契约） | 业务模块 / `api/rpc/provider` |\n");
        sb.append("| 调用 RPC 服务 | `@Inject` 注入 `XxxClient`（运行时实为 JDK 动态代理，`toString` 显示 `RpcVertxClientProxy[...]`） | 任意业务模块 |\n");
        sb.append("| 其余 2 个类 | 不需要碰；在业务代码里 import 会被 `GrpcBindingArchTest` 拦下 | `transport/src/main/java/.../proto` |\n\n");
        sb.append("> Provider 实现与契约接口之间**没有继承关系**：绑定靠 `playmore.rpc` 的 `provider.impl` 声明 +\n");
        sb.append("> 启动期 `ProviderFutureProxyFactory` 反射校验（`XxxGrpcService` 砍后缀得契约接口，`isInstance` 校验，绑错启动即崩）。\n");
        sb.append("> 手写实现只需 `implements XxxService`，**不要** `extends` 任何生成类。\n\n");

        sb.append("## 新增一个 RPC 接口（2 步）\n\n");
        sb.append("1. 改 `common/src/main/resources/playmore.rpc`（`message` / `rpc` / `provider` / `consumer`），跑 `generate.bat`\n");
        sb.append("2. 写 `XxxSink` 实现类（`dispatch = none` 时写 `Rpc*ServiceProvider` 实现类）\n\n");
        sb.append("其余产物（`transport.proto` / `*Provider` / `*Sink` / `transport-generated.conf` / ");
        sb.append("`TransportSinkModule` / 本文件）全部自动生成。\n");

        Path outputFile = Paths.get(projectRoot, "docs/rpc-catalog.md");
        Files.createDirectories(outputFile.getParent());
        Files.writeString(outputFile, sb.toString(), StandardCharsets.UTF_8);
        System.out.println("[RpcGen] 已生成接口地图: " + outputFile);
    }

    // ======================== 工具方法 ========================

    /** service 是否存在需要业务 Sink 分发的方法（dispatch != none） */
    private static boolean hasSink(ServiceDef service) {
        return service.methods().stream().anyMatch(m -> !"none".equals(m.dispatch()));
    }

    /**
     * 解析 Provider 端实现类 FQCN。
     * <p>
     * DSL 显式声明优先；否则用生成的骨架（仅 dispatch != none 才有骨架）。
     * 全 {@code dispatch=none} 且未声明 {@code impl} 时生成期报错。
     */
    private static String resolveProviderImpl(ProviderDef provider, ServiceDef service) {
        if (!provider.impl().isBlank()) {
            return provider.impl();
        }
        if (hasSink(service)) {
            return PROVIDER_PACKAGE + "." + provider.name() + "Provider";
        }
        throw new IllegalStateException("[RpcGen] provider " + provider.name() + " 的 service "
                + service.name() + " 全部方法 dispatch=none（无生成骨架），必须显式声明 impl = \"...\"");
    }

    /** 服务端绑定类（Provider 侧 grpc-class，RpcVertxStubGenerator 自持产物） */
    private static String grpcBindingClass(RpcSchema schema, String serviceName) {
        return protoJavaPackage(schema) + "." + serviceName + "GrpcService";
    }

    /**
     * Consumer 侧 {@code grpc-class}：指向 {@code ServiceMethod} 常量载体（{@code XxxGrpcClient}，
     * RpcVertxStubGenerator 自持产物）。
     * <p>
     * 框架按命名约定从它推导 {@code XxxClient} 契约接口并创建治理代理。
     */
    private static String grpcOuterClass(RpcSchema schema, String serviceName) {
        return protoJavaPackage(schema) + "." + serviceName + "GrpcClient";
    }

    private static String protoJavaPackage(RpcSchema schema) {
        return schema.options().getOrDefault("java_package", "org.playmore.common.transport.proto");
    }

    /** 取 FQCN 的简单类名 */
    private static String simpleName(String fqcn) {
        int idx = fqcn.lastIndexOf('.');
        return idx < 0 ? fqcn : fqcn.substring(idx + 1);
    }

    private static void requireNonBlank(String value, String message) {
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("[RpcGen] " + message);
        }
    }

    private static ServiceDef requireService(RpcSchema schema, String serviceName, String owner) {
        ServiceDef service = findService(schema, serviceName);
        if (service == null) {
            throw new IllegalStateException("[RpcGen] " + owner + " 引用的 service 不存在: " + serviceName);
        }
        return service;
    }

    /**
     * 按行输出注释（支持多行注释，逐行补 // 前缀）
     */
    private static void appendCommentLines(StringBuilder sb, String indent, String comment) {
        if (comment == null || comment.isEmpty()) return;
        for (String cl : comment.split("\n")) {
            sb.append(indent).append("//").append(cl.isEmpty() ? "" : " " + cl).append("\n");
        }
    }

    /**
     * 根据服务名查找 ServiceDef
     */
    private static ServiceDef findService(RpcSchema schema, String serviceName) {
        return schema.services().stream()
                .filter(s -> s.name().equals(serviceName))
                .findFirst()
                .orElse(null);
    }

    /**
     * PascalCase → lowerCamelCase
     */
    private static String toLowerCamelCase(String name) {
        if (name == null || name.isEmpty()) return name;
        return Character.toLowerCase(name.charAt(0)) + name.substring(1);
    }
}
