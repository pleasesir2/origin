package org.playmore.codegen;

import org.playmore.codegen.RpcDslParser.RpcMethodDef;
import org.playmore.codegen.RpcDslParser.RpcSchema;
import org.playmore.codegen.RpcDslParser.ServiceDef;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Vert.x 4.5 RPC 绑定类自持生成器（替代退役的 vertx-grpc protoc 插件）。
 * <p>
 * 4.5 降级背景：vertx-grpc-protoc-plugin2 的产物是 5.x 形态
 * （{@code grpc.server.Service} / {@code StatusException} / {@code WireFormat}），
 * 在 4.5 下无法编译。本生成器从 {@code playmore.rpc} 的解析结果（{@link RpcSchema}）
 * 直接生成与 5.x 插件<b>同名同形</b>的产物，框架反射/直连消费点零改动：
 * <ul>
 *   <li>{@code RpcXxxService} — 契约接口（{@code Future<Resp> method(Req)}，双版本兼容形态）</li>
 *   <li>{@code RpcXxxServiceClient} — 调用侧契约（继承契约接口，业务注入入口）</li>
 *   <li>{@code RpcXxxServiceGrpcService} — 服务端 {@code ServiceMethod} 常量载体
 *       （{@code ServiceMethod.server(...)}，{@code ServiceMethod<Req, Resp>} 正向）；
 *       附 {@code SERVICE_NAME} / {@code SERVICE_DESCRIPTOR} / {@code all()}</li>
 *   <li>{@code RpcXxxServiceGrpcClient} — 客户端 {@code ServiceMethod} 常量载体
 *       （{@code ServiceMethod.client(...)}，4.5 客户端常量泛型为
 *       {@code ServiceMethod<Resp, Req>} 翻转形态，与 {@code GrpcClient.request} 的
 *       翻转签名精确咬合）</li>
 *   <li>{@code RpcXxxServiceClientProxy} — 调用侧静态代理（implements
 *       {@code RpcXxxServiceClient}，方法体只做类型化胶水：route_meta 描述符常量 +
 *       {@code RpcCallRuntime.invoke} 直调；治理逻辑只在 RpcCallRuntime 一处，
 *       doc/静态生成任务 D1 方案 A，替代已退役的 JDK 动态代理）</li>
 * </ul>
 * <p>
 * 产物落盘到 {@code transport/src/main/java/org/playmore/common/transport/proto/} 并随仓库提交
 * （「手动生成物」：只经 {@code generate.bat} 触发，构建期不再重新生成；
 * {@code ArchUnit} 有同名类防撞断言，与 protoc 消息产物天然隔离——消息在
 * {@code target/generated-sources}，绑定类在 {@code src/main/java}）。
 * <p>
 * 防漂移：每次生成后清理本目录下「曾经生成、现已不在 DSL 中」的
 * {@code Rpc*Service.java / Rpc*ServiceClient.java / Rpc*ServiceGrpcService.java /
 * Rpc*ServiceGrpcClient.java / Rpc*ServiceClientProxy.java}。
 *
 * @author playmore
 */
final class RpcVertxStubGenerator {

    /** 生成文件头部标注 */
    private static final String GENERATED_HEADER =
            "// ⚠️ 自动生成代码 — 禁止手动修改！\n" +
            "// 源文件: playmore.rpc\n" +
            "// 生成器: RpcVertxStubGenerator（替代 vertx-grpc protoc 插件，4.5 自持产物）\n";

    /** 可清理的生成物后缀（仅这 5 类，避免误伤） */
    private static final List<String> MANAGED_SUFFIXES = List.of(
            "Service.java", "ServiceClient.java", "ServiceGrpcService.java", "ServiceGrpcClient.java",
            "ServiceClientProxy.java");

    private RpcVertxStubGenerator() {
    }

    /**
     * 生成全部服务的 4 类绑定产物。
     *
     * @param schema      playmore.rpc 解析结果
     * @param projectRoot 工程根目录
     */
    static void generate(RpcSchema schema, String projectRoot) throws IOException {
        String javaPackage = schema.options().getOrDefault("java_package", "org.playmore.common.transport.proto");
        String protoPackage = schema.options().getOrDefault("proto_package", "playmore.transport");
        String outerClass = schema.options().getOrDefault("java_outer_class", "TransportProto");
        String javaOutRoot = schema.options().getOrDefault("java_out_root", "transport/src/main/java");
        Path outputDir = Paths.get(projectRoot, javaOutRoot, javaPackage.replace('.', '/'));
        Files.createDirectories(outputDir);

        Set<String> expected = new LinkedHashSet<>();
        for (ServiceDef service : schema.services()) {
            write(outputDir.resolve(service.name() + ".java"),
                    contractSource(javaPackage, service));
            write(outputDir.resolve(service.name() + "Client.java"),
                    clientContractSource(javaPackage, service));
            write(outputDir.resolve(service.name() + "GrpcService.java"),
                    grpcServiceSource(javaPackage, protoPackage, outerClass, service));
            write(outputDir.resolve(service.name() + "GrpcClient.java"),
                    grpcClientSource(javaPackage, protoPackage, service));
            write(outputDir.resolve(service.name() + "ClientProxy.java"),
                    clientProxySource(javaPackage, service));
            expected.add(service.name() + ".java");
            expected.add(service.name() + "Client.java");
            expected.add(service.name() + "GrpcService.java");
            expected.add(service.name() + "GrpcClient.java");
            expected.add(service.name() + "ClientProxy.java");
        }

        cleanupStale(outputDir, expected);
        System.out.println("[RpcGen] 已生成 4.5 自持绑定类: " + schema.services().size()
                + " 个 service × 5 产物 → " + outputDir);
    }

    // ======================== 模板：契约接口 ========================

    /**
     * {@code RpcXxxService}：契约接口，与 5.x 插件产物同形
     * （{@code io.vertx.core.Future} 方法签名在 4.5 / 5.x 均成立，是双版本兼容的唯一形态）。
     */
    private static String contractSource(String javaPackage, ServiceDef service) {
        StringBuilder sb = new StringBuilder();
        sb.append(GENERATED_HEADER).append('\n');
        sb.append("package ").append(javaPackage).append(";\n\n");
        sb.append("import io.vertx.core.Future;\n\n");
        sb.append("/**\n");
        sb.append(" * <p>Contract definition ").append(service.name()).append(" service.</p>\n");
        sb.append(" */\n");
        sb.append("public interface ").append(service.name()).append(" {\n\n");
        for (RpcMethodDef method : service.methods()) {
            sb.append("  Future<").append(fq(javaPackage, method.responseType())).append("> ")
                    .append(lowerCamel(method.name())).append('(')
                    .append(fq(javaPackage, method.requestType())).append(" request);\n\n");
        }
        sb.append("}\n");
        return sb.toString();
    }

    /**
     * {@code RpcXxxServiceClient}：调用侧契约（业务注入入口；方法继承自契约接口）。
     */
    private static String clientContractSource(String javaPackage, ServiceDef service) {
        StringBuilder sb = new StringBuilder();
        sb.append(GENERATED_HEADER).append('\n');
        sb.append("package ").append(javaPackage).append(";\n\n");
        sb.append("/**\n");
        sb.append(" * <p>A client for invoking the ").append(service.name()).append(" gRPC service.</p>\n");
        sb.append(" * <p>方法签名继承自 {@link ").append(service.name()).append("}；\n");
        sb.append(" * 业务 {@code @Inject} 注入本接口，运行时实为生成的 {@code ").append(service.name())
                .append("ClientProxy} 静态代理。</p>\n");
        sb.append(" */\n");
        sb.append("public interface ").append(service.name()).append("Client extends ")
                .append(service.name()).append(" {\n");
        sb.append("}\n");
        return sb.toString();
    }

    // ======================== 模板：调用侧静态代理（*ClientProxy） ========================

    /**
     * {@code RpcXxxServiceClientProxy}：调用侧静态代理（doc/静态生成任务 D1 方案 A）。
     * <p>
     * 方法体只做类型化胶水：每方法一个 {@code ROUTE_META_<ReqType>} 静态描述符常量
     * （按请求类型去重）+ 一个 {@code RpcMethodHandle} 字段（方法身份 + 治理快照缓存槽，
     * doc/refactor/55 §7）+ {@code RpcCallRuntime.invoke} 直调。治理逻辑（路由/容错/
     * 广播/fan-out/trace/健康）只在 {@code RpcCallRuntime} 一处，模板改版不碰语义。
     * <p>
     * 生成代码编译不过 = 运行时 API 破坏契约，编译期即暴露（优于运行期反射失败）。
     */
    private static String clientProxySource(String javaPackage, ServiceDef service) {
        String className = service.name() + "ClientProxy";
        StringBuilder sb = new StringBuilder();
        sb.append(GENERATED_HEADER).append('\n');
        sb.append("package ").append(javaPackage).append(";\n\n");
        sb.append("import com.google.protobuf.Descriptors;\n");
        sb.append("import io.vertx.core.Future;\n\n");
        sb.append("import org.playmore.common.transport.grpc.proxy.RpcCallRuntime;\n");
        sb.append("import org.playmore.common.transport.grpc.proxy.RpcMethodHandle;\n");
        sb.append("import org.playmore.common.transport.grpc.router.ServiceRouter;\n\n");
        sb.append("import java.util.function.Supplier;\n\n");
        sb.append("/**\n");
        sb.append(" * <p>Static client proxy for the ").append(service.name())
                .append(" gRPC service (replaces the retired JDK dynamic proxy).</p>\n");
        sb.append(" * <p>方法体只做类型化胶水：每方法一个 {@link RpcMethodHandle}（方法身份 +\n");
        sb.append(" * 治理快照缓存槽，doc/refactor/55 §7）直传 {@link RpcCallRuntime}；\n");
        sb.append(" * 业务 {@code @Inject} 注入 {@code ").append(service.name())
                .append("Client} 契约接口，运行时实为本类实例。</p>\n");
        sb.append(" */\n");
        sb.append("public final class ").append(className).append(" implements ")
                .append(service.name()).append("Client {\n\n");
        sb.append("  private final RpcCallRuntime runtime;\n\n");
        // 每方法一个 final 句柄字段（构造器统一装配；构造期零 router 触达）
        for (RpcMethodDef method : service.methods()) {
            sb.append("  private final RpcMethodHandle ").append(lowerCamel(method.name()))
                    .append("Handle;\n");
        }
        sb.append('\n');
        // route_meta 描述符常量：按请求类型去重（同一请求类型多方法共享一个常量）
        Set<String> routeMetaConstants = new LinkedHashSet<>();
        for (RpcMethodDef method : service.methods()) {
            String constantName = "ROUTE_META_" + method.requestType();
            if (routeMetaConstants.add(constantName)) {
                sb.append("  private static final Descriptors.FieldDescriptor ").append(constantName)
                        .append(" =\n");
                sb.append("      ").append(fq(javaPackage, method.requestType()))
                        .append(".getDescriptor().findFieldByName(\"route_meta\");\n\n");
            }
        }
        sb.append("  public ").append(className).append("(Supplier<ServiceRouter> routerSupplier) {\n");
        sb.append("    this.runtime = new RpcCallRuntime(\"").append(service.name())
                .append("\", routerSupplier);\n");
        for (RpcMethodDef method : service.methods()) {
            sb.append("    this.").append(lowerCamel(method.name())).append("Handle = runtime.methodHandle(\"")
                    .append(lowerCamel(method.name())).append("\", ").append(service.name())
                    .append("GrpcClient.").append(method.name())
                    .append(", ROUTE_META_").append(method.requestType()).append(");\n");
        }
        sb.append("  }\n\n");
        for (RpcMethodDef method : service.methods()) {
            sb.append("  @Override\n");
            sb.append("  public Future<").append(fq(javaPackage, method.responseType())).append("> ")
                    .append(lowerCamel(method.name())).append('(')
                    .append(fq(javaPackage, method.requestType())).append(" request) {\n");
            sb.append("    return runtime.invoke(").append(lowerCamel(method.name()))
                    .append("Handle, request);\n");
            sb.append("  }\n\n");
        }
        sb.append("}\n");
        return sb.toString();
    }

    // ======================== 模板：服务端绑定（*GrpcService） ========================

    /**
     * {@code RpcXxxServiceGrpcService}：服务端 {@code ServiceMethod} 常量载体 + 类型化绑定。
     * <p>
     * 常量用 {@code ServiceMethod.server(...)}（正向 {@code ServiceMethod<Req, Resp>}，
     * 供 4.5 {@code GrpcServer.callHandler} 消费）；解码器用 {@code Req.parser()}
     * （4.5 的 {@code GrpcMessageDecoder.decoder} 收 {@code com.google.protobuf.Parser}，
     * 5.x 插件产物传 {@code Req.newBuilder()} 在 4.5 编译不过）。
     * 框架经反射读取 {@code SERVICE_NAME} / {@code SERVICE_DESCRIPTOR} / {@code all()}；
     * {@code bind(Object)}（doc/48 §5）把契约实现的直接方法引用装配成逐方法
     * {@code GrpcProviderCallRuntime} 绑定 —— 热路径零反射，
     * 响应类型为 {@code EmptyResponse} 的方法按 {@code ACK_ONLY} 契约（cast 语义），
     * 其余按 {@code REQUIRED}。
     */
    private static String grpcServiceSource(String javaPackage, String protoPackage,
                                            String outerClass, ServiceDef service) {
        String className = service.name() + "GrpcService";
        StringBuilder sb = new StringBuilder();
        sb.append(GENERATED_HEADER).append('\n');
        sb.append("package ").append(javaPackage).append(";\n\n");
        sb.append("import io.vertx.grpc.common.GrpcMessageDecoder;\n");
        sb.append("import io.vertx.grpc.common.GrpcMessageEncoder;\n");
        sb.append("import io.vertx.grpc.common.ServiceMethod;\n");
        sb.append("import io.vertx.grpc.common.ServiceName;\n\n");
        sb.append("import com.google.protobuf.Descriptors;\n\n");
        sb.append("import java.util.ArrayList;\n\n");
        sb.append("import org.playmore.common.transport.grpc.GrpcServiceBinding;\n");
        sb.append("import org.playmore.common.transport.grpc.provider.GrpcProviderCallRuntime;\n\n");
        sb.append("/**\n");
        sb.append(" * <p>Server side ServiceMethod constants of the ").append(service.name())
                .append(" gRPC service.</p>\n");
        sb.append(" * <p>4.5 自持产物：框架反射读取 {@link #SERVICE_NAME} / {@link #SERVICE_DESCRIPTOR}\n");
        sb.append(" * / {@link #all()}（启动期一次性），请求热路径经 {@link #bind(Object)}\n");
        sb.append(" * 生成的类型化方法引用直调（零反射）；业务禁止直接引用（GrpcBindingArchTest 上锁）。</p>\n");
        sb.append(" */\n");
        sb.append("public final class ").append(className).append(" {\n\n");
        sb.append("  private ").append(className).append("() {\n  }\n\n");
        sb.append("  /**\n   * ").append(service.name()).append(" service name.\n   */\n");
        sb.append("  public static final ServiceName SERVICE_NAME = ServiceName.create(\"")
                .append(protoPackage).append("\", \"").append(service.name()).append("\");\n\n");
        sb.append("  /**\n   * ").append(service.name()).append(" service descriptor.\n   */\n");
        sb.append("  public static final Descriptors.ServiceDescriptor SERVICE_DESCRIPTOR = ")
                .append(outerClass).append(".getDescriptor().findServiceByName(\"")
                .append(service.name()).append("\");\n\n");
        sb.append("  /**\n   * ").append(service.name())
                .append(" contract interface (startup-time type check target).\n   */\n");
        sb.append("  public static final Class<").append(fq(javaPackage, service.name()))
                .append("> CONTRACT_TYPE = ").append(fq(javaPackage, service.name())).append(".class;\n\n");
        List<String> constantNames = new ArrayList<>();
        for (RpcMethodDef method : service.methods()) {
            constantNames.add(method.name());
            sb.append("  /**\n   * ").append(method.name()).append(" protobuf RPC server service method.\n   */\n");
            sb.append("  public static final ServiceMethod<")
                    .append(fq(javaPackage, method.requestType())).append(", ")
                    .append(fq(javaPackage, method.responseType())).append("> ")
                    .append(method.name()).append(" = ServiceMethod.server(\n");
            sb.append("    SERVICE_NAME,\n");
            sb.append("    \"").append(method.name()).append("\",\n");
            sb.append("    GrpcMessageEncoder.encoder(),\n");
            sb.append("    GrpcMessageDecoder.decoder(")
                    .append(fq(javaPackage, method.requestType())).append(".parser()));\n\n");
        }
        sb.append("  /**\n   * @return a mutable list of the known protobuf RPC server service methods.\n   */\n");
        sb.append("  public static java.util.List<ServiceMethod<?, ?>> all() {\n");
        sb.append("    java.util.List<ServiceMethod<?, ?>> all = new ArrayList<>();\n");
        for (String name : constantNames) {
            sb.append("    all.add(").append(name).append(");\n");
        }
        sb.append("    return all;\n  }\n\n");
        sb.append("  /**\n   * Typed binding: wires the contract implementation to every method\n");
        sb.append("   * (doc/48 §5). Hot path invokes the contract via direct method references —\n");
        sb.append("   * zero reflection. Called once at startup by ProviderFutureProxyFactory.\n");
        sb.append("   */\n");
        sb.append("  public static GrpcServiceBinding bind(Object impl) {\n");
        sb.append("    ").append(fq(javaPackage, service.name()))
                .append(" service = CONTRACT_TYPE.cast(impl);\n");
        sb.append("    return new GrpcServiceBinding(\n");
        sb.append("            SERVICE_NAME,\n");
        sb.append("            SERVICE_DESCRIPTOR,\n");
        sb.append("            java.util.List.of(");
        boolean first = true;
        for (RpcMethodDef method : service.methods()) {
            if (!first) {
                sb.append(",");
            }
            first = false;
            String replyMode = "EmptyResponse".equals(method.responseType())
                    ? "ACK_ONLY" : "REQUIRED";
            sb.append("\n                    GrpcProviderCallRuntime.bind(\n");
            sb.append("                            SERVICE_NAME, ").append(method.name())
                    .append(", GrpcProviderCallRuntime.ReplyMode.").append(replyMode)
                    .append(", service::").append(lowerCamel(method.name())).append(")");
        }
        sb.append("));\n");
        sb.append("  }\n");
        sb.append("}\n");
        return sb.toString();
    }

    // ======================== 模板：客户端绑定（*GrpcClient） ========================

    /**
     * {@code RpcXxxServiceGrpcClient}：客户端 {@code ServiceMethod} 常量载体。
     * <p>
     * 4.5 的 {@code GrpcClient.request(SocketAddress, ServiceMethod<Resp, Req>)} 签名泛型翻转，
     * 配套常量必须用 {@code ServiceMethod.client(...)}（声明类型 {@code ServiceMethod<Resp, Req>}），
     * 与 {@code request} 咬合后得到正向的 {@code GrpcClientRequest<Req, Resp>}。
     * 框架只反射读取常量（consumer 的 {@code grpc-class} 指向本接口），从不实例化。
     */
    private static String grpcClientSource(String javaPackage, String protoPackage, ServiceDef service) {
        String className = service.name() + "GrpcClient";
        StringBuilder sb = new StringBuilder();
        sb.append(GENERATED_HEADER).append('\n');
        sb.append("package ").append(javaPackage).append(";\n\n");
        sb.append("import io.vertx.grpc.common.GrpcMessageDecoder;\n");
        sb.append("import io.vertx.grpc.common.GrpcMessageEncoder;\n");
        sb.append("import io.vertx.grpc.common.ServiceMethod;\n");
        sb.append("import io.vertx.grpc.common.ServiceName;\n\n");
        sb.append("/**\n");
        sb.append(" * <p>Client side ServiceMethod constants of the ").append(service.name())
                .append(" gRPC service.</p>\n");
        sb.append(" * <p>4.5 自持产物：consumer 的 grpc-class 指向本接口，框架只反射读取常量；\n");
        sb.append(" * 常量泛型为 {@code ServiceMethod<Resp, Req>} 翻转形态（与 4.5\n");
        sb.append(" * {@code GrpcClient.request} 的翻转签名配套），业务禁止直接引用。</p>\n");
        sb.append(" */\n");
        sb.append("public interface ").append(className).append(" {\n\n");
        sb.append("  /**\n   * ").append(service.name()).append(" service name.\n   */\n");
        sb.append("  ServiceName SERVICE_NAME = ServiceName.create(\"")
                .append(protoPackage).append("\", \"").append(service.name()).append("\");\n\n");
        for (RpcMethodDef method : service.methods()) {
            sb.append("  /**\n   * ").append(method.name()).append(" protobuf RPC client service method.\n   */\n");
            sb.append("  ServiceMethod<")
                    .append(fq(javaPackage, method.responseType())).append(", ")
                    .append(fq(javaPackage, method.requestType())).append("> ")
                    .append(method.name()).append(" = ServiceMethod.client(\n");
            sb.append("    SERVICE_NAME,\n");
            sb.append("    \"").append(method.name()).append("\",\n");
            sb.append("    GrpcMessageEncoder.encoder(),\n");
            sb.append("    GrpcMessageDecoder.decoder(")
                    .append(fq(javaPackage, method.responseType())).append(".parser()));\n\n");
        }
        sb.append("}\n");
        return sb.toString();
    }

    // ======================== 工具 ========================

    /** 写文件（UTF-8），内容不变时跳过以减少 IDE/构建系统抖动 */
    private static void write(Path file, String content) throws IOException {
        if (Files.exists(file) && Files.readString(file, StandardCharsets.UTF_8).equals(content)) {
            return;
        }
        Files.writeString(file, content, StandardCharsets.UTF_8);
    }

    /** 清理「曾经生成、现已不在 DSL 中」的陈旧产物（防漂移） */
    private static void cleanupStale(Path outputDir, Set<String> expected) throws IOException {
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(outputDir, "Rpc*.java")) {
            for (Path file : stream) {
                String name = file.getFileName().toString();
                if (expected.contains(name)) {
                    continue;
                }
                boolean managed = MANAGED_SUFFIXES.stream().anyMatch(name::endsWith);
                if (managed && Files.deleteIfExists(file)) {
                    System.out.println("[RpcGen] 已清理陈旧绑定类: " + file);
                }
            }
        }
    }

    /** 消息类型全限定名（与 protoc 产物同包，签名风格对齐原 5.x 插件产物） */
    private static String fq(String javaPackage, String typeName) {
        return javaPackage + "." + typeName;
    }

    /** PascalCase → lowerCamelCase */
    private static String lowerCamel(String name) {
        return Character.toLowerCase(name.charAt(0)) + name.substring(1);
    }
}
