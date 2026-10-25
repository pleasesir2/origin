package org.playmore.codegen;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * playmore.rpc DSL 解析器
 * <p>
 * 解析 {@code playmore.rpc} 文件，提取消息定义、服务定义、Provider/Consumer 配置。
 * 产出结构化的 {@link RpcSchema}，供 {@link RpcCodeGenerator} 消费。
 *
 * @author AUTO-GENERATED INFRASTRUCTURE
 */
public class RpcDslParser {

    // ======================== 数据模型 ========================

    /** 整个 .rpc 文件的解析结果 */
    public record RpcSchema(
            Map<String, String> options,
            List<String> imports,
            List<MessageDef> messages,
            List<EnumDef> enums,
            List<ServiceDef> services,
            List<ProviderDef> providers,
            List<ConsumerDef> consumers
    ) {}

    /** 枚举定义（值：名称 → 编号） */
    public record EnumDef(
            String name,
            String comment,
            List<EnumValueDef> values
    ) {}

    /** 枚举值定义 */
    public record EnumValueDef(
            String name,
            int number,
            String comment
    ) {}

    /** 消息定义 */
    public record MessageDef(
            String name,
            String comment,
            boolean deprecated,
            List<FieldDef> fields,
            List<OneofDef> oneofs,
            List<ReservedDef> reserveds
    ) {}

    /** 字段定义 */
    public record FieldDef(
            String type,
            String name,
            int number,
            String comment,
            boolean repeated,
            boolean optional
    ) {}

    /** oneof 定义 */
    public record OneofDef(
            String name,
            List<FieldDef> fields
    ) {}

    /** reserved 定义 */
    public record ReservedDef(
            List<Integer> numbers,
            List<String> names
    ) {}

    /** 服务定义 */
    public record ServiceDef(
            String name,
            String comment,
            List<RpcMethodDef> methods
    ) {}

    /** RPC 方法定义 */
    public record RpcMethodDef(
            String name,
            String requestType,
            String responseType,
            String comment,
            Map<String, String> options
    ) {
        public String dispatch() { return options.getOrDefault("dispatch", ""); }
        public boolean reply() { return "true".equals(options.get("reply")); }
    }

    /** Provider 定义 */
    public record ProviderDef(
            String name,
            String serviceName,
            Map<String, String> options
    ) {
        public String module() { return options.getOrDefault("module", ""); }
        public int port() { return Integer.parseInt(options.getOrDefault("port", "0")); }

        /**
         * Provider 端实现类 FQCN（{@code transport-generated.conf} 的 {@code impl}）。
         * <p>
         * 留空表示"用生成的 Provider 骨架"，由生成器按包名约定推导；
         * {@code dispatch=none} 的 service 无骨架，必须在 DSL 显式声明手写实现类。
         */
        public String impl() { return options.getOrDefault("impl", ""); }

        /**
         * 业务 Sink 实现类 FQCN（生成 Guice 绑定 {@code bind(XxxSink.class).to(impl)} 用）。
         * <p>
         * 仅 {@code dispatch != none} 的 service 需要；缺失时生成期报错（早于启动期）。
         */
        public String sink() { return options.getOrDefault("sink", ""); }
    }

    /** Consumer 定义 */
    public record ConsumerDef(
            String name,
            String serviceName,
            Map<String, String> options,
            Map<String, Map<String, String>> methodOverrides
    ) {
        public String module() { return options.getOrDefault("module", ""); }

        /**
         * Provider serverType 列表（接口 1:N）。DSL 写逗号分隔字符串
         * （{@code providers = "game, chat";}），避免在 DSL 里引入 JSON 数组语法。
         */
        public List<String> providers() {
            String raw = options.getOrDefault("providers", "");
            if (raw.isBlank()) {
                return List.of();
            }
            List<String> result = new ArrayList<>();
            for (String part : raw.split(",")) {
                String v = part.trim();
                if (!v.isEmpty()) {
                    result.add(v);
                }
            }
            return result;
        }

        public String group() { return options.getOrDefault("group", "default"); }
        public String loadBalance() { return options.getOrDefault("load-balance", "round_robin"); }
        public String cluster() { return options.getOrDefault("cluster", "failfast"); }
        public int timeout() { return Integer.parseInt(options.getOrDefault("timeout", "5000")); }
        public int retries() { return Integer.parseInt(options.getOrDefault("retries", "2")); }
    }

    // ======================== 解析入口 ========================

    /**
     * 解析 playmore.rpc 文件
     *
     * @param rpcFile .rpc 文件路径
     * @return 解析后的 RpcSchema
     */
    public static RpcSchema parse(Path rpcFile) throws IOException {
        String content = Files.readString(rpcFile, StandardCharsets.UTF_8);
        return parse(content);
    }

    /**
     * 解析 DSL 文本内容
     */
    public static RpcSchema parse(String content) {
        // 移除行注释（保留字符串内的 //）
        List<String> lines = content.lines().toList();
        List<String> cleanLines = new ArrayList<>();
        for (String line : lines) {
            String trimmed = line.trim();
            // 跳过纯注释行但保留注释内容用于提取 comment
            cleanLines.add(line);
        }

        Map<String, String> options = new LinkedHashMap<>();
        List<String> imports = new ArrayList<>();
        List<MessageDef> messages = new ArrayList<>();
        List<EnumDef> enums = new ArrayList<>();
        List<ServiceDef> services = new ArrayList<>();
        List<ProviderDef> providers = new ArrayList<>();
        List<ConsumerDef> consumers = new ArrayList<>();

        int i = 0;
        String pendingComment = null;
        boolean pendingDeprecated = false;

        while (i < cleanLines.size()) {
            String line = cleanLines.get(i).trim();

            // 空行
            if (line.isEmpty()) {
                // 空行重置 pending comment（除非紧跟下一个注释）
                pendingComment = null;
                pendingDeprecated = false;
                i++;
                continue;
            }

            // 行注释 → 收集为 pending comment（连续多行注释累积保留）
            if (line.startsWith("//")) {
                String commentText = line.substring(2).trim();
                if (commentText.startsWith("@deprecated")) {
                    pendingDeprecated = true;
                }
                pendingComment = pendingComment == null ? commentText : pendingComment + "\n" + commentText;
                i++;
                continue;
            }

            // option 语句
            if (line.startsWith("option ")) {
                parseOption(line, options);
                pendingComment = null;
                pendingDeprecated = false;
                i++;
                continue;
            }

            // import 语句
            if (line.startsWith("import ")) {
                parseImport(line, imports);
                pendingComment = null;
                pendingDeprecated = false;
                i++;
                continue;
            }

            // message 块
            if (line.startsWith("message ")) {
                int[] endIdx = new int[]{i};
                MessageDef msg = parseMessage(cleanLines, endIdx, pendingComment, pendingDeprecated);
                messages.add(msg);
                i = endIdx[0] + 1;
                pendingComment = null;
                pendingDeprecated = false;
                continue;
            }

            // enum 块
            if (line.startsWith("enum ")) {
                int[] endIdx = new int[]{i};
                EnumDef enumDef = parseEnum(cleanLines, endIdx, pendingComment);
                enums.add(enumDef);
                i = endIdx[0] + 1;
                pendingComment = null;
                pendingDeprecated = false;
                continue;
            }

            // service 块
            if (line.startsWith("service ")) {
                int[] endIdx = new int[]{i};
                ServiceDef svc = parseService(cleanLines, endIdx, pendingComment);
                services.add(svc);
                i = endIdx[0] + 1;
                pendingComment = null;
                pendingDeprecated = false;
                continue;
            }

            // provider 块
            if (line.startsWith("provider ")) {
                int[] endIdx = new int[]{i};
                ProviderDef prov = parseProvider(cleanLines, endIdx);
                providers.add(prov);
                i = endIdx[0] + 1;
                pendingComment = null;
                pendingDeprecated = false;
                continue;
            }

            // consumer 块
            if (line.startsWith("consumer ")) {
                int[] endIdx = new int[]{i};
                ConsumerDef cons = parseConsumer(cleanLines, endIdx);
                consumers.add(cons);
                i = endIdx[0] + 1;
                pendingComment = null;
                pendingDeprecated = false;
                continue;
            }

            // 其他行跳过
            i++;
        }

        return new RpcSchema(options, imports, messages, enums, services, providers, consumers);
    }

    /**
     * 解析 enum 块（枚举值格式：NAME = number;  // 可选注释）
     */
    private static EnumDef parseEnum(List<String> lines, int[] idx, String comment) {
        String header = lines.get(idx[0]).trim();
        Pattern p = Pattern.compile("enum\\s+(\\w+)\\s*\\{");
        Matcher m = p.matcher(header);
        if (!m.find()) throw new RuntimeException("无法解析 enum 头: " + header);
        String name = m.group(1);

        List<EnumValueDef> values = new ArrayList<>();
        String valueComment = null;
        int i = idx[0] + 1;

        while (i < lines.size()) {
            String line = lines.get(i).trim();
            if (line.startsWith("}")) { idx[0] = i; return new EnumDef(name, comment, values); }
            if (line.isEmpty()) { i++; continue; }
            if (line.startsWith("//")) {
                valueComment = line.substring(2).trim();
                i++;
                continue;
            }

            // NAME = number;  // 行尾注释
            String inlineComment = null;
            int commentIdx = line.indexOf("//");
            if (commentIdx >= 0) {
                inlineComment = line.substring(commentIdx + 2).trim();
                line = line.substring(0, commentIdx).trim();
            }
            Pattern vp = Pattern.compile("(\\w+)\\s*=\\s*(\\d+)\\s*;");
            Matcher vm = vp.matcher(line);
            if (vm.find()) {
                String finalComment = valueComment != null ? valueComment : inlineComment;
                values.add(new EnumValueDef(vm.group(1), Integer.parseInt(vm.group(2)), finalComment));
            }
            valueComment = null;
            i++;
        }

        idx[0] = i - 1;
        return new EnumDef(name, comment, values);
    }

    // ======================== 解析子方法 ========================

    private static void parseOption(String line, Map<String, String> options) {
        // option key = "value";  或  option key = value;
        Pattern p = Pattern.compile("option\\s+(\\w+)\\s*=\\s*\"?([^\";\n]+)\"?\\s*;");
        Matcher m = p.matcher(line);
        if (m.find()) {
            options.put(m.group(1), m.group(2).trim());
        }
    }

    private static void parseImport(String line, List<String> imports) {
        // import "xxx/yyy.proto";
        Pattern p = Pattern.compile("import\\s+\"([^\"]+)\"\\s*;");
        Matcher m = p.matcher(line);
        if (m.find()) {
            imports.add(m.group(1));
        }
    }

    /**
     * 解析 message 块
     */
    private static MessageDef parseMessage(List<String> lines, int[] idx, String comment, boolean deprecated) {
        String header = lines.get(idx[0]).trim();
        // message Name {
        Pattern p = Pattern.compile("message\\s+(\\w+)\\s*\\{");
        Matcher m = p.matcher(header);
        if (!m.find()) throw new RuntimeException("无法解析 message 头: " + header);
        String name = m.group(1);

        List<FieldDef> fields = new ArrayList<>();
        List<OneofDef> oneofs = new ArrayList<>();
        List<ReservedDef> reserveds = new ArrayList<>();
        String fieldComment = null;

        int i = idx[0] + 1;
        int braceDepth = 1;

        while (i < lines.size() && braceDepth > 0) {
            String line = lines.get(i).trim();

            if (line.isEmpty()) { i++; continue; }

            if (line.startsWith("//")) {
                fieldComment = line.substring(2).trim();
                i++;
                continue;
            }

            // oneof 块（自平衡：parseOneof 连同闭合 '}' 一起消费，不参与 braceDepth 计数；
            // 必须先于通用括号计数拦截，否则 oneof 的 '{' 会使 braceDepth 多计 1，
            // 导致消息闭合 '}' 无法将深度归零 —— 解析会吞掉后续全部定义）
            if (line.startsWith("oneof ")) {
                int[] oneofEnd = new int[]{i};
                OneofDef oneof = parseOneof(lines, oneofEnd);
                oneofs.add(oneof);
                i = oneofEnd[0] + 1;
                fieldComment = null;
                continue;
            }

            if (line.contains("{")) braceDepth++;
            if (line.contains("}")) braceDepth--;

            if (braceDepth <= 0) { i++; break; }

            // reserved 语句
            if (line.startsWith("reserved ")) {
                ReservedDef res = parseReserved(line);
                reserveds.add(res);
                i++;
                fieldComment = null;
                continue;
            }

            // 普通字段
            FieldDef field = parseField(line, fieldComment);
            if (field != null) {
                fields.add(field);
            }
            fieldComment = null;
            i++;
        }

        idx[0] = i - 1;
        return new MessageDef(name, comment, deprecated, fields, oneofs, reserveds);
    }

    /**
     * 解析 oneof 块
     */
    private static OneofDef parseOneof(List<String> lines, int[] idx) {
        String header = lines.get(idx[0]).trim();
        Pattern p = Pattern.compile("oneof\\s+(\\w+)\\s*\\{");
        Matcher m = p.matcher(header);
        if (!m.find()) throw new RuntimeException("无法解析 oneof 头: " + header);
        String name = m.group(1);

        List<FieldDef> fields = new ArrayList<>();
        String fieldComment = null;
        int i = idx[0] + 1;

        while (i < lines.size()) {
            String line = lines.get(i).trim();
            if (line.startsWith("}")) { idx[0] = i; return new OneofDef(name, fields); }
            if (line.isEmpty()) { i++; continue; }
            if (line.startsWith("//")) {
                fieldComment = line.substring(2).trim();
                i++;
                continue;
            }
            FieldDef field = parseField(line, fieldComment);
            if (field != null) fields.add(field);
            fieldComment = null;
            i++;
        }

        idx[0] = i - 1;
        return new OneofDef(name, fields);
    }

    /**
     * 解析字段行
     */
    private static FieldDef parseField(String line, String comment) {
        // 提取行尾注释
        String inlineComment = null;
        int commentIdx = line.indexOf("//");
        if (commentIdx >= 0) {
            inlineComment = line.substring(commentIdx + 2).trim();
            line = line.substring(0, commentIdx).trim();
        }
        String finalComment = comment != null ? comment : inlineComment;

        // repeated/optional type name = number;
        Pattern p = Pattern.compile("(?:(repeated|optional)\\s+)?(\\S+)\\s+(\\w+)\\s*=\\s*(\\d+)\\s*;");
        Matcher m = p.matcher(line);
        if (m.find()) {
            boolean repeated = "repeated".equals(m.group(1));
            boolean optional = "optional".equals(m.group(1));
            String type = m.group(2);
            String name = m.group(3);
            int number = Integer.parseInt(m.group(4));
            return new FieldDef(type, name, number, finalComment, repeated, optional);
        }
        return null;
    }

    /**
     * 解析 reserved 语句
     */
    private static ReservedDef parseReserved(String line) {
        List<Integer> numbers = new ArrayList<>();
        List<String> names = new ArrayList<>();

        // 先剥掉行尾注释（如 reserved 9;  // trace_id 已迁移到 gRPC Metadata），
        // 否则注释文本会使数字解析失败，reserved 号被静默丢弃
        int commentIdx = line.indexOf("//");
        if (commentIdx >= 0) {
            line = line.substring(0, commentIdx).trim();
        }

        // reserved 9;  或  reserved "trace_id";  或  reserved 100, 101;
        String content = line.replaceFirst("reserved\\s+", "").replaceAll(";\\s*$", "").trim();
        for (String part : content.split(",")) {
            part = part.trim();
            if (part.startsWith("\"") && part.endsWith("\"")) {
                names.add(part.substring(1, part.length() - 1));
            } else {
                try { numbers.add(Integer.parseInt(part)); } catch (NumberFormatException ignored) {}
            }
        }
        return new ReservedDef(numbers, names);
    }

    /**
     * 解析 service 块
     */
    private static ServiceDef parseService(List<String> lines, int[] idx, String comment) {
        String header = lines.get(idx[0]).trim();
        Pattern p = Pattern.compile("service\\s+(\\w+)\\s*\\{");
        Matcher m = p.matcher(header);
        if (!m.find()) throw new RuntimeException("无法解析 service 头: " + header);
        String name = m.group(1);

        List<RpcMethodDef> methods = new ArrayList<>();
        String methodComment = null;
        int i = idx[0] + 1;

        while (i < lines.size()) {
            String line = lines.get(i).trim();
            if (line.startsWith("}")) { idx[0] = i; return new ServiceDef(name, comment, methods); }
            if (line.isEmpty()) { i++; continue; }
            if (line.startsWith("//")) {
                methodComment = line.substring(2).trim();
                i++;
                continue;
            }

            if (line.startsWith("rpc ")) {
                int[] methodEnd = new int[]{i};
                RpcMethodDef method = parseRpcMethod(lines, methodEnd, methodComment);
                methods.add(method);
                i = methodEnd[0] + 1;
                methodComment = null;
                continue;
            }

            i++;
        }

        idx[0] = i - 1;
        return new ServiceDef(name, comment, methods);
    }

    /**
     * 解析 rpc 方法（可能带 { options } 块）
     */
    private static RpcMethodDef parseRpcMethod(List<String> lines, int[] idx, String comment) {
        String line = lines.get(idx[0]).trim();

        // rpc Name(Req) returns (Resp) { ... }  或  rpc Name(Req) returns (Resp);
        Pattern p = Pattern.compile("rpc\\s+(\\w+)\\s*\\(\\s*(\\w+)\\s*\\)\\s*returns\\s*\\(\\s*(\\w+)\\s*\\)\\s*(.*)");
        Matcher m = p.matcher(line);
        if (!m.find()) throw new RuntimeException("无法解析 rpc 方法: " + line);

        String name = m.group(1);
        String reqType = m.group(2);
        String respType = m.group(3);
        String rest = m.group(4).trim();

        Map<String, String> options = new LinkedHashMap<>();

        // 单行 { key = "value"; key2 = value2; }
        if (rest.startsWith("{") && rest.endsWith("}")) {
            parseInlineOptions(rest.substring(1, rest.length() - 1), options);
        }
        // 多行 { ... }
        else if (rest.startsWith("{")) {
            parseInlineOptions(rest.substring(1), options);
            int i = idx[0] + 1;
            while (i < lines.size()) {
                String optLine = lines.get(i).trim();
                if (optLine.startsWith("}")) { idx[0] = i; break; }
                parseInlineOptions(optLine, options);
                i++;
            }
        }
        // 无选项块（分号结尾）
        // idx[0] 不变

        return new RpcMethodDef(name, reqType, respType, comment, options);
    }

    /**
     * 解析 provider 块
     */
    private static ProviderDef parseProvider(List<String> lines, int[] idx) {
        String header = lines.get(idx[0]).trim();
        // provider Name : ServiceName {
        Pattern p = Pattern.compile("provider\\s+(\\w+)\\s*:\\s*(\\w+)\\s*\\{");
        Matcher m = p.matcher(header);
        if (!m.find()) throw new RuntimeException("无法解析 provider 头: " + header);

        String name = m.group(1);
        String serviceName = m.group(2);
        Map<String, String> options = new LinkedHashMap<>();

        int i = idx[0] + 1;
        while (i < lines.size()) {
            String line = lines.get(i).trim();
            if (line.startsWith("}")) { idx[0] = i; return new ProviderDef(name, serviceName, options); }
            if (line.isEmpty() || line.startsWith("//")) { i++; continue; }
            parseInlineOptions(line, options);
            i++;
        }

        idx[0] = i - 1;
        return new ProviderDef(name, serviceName, options);
    }

    /**
     * 解析 consumer 块（含嵌套 methods 块）
     */
    private static ConsumerDef parseConsumer(List<String> lines, int[] idx) {
        String header = lines.get(idx[0]).trim();
        // consumer Name : ServiceName {
        Pattern p = Pattern.compile("consumer\\s+(\\w+)\\s*:\\s*(\\w+)\\s*\\{");
        Matcher m = p.matcher(header);
        if (!m.find()) throw new RuntimeException("无法解析 consumer 头: " + header);

        String name = m.group(1);
        String serviceName = m.group(2);
        Map<String, String> options = new LinkedHashMap<>();
        Map<String, Map<String, String>> methodOverrides = new LinkedHashMap<>();

        int i = idx[0] + 1;
        int depth = 1;

        while (i < lines.size() && depth > 0) {
            String line = lines.get(i).trim();

            if (line.isEmpty() || line.startsWith("//")) { i++; continue; }

            // methods 块
            if (line.startsWith("methods") && line.contains("{")) {
                i++;
                while (i < lines.size()) {
                    String mLine = lines.get(i).trim();
                    if (mLine.startsWith("}")) { i++; break; }
                    if (mLine.isEmpty() || mLine.startsWith("//")) { i++; continue; }

                    // MethodName { key = value; key2 = value2; }
                    Pattern mp = Pattern.compile("(\\w+)\\s*\\{(.*)\\}");
                    Matcher mm = mp.matcher(mLine);
                    if (mm.find()) {
                        String methodName = mm.group(1);
                        Map<String, String> methodOpts = new LinkedHashMap<>();
                        parseInlineOptions(mm.group(2), methodOpts);
                        methodOverrides.put(methodName, methodOpts);
                    }
                    i++;
                }
                continue;
            }

            if (line.startsWith("}")) { depth--; i++; continue; }

            parseInlineOptions(line, options);
            i++;
        }

        idx[0] = i - 1;
        return new ConsumerDef(name, serviceName, options, methodOverrides);
    }

    /**
     * 解析内联选项（key = "value"; 或 key = value;）
     * <p>
     * key 允许连字符，以便直接沿用治理配置的 kebab-case 命名（{@code load-balance}）。
     */
    private static void parseInlineOptions(String text, Map<String, String> options) {
        // 支持多个选项在同一行，分号分隔
        Pattern p = Pattern.compile("([\\w-]+)\\s*=\\s*\"?([^\";\n]+?)\"?\\s*;");
        Matcher m = p.matcher(text);
        while (m.find()) {
            options.put(m.group(1), m.group(2).trim());
        }
    }
}
