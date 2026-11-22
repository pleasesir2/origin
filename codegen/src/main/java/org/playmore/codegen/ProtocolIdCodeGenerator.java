package org.playmore.codegen;

import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * 协议 ID（cmdId）分配与常量生成器
 * <p>
 * 扫描白名单 proto 的顶层 message，按后缀识别协议类型（{@code Rq} / {@code Rs} / {@code Ntf} /
 * {@code Sync}），比对 {@code codegen/protocol-id-registry.yml} 这本账本：命中则沿用已分配的
 * cmdId，未命中则在段区间内自增分配。产出：
 * <ul>
 *   <li>{@code codegen/protocol-id-registry.yml} — 更新后的账本（lockfile 语义，可提交、可 review）</li>
 *   <li>{@code *Cmd.java} — 每段一个 Java 常量类</li>
 *   <li>{@code ProtocolMessages.java} — cmdId → Parser / message 名 / 常量名</li>
 *   <li>{@code docs/protocol-catalog.json} — 对外契约产物</li>
 * </ul>
 * <p>
 * <b>稳定性不变量</b>：同一 message 一旦写入账本，cmdId 永不变更；message 从 proto 删除只打墓碑
 * 不回收号；重命名默认拿新号，保号必须显式走 {@code --rename old=new}。
 * <p>
 * 由 {@code generate.bat} 调用，排在 RpcCodeGenerator 之后、{@code protobuf:compile} 之前。
 *
 * 设计与规则详见 {@code docs/requirements/protocol-id-codegen.md}。
 *
 * @author AUTO-GENERATED INFRASTRUCTURE
 */
public class ProtocolIdCodeGenerator {

    // ======================== 常量 ========================

    static final String SEGMENTS_PATH = "codegen/protocol-segments.yml";
    static final String REGISTRY_PATH = "codegen/protocol-id-registry.yml";
    static final String CATALOG_PATH = "docs/protocol-catalog.json";
    /** {@code ProtocolMessages} 默认落盘路径（可被段配置的 {@code output.messagesPath} 覆盖） */
    static final String MESSAGES_PATH = "common/src/main/java/org/playmore/common/protocol/ProtocolMessages.java";
    static final String MESSAGES_PACKAGE = "org.playmore.common.protocol";

    /** 默认 Java 常量类输出根（可被 {@code output.defaultJavaRoot} 改，段可用 javaRoot 覆盖） */
    static final String DEFAULT_JAVA_ROOT = "common/src/main/java";

    /** A4：h5-client TS 协议常量输出路径（doc/refactor/44 §16-A4） */
    static final String TS_CMD_PATH = "h5-client/src/net/cmd.generated.ts";

    /** @CmdHandler 扫描根（段配置外的全局设置，用 handlerRoots 覆盖） */
    static final List<String> DEFAULT_HANDLER_ROOTS = List.of("game/src/main/java");

    /** 泛型一致性校验开关（fail|warn|off），灰度期可降级为 warn 观察一轮再转 fail */
    static final String GUARD_GENERIC_PROP = "protocolId.guard.generic";
    /** parseRq 防回潮护栏开关（fail|off） */
    static final String GUARD_PARSE_RQ_PROP = "protocolId.guard.parseRq";

    static final String KIND_RQ = "rq";
    static final String KIND_RS = "rs";
    static final String KIND_NTF = "ntf";

    private static final String GEN_HEADER =
            "// ⚠️ 自动生成代码 — 禁止手动修改！\n"
            + "// 生成器: ProtocolIdCodeGenerator\n"
            + "// 数据源: " + SEGMENTS_PATH + " + " + REGISTRY_PATH + "\n";

    // ======================== 数据模型 ========================

    /**
     * 开放上界哨兵。配置里写 {@code rqRange: [5001]} 或 {@code [5001, -1]} 即表示
     * 「从 5001 起一直往上加」，真正的天花板由更靠后的段起点 / reserved 自动封顶，
     * 不必再人手改 hi。
     */
    static final int OPEN_HI = Integer.MAX_VALUE - 8;

    /** 纳管段配置 */
    static final class Segment {
        String name;
        String cmdClass;
        /**
         * 共享契约受众：{@code client}（客户端可读）| {@code internal}（框架控制面）。
         * 写入 {@code docs/protocol-catalog.json}；缺省 {@code client}。
         */
        String audience = "client";
        String doc;
        int rqLo = -1;
        /** &lt;0 表示开放上界（见 {@link #OPEN_HI}） */
        int rqHi = -1;
        int ntfLo = -1;
        /** &lt;0 表示开放上界 */
        int ntfHi = -1;
        /**
         * 段内冻结空洞：历史子段余量、推送段占用等。
         * <p>
         * 已写入账本的旧 cmdId 不受影响；新分配永不回填这些号，游标只会越过它们继续往前。
         */
        final List<int[]> skipRanges = new ArrayList<>();
        /**
         * 分配时额外避开的区间：reserved + 更靠后段的起点走廊。
         * 由 {@link #bindAllocationFences} 在加载完所有段后填充。
         */
        final List<int[]> blockedRanges = new ArrayList<>();
        String javaRoot = DEFAULT_JAVA_ROOT;
        final List<ProtoRef> protoFiles = new ArrayList<>();
        /** 显式声明无回包的 message 全名（handler 须写 rsCmd = 0） */
        final Set<String> noReply = new LinkedHashSet<>();

        String simpleName() {
            return cmdClass.substring(cmdClass.lastIndexOf('.') + 1);
        }

        String packageName() {
            return cmdClass.substring(0, cmdClass.lastIndexOf('.'));
        }

        boolean hasRqRange() {
            return rqLo > 0;
        }

        boolean hasNtfRange() {
            return ntfLo > 0;
        }

        boolean rqOpenEnded() {
            return hasRqRange() && rqHi < 0;
        }

        boolean ntfOpenEnded() {
            return hasNtfRange() && ntfHi < 0;
        }

        int rqCeil() {
            return rqOpenEnded() ? OPEN_HI : rqHi;
        }

        int ntfCeil() {
            return ntfOpenEnded() ? OPEN_HI : ntfHi;
        }

        boolean isBlocked(int cmdId) {
            return containsRange(skipRanges, cmdId) || containsRange(blockedRanges, cmdId);
        }

        /** 区间 [lo, hi] 是否与 skip / blocked 任一相交 */
        boolean overlapsBlocked(int lo, int hi) {
            return overlapsAny(skipRanges, lo, hi) || overlapsAny(blockedRanges, lo, hi);
        }
    }

    static boolean containsRange(List<int[]> ranges, int cmdId) {
        for (int[] r : ranges) {
            if (cmdId >= r[0] && cmdId <= r[1]) {
                return true;
            }
        }
        return false;
    }

    static boolean overlapsAny(List<int[]> ranges, int lo, int hi) {
        for (int[] r : ranges) {
            if (lo <= r[1] && r[0] <= hi) {
                return true;
            }
        }
        return false;
    }

    /** 段内的一个 proto 白名单条目 */
    static final class ProtoRef {
        String path;
        /** null 表示"该文件所有后缀命中的顶层 message" */
        Set<String> include;
    }

    /** 保留段：不扫描不生成，仅登记已占用区间 */
    static final class ReservedRange {
        String name;
        int lo;
        int hi;
        String cmdClass;

        String simpleName() {
            return cmdClass == null ? null : cmdClass.substring(cmdClass.lastIndexOf('.') + 1);
        }
    }

    /** 账本条目 */
    static final class Entry {
        String message;
        int cmdId;
        String kind;
        String constant;
        String javaType;
        /** 配对 message 全名（rq ↔ rs），ntf 为 null */
        String pair;
        boolean tombstone;
        /** 以下字段不落盘，仅运行期携带 */
        String segment;
        String desc;
    }

    /** 单段账本状态 */
    static final class SegmentState {
        Integer nextRq;
        Integer nextNtf;
        /** message 全名 → 条目 */
        final Map<String, Entry> entries = new LinkedHashMap<>();
    }

    /** proto 文件的轻量解析结果 */
    static final class ProtoFile {
        String path;
        String protoPackage;
        String javaPackage;
        String javaOuterClassname;
        boolean javaMultipleFiles;
        /** 顶层 message 名（按声明顺序） */
        final List<String> messages = new ArrayList<>();
        /** message 名 → 前导注释首行 */
        final Map<String, String> comments = new HashMap<>();
    }

    /** 从 proto 里发现的一条协议消息 */
    static final class Discovered {
        String message;
        String simpleName;
        String kind;
        /** 去掉 Rq/Rs/Ntf/Sync 后缀的词干，用于 RQ/RS 配对 */
        String stem;
        String constant;
        String javaType;
        String segment;
        String desc;
        String protoPath;
        String pair;
    }

    /** 一条 @CmdHandler 标注 */
    static final class HandlerRef {
        String file;
        String rqRef;
        String rsRef;
        /** handler 基类第一个泛型实参（源码文本，如 {@code ChatSendRq}）；解析不出为 null */
        String rqGeneric;
        /** 是否继承了 BaseGatewayHandler 系基类（用于区分「无泛型需求」与「泛型解析不出」） */
        boolean extendsGatewayHandler;
        /** 源码中是否仍存在 {@code parseRq(Xxx.class)} 调用（防回潮护栏） */
        boolean parseRqCall;
    }

    /** 校验失败收集器 */
    static final class Problems {
        final List<String> errors = new ArrayList<>();
        final List<String> warnings = new ArrayList<>();

        void error(String fmt, Object... args) {
            errors.add(args.length == 0 ? fmt : String.format(fmt, args));
        }

        void warn(String fmt, Object... args) {
            warnings.add(args.length == 0 ? fmt : String.format(fmt, args));
        }
    }

    /** 一次生成的全部产物文本（相对路径 → 内容） */
    static final class Artifacts {
        final Map<String, String> files = new LinkedHashMap<>();
    }

    /**
     * 产物落盘布局（段配置顶层 {@code output} 块）。
     * <p>
     * 模块三分（core / transport / api）后，各段的 {@code *Cmd} 常量类可能分属不同 Maven 模块：
     * 段用 {@code javaRoot} 指定自己的源码根，未声明时取 {@link #defaultJavaRoot}。
     * {@link #messagesPath} 指向的 {@code ProtocolMessages} 会 import 全部段的常量类，
     * 因此必须落在能同时看见所有 {@code javaRoot} 的模块（依赖链最上层）。
     * <p>
     * 再拆模块时只改 yml，生成器代码零改动。
     */
    static final class Layout {
        String defaultJavaRoot = DEFAULT_JAVA_ROOT;
        String messagesPath = MESSAGES_PATH;
    }

    /**
     * 调用门面配置（段配置顶层 {@code facades} 块）。
     * <p>
     * 按账本某段的 rq/rs 对逐协议生成强类型客户端门面：统一封包（{@code RpcRequest + body}）、
     * 解包（{@code RpcResponse.rpc_request.body}）、错误码兜底（空体/非 0 code → Rs.code 回填）与
     * 调用方硬超时；每个协议一个 {@code RpcMethodHandle}，治理键为
     * {@code <grpcMethod小写>:<RQ 常量名>}（如 {@code call:CHAT_PUBLISH_RQ}）——
     * 通用归并通道（方法名收敛为 Call/Cast）下按协议逐条覆盖 timeout/retries 的机制。
     */
    static final class FacadeSpec {
        /** rq/rs 对来源段（必须已声明且为 rq 段） */
        String segment;
        /** 生成类全限定名（如 {@code org.playmore.game.rpc.chat.ChatRpcClient}） */
        String className;
        /** 输出源码根（项目根相对路径，如 {@code game/src/main/java}） */
        String outputRoot;
        /** gRPC 服务名（{@code RpcCallRuntime} 的 interfaceName / 治理配置键） */
        String interfaceName;
        /** 通用归并方法名（默认 Call；ServiceMethod 常量在 {@code <interfaceName>GrpcClient.<GRPC_METHOD>}） */
        String grpcMethod = "Call";
        /** 调用方硬超时毫秒（PmFuture.await 双保险，须大于 consumer 配置 timeout） */
        long timeoutMs = 1200L;

        String packageName() {
            return className.substring(0, className.lastIndexOf('.'));
        }

        String simpleName() {
            return className.substring(className.lastIndexOf('.') + 1);
        }
    }

    // ======================== 入口 ========================

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("Usage: ProtocolIdCodeGenerator <projectRoot> [--rename old=new]... [--check]");
            System.exit(1);
        }

        Path projectRoot = Paths.get(args[0]).toAbsolutePath().normalize();
        boolean checkOnly = false;
        Map<String, String> renames = new LinkedHashMap<>();
        for (int i = 1; i < args.length; i++) {
            String arg = args[i];
            if ("--check".equals(arg)) {
                checkOnly = true;
            } else if ("--rename".equals(arg)) {
                if (i + 1 >= args.length) {
                    fail("--rename 缺少参数，格式：--rename <oldMessage>=<newMessage>");
                }
                putRename(renames, args[++i]);
            } else if (arg.startsWith("--rename=")) {
                putRename(renames, arg.substring("--rename=".length()));
            } else {
                fail("未识别的参数: " + arg);
            }
        }

        try {
            run(projectRoot, renames, checkOnly);
        } catch (GenerationException e) {
            System.err.println();
            System.err.println("[ProtocolId] 生成失败:");
            for (String line : e.getMessage().split("\n")) {
                System.err.println("  " + line);
            }
            System.exit(1);
        }
    }

    private static void putRename(Map<String, String> renames, String spec) {
        int idx = spec.indexOf('=');
        if (idx <= 0 || idx == spec.length() - 1) {
            fail("--rename 参数格式错误: " + spec + "（期望 <oldMessage>=<newMessage>）");
        }
        renames.put(spec.substring(0, idx).trim(), spec.substring(idx + 1).trim());
    }

    /**
     * 执行完整流水线。
     *
     * @param projectRoot 仓库根目录
     * @param renames     显式保号重命名映射（旧 message 全名 → 新 message 全名）
     * @param checkOnly   true = 只校验不写盘（额外比对磁盘上的产物是否已过期）
     */
    static void run(Path projectRoot, Map<String, String> renames, boolean checkOnly) throws IOException {
        System.out.println("[ProtocolId] 项目根: " + projectRoot);

        // 1. Load
        List<Segment> segments = new ArrayList<>();
        List<ReservedRange> reserved = new ArrayList<>();
        List<String> handlerRoots = new ArrayList<>();
        List<FacadeSpec> facades = new ArrayList<>();
        Layout layout = new Layout();
        loadSegments(projectRoot, segments, reserved, handlerRoots, facades, layout);
        Map<String, SegmentState> registry = loadRegistry(projectRoot, segments);
        applyRenames(registry, renames);

        // 2 + 3. Parse proto & Discover
        List<Discovered> discovered = discover(projectRoot, segments);
        System.out.println("[ProtocolId] 扫描到协议消息 " + discovered.size() + " 条");

        // 4. Diff & Allocate
        Problems problems = new Problems();
        allocate(segments, registry, discovered, problems);

        // 5. Validate
        validate(projectRoot, segments, reserved, registry, handlerRoots, problems);
        report(problems);

        // 6. Emit
        Artifacts artifacts = emit(segments, registry, layout, facades);
        if (checkOnly) {
            verifyUpToDate(projectRoot, artifacts);
            System.out.println("[ProtocolId] --check 通过：校验无误且产物已是最新");
            return;
        }
        writeAll(projectRoot, artifacts);
        System.out.println("[ProtocolId] 生成完成，产物 " + artifacts.files.size() + " 个");
    }

    // ======================== 1. Load ========================

    @SuppressWarnings("unchecked")
    static void loadSegments(Path projectRoot, List<Segment> segments,
                             List<ReservedRange> reserved, List<String> handlerRoots,
                             List<FacadeSpec> facades, Layout layout) throws IOException {
        Path file = projectRoot.resolve(SEGMENTS_PATH);
        if (!Files.exists(file)) {
            fail("段配置不存在: " + SEGMENTS_PATH + "\n请参考 docs/requirements/protocol-id-codegen.md §3.3 创建");
        }
        Map<String, Object> root = loadYaml(file);

        Object rawOutput = root.get("output");
        if (rawOutput instanceof Map) {
            Map<String, Object> out = (Map<String, Object>) rawOutput;
            if (out.get("defaultJavaRoot") != null) {
                layout.defaultJavaRoot = String.valueOf(out.get("defaultJavaRoot")).trim();
            }
            if (out.get("messagesPath") != null) {
                layout.messagesPath = String.valueOf(out.get("messagesPath")).trim();
            }
        }

        Object rawHandlerRoots = root.get("handlerRoots");
        if (rawHandlerRoots instanceof List<?> list) {
            for (Object o : list) {
                handlerRoots.add(String.valueOf(o));
            }
        }
        if (handlerRoots.isEmpty()) {
            handlerRoots.addAll(DEFAULT_HANDLER_ROOTS);
        }

        Object rawSegments = root.get("segments");
        if (!(rawSegments instanceof Map)) {
            fail(SEGMENTS_PATH + " 缺少 segments 节点");
        }
        for (Map.Entry<String, Object> e : ((Map<String, Object>) rawSegments).entrySet()) {
            String name = e.getKey();
            if (!(e.getValue() instanceof Map)) {
                fail("段 " + name + " 的配置不是映射");
            }
            Map<String, Object> body = (Map<String, Object>) e.getValue();
            Segment seg = new Segment();
            seg.name = name;
            seg.cmdClass = requireString(body, "cmdClass", "段 " + name);
            if (body.get("audience") != null) {
                String audience = String.valueOf(body.get("audience")).trim();
                if (!"client".equals(audience) && !"internal".equals(audience)) {
                    fail("段 " + name + " 的 audience 必须是 client 或 internal，实际: " + audience);
                }
                seg.audience = audience;
            }
            seg.doc = body.get("doc") == null ? null : String.valueOf(body.get("doc")).trim();
            seg.javaRoot = layout.defaultJavaRoot;
            if (body.get("javaRoot") != null) {
                seg.javaRoot = String.valueOf(body.get("javaRoot")).trim();
            }
            if (seg.javaRoot.isEmpty() || seg.javaRoot.indexOf('\\') >= 0 || seg.javaRoot.endsWith("/")) {
                fail("段 " + name + " 的 javaRoot 非法（须为项目根相对路径、正斜杠、无尾斜杠）: " + seg.javaRoot);
            }
            if (!Files.isDirectory(projectRoot.resolve(seg.javaRoot))) {
                // 不 fail：生成器测试以临时目录为根，源码根尚不存在属正常。
                // 真仓库里若指错模块，--check 会因产物缺失而失败，CI 仍能兜住。
                System.out.println("[ProtocolId][WARN] 段 " + name + " 的 javaRoot 尚不存在，将新建: " + seg.javaRoot);
            }
            int[] rq = readBoundRange(body.get("rqRange"), "段 " + name + " rqRange");
            if (rq != null) {
                seg.rqLo = rq[0];
                seg.rqHi = rq[1];
                if (seg.rqLo % 2 == 0) {
                    fail("段 " + name + " 的 rqRange 下界必须为奇数（RQ 奇数 / RS = RQ + 1 约定），实际 " + seg.rqLo);
                }
            }
            int[] ntf = readBoundRange(body.get("ntfRange"), "段 " + name + " ntfRange");
            if (ntf != null) {
                seg.ntfLo = ntf[0];
                seg.ntfHi = ntf[1];
            }
            if (!seg.hasRqRange() && !seg.hasNtfRange()) {
                fail("段 " + name + " 必须至少声明 rqRange 或 ntfRange 之一");
            }
            Object rawSkips = body.get("skipRanges");
            if (rawSkips instanceof List<?> skipList) {
                for (Object o : skipList) {
                    int[] skip = readRange(o, "段 " + name + " skipRanges");
                    if (skip == null) {
                        fail("段 " + name + " 的 skipRanges 含非法元素");
                    }
                    boolean inRq = seg.hasRqRange() && skip[0] >= seg.rqLo
                            && (seg.rqOpenEnded() || skip[1] <= seg.rqHi);
                    boolean inNtf = seg.hasNtfRange() && skip[0] >= seg.ntfLo
                            && (seg.ntfOpenEnded() || skip[1] <= seg.ntfHi);
                    if (!inRq && !inNtf) {
                        fail(String.format(
                                "段 %s 的 skipRanges [%d, %d] 必须落在本段 rqRange/ntfRange 走廊内",
                                name, skip[0], skip[1]));
                    }
                    seg.skipRanges.add(skip);
                }
            }
            Object rawFiles = body.get("protoFiles");
            if (!(rawFiles instanceof List) || ((List<?>) rawFiles).isEmpty()) {
                fail("段 " + name + " 缺少 protoFiles");
            }
            for (Object o : (List<Object>) rawFiles) {
                if (!(o instanceof Map)) {
                    fail("段 " + name + " 的 protoFiles 元素不是映射");
                }
                Map<String, Object> fm = (Map<String, Object>) o;
                ProtoRef ref = new ProtoRef();
                ref.path = requireString(fm, "path", "段 " + name + " protoFiles");
                Object inc = fm.get("include");
                if (inc instanceof List<?> incList) {
                    ref.include = new LinkedHashSet<>();
                    for (Object m : incList) {
                        ref.include.add(String.valueOf(m));
                    }
                }
                seg.protoFiles.add(ref);
            }
            Object noReply = body.get("noReply");
            if (noReply instanceof List<?> nrList) {
                for (Object m : nrList) {
                    seg.noReply.add(String.valueOf(m));
                }
            }
            segments.add(seg);
        }
        if (segments.isEmpty()) {
            fail(SEGMENTS_PATH + " 的 segments 为空");
        }

        Object rawReserved = root.get("reserved");
        if (rawReserved instanceof Map) {
            for (Map.Entry<String, Object> e : ((Map<String, Object>) rawReserved).entrySet()) {
                if (!(e.getValue() instanceof Map)) {
                    fail("保留段 " + e.getKey() + " 的配置不是映射");
                }
                Map<String, Object> body = (Map<String, Object>) e.getValue();
                ReservedRange rr = new ReservedRange();
                rr.name = e.getKey();
                int[] range = readRange(body.get("range"), "保留段 " + e.getKey() + " range");
                if (range == null) {
                    fail("保留段 " + e.getKey() + " 缺少 range");
                }
                rr.lo = range[0];
                rr.hi = range[1];
                rr.cmdClass = body.get("cmdClass") == null ? null : String.valueOf(body.get("cmdClass"));
                reserved.add(rr);
            }
        }

        // 调用门面配置（按账本 rq/rs 对生成强类型客户端，见 {@link FacadeSpec}）
        Object rawFacades = root.get("facades");
        if (rawFacades instanceof List<?> facadeList) {
            for (Object o : facadeList) {
                if (!(o instanceof Map)) {
                    fail("facades 元素必须是映射（segment / className / outputRoot / interfaceName）");
                }
                Map<String, Object> fm = (Map<String, Object>) o;
                FacadeSpec spec = new FacadeSpec();
                spec.segment = requireString(fm, "segment", "facade");
                spec.className = requireString(fm, "className", "facade " + spec.segment);
                spec.outputRoot = requireString(fm, "outputRoot", "facade " + spec.segment);
                spec.interfaceName = requireString(fm, "interfaceName", "facade " + spec.segment);
                if (spec.className.indexOf('.') <= 0
                        || spec.className.endsWith(".")
                        || spec.className.contains("/")
                        || spec.className.contains("\\")) {
                    fail("facade " + spec.segment + " 的 className 必须是合法全限定名: " + spec.className);
                }
                if (spec.outputRoot.indexOf('\\') >= 0 || spec.outputRoot.endsWith("/")) {
                    fail("facade " + spec.segment + " 的 outputRoot 非法（项目根相对路径、正斜杠、无尾斜杠）: "
                            + spec.outputRoot);
                }
                if (fm.get("grpcMethod") != null) {
                    spec.grpcMethod = String.valueOf(fm.get("grpcMethod")).trim();
                }
                if (fm.get("timeoutMs") != null) {
                    Long t = readLong(fm.get("timeoutMs"));
                    if (t == null || t <= 0) {
                        fail("facade " + spec.segment + " 的 timeoutMs 必须是正整数");
                    }
                    spec.timeoutMs = t;
                }
                facades.add(spec);
            }
        }

        bindAllocationFences(segments, reserved);
        checkRangesDisjoint(segments, reserved);
    }

    /**
     * 为每段填上分配期要避开的「篱笆」：reserved + 起点更靠后的其他段走廊。
     * <p>
     * 这样 {@code rqRange: [5001]} 开放上界时，生成器会自动在下一保护区前停住，
     * 不必再人手把 hi 改成 5999、6999……
     */
    static void bindAllocationFences(List<Segment> segments, List<ReservedRange> reserved) {
        for (Segment seg : segments) {
            seg.blockedRanges.clear();
            for (ReservedRange rr : reserved) {
                seg.blockedRanges.add(new int[]{rr.lo, rr.hi});
            }
            int myStart = seg.hasRqRange() ? seg.rqLo
                    : seg.hasNtfRange() ? seg.ntfLo : Integer.MAX_VALUE;
            for (Segment other : segments) {
                if (other == seg) {
                    continue;
                }
                // 起点更靠后的段：整段走廊都是篱笆，本段游标撞上就自动跳过/停在前面
                if (other.hasRqRange() && other.rqLo > myStart) {
                    seg.blockedRanges.add(new int[]{other.rqLo, other.rqCeil()});
                }
                if (other.hasNtfRange() && other.ntfLo > myStart) {
                    seg.blockedRanges.add(new int[]{other.ntfLo, other.ntfCeil()});
                }
                // 起点更靠前但写死了上界的段：只挡住「我起点之前」的部分。
                // 不能整段封死——对方可能用 skipRanges 在自己走廊里给本段留了口袋（如 world 包住 world_ntf）。
                if (other.hasRqRange() && other.rqLo < myStart && !other.rqOpenEnded()) {
                    int blockHi = Math.min(other.rqHi, myStart - 1);
                    if (blockHi >= other.rqLo) {
                        seg.blockedRanges.add(new int[]{other.rqLo, blockHi});
                    }
                }
                if (other.hasNtfRange() && other.ntfLo < myStart && !other.ntfOpenEnded()) {
                    int blockHi = Math.min(other.ntfHi, myStart - 1);
                    if (blockHi >= other.ntfLo) {
                        seg.blockedRanges.add(new int[]{other.ntfLo, blockHi});
                    }
                }
            }
        }
    }

    /**
     * 段区间（含 reserved）两两不重叠，否则新增段会静默撞进别人的号段。
     * <p>
     * 段的 {@code skipRanges} 已从有效占用中扣除，因此 world 的 rqRange 可以包住
     * world_ntf 的区间，只要后者整段都在前者的 skipRanges 里。
     * 开放上界按「到下一 rq 段起点 / reserved 之前」的名义走廊参与重叠校验；
     * 实际分配还会自动跳过中间的 blocked 空洞继续往前。
     */
    static void checkRangesDisjoint(List<Segment> segments, List<ReservedRange> reserved) {
        List<String> labels = new ArrayList<>();
        List<int[]> ranges = new ArrayList<>();
        for (Segment seg : segments) {
            if (seg.hasRqRange()) {
                int hi = nominalCeil(seg.rqLo, seg.rqCeil(), segments, reserved, true);
                for (int[] piece : subtractSkips(seg.rqLo, hi, seg.skipRanges)) {
                    labels.add("段 " + seg.name + " rqRange");
                    ranges.add(piece);
                }
            }
            if (seg.hasNtfRange()) {
                int hi = nominalCeil(seg.ntfLo, seg.ntfCeil(), segments, reserved, false);
                for (int[] piece : subtractSkips(seg.ntfLo, hi, seg.skipRanges)) {
                    labels.add("段 " + seg.name + " ntfRange");
                    ranges.add(piece);
                }
            }
        }
        for (ReservedRange rr : reserved) {
            labels.add("保留段 " + rr.name);
            ranges.add(new int[]{rr.lo, rr.hi});
        }
        List<String> errors = new ArrayList<>();
        for (int i = 0; i < ranges.size(); i++) {
            for (int j = i + 1; j < ranges.size(); j++) {
                int[] a = ranges.get(i);
                int[] b = ranges.get(j);
                if (a[0] <= b[1] && b[0] <= a[1]) {
                    errors.add(String.format("区间重叠: %s [%d, %d] 与 %s [%d, %d]",
                            labels.get(i), a[0], a[1], labels.get(j), b[0], b[1]));
                }
            }
        }
        if (!errors.isEmpty()) {
            fail(String.join("\n", errors));
        }
    }

    /**
     * 名义天花板：闭区间用配置 hi；开放上界则截到「下一个 rq 段起点 / reserved」之前。
     * 中间的 ntf 小口袋靠 skipRanges 挖洞，不当作终点。
     */
    static int nominalCeil(int lo, int configuredHi, List<Segment> segments,
                           List<ReservedRange> reserved, boolean rqCorridor) {
        if (configuredHi < OPEN_HI) {
            return configuredHi;
        }
        int hi = OPEN_HI;
        for (Segment other : segments) {
            if (rqCorridor && other.hasRqRange() && other.rqLo > lo) {
                hi = Math.min(hi, other.rqLo - 1);
            }
        }
        for (ReservedRange rr : reserved) {
            if (rr.lo > lo) {
                hi = Math.min(hi, rr.lo - 1);
            }
        }
        return hi;
    }

    /** 从 [lo, hi] 中抠掉 skipRanges，返回剩余的连续子区间（按 lo 升序） */
    static List<int[]> subtractSkips(int lo, int hi, List<int[]> skips) {
        List<int[]> covering = new ArrayList<>();
        for (int[] skip : skips) {
            if (skip[0] <= hi && skip[1] >= lo) {
                covering.add(new int[]{Math.max(skip[0], lo), Math.min(skip[1], hi)});
            }
        }
        covering.sort(Comparator.comparingInt(a -> a[0]));
        List<int[]> result = new ArrayList<>();
        int cursor = lo;
        for (int[] skip : covering) {
            if (cursor < skip[0]) {
                result.add(new int[]{cursor, skip[0] - 1});
            }
            cursor = Math.max(cursor, skip[1] + 1);
        }
        if (cursor <= hi) {
            result.add(new int[]{cursor, hi});
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    static Map<String, SegmentState> loadRegistry(Path projectRoot, List<Segment> segments) throws IOException {
        Map<String, SegmentState> registry = new LinkedHashMap<>();
        for (Segment seg : segments) {
            registry.put(seg.name, new SegmentState());
        }

        Path file = projectRoot.resolve(REGISTRY_PATH);
        if (!Files.exists(file)) {
            System.out.println("[ProtocolId] 账本不存在，首次生成: " + REGISTRY_PATH);
            return registry;
        }
        Map<String, Object> root = loadYaml(file);
        Object rawSegments = root.get("segments");
        if (rawSegments == null) {
            return registry;
        }
        if (!(rawSegments instanceof Map)) {
            fail(REGISTRY_PATH + " 的 segments 节点不是映射");
        }
        for (Map.Entry<String, Object> e : ((Map<String, Object>) rawSegments).entrySet()) {
            String name = e.getKey();
            SegmentState state = registry.get(name);
            if (state == null) {
                fail("账本里的段 " + name + " 未在 " + SEGMENTS_PATH + " 声明。\n"
                        + "请恢复该段配置，或在确认 cmdId 不再需要保留后手工删除账本中的整个 " + name + " 段。");
            }
            if (!(e.getValue() instanceof Map)) {
                fail("账本段 " + name + " 的配置不是映射");
            }
            Map<String, Object> body = (Map<String, Object>) e.getValue();
            state.nextRq = readInt(body.get("nextRq"));
            state.nextNtf = readInt(body.get("nextNtf"));
            Object rawEntries = body.get("entries");
            if (rawEntries instanceof List<?> list) {
                for (Object o : list) {
                    if (!(o instanceof Map)) {
                        fail("账本段 " + name + " 的 entries 元素不是映射");
                    }
                    Map<String, Object> em = (Map<String, Object>) o;
                    Entry entry = new Entry();
                    entry.message = requireString(em, "message", "账本段 " + name);
                    Integer cmdId = readInt(em.get("cmdId"));
                    if (cmdId == null) {
                        fail("账本条目 " + entry.message + " 缺少 cmdId");
                    }
                    entry.cmdId = cmdId;
                    entry.kind = requireString(em, "kind", "账本条目 " + entry.message);
                    entry.constant = requireString(em, "constant", "账本条目 " + entry.message);
                    entry.javaType = requireString(em, "javaType", "账本条目 " + entry.message);
                    entry.pair = em.get("pair") == null ? null : String.valueOf(em.get("pair"));
                    entry.tombstone = Boolean.TRUE.equals(em.get("tombstone"));
                    entry.segment = name;
                    if (state.entries.put(entry.message, entry) != null) {
                        fail("账本段 " + name + " 里 message 重复: " + entry.message);
                    }
                }
            }
        }
        return registry;
    }

    /** {@code --rename old=new}：旧条目打墓碑，新条目沿用原 cmdId */
    static void applyRenames(Map<String, SegmentState> registry, Map<String, String> renames) {
        for (Map.Entry<String, String> r : renames.entrySet()) {
            String oldName = r.getKey();
            String newName = r.getValue();
            SegmentState owner = null;
            Entry oldEntry = null;
            for (SegmentState state : registry.values()) {
                Entry candidate = state.entries.get(oldName);
                if (candidate != null && !candidate.tombstone) {
                    owner = state;
                    oldEntry = candidate;
                    break;
                }
            }
            if (oldEntry == null) {
                fail("--rename 的旧 message 在账本里不存在（或已是墓碑）: " + oldName);
            }
            if (owner.entries.containsKey(newName)) {
                fail("--rename 的新 message 在账本里已存在，无法保号: " + newName);
            }
            Entry moved = new Entry();
            moved.message = newName;
            moved.cmdId = oldEntry.cmdId;
            moved.kind = oldEntry.kind;
            moved.constant = oldEntry.constant;
            moved.javaType = oldEntry.javaType;
            moved.segment = oldEntry.segment;
            owner.entries.put(newName, moved);
            oldEntry.tombstone = true;
            oldEntry.pair = null;
            System.out.printf("[ProtocolId] --rename %s → %s，沿用 cmdId %d%n", oldName, newName, moved.cmdId);
        }
    }

    // ======================== 2 + 3. Parse proto & Discover ========================

    static List<Discovered> discover(Path projectRoot, List<Segment> segments) throws IOException {
        List<Discovered> all = new ArrayList<>();
        Map<String, String> seenMessages = new HashMap<>();

        for (Segment seg : segments) {
            for (ProtoRef ref : seg.protoFiles) {
                Path protoPath = projectRoot.resolve(ref.path);
                if (!Files.exists(protoPath)) {
                    fail("白名单 proto 不存在: " + ref.path + "（段 " + seg.name + "）\n"
                            + "若该文件由上游生成器产出，请确认 ProtocolIdCodeGenerator 排在其后执行。");
                }
                ProtoFile pf = parseProto(protoPath, ref.path);

                List<String> candidates;
                if (ref.include == null) {
                    candidates = pf.messages;
                } else {
                    Set<String> missing = new LinkedHashSet<>(ref.include);
                    missing.removeAll(pf.messages);
                    if (!missing.isEmpty()) {
                        fail("段 " + seg.name + " 的 include 引用了 " + ref.path
                                + " 里不存在的顶层 message: " + missing);
                    }
                    candidates = new ArrayList<>(ref.include);
                }

                for (String simple : candidates) {
                    String kind = kindOf(simple);
                    if (kind == null) {
                        continue;
                    }
                    Discovered d = new Discovered();
                    d.simpleName = simple;
                    d.message = pf.protoPackage + "." + simple;
                    d.kind = kind;
                    d.stem = stemOf(simple, kind);
                    d.constant = screamingSnake(stripPbPrefix(simple));
                    d.javaType = pf.javaMultipleFiles
                            ? pf.javaPackage + "." + simple
                            : pf.javaPackage + "." + pf.javaOuterClassname + "." + simple;
                    d.segment = seg.name;
                    d.desc = pf.comments.get(simple);
                    d.protoPath = ref.path;

                    String prev = seenMessages.put(d.message, ref.path);
                    if (prev != null) {
                        fail("message 全名重复: " + d.message + "\n  出现在 " + prev + " 与 " + ref.path);
                    }
                    all.add(d);
                }
            }
        }

        pairUp(segments, all);
        return all;
    }

    /** 去掉后缀后 stem 相同即成对；只有 Rq 没有 Rs 时必须显式声明 noReply */
    static void pairUp(List<Segment> segments, List<Discovered> all) {
        Map<String, Segment> byName = segments.stream()
                .collect(Collectors.toMap(s -> s.name, s -> s));
        Map<String, Discovered> rqByKey = new LinkedHashMap<>();
        Map<String, Discovered> rsByKey = new LinkedHashMap<>();
        for (Discovered d : all) {
            String key = d.segment + "\u0000" + d.stem;
            if (KIND_RQ.equals(d.kind)) {
                rqByKey.put(key, d);
            } else if (KIND_RS.equals(d.kind)) {
                rsByKey.put(key, d);
            }
        }
        List<String> errors = new ArrayList<>();
        for (Map.Entry<String, Discovered> e : rqByKey.entrySet()) {
            Discovered rq = e.getValue();
            Discovered rs = rsByKey.get(e.getKey());
            Segment seg = byName.get(rq.segment);
            if (rs != null) {
                rq.pair = rs.message;
                rs.pair = rq.message;
            } else if (!seg.noReply.contains(rq.message)) {
                errors.add(String.format(
                        "%s（%s）只有 Rq 没有配对的 Rs。若确为无回包协议，请在 %s 的段 %s 下声明：%n"
                                + "    noReply:%n      - %s",
                        rq.message, rq.protoPath, SEGMENTS_PATH, rq.segment, rq.message));
            }
        }
        for (Map.Entry<String, Discovered> e : rsByKey.entrySet()) {
            if (!rqByKey.containsKey(e.getKey())) {
                Discovered rs = e.getValue();
                errors.add(String.format("%s（%s）没有配对的 Rq —— Rs 不能独立存在（它的 cmdId 固定 = RQ + 1）",
                        rs.message, rs.protoPath));
            }
        }
        if (!errors.isEmpty()) {
            fail(String.join("\n", errors));
        }
    }

    /**
     * 轻量文本扫描 proto：取 package / java 相关 option / 顶层 message 名与其前导注释首行。
     * <p>
     * 与 {@link RpcDslParser} 同风格，不引 protobuf AST：只认这几样东西，
     * 解析不出 package / java_package 时直接失败而非瞎猜。
     */
    static ProtoFile parseProto(Path file, String relPath) throws IOException {
        ProtoFile pf = new ProtoFile();
        pf.path = relPath;

        List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
        Pattern pkg = Pattern.compile("^package\\s+([\\w.]+)\\s*;");
        Pattern optJavaPackage = Pattern.compile("^option\\s+java_package\\s*=\\s*\"([^\"]+)\"\\s*;");
        Pattern optOuter = Pattern.compile("^option\\s+java_outer_classname\\s*=\\s*\"([^\"]+)\"\\s*;");
        Pattern optMultiple = Pattern.compile("^option\\s+java_multiple_files\\s*=\\s*(true|false)\\s*;");
        Pattern message = Pattern.compile("^message\\s+(\\w+)\\b");

        int depth = 0;
        boolean[] inBlockComment = {false};
        List<String> pending = new ArrayList<>();

        for (String raw : lines) {
            String[] split = splitCodeAndComment(raw, inBlockComment);
            String code = split[0].trim();
            String comment = split[1];

            if (code.isEmpty()) {
                if (comment == null) {
                    pending.clear();
                } else if (isSectionHeader(comment)) {
                    pending.clear();
                } else if (!comment.isEmpty() || !pending.isEmpty()) {
                    pending.add(comment);
                }
                continue;
            }

            if (depth == 0) {
                Matcher m = pkg.matcher(code);
                if (m.find()) {
                    pf.protoPackage = m.group(1);
                }
                m = optJavaPackage.matcher(code);
                if (m.find()) {
                    pf.javaPackage = m.group(1);
                }
                m = optOuter.matcher(code);
                if (m.find()) {
                    pf.javaOuterClassname = m.group(1);
                }
                m = optMultiple.matcher(code);
                if (m.find()) {
                    pf.javaMultipleFiles = "true".equals(m.group(1));
                }
                m = message.matcher(code);
                if (m.find()) {
                    String name = m.group(1);
                    pf.messages.add(name);
                    String desc = firstMeaningful(pending);
                    if (desc != null) {
                        pf.comments.put(name, desc);
                    }
                }
            }

            depth += count(code, '{') - count(code, '}');
            if (depth < 0) {
                depth = 0;
            }
            pending.clear();
        }

        if (pf.protoPackage == null) {
            fail("解析不出 package: " + relPath);
        }
        if (pf.javaPackage == null) {
            fail("解析不出 option java_package: " + relPath + "（Java 类型无法推导）");
        }
        if (!pf.javaMultipleFiles && pf.javaOuterClassname == null) {
            fail("解析不出 option java_outer_classname: " + relPath
                    + "（java_multiple_files 未开启时，Java 类型需要外层类名）");
        }
        return pf;
    }

    /**
     * 把一行 proto 拆成「代码部分」与「行尾 // 注释」，同时维护跨行块注释状态。
     *
     * @return {@code [code, comment]}，comment 为 null 表示本行没有 {@code //} 注释
     */
    static String[] splitCodeAndComment(String line, boolean[] inBlockComment) {
        StringBuilder code = new StringBuilder();
        String comment = null;
        boolean inString = false;
        int i = 0;
        while (i < line.length()) {
            char c = line.charAt(i);
            if (inBlockComment[0]) {
                if (c == '*' && i + 1 < line.length() && line.charAt(i + 1) == '/') {
                    inBlockComment[0] = false;
                    i += 2;
                } else {
                    i++;
                }
                continue;
            }
            if (inString) {
                if (c == '\\' && i + 1 < line.length()) {
                    code.append(c).append(line.charAt(i + 1));
                    i += 2;
                    continue;
                }
                if (c == '"') {
                    inString = false;
                }
                code.append(c);
                i++;
                continue;
            }
            if (c == '"') {
                inString = true;
                code.append(c);
                i++;
                continue;
            }
            if (c == '/' && i + 1 < line.length() && line.charAt(i + 1) == '/') {
                comment = line.substring(i + 2).trim();
                break;
            }
            if (c == '/' && i + 1 < line.length() && line.charAt(i + 1) == '*') {
                inBlockComment[0] = true;
                i += 2;
                continue;
            }
            code.append(c);
            i++;
        }
        return new String[]{code.toString(), comment};
    }

    /** {@code // ==== xxx ====} 这类分组标题不作为 message 描述 */
    static boolean isSectionHeader(String comment) {
        return comment.startsWith("==") || comment.startsWith("--");
    }

    static String firstMeaningful(List<String> pending) {
        for (String s : pending) {
            if (!s.isEmpty()) {
                return s;
            }
        }
        return null;
    }

    static String kindOf(String simpleName) {
        if (simpleName.length() > 2 && simpleName.endsWith("Rq")) {
            return KIND_RQ;
        }
        if (simpleName.length() > 2 && simpleName.endsWith("Rs")) {
            return KIND_RS;
        }
        if (simpleName.length() > 3 && simpleName.endsWith("Ntf")) {
            return KIND_NTF;
        }
        if (simpleName.length() > 4 && simpleName.endsWith("Sync")) {
            return KIND_NTF;
        }
        return null;
    }

    static String stemOf(String simpleName, String kind) {
        int cut;
        if (KIND_RQ.equals(kind) || KIND_RS.equals(kind)) {
            cut = 2;
        } else {
            cut = simpleName.endsWith("Ntf") ? 3 : 4;
        }
        return simpleName.substring(0, simpleName.length() - cut);
    }

    static String stripPbPrefix(String simpleName) {
        if (simpleName.length() > 2 && simpleName.startsWith("Pb")
                && Character.isUpperCase(simpleName.charAt(2))) {
            return simpleName.substring(2);
        }
        return simpleName;
    }

    static String screamingSnake(String s) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (i > 0 && Character.isUpperCase(c) && sb.length() > 0 && sb.charAt(sb.length() - 1) != '_') {
                char prev = s.charAt(i - 1);
                boolean boundary = !Character.isUpperCase(prev)
                        || (i + 1 < s.length() && Character.isLowerCase(s.charAt(i + 1)));
                if (boundary) {
                    sb.append('_');
                }
            }
            sb.append(Character.toUpperCase(c));
        }
        return sb.toString();
    }

    // ======================== 4. Diff & Allocate ========================

    static void allocate(List<Segment> segments, Map<String, SegmentState> registry,
                         List<Discovered> discovered, Problems problems) {
        Map<String, List<Discovered>> bySegment = new LinkedHashMap<>();
        for (Segment seg : segments) {
            bySegment.put(seg.name, new ArrayList<>());
        }
        for (Discovered d : discovered) {
            bySegment.get(d.segment).add(d);
        }

        for (Segment seg : segments) {
            SegmentState state = registry.get(seg.name);
            List<Discovered> items = bySegment.get(seg.name);

            // 游标只许前进：取 max(账本 next*, 已占用高水位+步长)，再越过 skipRanges。
            // 旧 cmdId 永不回填；历史空洞与推送段占用都不会被新协议吃掉。
            if (seg.hasRqRange()) {
                int cursor = state.nextRq == null ? seg.rqLo : state.nextRq;
                int highWater = highWaterCmdId(state, KIND_RQ, KIND_RS);
                if (highWater > 0) {
                    cursor = Math.max(cursor, highWater + 1);
                }
                int advanced = nextAvailableRq(seg, cursor, true);
                state.nextRq = advanced < 0 ? cursor : advanced;
            }
            if (seg.hasNtfRange()) {
                int cursor = state.nextNtf == null ? seg.ntfLo : state.nextNtf;
                int highWater = highWaterCmdId(state, KIND_NTF);
                if (highWater > 0) {
                    cursor = Math.max(cursor, highWater + 1);
                }
                int advanced = nextAvailableNtf(seg, cursor);
                state.nextNtf = advanced < 0 ? cursor : advanced;
            }

            // RQ 先分配（RS 跟着 RQ 落 +1），再按声明顺序分配 NTF
            for (Discovered d : items) {
                if (!KIND_RQ.equals(d.kind)) {
                    continue;
                }
                if (!seg.hasRqRange()) {
                    problems.error("%s 是 Rq，但段 %s 没有声明 rqRange", d.message, seg.name);
                    continue;
                }
                Entry rq = reuseOrAllocateRq(seg, state, d, problems);
                if (rq == null) {
                    continue;
                }
                if (d.pair != null) {
                    Discovered rsDiscovered = findByMessage(items, d.pair);
                    Entry rs = state.entries.get(d.pair);
                    if (rs == null) {
                        rs = new Entry();
                        rs.message = d.pair;
                        rs.segment = seg.name;
                        state.entries.put(rs.message, rs);
                    }
                    rs.tombstone = false;
                    rs.cmdId = rq.cmdId + 1;
                    rs.kind = KIND_RS;
                    rs.pair = rq.message;
                    if (rsDiscovered != null) {
                        rs.constant = rsDiscovered.constant;
                        rs.javaType = rsDiscovered.javaType;
                        rs.desc = rsDiscovered.desc;
                    }
                }
            }

            for (Discovered d : items) {
                if (!KIND_NTF.equals(d.kind)) {
                    continue;
                }
                if (!seg.hasNtfRange()) {
                    problems.error("%s 是 Ntf/Sync，但段 %s 没有声明 ntfRange", d.message, seg.name);
                    continue;
                }
                reuseOrAllocateNtf(seg, state, d, problems);
            }

            // proto 里已删除的 message → 打墓碑，cmdId 不回收
            Set<String> live = items.stream().map(d -> d.message).collect(Collectors.toSet());
            for (Entry entry : state.entries.values()) {
                if (!live.contains(entry.message) && !entry.tombstone) {
                    entry.tombstone = true;
                    entry.pair = null;
                    System.out.printf("[ProtocolId] 墓碑: %s（cmdId %d，proto 中已删除，号不回收）%n",
                            entry.message, entry.cmdId);
                }
            }
        }
    }

    private static Discovered findByMessage(List<Discovered> items, String message) {
        for (Discovered d : items) {
            if (d.message.equals(message)) {
                return d;
            }
        }
        return null;
    }

    private static Entry reuseOrAllocateRq(Segment seg, SegmentState state, Discovered d, Problems problems) {
        Entry entry = state.entries.get(d.message);
        boolean noReply = d.pair == null;
        if (entry == null) {
            int cmdId = nextAvailableRq(seg, state.nextRq, !noReply);
            if (cmdId < 0) {
                problems.error("段 %s 从游标 %d 起已无可用 RQ 号（撞上冻结空洞或后方保护区）。%s",
                        seg.name, state.nextRq, rangeExhaustHint(seg, true));
                return null;
            }
            entry = new Entry();
            entry.message = d.message;
            entry.cmdId = cmdId;
            entry.segment = seg.name;
            state.entries.put(entry.message, entry);
            int advanced = nextAvailableRq(seg, cmdId + 2, true);
            state.nextRq = advanced < 0 ? cmdId + 2 : advanced;
            System.out.printf("[ProtocolId] 新分配 RQ: %s = %d%s%n",
                    entry.message, cmdId, noReply ? "（noReply）" : "，RS = " + (cmdId + 1));
        } else {
            checkStable(entry, d, problems);
            entry.tombstone = false;
        }
        entry.kind = KIND_RQ;
        entry.constant = d.constant;
        entry.javaType = d.javaType;
        entry.pair = d.pair;
        entry.desc = d.desc;
        return entry;
    }

    private static void reuseOrAllocateNtf(Segment seg, SegmentState state, Discovered d, Problems problems) {
        Entry entry = state.entries.get(d.message);
        if (entry != null && entry.cmdId % 2 != 0) {
            // 一次性迁移：存量奇数 NTF 号弃用（打墓碑、号不回收），本 message 按偶数规则拿新号
            System.out.printf("[ProtocolId] 迁移: %s 的 NTF cmdId %d 为奇数，弃号打墓碑，重新分配偶数号%n",
                    entry.message, entry.cmdId);
            Entry discarded = new Entry();
            discarded.message = entry.message + "#odd-discarded";
            discarded.cmdId = entry.cmdId;
            discarded.kind = KIND_NTF;
            discarded.constant = entry.constant;
            discarded.javaType = entry.javaType;
            discarded.tombstone = true;
            discarded.segment = seg.name;
            state.entries.put(discarded.message, discarded);
            state.entries.remove(d.message);
            entry = null;
        }
        if (entry == null) {
            int cmdId = nextAvailableNtf(seg, state.nextNtf);
            if (cmdId < 0) {
                problems.error("段 %s 从游标 %d 起已无可用 NTF 号（撞上冻结空洞或后方保护区）。%s",
                        seg.name, state.nextNtf, rangeExhaustHint(seg, false));
                return;
            }
            entry = new Entry();
            entry.message = d.message;
            entry.cmdId = cmdId;
            entry.segment = seg.name;
            state.entries.put(entry.message, entry);
            int advanced = nextAvailableNtf(seg, cmdId + 1);
            state.nextNtf = advanced < 0 ? cmdId + 1 : advanced;
            System.out.printf("[ProtocolId] 新分配 NTF: %s = %d%n", entry.message, cmdId);
        } else {
            checkStable(entry, d, problems);
            entry.tombstone = false;
        }
        entry.kind = KIND_NTF;
        entry.constant = d.constant;
        entry.javaType = d.javaType;
        entry.pair = null;
        entry.desc = d.desc;
    }

    /** 用尽时的提示：开放上界一般是撞到了后方段/reserved，闭区间才需要改配置上界 */
    static String rangeExhaustHint(Segment seg, boolean rq) {
        boolean open = rq ? seg.rqOpenEnded() : seg.ntfOpenEnded();
        if (open) {
            return "开放上界段会自动停在下一保护区前；若需继续分配，请在 "
                    + SEGMENTS_PATH + " 把后方段起点后移，或新增一段走廊（不必手改本段 hi）。";
        }
        int hi = rq ? seg.rqHi : seg.ntfHi;
        return "本段写死了上界 " + hi + "；若确需扩容，把 "
                + (rq ? "rqRange" : "ntfRange") + " 改成开放形式 [lo] 即可自动往后加。";
    }

    /** 账本里指定 kind 的最大 cmdId（含墓碑——号不回收，游标必须越过它们） */
    static int highWaterCmdId(SegmentState state, String... kinds) {
        Set<String> kindSet = Set.of(kinds);
        int max = 0;
        for (Entry entry : state.entries.values()) {
            if (kindSet.contains(entry.kind) && entry.cmdId > max) {
                max = entry.cmdId;
            }
        }
        return max;
    }

    /**
     * 从 cursor 起找下一个可分配的奇数 RQ 号；needPair 时还要求 RQ+1 也不在 blocked 内。
     * 开放上界时自动越过 skip / reserved / 后方段，直到有效天花板。
     *
     * @return 可用 RQ，走廊已用尽时返回 -1
     */
    static int nextAvailableRq(Segment seg, int cursor, boolean needPair) {
        if (!seg.hasRqRange()) {
            return -1;
        }
        int ceil = seg.rqCeil();
        int cmdId = cursor % 2 == 0 ? cursor + 1 : cursor;
        int guard = 0;
        while (cmdId <= ceil && guard++ < 1_000_000) {
            int hi = needPair ? cmdId + 1 : cmdId;
            if (hi > ceil) {
                return -1;
            }
            if (!seg.overlapsBlocked(cmdId, hi)) {
                return cmdId;
            }
            int jumpTo = cmdId;
            for (int[] block : concatRanges(seg.skipRanges, seg.blockedRanges)) {
                if (cmdId <= block[1] && hi >= block[0]) {
                    jumpTo = Math.max(jumpTo, block[1] + 1);
                }
            }
            cmdId = jumpTo % 2 == 0 ? jumpTo + 1 : jumpTo;
        }
        return -1;
    }

    /**
     * 从 cursor 起找下一个不在 blocked 内的「偶数」NTF 号；用尽返回 -1。
     * <p>
     * NTF 统一偶数号约定：游标落在奇数即视为弃号直接跳过（跳出的奇数成永久空洞，
     * 与 skipRanges 空洞同等对待，永不回填）。
     */
    static int nextAvailableNtf(Segment seg, int cursor) {
        if (!seg.hasNtfRange()) {
            return -1;
        }
        int ceil = seg.ntfCeil();
        int cmdId = Math.max(cursor, seg.ntfLo);
        if (cmdId % 2 != 0) {
            cmdId++;
        }
        int guard = 0;
        while (cmdId <= ceil && guard++ < 1_000_000) {
            if (!seg.isBlocked(cmdId)) {
                return cmdId;
            }
            int jumpTo = cmdId;
            for (int[] block : concatRanges(seg.skipRanges, seg.blockedRanges)) {
                if (cmdId >= block[0] && cmdId <= block[1]) {
                    jumpTo = Math.max(jumpTo, block[1] + 1);
                }
            }
            cmdId = jumpTo % 2 == 0 ? jumpTo : jumpTo + 1;
        }
        return -1;
    }

    static List<int[]> concatRanges(List<int[]> a, List<int[]> b) {
        List<int[]> all = new ArrayList<>(a.size() + b.size());
        all.addAll(a);
        all.addAll(b);
        return all;
    }

    /** 账本命中时校验语义未漂移：kind / 配对关系变了说明协议契约变了，必须人工处理 */
    private static void checkStable(Entry entry, Discovered d, Problems problems) {
        if (!d.kind.equals(entry.kind)) {
            problems.error("%s 的 kind 从 %s 变成了 %s（cmdId %d）。"
                            + "改后缀等于换协议语义，请改回原后缀，或删旧 message 后新增（拿新号）。",
                    d.message, entry.kind, d.kind, entry.cmdId);
        }
        if (entry.pair != null && d.pair != null && !entry.pair.equals(d.pair)) {
            problems.error("%s 的配对 Rs 从 %s 改指到了 %s（cmdId %d）。"
                            + "RS 的 cmdId 固定 = RQ + 1，改配对等于换协议，请删旧 message 后新增。",
                    d.message, entry.pair, d.pair, entry.cmdId);
        } else if (entry.pair != null && d.pair == null && KIND_RQ.equals(d.kind)) {
            problems.warn("%s 的配对 Rs %s 已从 proto 移除（转为 noReply），原 RS cmdId 将打墓碑",
                    d.message, entry.pair);
        } else if (entry.pair == null && d.pair != null && KIND_RQ.equals(d.kind)) {
            problems.warn("%s 新增了配对 Rs %s，将占用 cmdId %d", d.message, d.pair, entry.cmdId + 1);
        }
        if (entry.javaType != null && !entry.javaType.equals(d.javaType)) {
            problems.warn("%s 的 javaType 从 %s 变成 %s（cmdId 不变，账本已刷新）",
                    d.message, entry.javaType, d.javaType);
        }
    }

    // ======================== 5. Validate ========================

    static void validate(Path projectRoot, List<Segment> segments, List<ReservedRange> reserved,
                         Map<String, SegmentState> registry, List<String> handlerRoots,
                         Problems problems) throws IOException {
        Map<String, Segment> segByName = segments.stream().collect(Collectors.toMap(s -> s.name, s -> s));

        // cmdId 全局唯一（墓碑不参与，它只占位不产出常量）
        Map<Integer, Entry> byCmdId = new HashMap<>();
        // 常量名在同一 cmdClass 内唯一
        Map<String, Entry> byConstant = new HashMap<>();

        for (Segment seg : segments) {
            for (Entry entry : registry.get(seg.name).entries.values()) {
                if (entry.tombstone) {
                    continue;
                }
                if (entry.cmdId == 0) {
                    problems.error("%s 分到了 cmdId 0，该值保留给「无回包」（@CmdHandler(rsCmd = 0)）", entry.message);
                }
                Entry dup = byCmdId.put(entry.cmdId, entry);
                if (dup != null) {
                    problems.error("cmdId %d 撞号: %s 与 %s", entry.cmdId, dup.message, entry.message);
                }
                Entry dupConst = byConstant.put(seg.cmdClass + "#" + entry.constant, entry);
                if (dupConst != null) {
                    problems.error("常量名 %s.%s 撞名: %s 与 %s",
                            seg.simpleName(), entry.constant, dupConst.message, entry.message);
                }

                int lo;
                int hi;
                String label;
                if (KIND_NTF.equals(entry.kind)) {
                    lo = seg.ntfLo;
                    hi = seg.ntfCeil();
                    label = "ntfRange";
                } else {
                    lo = seg.rqLo;
                    hi = seg.rqCeil();
                    label = "rqRange";
                }
                if (lo < 0 || entry.cmdId < lo || entry.cmdId > hi) {
                    problems.error("%s 的 cmdId %d 落在段 %s 的 %s 走廊之外（起点 %d）",
                            entry.message, entry.cmdId, seg.name, label, lo);
                }
                if (KIND_RQ.equals(entry.kind) && entry.cmdId % 2 == 0) {
                    problems.error("%s 是 RQ 但 cmdId %d 不是奇数（破坏 RS = RQ + 1 约定）",
                            entry.message, entry.cmdId);
                }
                if (KIND_NTF.equals(entry.kind) && entry.cmdId % 2 != 0) {
                    problems.error("%s 是 NTF 但 cmdId %d 不是偶数（NTF 统一偶数号约定，奇数视为弃号）",
                            entry.message, entry.cmdId);
                }
                if (KIND_RS.equals(entry.kind)) {
                    Entry rq = registry.get(seg.name).entries.get(entry.pair);
                    if (rq == null || rq.tombstone) {
                        problems.error("%s 的配对 RQ %s 不存在或已是墓碑", entry.message, entry.pair);
                    } else if (entry.cmdId != rq.cmdId + 1) {
                        problems.error("%s 的 cmdId %d 不等于配对 RQ %s 的 cmdId + 1（%d）",
                                entry.message, entry.cmdId, rq.message, rq.cmdId + 1);
                    }
                }
                for (ReservedRange rr : reserved) {
                    if (entry.cmdId >= rr.lo && entry.cmdId <= rr.hi) {
                        problems.error("%s 的 cmdId %d 落进保留段 %s [%d, %d]",
                                entry.message, entry.cmdId, rr.name, rr.lo, rr.hi);
                    }
                }
            }
        }

        validateHandlers(projectRoot, segByName, reserved, registry, handlerRoots, problems);
    }

    /** §3.6 @CmdHandler 一致性：把「协议号定义」和「协议号使用」在生成期对上账 */
    static void validateHandlers(Path projectRoot, Map<String, Segment> segByName,
                                 List<ReservedRange> reserved, Map<String, SegmentState> registry,
                                 List<String> handlerRoots, Problems problems) throws IOException {
        Map<String, Segment> segBySimpleName = new HashMap<>();
        for (Segment seg : segByName.values()) {
            segBySimpleName.put(seg.simpleName(), seg);
        }
        Set<String> reservedSimpleNames = reserved.stream()
                .map(ReservedRange::simpleName)
                .filter(Objects::nonNull)
                .collect(Collectors.toSet());

        List<HandlerRef> handlers = new ArrayList<>();
        for (String root : handlerRoots) {
            Path dir = projectRoot.resolve(root);
            if (!Files.isDirectory(dir)) {
                problems.warn("@CmdHandler 扫描根不存在，已跳过: %s", root);
                continue;
            }
            handlers.addAll(scanHandlers(dir));
        }
        System.out.println("[ProtocolId] 扫描到 @CmdHandler 标注 " + handlers.size() + " 个");

        Map<String, HandlerRef> byRq = new HashMap<>();
        Set<String> handledRq = new HashSet<>();

        for (HandlerRef h : handlers) {
            if (h.parseRqCall) {
                // 迁移护栏：parseRq 已废弃为委托方法，业务 handler 不应再出现 parseRq(Xxx.class) 调用
                if (h.rqRef == null && h.rsRef == null) {
                    problems.error("%s 仍存在 parseRq(Xxx.class) 调用（请求 PB 已由框架层按 cmdId 绑定解析，"
                            + "请改用方法签名注入的 rq 参数；临时关闭: -D%s=off）", h.file, GUARD_PARSE_RQ_PROP);
                    continue;
                }
                problems.error("%s 仍存在 parseRq(Xxx.class) 调用（请改用方法签名注入的 rq 参数；临时关闭: -D%s=off）",
                        h.file, GUARD_PARSE_RQ_PROP);
            }
            if (h.rqRef == null) {
                problems.error("%s 的 @CmdHandler 解析不出 rqCmd", h.file);
                continue;
            }
            int dot = h.rqRef.lastIndexOf('.');
            if (dot < 0) {
                // 字面量数字：绕过常量类，无法反查账本
                if (h.rqGeneric != null) {
                    problems.error("%s 声明了泛型 Rq = %s，但 rqCmd 是字面量数字，账本无法校验泛型一致性"
                            + "（rqCmd 必须使用 *Cmd 常量）", h.file, h.rqGeneric);
                }
                continue;
            }
            String cls = h.rqRef.substring(0, dot);
            cls = cls.substring(cls.lastIndexOf('.') + 1);
            String constant = h.rqRef.substring(dot + 1);
            if (reservedSimpleNames.contains(cls)) {
                continue;
            }
            Segment seg = segBySimpleName.get(cls);
            if (seg == null) {
                problems.warn("%s 的 @CmdHandler 引用了未纳管也未登记为 reserved 的常量类 %s，已跳过校验",
                        h.file, cls);
                continue;
            }

            HandlerRef dup = byRq.put(h.rqRef, h);
            if (dup != null) {
                problems.error("rqCmd %s 被两个 handler 同时标注: %s 与 %s（运行期只会保留一个）",
                        h.rqRef, dup.file, h.file);
            }

            Entry rq = findLiveByConstant(registry.get(seg.name), constant);
            if (rq == null) {
                problems.error("%s 的 @CmdHandler 引用 %s.%s，但账本里没有这个常量（proto 里删了 message？）",
                        h.file, cls, constant);
                continue;
            }
            // rqCmd 允许 RQ（请求-应答）与 NTF（服务器间单向推送，如 CircuitStateSyncNtf /
            // GatewayOfflineNtf，rsCmd 必须为 0）；RS 是应答，不能当入口
            if (KIND_RS.equals(rq.kind)) {
                problems.error("%s 的 @CmdHandler 把应答常量 %s.%s 当成 rqCmd 用", h.file, cls, constant);
                continue;
            }
            handledRq.add(rq.message);

            String expectedRs;
            if (rq.pair == null) {
                expectedRs = "0";
            } else {
                Entry rs = registry.get(seg.name).entries.get(rq.pair);
                expectedRs = seg.simpleName() + "." + rs.constant;
            }
            String actualRs = h.rsRef == null ? null : normalizeRef(h.rsRef, seg.simpleName());
            if (actualRs == null) {
                problems.error("%s 的 @CmdHandler 解析不出 rsCmd（期望 %s）", h.file, expectedRs);
            } else if (!expectedRs.equals(actualRs)) {
                if (rq.pair == null) {
                    problems.error("%s 的 @CmdHandler rsCmd = %s，但 %s 已声明 noReply，必须写 rsCmd = 0",
                            h.file, actualRs, rq.message);
                } else if ("0".equals(actualRs)) {
                    problems.error("%s 的 @CmdHandler 写了 rsCmd = 0，但 %s 有配对 Rs %s。"
                                    + "若确为无回包协议，请在 %s 的段 %s 下声明 noReply。",
                            h.file, rq.message, rq.pair, SEGMENTS_PATH, seg.name);
                } else {
                    problems.error("%s 的 @CmdHandler rsCmd = %s 与账本中 %s 的配对 RS 不符（期望 %s）",
                            h.file, actualRs, rq.message, expectedRs);
                }
            }

            // §4.4 泛型 Rq 与账本 javaType 一致性（生成期护栏，对抗 R1 静默数据错误）
            validateRqGeneric(h, rq, problems);
        }

        for (Segment seg : segByName.values()) {
            for (Entry entry : registry.get(seg.name).entries.values()) {
                if (!entry.tombstone && KIND_RQ.equals(entry.kind) && !handledRq.contains(entry.message)) {
                    problems.warn("账本里的 %s（%s.%s = %d）全仓找不到 @CmdHandler（可能在其他模块或尚未实现）",
                            entry.message, seg.simpleName(), entry.constant, entry.cmdId);
                }
            }
        }
    }

    private static Entry findLiveByConstant(SegmentState state, String constant) {
        for (Entry entry : state.entries.values()) {
            if (!entry.tombstone && constant.equals(entry.constant)) {
                return entry;
            }
        }
        return null;
    }

    /**
     * 泛型 Rq 与账本 javaType 一致性校验（§4.4）。
     * <p>
     * handler 泛型实参与 {@code @CmdHandler(rqCmd)} 在账本里绑定的 Java 类型必须一致——
     * 两者改了一个忘了另一个是 R1 静默数据错误的唯一来源，必须在生成期暴露。
     * 解析不出泛型（原始类型 / 中间层引入新类型变量）时不猜，只 warn 跳过。
     */
    private static void validateRqGeneric(HandlerRef h, Entry rq, Problems problems) {
        if (h.rqGeneric == null) {
            if (h.extendsGatewayHandler) {
                problems.warn("%s 的 handler 基类泛型解析不出（原始类型或中间层引入了新类型变量？），"
                        + "已跳过泛型一致性校验", h.file);
            }
            return;
        }
        if (sameTypeName(rq.javaType, h.rqGeneric)) {
            return;
        }
        String msg = String.format(
                "%s 的泛型 Rq = %s，与账本中 %s（cmdId=%d）绑定的 javaType %s 不一致"
                        + "（@CmdHandler 注解与泛型只改了一个？）",
                h.file, h.rqGeneric, rq.message, rq.cmdId, rq.javaType);
        // 新校验默认 fail；灰度期可用 -DprotocolId.guard.generic=warn 降级观察一轮
        if ("warn".equalsIgnoreCase(System.getProperty(GUARD_GENERIC_PROP, "fail"))) {
            problems.warn("%s", msg);
        } else if (!"off".equalsIgnoreCase(System.getProperty(GUARD_GENERIC_PROP, "fail"))) {
            problems.error("%s", msg);
        }
    }

    /** 类型名比对：全限定名优先，源码写简名时退化为简名比对（import 后两写法等价） */
    private static boolean sameTypeName(String fqcn, String sourceRef) {
        if (fqcn.equals(sourceRef)) {
            return true;
        }
        String simple = fqcn.substring(fqcn.lastIndexOf('.') + 1);
        return simple.equals(sourceRef);
    }

    /** 把 {@code ChatCmd.CHAT_SEND_RS} / {@code CHAT_SEND_RS} / {@code 0} 归一成可比较形式 */
    private static String normalizeRef(String ref, String segSimpleName) {
        String trimmed = ref.trim();
        if ("0".equals(trimmed)) {
            return "0";
        }
        int dot = trimmed.lastIndexOf('.');
        if (dot < 0) {
            return segSimpleName + "." + trimmed;
        }
        String cls = trimmed.substring(0, dot);
        return cls.substring(cls.lastIndexOf('.') + 1) + "." + trimmed.substring(dot + 1);
    }

    private static final Pattern CMD_HANDLER = Pattern.compile("@CmdHandler\\s*\\(([^)]*)\\)");
    private static final Pattern ATTR_RQ = Pattern.compile("\\brqCmd\\s*=\\s*([A-Za-z_$][\\w.$]*|\\d+)");
    private static final Pattern ATTR_RS = Pattern.compile("\\brsCmd\\s*=\\s*([A-Za-z_$][\\w.$]*|\\d+)");
    /** handler 基类（泛型视图）及其第一个泛型实参 */
    private static final Pattern RQ_GENERIC_BASE = Pattern.compile(
            "extends\\s+(?:[\\w$]+\\.)*(BasePlayerHandler|BaseLoginHandler|BaseGatewayHandler|BaseTypedFutureHandler)\\b");
    private static final Pattern RQ_GENERIC_ARG = Pattern.compile(
            "extends\\s+(?:[\\w$]+\\.)*(?:BasePlayerHandler|BaseLoginHandler|BaseGatewayHandler|BaseTypedFutureHandler)"
                    + "\\s*<\\s*([\\w.$]+)\\s*[,>]");
    /** 迁移完成后仍调用 {@code parseRq(Xxx.class)} 的防回潮护栏（方法定义不含 .class 实参，不会误伤） */
    private static final Pattern PARSE_RQ_CALL = Pattern.compile("\\bparseRq\\s*\\(\\s*[\\w.$]+\\.class");

    static List<HandlerRef> scanHandlers(Path root) throws IOException {
        List<HandlerRef> result = new ArrayList<>();
        List<Path> files;
        try (Stream<Path> walk = Files.walk(root)) {
            files = walk.filter(p -> p.getFileName().toString().endsWith(".java"))
                    .sorted()
                    .collect(Collectors.toList());
        }
        boolean parseRqGuardOn = !"off".equalsIgnoreCase(System.getProperty(GUARD_PARSE_RQ_PROP, "fail"));
        for (Path file : files) {
            String raw = Files.readString(file, StandardCharsets.UTF_8);
            boolean hasCmdHandler = raw.contains("@CmdHandler");
            boolean maybeParseRq = parseRqGuardOn && raw.contains("parseRq(");
            if (!hasCmdHandler && !maybeParseRq) {
                continue;
            }
            // Javadoc 里的 {@code @CmdHandler(...)} 示例和日志字符串不是标注，先剥掉注释与字面量
            String text = stripJavaCommentsAndLiterals(raw);
            if (maybeParseRq && PARSE_RQ_CALL.matcher(text).find()) {
                HandlerRef ref = new HandlerRef();
                ref.file = root.relativize(file).toString().replace('\\', '/');
                ref.parseRqCall = true;
                result.add(ref);
                if (!hasCmdHandler) {
                    continue;
                }
            }
            Matcher m = CMD_HANDLER.matcher(text);
            while (m.find()) {
                String attrs = m.group(1);
                if (attrs.isBlank()) {
                    continue;
                }
                HandlerRef ref = new HandlerRef();
                ref.file = root.relativize(file).toString().replace('\\', '/');
                Matcher rq = ATTR_RQ.matcher(attrs);
                if (rq.find()) {
                    ref.rqRef = rq.group(1);
                }
                Matcher rs = ATTR_RS.matcher(attrs);
                if (rs.find()) {
                    ref.rsRef = rs.group(1);
                }
                Matcher base = RQ_GENERIC_BASE.matcher(text);
                if (base.find()) {
                    ref.extendsGatewayHandler = true;
                    Matcher generic = RQ_GENERIC_ARG.matcher(text);
                    if (generic.find()) {
                        ref.rqGeneric = generic.group(1);
                    }
                }
                result.add(ref);
            }
        }
        return result;
    }

    /**
     * 把 Java 源码里的注释与字符串/字符字面量抹掉（字面量留下空的引号对，保持语法可扫描）。
     * <p>
     * 只服务于 {@code @CmdHandler} 的文本扫描，不追求完整词法分析。
     */
    static String stripJavaCommentsAndLiterals(String src) {
        StringBuilder out = new StringBuilder(src.length());
        int i = 0;
        int n = src.length();
        while (i < n) {
            char c = src.charAt(i);
            if (c == '/' && i + 1 < n && src.charAt(i + 1) == '/') {
                while (i < n && src.charAt(i) != '\n') {
                    i++;
                }
                continue;
            }
            if (c == '/' && i + 1 < n && src.charAt(i + 1) == '*') {
                i += 2;
                while (i + 1 < n && !(src.charAt(i) == '*' && src.charAt(i + 1) == '/')) {
                    i++;
                }
                i = Math.min(i + 2, n);
                continue;
            }
            if (c == '"' && i + 2 < n && src.charAt(i + 1) == '"' && src.charAt(i + 2) == '"') {
                i += 3;
                while (i + 2 < n
                        && !(src.charAt(i) == '"' && src.charAt(i + 1) == '"' && src.charAt(i + 2) == '"')) {
                    i++;
                }
                i = Math.min(i + 3, n);
                out.append("\"\"");
                continue;
            }
            if (c == '"' || c == '\'') {
                i++;
                while (i < n && src.charAt(i) != c) {
                    if (src.charAt(i) == '\\') {
                        i++;
                    }
                    i++;
                }
                i++;
                out.append(c).append(c);
                continue;
            }
            out.append(c);
            i++;
        }
        return out.toString();
    }

    static void report(Problems problems) {
        for (String w : problems.warnings) {
            System.out.println("[ProtocolId][WARN] " + w);
        }
        if (!problems.errors.isEmpty()) {
            List<String> numbered = new ArrayList<>();
            for (int i = 0; i < problems.errors.size(); i++) {
                numbered.add((i + 1) + ") " + problems.errors.get(i));
            }
            fail(String.join("\n", numbered));
        }
    }

    // ======================== 6. Emit ========================

    static Artifacts emit(List<Segment> segments, Map<String, SegmentState> registry, Layout layout,
                          List<FacadeSpec> facades) {
        Artifacts artifacts = new Artifacts();
        artifacts.files.put(REGISTRY_PATH, emitRegistry(segments, registry));
        for (Segment seg : segments) {
            String path = seg.javaRoot + "/" + seg.cmdClass.replace('.', '/') + ".java";
            artifacts.files.put(path, emitCmdClass(seg, registry.get(seg.name)));
        }
        artifacts.files.put(layout.messagesPath, emitProtocolMessages(segments, registry));
        artifacts.files.put(CATALOG_PATH, emitCatalog(segments, registry));
        // A4（doc/refactor/44 §16）：h5-client TS 协议常量 —— cmd.ts 的生成物形态，
        // 增删协议后跑 generate.bat 即自动同步，免人肉对号
        artifacts.files.put(TS_CMD_PATH, emitTsCmd(segments, registry));
        // 调用门面：按账本 rq/rs 对生成强类型客户端（统一封包/解包/错误码兜底/超时）
        for (FacadeSpec spec : facades) {
            Segment seg = segments.stream()
                    .filter(s -> s.name.equals(spec.segment))
                    .findFirst().orElse(null);
            if (seg == null) {
                fail("facade " + spec.segment + " 引用的段未在 " + SEGMENTS_PATH + " 声明");
            }
            String path = spec.outputRoot + "/" + spec.className.replace('.', '/') + ".java";
            artifacts.files.put(path, emitFacade(spec, seg, registry.get(spec.segment)));
        }
        return artifacts;
    }

    /**
     * 自研确定性 emitter（而非 {@code Yaml.dump}）：字段顺序、缩进、注释头全部固定，
     * 账本作为 lockfile 才不会产生噪声 diff。
     */
    static String emitRegistry(List<Segment> segments, Map<String, SegmentState> registry) {
        StringBuilder sb = new StringBuilder();
        sb.append("# ⚠️ 自动生成 — 请勿手改 cmdId；新增协议由 ProtocolIdCodeGenerator 分配\n");
        sb.append("# 段配置见 ").append(SEGMENTS_PATH).append('\n');
        sb.append("version: 1\n");
        sb.append("segments:\n");
        for (Segment seg : segments) {
            SegmentState state = registry.get(seg.name);
            sb.append("  ").append(seg.name).append(":\n");
            if (state.nextRq != null && seg.hasRqRange()) {
                sb.append("    nextRq: ").append(state.nextRq).append('\n');
            }
            if (state.nextNtf != null && seg.hasNtfRange()) {
                sb.append("    nextNtf: ").append(state.nextNtf).append('\n');
            }
            sb.append("    entries:\n");
            for (Entry entry : sortedEntries(state)) {
                sb.append("      - message: ").append(entry.message).append('\n');
                sb.append("        cmdId: ").append(entry.cmdId).append('\n');
                sb.append("        kind: ").append(entry.kind).append('\n');
                sb.append("        constant: ").append(entry.constant).append('\n');
                sb.append("        javaType: ").append(entry.javaType).append('\n');
                if (entry.pair != null) {
                    sb.append("        pair: ").append(entry.pair).append('\n');
                }
                if (entry.tombstone) {
                    sb.append("        tombstone: true\n");
                }
            }
        }
        return sb.toString();
    }

    /** 条目按 cmdId 升序（同号时按 message 名），保证 diff 稳定、便于 review */
    static List<Entry> sortedEntries(SegmentState state) {
        return state.entries.values().stream()
                .sorted(Comparator.comparingInt((Entry e) -> e.cmdId).thenComparing(e -> e.message))
                .collect(Collectors.toList());
    }

    static String emitCmdClass(Segment seg, SegmentState state) {
        List<Entry> live = new ArrayList<>();
        List<Entry> tombstones = new ArrayList<>();
        for (Entry entry : sortedEntries(state)) {
            (entry.tombstone ? tombstones : live).add(entry);
        }

        StringBuilder sb = new StringBuilder();
        sb.append(GEN_HEADER).append('\n');
        sb.append("package ").append(seg.packageName()).append(";\n\n");

        sb.append("/**\n");
        if (seg.doc != null && !seg.doc.isEmpty()) {
            for (String line : seg.doc.split("\n")) {
                sb.append(" * ").append(line.trim()).append('\n');
            }
        } else {
            sb.append(" * ").append(seg.simpleName()).append(" 命令 ID 常量（cmdId）。\n");
        }
        sb.append(" * <p>\n");
        sb.append(" * <b>编号段</b>：");
        List<String> ranges = new ArrayList<>();
        if (seg.hasRqRange()) {
            ranges.add(seg.rqOpenEnded()
                    ? String.format("请求自 %d 起追加（RQ 奇数，RS = RQ + 1；上界开放）", seg.rqLo)
                    : String.format("请求 %d~%d（RQ 奇数，RS = RQ + 1）", seg.rqLo, seg.rqHi));
        }
        if (seg.hasNtfRange()) {
            ranges.add(seg.ntfOpenEnded()
                    ? String.format("推送自 %d 起追加（仅偶数号；上界开放）", seg.ntfLo)
                    : String.format("推送 %d~%d（仅偶数号，逐 2 追加）", seg.ntfLo, seg.ntfHi));
        }
        sb.append(String.join("；", ranges)).append("。\n");
        if (!seg.skipRanges.isEmpty()) {
            sb.append(" * 历史空洞已冻结（");
            List<String> skips = new ArrayList<>();
            for (int[] skip : seg.skipRanges) {
                skips.add(skip[0] + "~" + skip[1]);
            }
            sb.append(String.join("、", skips));
            sb.append("），新协议只往高位追加，不回填。\n");
        }
        sb.append(" * <p>\n");
        sb.append(" * <b>常量名</b>由 proto message 名推导（{@code BeginGameRq} → {@code BEGIN_GAME_RQ}）：\n");
        sb.append(" * 新增协议只需在 proto 里加 message，再跑 {@code generate.bat}，无需人肉挑号。\n");
        sb.append(" *\n");
        sb.append(" * @author AUTO-GENERATED INFRASTRUCTURE\n");
        sb.append(" */\n");
        sb.append("public final class ").append(seg.simpleName()).append(" {\n\n");
        sb.append("    private ").append(seg.simpleName()).append("() {\n    }\n");

        String prevGroup = null;
        for (Entry entry : live) {
            String group = groupKey(entry);
            if (!group.equals(prevGroup)) {
                sb.append('\n');
                prevGroup = group;
            }
            sb.append("    /** ");
            if (entry.desc != null && !entry.desc.isEmpty()) {
                sb.append(entry.desc).append(" —— ");
            }
            sb.append("{@code ").append(entry.message).append("} */\n");
            sb.append("    public static final int ").append(entry.constant)
                    .append(" = ").append(entry.cmdId).append(";\n");
        }

        if (!tombstones.isEmpty()) {
            sb.append('\n');
            sb.append("    // 以下 cmdId 已随 message 删除而作废，号不回收（防止客户端旧包撞号）：\n");
            for (Entry entry : tombstones) {
                sb.append("    // reserved: ").append(entry.cmdId)
                        .append(" (").append(entry.message).append(", removed)\n");
            }
        }
        sb.append("}\n");
        return sb.toString();
    }

    /** RQ/RS 同组（输出时挨在一起），NTF 各自成组 */
    private static String groupKey(Entry entry) {
        if (KIND_RS.equals(entry.kind) && entry.pair != null) {
            return entry.pair;
        }
        return entry.message;
    }

    static String emitProtocolMessages(List<Segment> segments, Map<String, SegmentState> registry) {
        List<Entry> all = liveSortedByCmdId(segments, registry);

        // 常量类简名冲突会让 import 二义，直接失败而不是生成一份编不过的代码
        Map<String, String> bySimpleName = new LinkedHashMap<>();
        for (Segment seg : segments) {
            String prev = bySimpleName.put(seg.simpleName(), seg.cmdClass);
            if (prev != null) {
                fail("常量类简名冲突: " + prev + " 与 " + seg.cmdClass
                        + "，ProtocolMessages 无法同时 import，请重命名其中一个 cmdClass");
            }
        }
        Map<String, Segment> segByName = segments.stream().collect(Collectors.toMap(s -> s.name, s -> s));

        StringBuilder sb = new StringBuilder();
        sb.append(GEN_HEADER).append('\n');
        sb.append("package ").append(MESSAGES_PACKAGE).append(";\n\n");
        sb.append("import com.google.protobuf.Message;\n");
        sb.append("import com.google.protobuf.Parser;\n");
        for (Segment seg : segments) {
            sb.append("import ").append(seg.cmdClass).append(";\n");
        }
        sb.append('\n');
        sb.append("/**\n");
        sb.append(" * cmdId → protobuf message 的映射表。\n");
        sb.append(" * <p>\n");
        sb.append(" * 供网关 / 监控 / 调试按 cmdId 反序列化 payload 或打点 message 名，\n");
        sb.append(" * 免去业务侧再维护一份 switch。\n");
        sb.append(" *\n");
        sb.append(" * @author AUTO-GENERATED INFRASTRUCTURE\n");
        sb.append(" */\n");
        sb.append("public final class ProtocolMessages {\n\n");
        sb.append("    private ProtocolMessages() {\n    }\n\n");

        sb.append("    /**\n");
        sb.append("     * cmdId → protobuf {@link Parser}（用于按 cmdId 反序列化 payload）。\n");
        sb.append("     *\n");
        sb.append("     * @param cmdId 协议 ID\n");
        sb.append("     * @return 对应的 Parser，未知 cmdId 返回 {@code null}\n");
        sb.append("     */\n");
        sb.append("    public static Parser<? extends Message> parser(int cmdId) {\n");
        sb.append("        switch (cmdId) {\n");
        for (Entry entry : all) {
            sb.append("            case ").append(segByName.get(entry.segment).simpleName())
                    .append('.').append(entry.constant).append(": return ")
                    .append(entry.javaType).append(".parser();\n");
        }
        sb.append("            default: return null;\n");
        sb.append("        }\n");
        sb.append("    }\n\n");

        sb.append("    /**\n");
        sb.append("     * cmdId → 默认实例（用于启动期取「该 cmdId 的 Java 类」做泛型一致性比对，免反射）。\n");
        sb.append("     *\n");
        sb.append("     * @param cmdId 协议 ID\n");
        sb.append("     * @return 对应的默认实例，未知 cmdId 返回 {@code null}\n");
        sb.append("     */\n");
        sb.append("    public static Message defaultInstance(int cmdId) {\n");
        sb.append("        switch (cmdId) {\n");
        for (Entry entry : all) {
            sb.append("            case ").append(segByName.get(entry.segment).simpleName())
                    .append('.').append(entry.constant).append(": return ")
                    .append(entry.javaType).append(".getDefaultInstance();\n");
        }
        sb.append("            default: return null;\n");
        sb.append("        }\n");
        sb.append("    }\n\n");

        sb.append("    /**\n");
        sb.append("     * cmdId → proto 全名（日志 / 监控打点用）。\n");
        sb.append("     *\n");
        sb.append("     * @param cmdId 协议 ID\n");
        sb.append("     * @return proto 全名，未知 cmdId 返回 {@code null}\n");
        sb.append("     */\n");
        sb.append("    public static String messageName(int cmdId) {\n");
        sb.append("        switch (cmdId) {\n");
        for (Entry entry : all) {
            sb.append("            case ").append(segByName.get(entry.segment).simpleName())
                    .append('.').append(entry.constant).append(": return \"")
                    .append(entry.message).append("\";\n");
        }
        sb.append("            default: return null;\n");
        sb.append("        }\n");
        sb.append("    }\n\n");

        sb.append("    /**\n");
        sb.append("     * cmdId → 常量名（如 {@code BEGIN_GAME_RQ}）。\n");
        sb.append("     *\n");
        sb.append("     * @param cmdId 协议 ID\n");
        sb.append("     * @return 常量名，未知 cmdId 返回 {@code null}\n");
        sb.append("     */\n");
        sb.append("    public static String constantName(int cmdId) {\n");
        sb.append("        switch (cmdId) {\n");
        for (Entry entry : all) {
            sb.append("            case ").append(segByName.get(entry.segment).simpleName())
                    .append('.').append(entry.constant).append(": return \"")
                    .append(entry.constant).append("\";\n");
        }
        sb.append("            default: return null;\n");
        sb.append("        }\n");
        sb.append("    }\n");
        sb.append("}\n");
        return sb.toString();
    }

    /**
     * A4（doc/refactor/44 §16）：h5-client TS 协议常量。
     * <p>
     * 只导出 {@code audience=client} 的段（internal 段对客户端不可见）；
     * 产出 {@code Cmd}（常量）+ {@code CMD_MESSAGE}（cmdId → proto 全名，protobufjs lookup 用）
     * + {@code RQ_TO_RS}（请求-响应配对）。h5-client 的 {@code cmd.ts} 通过 re-export 消费。
     */
    static String emitTsCmd(List<Segment> segments, Map<String, SegmentState> registry) {
        Map<String, Entry> byMessage = new HashMap<>();
        Map<String, Segment> segByName = segments.stream().collect(Collectors.toMap(s -> s.name, s -> s));
        for (Segment seg : segments) {
            for (Entry entry : registry.get(seg.name).entries.values()) {
                byMessage.put(entry.message, entry);
            }
        }
        List<Entry> all = liveSortedByCmdId(segments, registry);

        StringBuilder sb = new StringBuilder();
        sb.append(GEN_HEADER);
        sb.append("// 产物：Cmd 常量 + CMD_MESSAGE 映射 + RQ_TO_RS 配对（client 受众段）\n");
        sb.append("// 消费方：h5-client/src/net/cmd.ts（re-export 后全客户端可用）\n\n");

        // ---- Cmd 常量 ----
        sb.append("export const Cmd = {\n");
        String currentSegment = null;
        for (Entry entry : all) {
            Segment seg = segByName.get(entry.segment);
            if (seg == null || !"client".equals(seg.audience)) {
                continue;
            }
            if (!entry.segment.equals(currentSegment)) {
                currentSegment = entry.segment;
                sb.append("  // ").append(entry.segment).append(" 段\n");
            }
            sb.append("  ").append(entry.constant).append(": ").append(entry.cmdId).append(",\n");
        }
        sb.append("} as const\n\n");

        // ---- CMD_MESSAGE ----
        sb.append("/** cmdId → proto 消息全名（protobufjs lookup 用） */\n");
        sb.append("export const CMD_MESSAGE: Record<number, string> = {\n");
        for (Entry entry : all) {
            Segment seg = segByName.get(entry.segment);
            if (seg == null || !"client".equals(seg.audience)) {
                continue;
            }
            sb.append("  [Cmd.").append(entry.constant).append("]: '").append(entry.message).append("',\n");
        }
        sb.append("}\n\n");

        // ---- RQ_TO_RS ----
        sb.append("/** Rq → Rs cmdId 配对（请求-响应往返统计用） */\n");
        sb.append("export const RQ_TO_RS: Record<number, number> = {\n");
        for (Entry entry : all) {
            Segment seg = segByName.get(entry.segment);
            if (seg == null || !"client".equals(seg.audience) || entry.pair == null) {
                continue;
            }
            Entry pair = byMessage.get(entry.pair);
            if (pair == null || entry.cmdId >= pair.cmdId) {
                continue;
            }
            sb.append("  [Cmd.").append(entry.constant).append("]: Cmd.").append(pair.constant).append(",\n");
        }
        sb.append("}\n");
        return sb.toString();
    }

    static String emitCatalog(List<Segment> segments, Map<String, SegmentState> registry) {
        Map<String, Entry> byMessage = new HashMap<>();
        Map<String, Segment> segByName = segments.stream().collect(Collectors.toMap(s -> s.name, s -> s));
        for (Segment seg : segments) {
            for (Entry entry : registry.get(seg.name).entries.values()) {
                byMessage.put(entry.message, entry);
            }
        }
        List<Entry> all = liveSortedByCmdId(segments, registry);

        StringBuilder sb = new StringBuilder();
        sb.append("{\n");
        sb.append("  \"version\": 1,\n");
        sb.append("  \"generator\": \"ProtocolIdCodeGenerator\",\n");
        sb.append("  \"commands\": [\n");
        for (int i = 0; i < all.size(); i++) {
            Entry entry = all.get(i);
            Segment seg = segByName.get(entry.segment);
            String audience = seg == null || seg.audience == null ? "client" : seg.audience;
            sb.append("    { \"cmdId\": ").append(entry.cmdId);
            sb.append(", \"kind\": \"").append(entry.kind).append('"');
            sb.append(", \"segment\": \"").append(entry.segment).append('"');
            sb.append(", \"audience\": \"").append(audience).append('"');
            sb.append(",\n      \"message\": \"").append(entry.message).append('"');
            sb.append(", \"javaType\": \"").append(entry.javaType).append('"');
            sb.append(",\n      \"constant\": \"").append(entry.constant).append('"');
            if (entry.pair != null) {
                Entry pair = byMessage.get(entry.pair);
                sb.append(", \"pairCmdId\": ").append(pair == null ? 0 : pair.cmdId);
            }
            sb.append(" }").append(i == all.size() - 1 ? "\n" : ",\n");
        }
        sb.append("  ]\n");
        sb.append("}\n");
        return sb.toString();
    }

    static List<Entry> liveSortedByCmdId(List<Segment> segments, Map<String, SegmentState> registry) {
        List<Entry> all = new ArrayList<>();
        for (Segment seg : segments) {
            for (Entry entry : registry.get(seg.name).entries.values()) {
                if (!entry.tombstone) {
                    all.add(entry);
                }
            }
        }
        all.sort(Comparator.comparingInt(e -> e.cmdId));
        return all;
    }

    // ======================== 调用门面（facades） ========================

    /** 门面内一个 rq/rs 方法 */
    record FacadeMethod(String rqConstant, int rqCmdId, String rqType, String rsType, String methodName) {
    }

    /**
     * 生成强类型调用门面（如 {@code ChatRpcClient}）：按账本段内 rq/rs 对逐协议生成方法，
     * 统一封包（{@code RpcRequest + body}）、解包（{@code RpcResponse.rpc_request.body}）、
     * 错误码兜底（空体 / 非 0 code → Rs.code 回填，Rs 协议约定必须含 {@code int32 code} 字段）
     * 与调用方硬超时。每协议一个 {@code RpcMethodHandle}，治理键
     * {@code <grpcMethod小写>:<RQ 常量名>}（如 {@code call:CHAT_PUBLISH_RQ}），
     * 未配置时回落基础方法名（{@code call}）的接口级治理。
     */
    static String emitFacade(FacadeSpec spec, Segment seg, SegmentState state) {
        List<FacadeMethod> methods = facadeMethods(spec, seg, state);
        String governanceMethod = Character.toLowerCase(spec.grpcMethod.charAt(0))
                + spec.grpcMethod.substring(1);

        StringBuilder sb = new StringBuilder();
        sb.append(GEN_HEADER).append('\n');
        sb.append("package ").append(spec.packageName()).append(";\n\n");

        sb.append("import com.google.protobuf.ByteString;\n");
        sb.append("import com.google.protobuf.Descriptors;\n");
        sb.append("import com.google.protobuf.InvalidProtocolBufferException;\n");
        sb.append("import com.google.protobuf.Message;\n");
        sb.append("import com.google.protobuf.Parser;\n");
        sb.append("import org.playmore.api.config.AppContext;\n");
        sb.append("import org.playmore.api.exception.GameError;\n");
        sb.append("import org.playmore.common.transport.TransportBody;\n");
        sb.append("import org.playmore.common.transport.grpc.GrpcTransportLauncher;\n");
        sb.append("import org.playmore.common.transport.grpc.proxy.RpcCallRuntime;\n");
        sb.append("import org.playmore.common.transport.grpc.proxy.RpcMethodHandle;\n");
        sb.append("import org.playmore.common.transport.grpc.router.ServiceRouter;\n");
        sb.append("import org.playmore.common.transport.proto.RpcRequest;\n");
        sb.append("import org.playmore.common.transport.proto.RpcResponse;\n");
        sb.append("import org.playmore.common.util.PmFuture;\n");
        sb.append("import ").append(seg.cmdClass).append(";\n");
        for (FacadeMethod m : methods) {
            if (!m.rqType().equals(m.rsType())) {
                sb.append("import ").append(m.rsType()).append(";\n");
            }
            sb.append("import ").append(m.rqType()).append(";\n");
        }
        sb.append('\n');
        sb.append("import org.apache.logging.log4j.LogManager;\n");
        sb.append("import org.apache.logging.log4j.Logger;\n");
        sb.append("import java.util.concurrent.TimeUnit;\n\n");

        sb.append("/**\n");
        sb.append(" * ").append(seg.simpleName()).append(" 段内部 RPC 强类型调用门面（按账本 rq/rs 对生成）。\n");
        sb.append(" * <p>\n");
        sb.append(" * 统一承担四件事，调用方回到强类型写法（不再手拼 {@code RpcRequest} / 手持 Parser 解包）：\n");
        sb.append(" * <ul>\n");
        sb.append(" *   <li><b>封包</b>：{@code RpcRequest{cmd_id, role_id, body}}（{@link TransportBody} 收口）；</li>\n");
        sb.append(" *   <li><b>解包</b>：{@code RpcResponse.rpc_request.body} 按协议 Parser 反序列化；</li>\n");
        sb.append(" *   <li><b>错误码兜底</b>：空体 / 坏包 → 回填 {@code Rs.code}（空体取信封 code，\n");
        sb.append(" *       再兜底 {@code SERVER_EXCEPTION}）；调用异常 / 超时 → {@code RPC_TIMEOUT}；</li>\n");
        sb.append(" *   <li><b>超时</b>：consumer 配置 timeout 之上的 {@code PmFuture.await} 硬超时双保险（")
                .append(spec.timeoutMs).append("ms）。</li>\n");
        sb.append(" * </ul>\n");
        sb.append(" * <p>\n");
        sb.append(" * 治理键（timeout/retries 按协议覆盖）：{@code transport.conf} 的\n");
        sb.append(" * {@code consumers.<Consumer>.methods { \"").append(governanceMethod)
                .append(":<RQ常量名>\" { ... } }}；未配置回落 \"").append(governanceMethod).append("\"。\n");
        sb.append(" * <b>约束</b>：Rs 协议必须含 {@code int32 code} 字段（错误码回填依赖）；\n");
        sb.append(" * 新增/删除协议后跑 {@code generate.bat} 自动同步本类。\n");
        sb.append(" * <p>\n");
        sb.append(" * <b>宿主模块要求</b>：本类经 {@code AppContext.getBean(GrpcTransportLauncher.class)}\n");
        sb.append(" * 延迟取 ServiceRouter —— 宿主模块 Guice Module 必须声明\n");
        sb.append(" * {@code bind(GrpcTransportLauncher.class).toInstance(transportLauncher)}。\n");
        sb.append(" *\n");
        sb.append(" * @author AUTO-GENERATED INFRASTRUCTURE\n");
        sb.append(" */\n");
        sb.append("public final class ").append(spec.simpleName()).append(" {\n\n");

        sb.append("    /** 调用方硬超时（须大于 consumer 配置 timeout） */\n");
        sb.append("    private static final long HARD_TIMEOUT_MS = ").append(spec.timeoutMs).append("L;\n");
        sb.append("    private static final TimeUnit MS = TimeUnit.MILLISECONDS;\n\n");

        sb.append("    private static final Logger LOG = LogManager.getLogger(")
                .append(spec.simpleName()).append(".class);\n\n");

        sb.append("    private static final Descriptors.FieldDescriptor ROUTE_META =\n");
        sb.append("            RpcRequest.getDescriptor().findFieldByName(\"route_meta\");\n\n");

        sb.append("    private final RpcCallRuntime runtime = new RpcCallRuntime(\"")
                .append(spec.interfaceName).append("\", ").append(spec.simpleName()).append("::router);\n\n");

        sb.append("    /** 延迟取 router（与生成的 ClientProxy 同款：构造期零触达，首次调用才求值） */\n");
        sb.append("    private static ServiceRouter router() {\n");
        sb.append("        return AppContext.getBean(GrpcTransportLauncher.class).getServiceRouter();\n");
        sb.append("    }\n\n");

        for (FacadeMethod m : methods) {
            sb.append("    private final RpcMethodHandle ").append(m.methodName())
                    .append("Handle = runtime.methodHandle(\"").append(governanceMethod)
                    .append(':').append(m.rqConstant()).append("\",\n");
            sb.append("            RpcCallRuntime.serviceMethod(\"").append(spec.interfaceName)
                    .append("\", \"").append(spec.grpcMethod).append("\"), ROUTE_META);\n\n");
        }

        for (FacadeMethod m : methods) {
            String rqSimple = simpleNameOf(m.rqType());
            String rsSimple = simpleNameOf(m.rsType());
            String cmdRef = seg.simpleName() + "." + m.rqConstant();
            sb.append("    /** {@link ").append(cmdRef).append("}(").append(m.rqCmdId())
                    .append(")：强类型调用，解包 ").append(rsSimple)
                    .append("（错误码兜底 + 硬超时内建，永不返回 null） */\n");
            sb.append("    public ").append(rsSimple).append(' ').append(m.methodName())
                    .append("(long roleId, ").append(rqSimple).append(" rq) {\n");
            sb.append("        try {\n");
            sb.append("            RpcRequest request = pack(").append(cmdRef).append(", roleId, rq);\n");
            sb.append("            RpcResponse rpcRs = PmFuture.await(runtime.invoke(")
                    .append(m.methodName()).append("Handle, request), HARD_TIMEOUT_MS, MS);\n");
            sb.append("            ").append(rsSimple).append(" rs = parseBody(rpcRs, ")
                    .append(rsSimple).append(".parser());\n");
            sb.append("            if (rs != null) {\n");
            sb.append("                return rs;\n");
            sb.append("            }\n");
            sb.append("            return ").append(rsSimple)
                    .append(".newBuilder().setCode(errorCodeOf(rpcRs)).build();\n");
            sb.append("        } catch (Throwable t) {\n");
            sb.append("            // 超时 / 调用失败：兜底折算 RPC_TIMEOUT，但必须留痕（否则只剩 Rs.code=101，排障无线索）\n");
            sb.append("            LOG.warn(\"").append(cmdRef).append(" 调用失败（超时 / 无可用节点 / 传输层异常）, 兜底 code=RPC_TIMEOUT(101)\", t);\n");
            sb.append("            return ").append(rsSimple)
                    .append(".newBuilder().setCode(GameError.RPC_TIMEOUT.getCode()).build();\n");
            sb.append("        }\n");
            sb.append("    }\n\n");
        }

        sb.append("    private static RpcRequest pack(int cmdId, long roleId, Message rq) {\n");
        sb.append("        RpcRequest.Builder builder = RpcRequest.newBuilder()\n");
        sb.append("                .setCmdId(cmdId)\n");
        sb.append("                .setRoleId(roleId);\n");
        sb.append("        TransportBody.write(builder, rq);\n");
        sb.append("        com.google.protobuf.Descriptors.FieldDescriptor route =\n");
        sb.append("                rq.getDescriptorForType().findFieldByName(\"route_meta\");\n");
        sb.append("        if (route != null && rq.hasField(route)\n");
        sb.append("                && rq.getField(route) instanceof org.playmore.common.transport.proto.RpcRouteMeta meta) {\n");
        sb.append("            builder.setRouteMeta(meta);\n");
        sb.append("        }\n");
        sb.append("        return builder.build();\n");
        sb.append("    }\n\n");
        sb.append("    private static <Rs extends Message> Rs parseBody(RpcResponse rpcRs, Parser<Rs> parser) {\n");
        sb.append("        ByteString body = TransportBody.of(rpcRs);\n");
        sb.append("        if (body.isEmpty()) {\n");
        sb.append("            return null;\n");
        sb.append("        }\n");
        sb.append("        try {\n");
        sb.append("            return parser.parseFrom(body);\n");
        sb.append("        } catch (InvalidProtocolBufferException e) {\n");
        sb.append("            // 坏包按错误码兜底（与空体同路），不向调用方抛传输层异常\n");
        sb.append("            return null;\n");
        sb.append("        }\n");
        sb.append("    }\n\n");
        sb.append("    private static int errorCodeOf(RpcResponse rpcRs) {\n");
        sb.append("        return rpcRs.getCode() != 0 ? rpcRs.getCode() : GameError.SERVER_EXCEPTION.getCode();\n");
        sb.append("    }\n");
        sb.append("}\n");
        return sb.toString();
    }

    /** 从账本段收集 rq/rs 对（按 cmdId 升序；pair 缺失 / 墓碑直接 fail —— 门面不做单向协议） */
    private static List<FacadeMethod> facadeMethods(FacadeSpec spec, Segment seg, SegmentState state) {
        if (state == null || state.entries.isEmpty()) {
            fail("facade " + spec.segment + " 的账本段没有任何条目");
        }
        List<FacadeMethod> methods = new ArrayList<>();
        for (Entry entry : sortedEntries(state)) {
            if (!KIND_RQ.equals(entry.kind) || entry.tombstone || entry.pair == null) {
                continue;
            }
            Entry rs = state.entries.get(entry.pair);
            if (rs == null || rs.tombstone) {
                fail("facade " + spec.segment + ": " + entry.message
                        + " 的配对响应 " + entry.pair + " 不存在或已删除，无法生成调用方法");
            }
            methods.add(new FacadeMethod(entry.constant, entry.cmdId, entry.javaType, rs.javaType,
                    facadeMethodName(entry.message)));
        }
        if (methods.isEmpty()) {
            fail("facade " + spec.segment + " 的账本段没有可用的 rq/rs 对");
        }
        return methods;
    }

    /** {@code ChatPublishRq} → {@code chatPublish} */
    private static String facadeMethodName(String messageFqcn) {
        String simple = simpleNameOf(messageFqcn);
        String stem = simple.endsWith("Rq") ? simple.substring(0, simple.length() - 2) : simple;
        if (stem.isEmpty()) {
            fail("facade 方法名推导失败: " + messageFqcn);
        }
        return Character.toLowerCase(stem.charAt(0)) + stem.substring(1);
    }

    private static String simpleNameOf(String fqcn) {
        return fqcn.substring(fqcn.lastIndexOf('.') + 1);
    }

    // ======================== 写盘 / --check ========================

    static void writeAll(Path projectRoot, Artifacts artifacts) throws IOException {
        for (Map.Entry<String, String> e : artifacts.files.entrySet()) {
            Path target = projectRoot.resolve(e.getKey());
            Files.createDirectories(target.getParent());
            boolean exists = Files.exists(target);
            if (exists && sameContent(target, e.getValue())) {
                System.out.println("[ProtocolId]  = " + e.getKey());
                continue;
            }
            Files.writeString(target, e.getValue(), StandardCharsets.UTF_8);
            System.out.println("[ProtocolId]  " + (exists ? "~" : "+") + " " + e.getKey());
        }
    }

    static void verifyUpToDate(Path projectRoot, Artifacts artifacts) throws IOException {
        List<String> stale = new ArrayList<>();
        for (Map.Entry<String, String> e : artifacts.files.entrySet()) {
            Path target = projectRoot.resolve(e.getKey());
            if (!Files.exists(target)) {
                stale.add(e.getKey() + "（缺失）");
            } else if (!sameContent(target, e.getValue())) {
                stale.add(e.getKey() + "（内容过期）");
            }
        }
        if (!stale.isEmpty()) {
            fail("以下产物与 proto / 配置不同步，请在本地跑一次 generate.bat 并提交结果:\n  "
                    + String.join("\n  ", stale));
        }
    }

    /**
     * 内容比对忽略换行风格。
     * <p>
     * 仓库 {@code core.autocrlf=true}，签出后工作区里的产物是 CRLF，而生成器一律输出 LF；
     * 逐字节比对会让每次运行都判定"过期"并全量重写，也会让 {@code --check} 永远失败。
     */
    static boolean sameContent(Path target, String generated) throws IOException {
        String onDisk = Files.readString(target, StandardCharsets.UTF_8);
        return onDisk.replace("\r\n", "\n").equals(generated.replace("\r\n", "\n"));
    }

    // ======================== 工具 ========================

    /** 生成期校验失败：由 main 捕获后打印明细并 exit 1，中断 generate.bat */
    static final class GenerationException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        GenerationException(String message) {
            super(message);
        }
    }

    static void fail(String message) {
        throw new GenerationException(message);
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> loadYaml(Path file) throws IOException {
        try (var in = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            Object loaded = new Yaml().load(in);
            if (loaded == null) {
                return new LinkedHashMap<>();
            }
            if (!(loaded instanceof Map)) {
                fail(file.getFileName() + " 的根节点不是映射");
            }
            return (Map<String, Object>) loaded;
        }
    }

    static String requireString(Map<String, Object> map, String key, String where) {
        Object v = map.get(key);
        if (v == null || String.valueOf(v).isBlank()) {
            fail(where + " 缺少必填字段 " + key);
        }
        return String.valueOf(v).trim();
    }

    static Integer readInt(Object v) {
        if (v == null) {
            return null;
        }
        if (v instanceof Number n) {
            return n.intValue();
        }
        try {
            return Integer.parseInt(String.valueOf(v).trim());
        } catch (NumberFormatException e) {
            fail("不是合法整数: " + v);
            return null;
        }
    }

    static Long readLong(Object v) {
        if (v == null) {
            return null;
        }
        if (v instanceof Number n) {
            return n.longValue();
        }
        try {
            return Long.parseLong(String.valueOf(v).trim());
        } catch (NumberFormatException e) {
            fail("不是合法长整数: " + v);
            return null;
        }
    }

    /** 闭区间 [lo, hi]，两者都必须是正整数且 hi >= lo */
    static int[] readRange(Object v, String where) {
        if (v == null) {
            return null;
        }
        if (!(v instanceof List<?> list) || list.size() != 2) {
            fail(where + " 必须是 [lo, hi] 形式的两元素列表");
            return null;
        }
        Integer lo = readInt(list.get(0));
        Integer hi = readInt(list.get(1));
        if (lo == null || hi == null || lo <= 0 || hi < lo) {
            fail(where + " 区间非法: " + v);
        }
        return new int[]{lo, hi};
    }

    /**
     * 号段走廊：[lo] 或 [lo, -1] = 开放上界；[lo, hi] = 闭区间。
     *
     * @return {@code int[]{lo, hi}}，开放上界时 hi = -1
     */
    static int[] readBoundRange(Object v, String where) {
        if (v == null) {
            return null;
        }
        if (!(v instanceof List<?> list) || list.isEmpty() || list.size() > 2) {
            fail(where + " 必须是 [lo]（开放上界）或 [lo, hi]（闭区间）；hi=-1 也表示开放");
            return null;
        }
        Integer lo = readInt(list.get(0));
        if (lo == null || lo <= 0) {
            fail(where + " 下界非法: " + v);
        }
        if (list.size() == 1) {
            return new int[]{lo, -1};
        }
        Integer hi = readInt(list.get(1));
        if (hi == null) {
            fail(where + " 上界非法: " + v);
        }
        if (hi < 0) {
            return new int[]{lo, -1};
        }
        if (hi < lo) {
            fail(where + " 区间非法: " + v);
        }
        return new int[]{lo, hi};
    }

    static int count(String s, char c) {
        int n = 0;
        for (int i = 0; i < s.length(); i++) {
            if (s.charAt(i) == c) {
                n++;
            }
        }
        return n;
    }
}
