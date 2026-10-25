package org.playmore.codegen;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * {@link ProtocolIdCodeGenerator} 单元测试。
 * <p>
 * 用临时目录搭 fixture proto + segments + registry，不依赖 Maven proto 插件，也不碰真实仓库配置。
 */
public class ProtocolIdCodeGeneratorTest {

    private static final String PROTO_HEADER = """
            syntax = "proto3";

            package fix;

            option java_package = "org.playmore.fixture.proto";
            option java_outer_classname = "FixProto";
            option java_multiple_files = true;

            """;

    private Path root;

    @Before
    public void setUp() throws IOException {
        root = Files.createTempDirectory("protocol-id-gen-");
        Files.createDirectories(root.resolve("handlers"));
    }

    @After
    public void tearDown() throws IOException {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(root)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.delete(p);
                } catch (IOException ignored) {
                    // 临时目录清理失败不影响用例结论
                }
            });
        }
    }

    // ======================== 幂等 / 分配 ========================

    @Test
    public void shouldBeIdempotentAcrossRuns() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");

        generate();
        Map<String, String> first = snapshotArtifacts();
        generate();

        assertEquals("重复生成必须零 diff（registry 与 *Cmd.java 都不许漂移）", first, snapshotArtifacts());
    }

    @Test
    public void shouldAllocateOddRqAndPairedRs() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");
        generate();

        // 新增一对 Rq/Rs：应拿下一个奇数 + 偶数，游标 += 2
        writeRqProto("AlphaRq", "AlphaRs", "BetaRq", "BetaRs");
        generate();

        String cmdClass = readCmdClass();
        assertTrue(cmdClass, cmdClass.contains("public static final int ALPHA_RQ = 1001;"));
        assertTrue(cmdClass, cmdClass.contains("public static final int ALPHA_RS = 1002;"));
        assertTrue(cmdClass, cmdClass.contains("public static final int BETA_RQ = 1003;"));
        assertTrue(cmdClass, cmdClass.contains("public static final int BETA_RS = 1004;"));
        assertTrue(readRegistry(), readRegistry().contains("nextRq: 1005"));
    }

    @Test
    public void shouldSkipFrozenHolesAndKeepOldIds() throws IOException {
        // 历史：1001/1002 + 跳跃号 1011/1012；空洞 [1003,1010]/[1013,1020] 冻结
        writeSegments("""
                version: 1
                handlerRoots:
                  - handlers
                segments:
                  fix:
                    cmdClass: org.playmore.fixture.FixCmd
                    doc: Fixture 请求段。
                    rqRange: [1001, 1099]
                    skipRanges:
                      - [1003, 1010]
                      - [1013, 1020]
                    protoFiles:
                      - path: proto/fix.proto
                  fixntf:
                    cmdClass: org.playmore.fixture.FixNtfCmd
                    doc: Fixture 推送段。
                    ntfRange: [10001, 10010]
                    protoFiles:
                      - path: proto/fix_ntf.proto
                reserved:
                  framework: { range: [9001, 9100], cmdClass: org.playmore.fixture.FwCmd }
                """);
        write(ProtocolIdCodeGenerator.REGISTRY_PATH, """
                version: 1
                segments:
                  fix:
                    nextRq: 1003
                    entries:
                      - message: fix.AlphaRq
                        cmdId: 1001
                        kind: rq
                        constant: ALPHA_RQ
                        javaType: org.playmore.fixture.proto.AlphaRq
                        pair: fix.AlphaRs
                      - message: fix.AlphaRs
                        cmdId: 1002
                        kind: rs
                        constant: ALPHA_RS
                        javaType: org.playmore.fixture.proto.AlphaRs
                        pair: fix.AlphaRq
                      - message: fix.LegacyRq
                        cmdId: 1011
                        kind: rq
                        constant: LEGACY_RQ
                        javaType: org.playmore.fixture.proto.LegacyRq
                        pair: fix.LegacyRs
                      - message: fix.LegacyRs
                        cmdId: 1012
                        kind: rs
                        constant: LEGACY_RS
                        javaType: org.playmore.fixture.proto.LegacyRs
                        pair: fix.LegacyRq
                  fixntf:
                    nextNtf: 10001
                    entries: []
                """);
        writeRqProto("AlphaRq", "AlphaRs", "BetaRq", "BetaRs");
        writeNtfProto("FooNtf");
        generate();

        String cmdClass = readCmdClass();
        assertTrue("旧号不得漂移", cmdClass.contains("public static final int ALPHA_RQ = 1001;"));
        assertTrue("新协议应越过空洞与历史高水位", cmdClass.contains("public static final int BETA_RQ = 1021;"));
        assertTrue(cmdClass, cmdClass.contains("public static final int BETA_RS = 1022;"));
        assertFalse("禁止回填空洞 1003", cmdClass.contains("= 1003;"));
        assertTrue("已删除的 Legacy 应打墓碑注释", cmdClass.contains("// reserved: 1011 (fix.LegacyRq, removed)"));
        assertTrue(readRegistry(), readRegistry().contains("nextRq: 1023"));
    }

    @Test
    public void shouldAllowRqRangeToCoverSkippedNtfSegment() throws IOException {
        // rq 段包住 ntf 段时，只要 ntf 整段在 skipRanges 里就不算重叠
        writeSegments("""
                version: 1
                handlerRoots:
                  - handlers
                segments:
                  fix:
                    cmdClass: org.playmore.fixture.FixCmd
                    rqRange: [1001, 1099]
                    skipRanges:
                      - [1051, 1060]
                    protoFiles:
                      - path: proto/fix.proto
                  fixntf:
                    cmdClass: org.playmore.fixture.FixNtfCmd
                    ntfRange: [1051, 1060]
                    protoFiles:
                      - path: proto/fix_ntf.proto
                """);
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");
        generate();

        assertTrue(readCmdClass(), readCmdClass().contains("ALPHA_RQ = 1001"));
        String ntfClass = readString("common/src/main/java/org/playmore/fixture/FixNtfCmd.java");
        // ntfRange [1051, 1060] 起点为奇数：1051 弃号，首个可分配偶数号是 1052
        assertTrue(ntfClass, ntfClass.contains("FOO_NTF = 1052"));

        writeRqProto("AlphaRq", "AlphaRs", "BetaRq", "BetaRs");
        write(ProtocolIdCodeGenerator.REGISTRY_PATH,
                readRegistry().replace("nextRq: 1003", "nextRq: 1051"));
        generate();
        assertTrue("新 RQ 应跳过被 skip 的 ntf 占用区", readCmdClass().contains("BETA_RQ = 1061"));
    }

    @Test
    public void shouldAllocateNtfSequentially() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");
        generate();

        writeNtfProto("FooNtf", "BarNtf");
        generate();

        String ntfClass = readString("common/src/main/java/org/playmore/fixture/FixNtfCmd.java");
        // NTF 统一偶数号：ntfRange [10001, 10010] 起点奇数弃号，从 10002 起逐 2 追加
        assertTrue(ntfClass, ntfClass.contains("public static final int FOO_NTF = 10002;"));
        assertTrue(ntfClass, ntfClass.contains("public static final int BAR_NTF = 10004;"));
        assertTrue(readRegistry(), readRegistry().contains("nextNtf: 10006"));
    }

    @Test
    public void shouldTreatSyncSuffixAsNtfAndStripPbPrefix() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("PbFooSync");
        generate();

        String ntfClass = readString("common/src/main/java/org/playmore/fixture/FixNtfCmd.java");
        assertTrue(ntfClass, ntfClass.contains("public static final int FOO_SYNC = 10002;"));
    }

    @Test
    public void shouldOnlyAllocateIncludedMessages() throws IOException {
        // include 白名单：多个 *Ntf 里只有列出的才占号，其余视为内嵌成员
        writeSegments(defaultSegments().replace(
                "      - path: proto/fix_ntf.proto",
                "      - path: proto/fix_ntf.proto\n        include: [BatchNtf]"));
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("EnterNtf", "LeaveNtf", "BatchNtf");
        generate();

        String ntfClass = readString("common/src/main/java/org/playmore/fixture/FixNtfCmd.java");
        assertTrue(ntfClass, ntfClass.contains("public static final int BATCH_NTF = 10002;"));
        assertFalse("未 include 的 Ntf 不许占号", ntfClass.contains("ENTER_NTF"));
        assertFalse("未 include 的 Ntf 不许占号", ntfClass.contains("LEAVE_NTF"));
        assertTrue(readRegistry(), readRegistry().contains("nextNtf: 10004"));
    }

    @Test
    public void shouldMigrateLegacyOddNtfToEvenId() throws IOException {
        // 存量账本里的奇数 NTF：旧号弃用打墓碑（号不回收），message 按偶数规则拿新号
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");
        write(ProtocolIdCodeGenerator.REGISTRY_PATH, """
                version: 1
                segments:
                  fix:
                    nextRq: 1003
                    entries:
                      - message: fix.AlphaRq
                        cmdId: 1001
                        kind: rq
                        constant: ALPHA_RQ
                        javaType: org.playmore.fixture.proto.AlphaRq
                        pair: fix.AlphaRs
                      - message: fix.AlphaRs
                        cmdId: 1002
                        kind: rs
                        constant: ALPHA_RS
                        javaType: org.playmore.fixture.proto.AlphaRs
                        pair: fix.AlphaRq
                  fixntf:
                    nextNtf: 10002
                    entries:
                      - message: fix.FooNtf
                        cmdId: 10001
                        kind: ntf
                        constant: FOO_NTF
                        javaType: org.playmore.fixture.proto.FooNtf
                """);
        generate();

        String ntfClass = readString("common/src/main/java/org/playmore/fixture/FixNtfCmd.java");
        assertTrue("迁移后应拿到新偶数号", ntfClass.contains("public static final int FOO_NTF = 10002;"));
        assertTrue("弃用的旧奇数号应保留墓碑注释（号不回收）", ntfClass.contains("// reserved: 10001"));
        String registry = readRegistry();
        assertTrue("旧奇数号应在账本里留墓碑", registry.contains("message: fix.FooNtf#odd-discarded"));
        assertTrue(registry.contains("tombstone: true"));
        assertTrue("游标应越过旧号与新号", registry.contains("nextNtf: 10004"));

        // 幂等：再次生成不得再迁移、不得漂移
        generate();
        assertEquals("迁移必须一次完成，重复生成零 diff", ntfClass,
                readString("common/src/main/java/org/playmore/fixture/FixNtfCmd.java"));
    }

    // ======================== 墓碑 / 重命名 ========================

    @Test
    public void shouldTombstoneRemovedMessageAndKeepCmdIdReserved() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs", "BetaRq", "BetaRs");
        writeNtfProto("FooNtf");
        generate();

        writeRqProto("AlphaRq", "AlphaRs");
        generate();

        String registry = readRegistry();
        assertTrue(registry, registry.contains("message: fix.BetaRq"));
        assertTrue("删除的 message 应打墓碑而不是消失", registry.contains("tombstone: true"));
        assertTrue("游标不许回退（号不回收）", registry.contains("nextRq: 1005"));

        String cmdClass = readCmdClass();
        assertFalse("墓碑不再输出常量，让残留引用在编译期暴露", cmdClass.contains("BETA_RQ ="));
        assertTrue(cmdClass, cmdClass.contains("// reserved: 1003 (fix.BetaRq, removed)"));
        assertTrue(cmdClass, cmdClass.contains("// reserved: 1004 (fix.BetaRs, removed)"));
    }

    @Test
    public void shouldKeepCmdIdOnExplicitRename() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");
        generate();

        writeRqProto("GammaRq", "GammaRs");
        Map<String, String> renames = new LinkedHashMap<>();
        renames.put("fix.AlphaRq", "fix.GammaRq");
        renames.put("fix.AlphaRs", "fix.GammaRs");
        ProtocolIdCodeGenerator.run(root, renames, false);

        String cmdClass = readCmdClass();
        assertTrue("--rename 应让新名沿用原 cmdId", cmdClass.contains("public static final int GAMMA_RQ = 1001;"));
        assertTrue(cmdClass, cmdClass.contains("public static final int GAMMA_RS = 1002;"));
        assertTrue(cmdClass, cmdClass.contains("// reserved: 1001 (fix.AlphaRq, removed)"));
    }

    @Test
    public void shouldRejectRenameOfUnknownMessage() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");
        generate();

        Map<String, String> renames = new LinkedHashMap<>();
        renames.put("fix.NopeRq", "fix.GammaRq");
        assertFails("账本里不存在", () -> ProtocolIdCodeGenerator.run(root, renames, false));
    }

    // ======================== 校验：fail-fast ========================

    @Test
    public void shouldFailWhenRqHasNoRsAndNoReplyNotDeclared() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq");
        writeNtfProto("FooNtf");

        assertFails("noReply", this::generate);
    }

    @Test
    public void shouldPassWhenRqHasNoRsButNoReplyDeclared() throws IOException {
        writeSegments(defaultSegments().replace(
                "    protoFiles:\n      - path: proto/fix.proto",
                "    noReply:\n      - fix.AlphaRq\n    protoFiles:\n      - path: proto/fix.proto"));
        writeRqProto("AlphaRq");
        writeNtfProto("FooNtf");
        generate();

        String cmdClass = readCmdClass();
        assertTrue(cmdClass, cmdClass.contains("public static final int ALPHA_RQ = 1001;"));
        assertFalse(cmdClass, cmdClass.contains("ALPHA_RS"));
    }

    @Test
    public void shouldFailOnOrphanRs() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRs");
        writeNtfProto("FooNtf");

        assertFails("没有配对的 Rq", this::generate);
    }

    @Test
    public void shouldAcceptHandlerConsumingNtfPush() throws IOException {
        // 服务器间单向推送（NTF）也走 @CmdHandler 消费：rqCmd 允许 ntf 常量，rsCmd 必须为 0
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");
        writeHandler("FooNtfHandler", "@CmdHandler(rqCmd = FixNtfCmd.FOO_NTF, rsCmd = 0)");

        generate();
    }

    @Test
    public void shouldFailWhenHandlerUsesRsConstantAsRqCmd() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");
        writeHandler("BadHandler", "@CmdHandler(rqCmd = FixCmd.ALPHA_RS, rsCmd = 0)");

        assertFails("当成 rqCmd 用", this::generate);
    }

    @Test
    public void shouldFailOnDuplicateMessageAcrossFiles() throws IOException {
        writeSegments(defaultSegments().replace(
                "      - path: proto/fix.proto",
                "      - path: proto/fix.proto\n      - path: proto/fix2.proto"));
        writeRqProto("AlphaRq", "AlphaRs");
        writeProto("proto/fix2.proto", "AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");

        assertFails("message 全名重复", this::generate);
    }

    @Test
    public void shouldFailOnHandEditedRegistryCollision() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs", "BetaRq", "BetaRs");
        writeNtfProto("FooNtf");
        generate();

        // 人肉把 BetaRq 改成和 AlphaRq 同号
        String collided = readRegistry().replace(
                "- message: fix.BetaRq\n        cmdId: 1003",
                "- message: fix.BetaRq\n        cmdId: 1001");
        assertFalse("fixture 前置条件：BetaRq 的 1003 应已被改掉", collided.contains("cmdId: 1003"));
        write(ProtocolIdCodeGenerator.REGISTRY_PATH, collided);

        assertFails("撞号", this::generate);
    }

    @Test
    public void shouldFailWhenClosedRangeExhausted() throws IOException {
        writeSegments(defaultSegments().replace("rqRange: [1001, 1010]", "rqRange: [1001, 1002]"));
        writeRqProto("AlphaRq", "AlphaRs", "BetaRq", "BetaRs");
        writeNtfProto("FooNtf");

        assertFails("开放形式", this::generate);
    }

    @Test
    public void shouldKeepAllocatingWhenRangeIsOpenEnded() throws IOException {
        // 开放上界：即使越过旧的「名义」1010，也不用手改配置
        writeSegments(defaultSegments().replace("rqRange: [1001, 1010]", "rqRange: [1001]"));
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");
        generate();

        writeRqProto("AlphaRq", "AlphaRs", "BetaRq", "BetaRs", "GammaRq", "GammaRs",
                "DeltaRq", "DeltaRs", "EpsilonRq", "EpsilonRs", "ZetaRq", "ZetaRs");
        generate();

        String cmdClass = readCmdClass();
        assertTrue(cmdClass, cmdClass.contains("public static final int ZETA_RQ = 1011;"));
        assertTrue(readRegistry(), readRegistry().contains("nextRq: 1013"));
    }

    @Test
    public void shouldFailWhenSegmentOverlapsReserved() throws IOException {
        writeSegments(defaultSegments().replace("rqRange: [1001, 1010]", "rqRange: [9001, 9010]"));
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");

        assertFails("区间重叠", this::generate);
    }

    @Test
    public void shouldFailWhenSegmentLacksRangeForKind() throws IOException {
        // fix 段只有 rqRange，往它的 proto 里塞 Ntf 应当报错而不是静默丢弃
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs", "StrayNtf");
        writeNtfProto("FooNtf");

        assertFails("没有声明 ntfRange", this::generate);
    }

    // ======================== 校验：@CmdHandler 一致性 ========================

    @Test
    public void shouldAcceptMatchingHandler() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");
        writeHandler("AlphaHandler", "@CmdHandler(rqCmd = FixCmd.ALPHA_RQ, rsCmd = FixCmd.ALPHA_RS)");

        generate();
    }

    @Test
    public void shouldFailWhenHandlerRsCmdMismatchesPair() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs", "BetaRq", "BetaRs");
        writeNtfProto("FooNtf");
        writeHandler("AlphaHandler", "@CmdHandler(rqCmd = FixCmd.ALPHA_RQ, rsCmd = FixCmd.BETA_RS)");

        assertFails("配对 RS 不符", this::generate);
    }

    @Test
    public void shouldFailWhenTwoHandlersShareRqCmd() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");
        writeHandler("AlphaHandler", "@CmdHandler(rqCmd = FixCmd.ALPHA_RQ, rsCmd = FixCmd.ALPHA_RS)");
        writeHandler("AlphaHandlerCopy", "@CmdHandler(rqCmd = FixCmd.ALPHA_RQ, rsCmd = FixCmd.ALPHA_RS)");

        assertFails("被两个 handler 同时标注", this::generate);
    }

    @Test
    public void shouldFailWhenHandlerDeclaresRsCmdZeroWithoutNoReply() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");
        writeHandler("AlphaHandler", "@CmdHandler(rqCmd = FixCmd.ALPHA_RQ, rsCmd = 0)");

        assertFails("noReply", this::generate);
    }

    @Test
    public void shouldFailWhenHandlerReferencesRemovedConstant() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");
        writeHandler("GhostHandler", "@CmdHandler(rqCmd = FixCmd.GHOST_RQ, rsCmd = FixCmd.GHOST_RS)");

        assertFails("账本里没有这个常量", this::generate);
    }

    @Test
    public void shouldIgnoreCmdHandlerInsideCommentsAndStrings() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");
        // Javadoc 示例 + 日志字符串里的 @CmdHandler 不是标注，不该参与校验
        write("handlers/org/playmore/fixture/Doc.java", """
                package org.playmore.fixture;

                /** 用法：{@code @CmdHandler(rqCmd = FixCmd.GHOST_RQ, rsCmd = FixCmd.GHOST_RS)} */
                public class Doc {
                    static final String MSG = "@CmdHandler(rqCmd = FixCmd.GHOST_RQ, rsCmd = 0) 已覆盖";
                }
                """);

        generate();
    }

    // ======================== --check ========================

    @Test
    public void checkModeShouldFailWhenArtifactsAreStale() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");
        generate();

        writeRqProto("AlphaRq", "AlphaRs", "BetaRq", "BetaRs");
        assertFails("不同步", () -> ProtocolIdCodeGenerator.run(root, Map.of(), true));
    }

    @Test
    public void checkModeShouldNotWriteAnything() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");

        assertFails("缺失", () -> ProtocolIdCodeGenerator.run(root, Map.of(), true));
        assertFalse("--check 不许写盘", Files.exists(root.resolve(ProtocolIdCodeGenerator.REGISTRY_PATH)));
    }

    // ======================== catalog ========================

    @Test
    public void shouldEmitCatalogWithPairedCmdIds() throws IOException {
        writeDefaultSegments();
        writeRqProto("AlphaRq", "AlphaRs");
        writeNtfProto("FooNtf");
        generate();

        String catalog = readString(ProtocolIdCodeGenerator.CATALOG_PATH);
        assertTrue(catalog, catalog.contains("\"cmdId\": 1001"));
        assertTrue(catalog, catalog.contains("\"constant\": \"ALPHA_RQ\", \"pairCmdId\": 1002"));
        assertTrue(catalog, catalog.contains("\"message\": \"fix.FooNtf\""));
        assertTrue("缺省 audience 应为 client", catalog.contains("\"audience\": \"client\""));
    }

    @Test
    public void shouldEmitCatalogAudienceInternalWhenConfigured() throws IOException {
        writeSegments("""
                version: 1
                handlerRoots:
                  - handlers
                segments:
                  fix:
                    cmdClass: org.playmore.fixture.FixCmd
                    audience: internal
                    rqRange: [1001, 1010]
                    noReply: [fix.SoloRq]
                    protoFiles:
                      - path: proto/fix.proto
                """);
        write(ProtocolIdCodeGenerator.REGISTRY_PATH, """
                version: 1
                segments:
                  fix:
                    nextRq: 1001
                    entries: []
                """);
        write("proto/fix.proto", PROTO_HEADER + """
                message SoloRq {
                }
                """);
        generate();

        String catalog = readString(ProtocolIdCodeGenerator.CATALOG_PATH);
        assertTrue(catalog, catalog.contains("\"audience\": \"internal\""));
        assertTrue(catalog, catalog.contains("\"constant\": \"SOLO_RQ\""));
    }

    // ======================== fixture 工具 ========================

    private void generate() {
        try {
            ProtocolIdCodeGenerator.run(root, Map.of(), false);
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    private String defaultSegments() {
        return """
                version: 1
                handlerRoots:
                  - handlers
                segments:
                  fix:
                    cmdClass: org.playmore.fixture.FixCmd
                    doc: Fixture 请求段。
                    rqRange: [1001, 1010]
                    protoFiles:
                      - path: proto/fix.proto
                  fixntf:
                    cmdClass: org.playmore.fixture.FixNtfCmd
                    doc: Fixture 推送段。
                    # 放在 reserved 之后，rqRange 改成开放上界时也不会与 ntf 名义重叠
                    ntfRange: [10001, 10010]
                    protoFiles:
                      - path: proto/fix_ntf.proto
                reserved:
                  framework: { range: [9001, 9100], cmdClass: org.playmore.fixture.FwCmd }
                """;
    }

    private void writeDefaultSegments() throws IOException {
        writeSegments(defaultSegments());
    }

    private void writeSegments(String body) throws IOException {
        write(ProtocolIdCodeGenerator.SEGMENTS_PATH, body);
    }

    private void writeRqProto(String... messages) throws IOException {
        writeProto("proto/fix.proto", messages);
    }

    private void writeNtfProto(String... messages) throws IOException {
        writeProto("proto/fix_ntf.proto", messages);
    }

    private void writeProto(String path, String... messages) throws IOException {
        StringBuilder sb = new StringBuilder(PROTO_HEADER);
        for (String name : messages) {
            sb.append("// ").append(name).append(" 说明\n");
            sb.append("message ").append(name).append(" {\n    int32 value = 1;\n}\n\n");
        }
        write(path, sb.toString());
    }

    private void writeHandler(String simpleName, String annotation) throws IOException {
        write("handlers/org/playmore/fixture/" + simpleName + ".java",
                "package org.playmore.fixture;\n\n" + annotation + "\npublic class " + simpleName + " {\n}\n");
    }

    private void write(String relPath, String content) throws IOException {
        Path target = root.resolve(relPath);
        Files.createDirectories(target.getParent());
        Files.writeString(target, content, StandardCharsets.UTF_8);
    }

    private String readString(String relPath) throws IOException {
        return Files.readString(root.resolve(relPath), StandardCharsets.UTF_8);
    }

    private String readRegistry() throws IOException {
        return readString(ProtocolIdCodeGenerator.REGISTRY_PATH);
    }

    private String readCmdClass() throws IOException {
        return readString("common/src/main/java/org/playmore/fixture/FixCmd.java");
    }

    /** 产物快照，用于幂等比对 */
    private Map<String, String> snapshotArtifacts() throws IOException {
        Map<String, String> snapshot = new LinkedHashMap<>();
        snapshot.put("registry", readRegistry());
        snapshot.put("fixCmd", readCmdClass());
        snapshot.put("fixNtfCmd", readString("common/src/main/java/org/playmore/fixture/FixNtfCmd.java"));
        snapshot.put("messages", readString(ProtocolIdCodeGenerator.MESSAGES_PATH));
        snapshot.put("catalog", readString(ProtocolIdCodeGenerator.CATALOG_PATH));
        return snapshot;
    }

    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private void assertFails(String expectedFragment, ThrowingRunnable action) {
        try {
            action.run();
        } catch (ProtocolIdCodeGenerator.GenerationException e) {
            assertTrue("失败原因应包含 \"" + expectedFragment + "\"，实际: " + e.getMessage(),
                    e.getMessage().contains(expectedFragment));
            return;
        } catch (Exception e) {
            fail("期望 GenerationException，实际抛出 " + e);
        }
        fail("期望生成失败（应包含 \"" + expectedFragment + "\"），但成功了");
    }
}
