package org.playmore.common.transport.lock;

import io.vertx.core.MultiMap;
import org.playmore.common.lock.CoroutineLineage;
import org.playmore.common.lock.CoroutineLineages;
import org.playmore.common.lock.LockPropagation;
import org.playmore.common.lock.LockRole;
import org.playmore.common.lock.LockScopeSnapshot;

import java.util.Optional;

/**
 * 两条 Provider 入口共用的入站校验 / 出站注入（docs/refactor/52 §9.4）。
 * <p>
 * doc/54 后续收口：跨进程写授权（permit/capability HMAC 签发验签）机制删除——
 * 玩家数据写操作永远在归属节点执行（doc/54 §1.3），transport 仅保留
 * {@code x-lock-scope} hint 传播（A→B→A 回环读重入）与本地 permit 泄漏防御。
 */
public final class LockContextRuntime {

    private static volatile LockContextRuntime INSTANCE = disabled();

    private final LockRole role;
    private final int maxBranchDepth;

    private LockContextRuntime(LockRole role, int maxBranchDepth) {
        this.role = role == null ? LockRole.DISABLED : role;
        this.maxBranchDepth = Math.max(1, maxBranchDepth);
    }

    public static LockContextRuntime current() {
        return INSTANCE;
    }

    public static void initialize(LockRole role, int maxBranchDepth) {
        INSTANCE = new LockContextRuntime(role, maxBranchDepth);
    }

    public static void initializeForTest(LockRole role, int maxBranchDepth) {
        INSTANCE = new LockContextRuntime(role, maxBranchDepth);
    }

    public static void resetForTest() {
        INSTANCE = disabled();
    }

    private static LockContextRuntime disabled() {
        return new LockContextRuntime(LockRole.DISABLED, 8);
    }

    public LockRole role() {
        return role;
    }

    public int maxBranchDepth() {
        return maxBranchDepth;
    }

    /**
     * 出站：只写 {@code x-lock-scope} hint（capability header 已随写授权机制删除）。
     */
    public void injectOutbound(MultiMap headers, LockPropagation propagation) {
        if (headers == null || propagation == null || role == LockRole.DISABLED || role == LockRole.VERIFY_ONLY) {
            return;
        }
        headers.set(LockContextHeaders.SCOPE, LockScopeHintCodec.encode(propagation.scope()));
    }

    /**
     * 入站：无 header 立即返回 null；hint 损坏降级为无 scope。
     * 声称 WRITE_AUTHORITY 的未签名 hint 一律降为 HINT_ONLY（docs/53 §9.3——
     * 写授权机制删除后入站不可能有签名背书，写重入仍被 T-DIST-05 拒绝）。
     */
    public LockPropagation verifyInbound(MultiMap headers) {
        if (headers == null) {
            return null;
        }
        String hintHeader = headers.get(LockContextHeaders.SCOPE);
        if (hintHeader == null || hintHeader.isEmpty()) {
            return null;
        }
        if (role == LockRole.DISABLED) {
            return null;
        }
        Optional<LockScopeHintCodec.DecodedHint> hint = LockScopeHintCodec.decode(hintHeader, maxBranchDepth);
        if (hint.isEmpty()) {
            return null;
        }
        LockScopeHintCodec.DecodedHint decoded = hint.get();
        LockScopeSnapshot.Mode mode = decoded.mode() == null
                ? LockScopeSnapshot.Mode.HINT_ONLY : decoded.mode();
        if (mode != LockScopeSnapshot.Mode.HINT_ONLY) {
            mode = LockScopeSnapshot.Mode.HINT_ONLY;
        }
        LockScopeSnapshot scope = new LockScopeSnapshot(
                decoded.scopeId(), decoded.branchPath(), "", null, mode);
        return new LockPropagation(scope, decoded.scopeId().ownerEpoch(), 0);
    }

    /**
     * 入站 lineage 激活（docs/refactor/53 §9.5 回环重入）：与 {@link #verifyInbound} 配对，
     * 在 Provider 入口把传播回来的 scope 身份装回 {@link CoroutineLineages}，
     * 使 A→B→A 回环请求命中本地锁的重入快路径。规则（§9.3）：
     * <ul>
     *   <li>带 active permit（本地构造场景）：完整激活，读写重入均放行；</li>
     *   <li>仅 hint：{@code activateInboundHint}——读重入放行，写重入 FORGED_LINEAGE 拒绝（T-DIST-05）。</li>
     * </ul>
     * {@code inbound} 为 null 时返回 null（try-with-resources 自动跳过）。
     */
    public AutoCloseable activateInboundLineage(LockPropagation inbound) {
        if (inbound == null) {
            return null;
        }
        CoroutineLineage lineage = new CoroutineLineage(inbound.scopeId(), inbound.scope().branchPath());
        if (inbound.hasActivePermit()) {
            return CoroutineLineages.activate(lineage);
        }
        return CoroutineLineages.activateInboundHint(lineage);
    }

    public void rejectBroadcastIfPermitActive(LockPropagation snapshot) {
        if (snapshot != null && snapshot.hasActivePermit()) {
            throw new LockAuthorityLeakException("active permit 下禁止 cast/broadcast");
        }
    }
}
