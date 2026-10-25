package org.playmore.common.transport.lock;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.playmore.common.lock.LockScopeId;
import org.playmore.common.lock.LockScopeSnapshot;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.LockMetric;
import org.playmore.common.transport.proto.PbLockScopeHint;

import java.util.Base64;
import java.util.Optional;

/**
 * {@code x-lock-scope} ↔ {@link PbLockScopeHint}，无签名。解码失败返回 empty 并计数。
 */
public final class LockScopeHintCodec {

    private LockScopeHintCodec() {
    }

    public static String encode(LockScopeSnapshot scope) {
        LockScopeId id = scope.scopeId();
        PbLockScopeHint hint = PbLockScopeHint.newBuilder()
                .setOwnerInstanceId(id.ownerInstanceId())
                .setOwnerEpoch(id.ownerEpoch())
                .setScopeSeq(id.scopeSeq())
                .setBranchPath(ByteString.copyFrom(scope.branchPath()))
                .setMode(LockModes.toProto(scope.mode()))
                .build();
        return Base64.getUrlEncoder().withoutPadding().encodeToString(hint.toByteArray());
    }

    /**
     * @param maxBranchDepth {@code lock.reentry-hint.max-branch-depth}；越界视为损坏
     */
    public static Optional<DecodedHint> decode(String header, int maxBranchDepth) {
        if (header == null || header.isEmpty()) {
            return Optional.empty();
        }
        try {
            byte[] raw = Base64.getUrlDecoder().decode(header);
            PbLockScopeHint hint = PbLockScopeHint.parseFrom(raw);
            byte[] branch = hint.getBranchPath().toByteArray();
            if (branch.length > maxBranchDepth) {
                MetricsManager.increment(LockMetric.HINT_MALFORMED_TOTAL, "reason", "depth");
                return Optional.empty();
            }
            LockScopeId scopeId = new LockScopeId(
                    hint.getOwnerInstanceId(), hint.getOwnerEpoch(), hint.getScopeSeq());
            return Optional.of(new DecodedHint(scopeId, branch,
                    LockModes.fromProto(hint.getMode(), LockScopeSnapshot.Mode.HINT_ONLY)));
        } catch (IllegalArgumentException | InvalidProtocolBufferException e) {
            MetricsManager.increment(LockMetric.HINT_MALFORMED_TOTAL, "reason", "decode");
            return Optional.empty();
        }
    }

    public record DecodedHint(LockScopeId scopeId, byte[] branchPath, LockScopeSnapshot.Mode mode) {
        public DecodedHint {
            mode = mode == null ? LockScopeSnapshot.Mode.HINT_ONLY : mode;
        }
    }
}
