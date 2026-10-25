package org.playmore.common.metrics.impl;

import org.playmore.common.metrics.Metric;

/**
 * 锁子系统指标（docs/refactor/52 §16.1）。禁止把 roleId / keyDigest / scopeId 等作为 tag。
 */
public enum LockMetric implements Metric {

    LOCAL_ACQUIRE_TOTAL("lock.local.acquire.total"),
    LOCAL_WAIT_DURATION("lock.local.wait.duration"),
    LOCAL_HOLD_DURATION("lock.local.hold.duration"),
    LOCAL_QUEUE_DEPTH("lock.local.queue.depth"),
    LOCAL_REJECTED_TOTAL("lock.local.rejected.total"),
    LOCAL_ACTIVE_KEYS("lock.local.active.keys"),
    LOCAL_FASTPATH_TOTAL("lock.local.fastpath.total"),
    LOCAL_REENTRY_REJECTED_TOTAL("lock.local.reentry.rejected.total"),
    HOLD_SLOW_TOTAL("lock.hold.slow.total"),

    OWNER_SCOPE_TOTAL("lock.owner.scope.total"),
    OWNER_SCOPE_DURATION("lock.owner.scope.duration"),
    OWNER_PERMIT_TOTAL("lock.owner.permit.total"),
    OWNER_PERMIT_WAIT_DURATION("lock.owner.permit.wait.duration"),
    OWNER_PERMIT_DURATION("lock.owner.permit.duration"),
    OWNER_ORPHANED_TOTAL("lock.owner.orphaned.total"),
    OWNER_MOVED_TOTAL("lock.owner.moved.total"),
    OWNER_EPOCH_STALE_TOTAL("lock.owner.epoch.stale.total"),
    OWNER_SHARD_STATE("lock.owner.shard.state"),
    PERMIT_DUPLICATE_TOTAL("lock.permit.duplicate.total"),
    STORE_LEASE_TOTAL("lock.store.lease.total"),
    STORE_FENCE_REJECTED_TOTAL("lock.store.fence.rejected.total"),
    STORE_RENEW_FAILURE_TOTAL("lock.store.renew.failure.total"),

    ACTOR_EPOCH_STALE_TOTAL("lock.actor.epoch.stale.total"),
    BULK_RECHECK_TOTAL("lock.bulk.recheck.total"),

    REENTRY_TOTAL("lock.reentry.total"),
    HINT_MALFORMED_TOTAL("lock.hint.malformed.total"),
    BRANCH_FORK_TOTAL("lock.branch.fork.total"),
    BRANCH_CONCURRENT_REJECTED_TOTAL("lock.branch.concurrent.rejected.total"),
    SHARD_EPOCH_CLAIM_TOTAL("lock.shard.epoch.claim.total"),
    SHARD_ROUTE_TABLE_RELOAD_TOTAL("lock.shard.route.table.reload.total"),

    ACQUIRE_WAIT("lock.acquire.wait"),
    HOLD_DURATION("lock.hold.duration"),
    ACQUIRE_RESULT("lock.acquire.result"),
    REENTRANT_TOTAL("lock.reentrant.total"),
    FASTPATH_TOTAL("lock.fastpath.total"),
    UPGRADE_REJECTED("lock.upgrade.rejected"),
    UPGRADE_INSTANT("lock.upgrade.instant"),
    DOWNGRADE_TOTAL("lock.downgrade.total"),
    DEADLOCK_DETECTED("lock.deadlock.detected"),
    LEAK_FORCED("lock.leak.forced"),
    DUPLICATE_CLOSE("lock.duplicate.close"),
    READERS_ACTIVE("lock.readers.active"),
    QUEUE_LENGTH("lock.queue.length"),
    ENTRIES_ACTIVE("lock.entries.active"),
    PERMITS_ACTIVE("lock.permits.active"),
    ;

    private final String name;

    LockMetric(String name) {
        this.name = name;
    }

    @Override
    public String toString() {
        return name;
    }
}
