package org.playmore.common.attr;

import io.vertx.core.json.JsonObject;

import java.util.Objects;

/**
 * 版本守卫打空之后的分类。
 * <p>
 * 布局版本和内容版本分开：增量打空后先看 {@code attrSchema}，不是当前布局就转迁移。
 * 迁移是否成功只看回读的 {@code attrSchema} 和代际，不看 {@code attrVersion}。
 */
public final class AttrUpdateGuard {

    public enum Verdict {
        /** 同一代际，库里的版本已经不小于本批，或迁移已经写成当前布局 */
        APPLIED,
        /** 文档不存在，或代际不同 */
        CONFLICT,
        /** 同一代际但版本仍更旧，或版本号读不出来；迁移尚未写成当前布局 */
        RETRY,
        /** 打空后库里的布局不是当前版本，必须走迁移写 */
        NEED_MIGRATION
    }

    private AttrUpdateGuard() {
    }

    /**
     * @param doc        含 {@code attrVersion}、{@code ownerEpoch}、{@code attrSchema} 的投影；不存在时传 null
     * @param update     带 {@code $set.attrVersion} 的更新
     * @param ownerEpoch 本批代际，{@code <= 0} 表示不加代际条件
     */
    public static Verdict classify(JsonObject doc, JsonObject update, long ownerEpoch) {
        if (doc == null) {
            return Verdict.CONFLICT;
        }
        if (!sameEpoch(doc, ownerEpoch)) {
            return Verdict.CONFLICT;
        }
        if (!Objects.equals(AttrPersistQuery.jsonLong(doc, "attrSchema"), (long) AttrPersistQuery.SCHEMA)) {
            return Verdict.NEED_MIGRATION;
        }
        Long pendingVersion = versionOf(update);
        Long dbVersion = AttrPersistQuery.jsonLong(doc, "attrVersion");
        if (pendingVersion == null || dbVersion == null) {
            return Verdict.RETRY;
        }
        if (dbVersion.longValue() >= pendingVersion.longValue()) {
            return Verdict.APPLIED;
        }
        return Verdict.RETRY;
    }

    /**
     * 迁移回读。当前布局且代际相同就是成功，重发同一条迁移是幂等的。
     */
    public static Verdict classifyMigration(JsonObject doc, long ownerEpoch) {
        if (doc == null || !sameEpoch(doc, ownerEpoch)) {
            return Verdict.CONFLICT;
        }
        return Objects.equals(AttrPersistQuery.jsonLong(doc, "attrSchema"), (long) AttrPersistQuery.SCHEMA)
                ? Verdict.APPLIED
                : Verdict.RETRY;
    }

    static boolean sameEpoch(JsonObject doc, long ownerEpoch) {
        if (ownerEpoch <= 0) {
            return true;
        }
        Long dbEpoch = AttrPersistQuery.jsonLong(doc, "ownerEpoch");
        return dbEpoch != null && dbEpoch.longValue() == ownerEpoch;
    }

    private static Long versionOf(JsonObject update) {
        JsonObject set = update == null ? null : update.getJsonObject("$set");
        return AttrPersistQuery.jsonLong(set, "attrVersion");
    }
}
