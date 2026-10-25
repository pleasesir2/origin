package com.ruoyi.system.service;

import java.util.List;
import com.ruoyi.system.domain.GmHotfixApplyLog;
import com.ruoyi.system.domain.GmHotfixClass;
import com.ruoyi.system.domain.GmHotfixPatch;

/**
 * GM Java 热更 服务层
 *
 * @author playmore
 */
public interface IGmHotfixService
{
    /**
     * 创建 DRAFT 补丁（含源码类明细）
     */
    public String insertDraft(GmHotfixPatch patch, List<GmHotfixClass> classes);

    public List<GmHotfixPatch> selectPatchList(GmHotfixPatch query);

    public GmHotfixPatch selectPatchByPatchId(String patchId);

    public int updateStatus(String patchId, String status);

    public int updatePatch(GmHotfixPatch patch);

    public int insertApplyLog(GmHotfixApplyLog log);

    public List<GmHotfixClass> selectClassesByPatchId(String patchId);

    public List<String> selectFqcnListByPatchId(String patchId);

    public List<GmHotfixApplyLog> selectApplyLogsByPatchId(String patchId);
}
