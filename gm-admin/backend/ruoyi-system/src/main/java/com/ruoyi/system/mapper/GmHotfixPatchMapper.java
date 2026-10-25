package com.ruoyi.system.mapper;

import java.util.List;
import com.ruoyi.system.domain.GmHotfixPatch;

/**
 * GM 热更补丁主表 数据层
 *
 * @author playmore
 */
public interface GmHotfixPatchMapper
{
    public GmHotfixPatch selectPatchByPatchId(String patchId);

    public List<GmHotfixPatch> selectPatchList(GmHotfixPatch patch);

    public int insertPatch(GmHotfixPatch patch);

    public int updatePatch(GmHotfixPatch patch);
}
