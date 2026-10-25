package com.ruoyi.system.mapper;

import java.util.List;
import com.ruoyi.system.domain.GmHotfixClass;

/**
 * GM 热更补丁类明细 数据层
 *
 * @author playmore
 */
public interface GmHotfixClassMapper
{
    public List<GmHotfixClass> selectClassesByPatchId(String patchId);

    public List<String> selectFqcnListByPatchId(String patchId);

    public int insertClass(GmHotfixClass hotfixClass);

    public int insertClassBatch(List<GmHotfixClass> list);
}
