package com.ruoyi.system.service.impl;

import java.util.List;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import com.ruoyi.common.utils.StringUtils;
import com.ruoyi.system.domain.GmHotfixApplyLog;
import com.ruoyi.system.domain.GmHotfixClass;
import com.ruoyi.system.domain.GmHotfixPatch;
import com.ruoyi.system.mapper.GmHotfixApplyLogMapper;
import com.ruoyi.system.mapper.GmHotfixClassMapper;
import com.ruoyi.system.mapper.GmHotfixPatchMapper;
import com.ruoyi.system.service.IGmHotfixService;

/**
 * GM Java 热更 服务层实现
 *
 * @author playmore
 */
@Service
public class GmHotfixServiceImpl implements IGmHotfixService
{
    @Autowired
    private GmHotfixPatchMapper patchMapper;

    @Autowired
    private GmHotfixClassMapper classMapper;

    @Autowired
    private GmHotfixApplyLogMapper applyLogMapper;

    @Override
    @Transactional
    public String insertDraft(GmHotfixPatch patch, List<GmHotfixClass> classes)
    {
        if (StringUtils.isEmpty(patch.getPatchId()))
        {
            patch.setPatchId("HF" + System.currentTimeMillis());
        }
        patch.setStatus("DRAFT");
        patch.setClassCount(classes == null ? 0 : classes.size());
        if (StringUtils.isEmpty(patch.getBaselineOk()))
        {
            patch.setBaselineOk("1");
        }
        patchMapper.insertPatch(patch);
        if (classes != null)
        {
            for (GmHotfixClass c : classes)
            {
                c.setPatchId(patch.getPatchId());
                classMapper.insertClass(c);
            }
        }
        return patch.getPatchId();
    }

    @Override
    public List<GmHotfixPatch> selectPatchList(GmHotfixPatch query)
    {
        return patchMapper.selectPatchList(query);
    }

    @Override
    public GmHotfixPatch selectPatchByPatchId(String patchId)
    {
        return patchMapper.selectPatchByPatchId(patchId);
    }

    @Override
    public int updateStatus(String patchId, String status)
    {
        GmHotfixPatch patch = new GmHotfixPatch();
        patch.setPatchId(patchId);
        patch.setStatus(status);
        return patchMapper.updatePatch(patch);
    }

    @Override
    public int updatePatch(GmHotfixPatch patch)
    {
        return patchMapper.updatePatch(patch);
    }

    @Override
    public int insertApplyLog(GmHotfixApplyLog log)
    {
        return applyLogMapper.insertApplyLog(log);
    }

    @Override
    public List<GmHotfixClass> selectClassesByPatchId(String patchId)
    {
        return classMapper.selectClassesByPatchId(patchId);
    }

    @Override
    public List<String> selectFqcnListByPatchId(String patchId)
    {
        return classMapper.selectFqcnListByPatchId(patchId);
    }

    @Override
    public List<GmHotfixApplyLog> selectApplyLogsByPatchId(String patchId)
    {
        return applyLogMapper.selectApplyLogsByPatchId(patchId);
    }
}
