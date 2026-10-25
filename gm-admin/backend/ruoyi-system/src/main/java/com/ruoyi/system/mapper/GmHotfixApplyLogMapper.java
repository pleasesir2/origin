package com.ruoyi.system.mapper;

import java.util.List;
import com.ruoyi.system.domain.GmHotfixApplyLog;

/**
 * GM 热更应用日志 数据层
 *
 * @author playmore
 */
public interface GmHotfixApplyLogMapper
{
    public List<GmHotfixApplyLog> selectApplyLogsByPatchId(String patchId);

    public int insertApplyLog(GmHotfixApplyLog log);
}
