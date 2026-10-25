package com.ruoyi.system.domain;

import java.util.Date;
import java.util.List;
import com.fasterxml.jackson.annotation.JsonFormat;
import com.ruoyi.common.core.domain.BaseEntity;

/**
 * GM 热更补丁主表 gm_hotfix_patch
 *
 * @author playmore
 */
public class GmHotfixPatch extends BaseEntity
{
    private static final long serialVersionUID = 1L;

    private Long id;

    private String patchId;

    private String title;

    private String serverType;

    private String status;

    private Integer classCount;

    private String buildId;

    private String baselineOk;

    private String confirmBy;

    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private Date confirmTime;

    private String revertBy;

    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private Date revertTime;

    /** 列表展示：涉及类 fqcn（非表字段） */
    private List<String> fqcns;

    /** 详情：类明细（非表字段） */
    private List<GmHotfixClass> classes;

    /** 详情：应用日志（非表字段） */
    private List<GmHotfixApplyLog> applyLogs;

    public Long getId()
    {
        return id;
    }

    public void setId(Long id)
    {
        this.id = id;
    }

    public String getPatchId()
    {
        return patchId;
    }

    public void setPatchId(String patchId)
    {
        this.patchId = patchId;
    }

    public String getTitle()
    {
        return title;
    }

    public void setTitle(String title)
    {
        this.title = title;
    }

    public String getServerType()
    {
        return serverType;
    }

    public void setServerType(String serverType)
    {
        this.serverType = serverType;
    }

    public String getStatus()
    {
        return status;
    }

    public void setStatus(String status)
    {
        this.status = status;
    }

    public Integer getClassCount()
    {
        return classCount;
    }

    public void setClassCount(Integer classCount)
    {
        this.classCount = classCount;
    }

    public String getBuildId()
    {
        return buildId;
    }

    public void setBuildId(String buildId)
    {
        this.buildId = buildId;
    }

    public String getBaselineOk()
    {
        return baselineOk;
    }

    public void setBaselineOk(String baselineOk)
    {
        this.baselineOk = baselineOk;
    }

    public String getConfirmBy()
    {
        return confirmBy;
    }

    public void setConfirmBy(String confirmBy)
    {
        this.confirmBy = confirmBy;
    }

    public Date getConfirmTime()
    {
        return confirmTime;
    }

    public void setConfirmTime(Date confirmTime)
    {
        this.confirmTime = confirmTime;
    }

    public String getRevertBy()
    {
        return revertBy;
    }

    public void setRevertBy(String revertBy)
    {
        this.revertBy = revertBy;
    }

    public Date getRevertTime()
    {
        return revertTime;
    }

    public void setRevertTime(Date revertTime)
    {
        this.revertTime = revertTime;
    }

    public List<String> getFqcns()
    {
        return fqcns;
    }

    public void setFqcns(List<String> fqcns)
    {
        this.fqcns = fqcns;
    }

    public List<GmHotfixClass> getClasses()
    {
        return classes;
    }

    public void setClasses(List<GmHotfixClass> classes)
    {
        this.classes = classes;
    }

    public List<GmHotfixApplyLog> getApplyLogs()
    {
        return applyLogs;
    }

    public void setApplyLogs(List<GmHotfixApplyLog> applyLogs)
    {
        this.applyLogs = applyLogs;
    }
}
