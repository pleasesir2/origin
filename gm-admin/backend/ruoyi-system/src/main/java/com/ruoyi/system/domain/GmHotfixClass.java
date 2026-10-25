package com.ruoyi.system.domain;

/**
 * GM 热更补丁类明细 gm_hotfix_class
 *
 * @author playmore
 */
public class GmHotfixClass
{
    private Long id;

    private String patchId;

    private String fqcn;

    private String source;

    private String fileName;

    private String baselineSha256;

    private String applyMode;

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

    public String getFqcn()
    {
        return fqcn;
    }

    public void setFqcn(String fqcn)
    {
        this.fqcn = fqcn;
    }

    public String getSource()
    {
        return source;
    }

    public void setSource(String source)
    {
        this.source = source;
    }

    public String getFileName()
    {
        return fileName;
    }

    public void setFileName(String fileName)
    {
        this.fileName = fileName;
    }

    public String getBaselineSha256()
    {
        return baselineSha256;
    }

    public void setBaselineSha256(String baselineSha256)
    {
        this.baselineSha256 = baselineSha256;
    }

    public String getApplyMode()
    {
        return applyMode;
    }

    public void setApplyMode(String applyMode)
    {
        this.applyMode = applyMode;
    }
}
