package com.ruoyi.web.controller.gm;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.ruoyi.common.annotation.Log;
import com.ruoyi.common.core.controller.BaseController;
import com.ruoyi.common.core.domain.AjaxResult;
import com.ruoyi.common.core.page.TableDataInfo;
import com.ruoyi.common.enums.BusinessType;
import com.ruoyi.common.utils.HmacAuth;
import com.ruoyi.common.utils.StringUtils;
import com.ruoyi.system.domain.GmHotfixApplyLog;
import com.ruoyi.system.domain.GmHotfixClass;
import com.ruoyi.system.domain.GmHotfixPatch;
import com.ruoyi.system.service.IGmHotfixService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.multipart.MultipartFile;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * GM - Java 热更平台（上传补丁、灰度/全量发布、撤销、节点查询）
 *
 * @author playmore
 */
@RestController
@RequestMapping("/gm/hotfix")
public class GmHotfixController extends BaseController
{
    private static final Logger log = LoggerFactory.getLogger(GmHotfixController.class);

    private static final Pattern PACKAGE_PATTERN = Pattern.compile("(?m)^\\s*package\\s+([\\w.]+)\\s*;");

    private static final Pattern TYPE_PATTERN = Pattern.compile(
            "(?m)^\\s*(?:public\\s+)?(?:abstract\\s+|final\\s+|sealed\\s+|non-sealed\\s+)*"
                    + "(?:class|interface|enum|record)\\s+(\\w+)");

    @Value("${gm.account-base-url}")
    private String accountBaseUrl;

    @Value("${gm.hotfix-secret}")
    private String hotfixSecret;

    @Autowired
    private IGmHotfixService hotfixService;

    private final RestTemplate restTemplate;

    private final ObjectMapper objectMapper = new ObjectMapper();

    public GmHotfixController()
    {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(5000);
        factory.setReadTimeout(70000);
        this.restTemplate = new RestTemplate(factory);
    }

    /**
     * 上传多个 .java 源文件，解析 fqcn 并创建 DRAFT 补丁
     */
    @PreAuthorize("@ss.hasPermi('gm:hotfix:push')")
    @Log(title = "Java热更", businessType = BusinessType.OTHER)
    @PostMapping("/upload")
    public AjaxResult upload(
            @RequestParam("files") MultipartFile[] files,
            @RequestParam("serverType") String serverType,
            @RequestParam(value = "title", required = false) String title)
    {
        if (files == null || files.length == 0)
        {
            return AjaxResult.error("请至少上传一个 .java 文件");
        }
        if (StringUtils.isBlank(serverType))
        {
            return AjaxResult.error("缺少 serverType");
        }
        List<GmHotfixClass> classes = new ArrayList<>();
        Map<String, String> fqcnSeen = new HashMap<>();
        for (MultipartFile file : files)
        {
            if (file == null || file.isEmpty())
            {
                continue;
            }
            String originalName = file.getOriginalFilename();
            if (originalName == null || !originalName.endsWith(".java"))
            {
                return AjaxResult.error("仅支持 .java 文件: " + originalName);
            }
            String source;
            try
            {
                source = new String(file.getBytes(), StandardCharsets.UTF_8);
            }
            catch (Exception e)
            {
                return AjaxResult.error("读取文件失败: " + originalName);
            }
            String fqcn = parseFqcn(source);
            if (fqcn == null)
            {
                return AjaxResult.error("无法解析 fqcn: " + originalName);
            }
            if (fqcnSeen.containsKey(fqcn))
            {
                return AjaxResult.error("重复的类: " + fqcn);
            }
            fqcnSeen.put(fqcn, originalName);
            GmHotfixClass cls = new GmHotfixClass();
            cls.setFqcn(fqcn);
            cls.setSource(source);
            cls.setFileName(originalName);
            classes.add(cls);
        }
        if (classes.isEmpty())
        {
            return AjaxResult.error("没有有效的 .java 文件");
        }
        GmHotfixPatch patch = new GmHotfixPatch();
        patch.setServerType(serverType.trim());
        patch.setTitle(StringUtils.isBlank(title) ? "热更 " + patch.getServerType() : title.trim());
        patch.setCreateBy(getUsername());
        patch.setCreateTime(new Date());
        String patchId = hotfixService.insertDraft(patch, classes);
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("patchId", patchId);
        data.put("classCount", classes.size());
        data.put("fqcns", new ArrayList<>(fqcnSeen.keySet()));
        return AjaxResult.success("草稿已创建", data);
    }

    /**
     * 灰度到单节点（scope=one）
     */
    @PreAuthorize("@ss.hasPermi('gm:hotfix:push')")
    @Log(title = "Java热更", businessType = BusinessType.OTHER)
    @PostMapping("/gray")
    public AjaxResult gray(@RequestBody HotfixPatchScopeBody body)
    {
        if (StringUtils.isBlank(body.getPatchId()))
        {
            return AjaxResult.error("缺少 patchId");
        }
        if (body.getServerId() == null)
        {
            return AjaxResult.error("灰度必须指定 serverId");
        }
        return pushPatch(body.getPatchId(), "one", body.getServerId(), "GRAY");
    }

    /**
     * 全量发布（scope=all）
     */
    @PreAuthorize("@ss.hasPermi('gm:hotfix:push')")
    @Log(title = "Java热更", businessType = BusinessType.OTHER)
    @PostMapping("/publish")
    public AjaxResult publish(@RequestBody HotfixPatchBody body)
    {
        if (StringUtils.isBlank(body.getPatchId()))
        {
            return AjaxResult.error("缺少 patchId");
        }
        return pushPatch(body.getPatchId(), "all", null, "ACTIVE");
    }

    /**
     * 撤销补丁
     */
    @PreAuthorize("@ss.hasPermi('gm:hotfix:revert')")
    @Log(title = "Java热更", businessType = BusinessType.OTHER)
    @PostMapping("/revert")
    public AjaxResult revert(@RequestBody HotfixRevertBody body)
    {
        if (StringUtils.isBlank(body.getPatchId()))
        {
            return AjaxResult.error("缺少 patchId");
        }
        GmHotfixPatch patch = hotfixService.selectPatchByPatchId(body.getPatchId());
        if (patch == null)
        {
            return AjaxResult.error("补丁不存在: " + body.getPatchId());
        }
        String scope = StringUtils.isBlank(body.getScope()) ? "all" : body.getScope();
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("serverType", patch.getServerType());
        payload.put("scope", scope);
        payload.put("patchId", patch.getPatchId());
        if (body.getServerId() != null)
        {
            payload.put("serverId", body.getServerId());
        }
        try
        {
            Map<String, Object> resp = postHotfix("/hotfix/revert", payload);
            recordApplyLogs(patch.getPatchId(), patch.getServerType(), resp, getUsername());
            if (!isSuccess(resp))
            {
                return AjaxResult.error("撤销失败", resp);
            }
            GmHotfixPatch update = new GmHotfixPatch();
            update.setPatchId(patch.getPatchId());
            update.setStatus("REVERTED");
            update.setRevertBy(getUsername());
            update.setRevertTime(new Date());
            hotfixService.updatePatch(update);
            return AjaxResult.success("撤销完成", resp);
        }
        catch (Exception e)
        {
            log.error("热更撤销异常: patchId={}", body.getPatchId(), e);
            return AjaxResult.error("调用 account 服失败: " + e.getMessage());
        }
    }

    /**
     * 补丁列表（MySQL 元数据）
     */
    @PreAuthorize("@ss.hasPermi('gm:hotfix:list')")
    @GetMapping("/list")
    public TableDataInfo list(GmHotfixPatch query)
    {
        startPage();
        List<GmHotfixPatch> list = hotfixService.selectPatchList(query);
        for (GmHotfixPatch p : list)
        {
            p.setFqcns(hotfixService.selectFqcnListByPatchId(p.getPatchId()));
        }
        return getDataTable(list);
    }

    /**
     * 节点列表（转发 account /hotfix/query）
     */
    @PreAuthorize("@ss.hasPermi('gm:hotfix:list')")
    @GetMapping("/nodes")
    public AjaxResult nodes(@RequestParam("serverType") String serverType)
    {
        if (StringUtils.isBlank(serverType))
        {
            return AjaxResult.error("缺少 serverType");
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("serverType", serverType);
        try
        {
            Map<String, Object> resp = postHotfix("/hotfix/query", payload);
            if (!isSuccess(resp))
            {
                return AjaxResult.error("查询节点失败", resp);
            }
            log.info("查询节点成功: {}", resp);
            return AjaxResult.success(resp);
        }
        catch (Exception e)
        {
            log.error("查询热更节点异常: serverType={}", serverType, e);
            return AjaxResult.error("调用 account 服失败: " + e.getMessage());
        }
    }

    /**
     * 人工确认 PENDING_CONFIRM 补丁
     */
    @PreAuthorize("@ss.hasPermi('gm:hotfix:push')")
    @Log(title = "Java热更", businessType = BusinessType.OTHER)
    @PostMapping("/confirm")
    public AjaxResult confirm(@RequestBody HotfixPatchBody body)
    {
        if (StringUtils.isBlank(body.getPatchId()))
        {
            return AjaxResult.error("缺少 patchId");
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("patchId", body.getPatchId());
        try
        {
            Map<String, Object> resp = postHotfix("/hotfix/confirm", payload);
            if (!isSuccess(resp))
            {
                return AjaxResult.error("确认失败", resp);
            }
            GmHotfixPatch update = new GmHotfixPatch();
            update.setPatchId(body.getPatchId());
            update.setStatus("ACTIVE");
            update.setConfirmBy(getUsername());
            update.setConfirmTime(new Date());
            update.setBaselineOk("1");
            hotfixService.updatePatch(update);
            return AjaxResult.success("已确认", resp);
        }
        catch (Exception e)
        {
            log.error("热更确认异常: patchId={}", body.getPatchId(), e);
            return AjaxResult.error("调用 account 服失败: " + e.getMessage());
        }
    }

    /**
     * 补丁详情（含源码类与应用日志）
     */
    @PreAuthorize("@ss.hasPermi('gm:hotfix:list')")
    @GetMapping("/{patchId}")
    public AjaxResult detail(@PathVariable("patchId") String patchId)
    {
        GmHotfixPatch patch = hotfixService.selectPatchByPatchId(patchId);
        if (patch == null)
        {
            return AjaxResult.error("补丁不存在");
        }
        patch.setClasses(hotfixService.selectClassesByPatchId(patchId));
        patch.setApplyLogs(hotfixService.selectApplyLogsByPatchId(patchId));
        return AjaxResult.success(patch);
    }

    private AjaxResult pushPatch(String patchId, String scope, Integer serverId, String successStatus)
    {
        GmHotfixPatch patch = hotfixService.selectPatchByPatchId(patchId);
        if (patch == null)
        {
            return AjaxResult.error("补丁不存在: " + patchId);
        }
        List<GmHotfixClass> classes = hotfixService.selectClassesByPatchId(patchId);
        if (classes == null || classes.isEmpty())
        {
            return AjaxResult.error("补丁无源码类");
        }
        Map<String, String> sources = new LinkedHashMap<>();
        for (GmHotfixClass c : classes)
        {
            sources.put(c.getFqcn(), c.getSource());
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("serverType", patch.getServerType());
        payload.put("scope", scope);
        payload.put("patchId", patchId);
        payload.put("sources", sources);
        if (serverId != null)
        {
            payload.put("serverId", serverId);
        }
        try
        {
            Map<String, Object> resp = postHotfix("/hotfix/push", payload);
            recordApplyLogs(patchId, patch.getServerType(), resp, getUsername());
            if (!isSuccess(resp))
            {
                return AjaxResult.error("推送失败", resp);
            }
            GmHotfixPatch update = new GmHotfixPatch();
            update.setPatchId(patchId);
            update.setStatus(successStatus);
            String buildId = textOrEmpty(resp, "buildId");
            if (StringUtils.isNotEmpty(buildId))
            {
                update.setBuildId(buildId);
            }
            hotfixService.updatePatch(update);
            return AjaxResult.success("推送完成", resp);
        }
        catch (Exception e)
        {
            log.error("热更推送异常: patchId={}, scope={}", patchId, scope, e);
            return AjaxResult.error("调用 account 服失败: " + e.getMessage());
        }
    }

    /**
     * 解析 account 响应为普通 Map（不能返回 Jackson2 的 JsonNode：Spring Boot 4 的
     * HTTP 序列化器是 Jackson3，会把跨代的 JsonNode 当 Bean 按 getter 序列化）
     */
    private Map<String, Object> postHotfix(String path, Map<String, Object> payload) throws Exception
    {
        byte[] bodyBytes = objectMapper.writeValueAsBytes(payload);
        long timestamp = System.currentTimeMillis();
        // nonce 参与签名 + 一次性消费（account 侧 NonceReplayGuard），防签名在时间窗内重放
        String nonce = java.util.UUID.randomUUID().toString();
        String signature = HmacAuth.sign(hotfixSecret, "POST", path, timestamp, bodyBytes, nonce);
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Hotfix-Signature", signature);
        headers.set("X-Hotfix-Timestamp", String.valueOf(timestamp));
        headers.set("X-Auth-Nonce", nonce);
        String url = accountBaseUrl + path;
        log.info("GM 转发热更: url={}, payloadKeys={}", url, payload.keySet());
        String respBody = restTemplate.postForObject(url, new HttpEntity<>(bodyBytes, headers), String.class);
        if (StringUtils.isBlank(respBody))
        {
            return new LinkedHashMap<>();
        }
        return objectMapper.readValue(respBody, new TypeReference<LinkedHashMap<String, Object>>() {});
    }

    private static boolean isSuccess(Map<String, Object> resp)
    {
        if (resp == null)
        {
            return false;
        }
        Object code = resp.get("code");
        return code instanceof Number n && n.intValue() == 0;
    }

    private void recordApplyLogs(String patchId, String serverType, Map<String, Object> resp, String operator)
    {
        if (resp == null)
        {
            return;
        }
        Date now = new Date();
        Object results = resp.get("results");
        if (results instanceof Map<?, ?> resultmap && !resultmap.isEmpty())
        {
            for (Map.Entry<?, ?> entry : resultmap.entrySet())
            {
                String key = String.valueOf(entry.getKey());
                int serverId = parseIntSafe(key, 0);
                @SuppressWarnings("unchecked")
                Map<String, Object> node = entry.getValue() instanceof Map
                        ? (Map<String, Object>) entry.getValue() : null;
                writeApplyLog(patchId, serverType, serverId, node, operator, now);
            }
            return;
        }
        Object serverIdObj = resp.get("serverId");
        int serverId = serverIdObj instanceof Number n ? n.intValue() : 0;
        writeApplyLog(patchId, serverType, serverId, resp, operator, now);
    }

    private void writeApplyLog(String patchId, String serverType, int serverId, Map<String, Object> node,
                               String operator, Date applyTime)
    {
        GmHotfixApplyLog row = new GmHotfixApplyLog();
        row.setPatchId(patchId);
        row.setServerType(serverType);
        row.setServerId(serverId);
        row.setBuildId(textOrEmpty(node, "buildId"));
        row.setResult(isSuccess(node) ? "SUCCESS" : "FAIL");
        row.setMessage(buildLogMessage(node));
        row.setApplyTime(applyTime);
        row.setOperator(operator);
        hotfixService.insertApplyLog(row);
    }

    private static String buildLogMessage(Map<String, Object> node)
    {
        if (node == null)
        {
            return "";
        }
        String msg = textOrEmpty(node, "message");
        try
        {
            return objectMapperStatic.writeValueAsString(node);
        }
        catch (Exception e)
        {
            return msg;
        }
    }

    private static final ObjectMapper objectMapperStatic = new ObjectMapper();

    private static String textOrEmpty(Map<String, Object> node, String field)
    {
        if (node == null)
        {
            return "";
        }
        Object value = node.get(field);
        return value == null ? "" : String.valueOf(value);
    }

    private static int parseIntSafe(String s, int defaultVal)
    {
        try
        {
            return Integer.parseInt(s);
        }
        catch (NumberFormatException e)
        {
            return defaultVal;
        }
    }

    /** 从源码解析 fqcn（package + 首个顶层类型） */
    static String parseFqcn(String source)
    {
        String pkg = "";
        Matcher pm = PACKAGE_PATTERN.matcher(source);
        if (pm.find())
        {
            pkg = pm.group(1);
        }
        Matcher cm = TYPE_PATTERN.matcher(source);
        if (!cm.find())
        {
            return null;
        }
        String simple = cm.group(1);
        return pkg.isEmpty() ? simple : pkg + "." + simple;
    }

    public static class HotfixPatchBody
    {
        private String patchId;

        public String getPatchId()
        {
            return patchId;
        }

        public void setPatchId(String patchId)
        {
            this.patchId = patchId;
        }
    }

    public static class HotfixPatchScopeBody extends HotfixPatchBody
    {
        private Integer serverId;

        public Integer getServerId()
        {
            return serverId;
        }

        public void setServerId(Integer serverId)
        {
            this.serverId = serverId;
        }
    }

    public static class HotfixRevertBody extends HotfixPatchScopeBody
    {
        private String scope;

        public String getScope()
        {
            return scope;
        }

        public void setScope(String scope)
        {
            this.scope = scope;
        }
    }
}
