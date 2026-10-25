package com.ruoyi.web.controller.gm;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ruoyi.common.annotation.Log;
import com.ruoyi.common.core.controller.BaseController;
import com.ruoyi.common.core.domain.AjaxResult;
import com.ruoyi.common.enums.BusinessType;
import com.ruoyi.common.utils.HmacAuth;
import com.ruoyi.common.utils.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestTemplate;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * GM - 私聊黑名单管理（docs/refactor/45 §9.2）
 * <p>
 * 前端请求经本接口转发到 account 服 {@code POST /chat-block/*}，
 * 再由 account 服经 RPC（AccountToChat）直调 chat 节点执行。
 * 调用 account 服时使用 HMAC-SHA256 签名（独立密钥 {@code gm.chat-block-secret}），
 * 密钥只保存在服务端配置，不下发前端。
 *
 * @author playmore
 */
@RestController
@RequestMapping("/gm/chatBlock")
public class GmChatBlockController extends BaseController
{
    private static final Logger log = LoggerFactory.getLogger(GmChatBlockController.class);

    /** account 服 HTTP 地址 */
    @Value("${gm.account-base-url}")
    private String accountBaseUrl;

    /** 与 account 服 chat.gm.secret 对应的鉴权密钥（独立于 groovy/hotfix） */
    @Value("${gm.chat-block-secret}")
    private String chatBlockSecret;

    private final RestTemplate restTemplate;

    private final ObjectMapper objectMapper = new ObjectMapper();

    public GmChatBlockController()
    {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        // account → chat RPC 超时 3s，HTTP 读取超时留足余量
        factory.setConnectTimeout(5000);
        factory.setReadTimeout(10000);
        this.restTemplate = new RestTemplate(factory);
    }

    /**
     * 查询玩家黑名单列表
     */
    @PreAuthorize("@ss.hasPermi('gm:chatBlock:list')")
    @Log(title = "私聊黑名单-查询", businessType = BusinessType.OTHER)
    @PostMapping("/list")
    public AjaxResult list(@RequestBody ChatBlockBody body)
    {
        if (body.getRoleId() == null || body.getRoleId() <= 0)
        {
            return AjaxResult.error("缺少 roleId（>0）");
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("roleId", body.getRoleId());
        payload.put("limit", body.getLimit() == null || body.getLimit() <= 0 ? 100 : body.getLimit());
        return forward("/chat-block/list", payload, "查询黑名单");
    }

    /**
     * GM 强制拉黑（跳过上限校验 + 审计标记）
     */
    @PreAuthorize("@ss.hasPermi('gm:chatBlock:add')")
    @Log(title = "私聊黑名单-拉黑", businessType = BusinessType.INSERT)
    @PostMapping("/add")
    public AjaxResult add(@RequestBody ChatBlockBody body)
    {
        if (body.getRoleId() == null || body.getRoleId() <= 0
                || body.getTargetRoleId() == null || body.getTargetRoleId() <= 0)
        {
            return AjaxResult.error("缺少 roleId / targetRoleId（均需 >0）");
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("roleId", body.getRoleId());
        payload.put("targetRoleId", body.getTargetRoleId());
        payload.put("targetName", body.getTargetName() == null ? "" : body.getTargetName());
        payload.put("operator", currentOperator());
        return forward("/chat-block/add", payload, "拉黑");
    }

    /**
     * GM 强制解除（被解除者下次私聊立即放行）
     */
    @PreAuthorize("@ss.hasPermi('gm:chatBlock:remove')")
    @Log(title = "私聊黑名单-解除", businessType = BusinessType.DELETE)
    @PostMapping("/remove")
    public AjaxResult remove(@RequestBody ChatBlockBody body)
    {
        if (body.getRoleId() == null || body.getRoleId() <= 0
                || body.getTargetRoleId() == null || body.getTargetRoleId() <= 0)
        {
            return AjaxResult.error("缺少 roleId / targetRoleId（均需 >0）");
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("roleId", body.getRoleId());
        payload.put("targetRoleId", body.getTargetRoleId());
        payload.put("operator", currentOperator());
        return forward("/chat-block/remove", payload, "解除拉黑");
    }

    /**
     * GM 清空玩家黑名单（处置骚扰投诉等场景）
     */
    @PreAuthorize("@ss.hasPermi('gm:chatBlock:clear')")
    @Log(title = "私聊黑名单-清空", businessType = BusinessType.CLEAN)
    @PostMapping("/clear")
    public AjaxResult clear(@RequestBody ChatBlockBody body)
    {
        if (body.getRoleId() == null || body.getRoleId() <= 0)
        {
            return AjaxResult.error("缺少 roleId（>0）");
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("roleId", body.getRoleId());
        payload.put("operator", currentOperator());
        return forward("/chat-block/clear", payload, "清空黑名单");
    }

    // ==================== 内部 ====================

    /** 统一 HMAC 转发（先序列化请求体，保证签名与发送的字节完全一致） */
    private AjaxResult forward(String path, Map<String, Object> payload, String action)
    {
        if (StringUtils.isBlank(chatBlockSecret))
        {
            return AjaxResult.error("未配置 gm.chat-block-secret，无法转发（需与 account 服 chat.gm.secret 一致）");
        }
        String url = accountBaseUrl + path;
        log.info("GM 转发黑名单{}: url={}, payload={}", action, url, payload);
        try
        {
            byte[] bodyBytes = objectMapper.writeValueAsBytes(payload);
            long timestamp = System.currentTimeMillis();
            String nonce = java.util.UUID.randomUUID().toString();
            String signature = HmacAuth.sign(chatBlockSecret, "POST", path, timestamp, bodyBytes, nonce);

            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);
            headers.set("X-ChatBlock-Signature", signature);
            headers.set("X-ChatBlock-Timestamp", String.valueOf(timestamp));
            headers.set("X-Auth-Nonce", nonce);
            String respBody = restTemplate.postForObject(url, new HttpEntity<>(bodyBytes, headers), String.class);
            Object data = StringUtils.isBlank(respBody) ? "" : objectMapper.readValue(respBody, Object.class);
            return AjaxResult.success(action + "完成", data);
        }
        catch (Exception e)
        {
            log.error("GM 转发黑名单{}异常: url={}", action, url, e);
            return AjaxResult.error("调用 account 服失败: " + e.getMessage());
        }
    }

    /** 审计用操作人（登录账号名；account 侧落入 chat 审计日志） */
    private String currentOperator()
    {
        try
        {
            return String.valueOf(getLoginUser().getUsername());
        }
        catch (Exception e)
        {
            return "gm";
        }
    }

    /**
     * 黑名单操作请求体
     */
    public static class ChatBlockBody
    {
        /** 黑名单归属者 roleId */
        private Long roleId;
        /** 被拉黑者 roleId（add/remove 必填） */
        private Long targetRoleId;
        /** 被拉黑者昵称快照（展示用，可空） */
        private String targetName;
        /** 列表条数上限（list 用，默认 100） */
        private Integer limit;

        public Long getRoleId()
        {
            return roleId;
        }

        public void setRoleId(Long roleId)
        {
            this.roleId = roleId;
        }

        public Long getTargetRoleId()
        {
            return targetRoleId;
        }

        public void setTargetRoleId(Long targetRoleId)
        {
            this.targetRoleId = targetRoleId;
        }

        public String getTargetName()
        {
            return targetName;
        }

        public void setTargetName(String targetName)
        {
            this.targetName = targetName;
        }

        public Integer getLimit()
        {
            return limit;
        }

        public void setLimit(Integer limit)
        {
            this.limit = limit;
        }
    }
}
