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
 * GM - 远程 Groovy 脚本执行
 * <p>
 * 前端请求经本接口转发到 account 服的 {@code POST /groovy/execute}，
 * 再由 account 服通过 RPC 分发到 game / chat 节点执行。
 * 调用 account 服时使用 HMAC-SHA256 签名，密钥只保存在服务端配置，不下发前端。
 *
 * @author playmore
 */
@RestController
@RequestMapping("/gm/groovy")
public class GmGroovyController extends BaseController
{
    private static final Logger log = LoggerFactory.getLogger(GmGroovyController.class);

    /** account 服 HTTP 地址 */
    @Value("${gm.account-base-url}")
    private String accountBaseUrl;

    /** 与 account 服 groovy.remote.secret 对应的鉴权密钥 */
    @Value("${gm.groovy-secret}")
    private String groovySecret;

    private final RestTemplate restTemplate;

    private final ObjectMapper objectMapper = new ObjectMapper();

    public GmGroovyController()
    {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        // 脚本执行最长 30s（EventBus sendTimeout），HTTP 读取超时留足余量
        factory.setConnectTimeout(5000);
        factory.setReadTimeout(40000);
        this.restTemplate = new RestTemplate(factory);
    }

    /**
     * 执行 Groovy 脚本（scope=one 定向/负载均衡，scope=all 全节点 fan-out）
     */
    @PreAuthorize("@ss.hasPermi('gm:groovy:execute')")
    @Log(title = "Groovy脚本执行", businessType = BusinessType.OTHER)
    @PostMapping("/execute")
    public AjaxResult execute(@RequestBody GroovyExecuteBody body)
    {
        // 参数校验（与 account 服 GroovyRoutes 的边界校验保持一致）
        if (StringUtils.isBlank(body.getMethodName()))
        {
            return AjaxResult.error("缺少 methodName");
        }
        boolean hasPath = StringUtils.isNotBlank(body.getGroovyPath());
        boolean hasContent = StringUtils.isNotBlank(body.getScriptContent());
        if (!hasPath && !hasContent)
        {
            return AjaxResult.error("groovyPath 和 scriptContent 至少提供一个");
        }
        String scope = StringUtils.isBlank(body.getScope()) ? "one" : body.getScope();
        if (!"one".equals(scope) && !"all".equals(scope))
        {
            return AjaxResult.error("非法 scope: " + scope + "（仅支持 one / all）");
        }
        String serverType = StringUtils.isBlank(body.getServerType()) ? "game" : body.getServerType();

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("serverType", serverType);
        payload.put("scope", scope);
        if (body.getServerId() != null)
        {
            payload.put("serverId", body.getServerId());
        }
        if (hasContent)
        {
            payload.put("scriptContent", body.getScriptContent());
        }
        else
        {
            payload.put("groovyPath", body.getGroovyPath());
        }
        payload.put("methodName", body.getMethodName());
        payload.put("inputs", body.getInputs() == null ? "" : body.getInputs());

        String url = accountBaseUrl + "/groovy/execute";
        log.info("GM 转发 Groovy 执行: url={}, serverType={}, scope={}, serverId={}, methodName={}",
                url, serverType, scope, body.getServerId(), body.getMethodName());
        try
        {
            // 先序列化请求体，保证签名与发送的字节完全一致
            byte[] bodyBytes = objectMapper.writeValueAsBytes(payload);
            long timestamp = System.currentTimeMillis();
            // nonce 参与签名 + 一次性消费（account 侧 NonceReplayGuard），防签名在时间窗内重放
            String nonce = java.util.UUID.randomUUID().toString();
            String signature = HmacAuth.sign(groovySecret, "POST", "/groovy/execute", timestamp, bodyBytes, nonce);

            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);
            headers.set("X-Groovy-Signature", signature);
            headers.set("X-Groovy-Timestamp", String.valueOf(timestamp));
            headers.set("X-Auth-Nonce", nonce);
            String respBody = restTemplate.postForObject(url, new HttpEntity<>(bodyBytes, headers), String.class);
            // account 返回的是 JSON 字符串，解析后透传给前端做结构化展示
            Object data = StringUtils.isBlank(respBody) ? "" : objectMapper.readValue(respBody, Object.class);
            return AjaxResult.success("执行完成", data);
        }
        catch (Exception e)
        {
            log.error("GM 转发 Groovy 执行异常: url={}", url, e);
            return AjaxResult.error("调用 account 服失败: " + e.getMessage());
        }
    }

    /**
     * Groovy 执行请求体
     */
    public static class GroovyExecuteBody
    {
        /** 目标服务类型（game / chat） */
        private String serverType;
        /** 分发范围（one / all） */
        private String scope;
        /** 目标节点 serverId（仅 scope=one 定向时使用） */
        private Integer serverId;
        /** 本地脚本路径/名称（与 scriptContent 二选一） */
        private String groovyPath;
        /** 脚本源码内容（与 groovyPath 二选一，优先） */
        private String scriptContent;
        /** 执行的方法名 */
        private String methodName;
        /** 方法入参（空格分隔） */
        private String inputs;

        public String getServerType()
        {
            return serverType;
        }

        public void setServerType(String serverType)
        {
            this.serverType = serverType;
        }

        public String getScope()
        {
            return scope;
        }

        public void setScope(String scope)
        {
            this.scope = scope;
        }

        public Integer getServerId()
        {
            return serverId;
        }

        public void setServerId(Integer serverId)
        {
            this.serverId = serverId;
        }

        public String getGroovyPath()
        {
            return groovyPath;
        }

        public void setGroovyPath(String groovyPath)
        {
            this.groovyPath = groovyPath;
        }

        public String getScriptContent()
        {
            return scriptContent;
        }

        public void setScriptContent(String scriptContent)
        {
            this.scriptContent = scriptContent;
        }

        public String getMethodName()
        {
            return methodName;
        }

        public void setMethodName(String methodName)
        {
            this.methodName = methodName;
        }

        public String getInputs()
        {
            return inputs;
        }

        public void setInputs(String inputs)
        {
            this.inputs = inputs;
        }
    }
}
