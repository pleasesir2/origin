package org.playmore.common.transport.util;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import org.junit.Before;
import org.junit.Test;
import org.playmore.common.login.proto.BeginGameRq;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;
import org.playmore.common.transport.proto.RpcRouteMeta;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * {@link ProtoLogSanitizer} 脱敏语义测试（安全审计 issue 3 回归）。
 * <p>
 * 重点回归：sanitize 必须递归下钻嵌套消息 ——
 * {@code RpcResponse.rpc_request}（oneof 嵌套 {@code RpcRequest}，内含 body/payload）
 * 是历史上实现只扫顶层字段时的泄漏路径。
 */
public class ProtoLogSanitizerTest {

    private static final String SECRET_BODY = "SECRETPAYLOAD_BODY";
    private static final String SECRET_TOKEN = "eyJhbGciOi.SECRETTOKEN";

    /** 开关默认关（不脱敏），除开关用例外全部显式打开 */
    @Before
    public void setUp() {
        ProtoLogSanitizer.setEnabled(true);
    }

    @Test
    public void topLevelBytesBodyRedacted() {
        RpcRequest request = RpcRequest.newBuilder()
                .setBody(ByteString.copyFromUtf8(SECRET_BODY))
                .build();
        String log = ProtoLogSanitizer.safeLog(request);
        assertFalse(log.contains(SECRET_BODY));
        assertTrue(log.contains("redacted:" + SECRET_BODY.length()));
    }

    @Test
    public void nestedRpcRequestBodyRedacted() {
        RpcRequest inner = RpcRequest.newBuilder()
                .setBody(ByteString.copyFromUtf8(SECRET_BODY))
                .setRouteMeta(RpcRouteMeta.newBuilder().putTags("k", "v").build())
                .build();
        RpcResponse response = RpcResponse.newBuilder()
                .setCode(0)
                .setRpcRequest(inner)
                .build();
        String log = ProtoLogSanitizer.safeLog(response);
        assertFalse("嵌套 RpcRequest.body 明文泄漏", log.contains(SECRET_BODY));
        assertTrue(log.contains("redacted:" + SECRET_BODY.length()));

        // sanitize：嵌套 body 替换为占位符，oneof 分支保持 rpc_request，未命中的 route_meta 原样
        Message sanitized = ProtoLogSanitizer.sanitize(response);
        assertNotSame(response, sanitized);
        RpcResponse sanitizedResponse = (RpcResponse) sanitized;
        assertEquals("<redacted:" + SECRET_BODY.length() + ">",
                sanitizedResponse.getRpcRequest().getBody().toStringUtf8());
        assertEquals("v", sanitizedResponse.getRpcRequest().getRouteMeta().getTagsOrThrow("k"));
    }

    @Test
    public void nestedCleanMessageAvoidsCopy() {
        // RpcResponse 描述符声明了 rpc_request（深层敏感），但字段未赋值时
        // 不得为脱敏做无谓深拷贝 —— 仍应返回原实例
        RpcResponse response = RpcResponse.newBuilder()
                .setCode(0)
                .setMessage("ok")
                .build();
        assertSame(response, ProtoLogSanitizer.sanitize(response));
    }

    @Test
    public void stringTokenRedacted() {
        BeginGameRq request = BeginGameRq.newBuilder()
                .setAccountId(1L)
                .setToken(SECRET_TOKEN)
                .build();
        String log = ProtoLogSanitizer.safeLog(request);
        assertFalse("token 明文泄漏", log.contains(SECRET_TOKEN));
        assertTrue(log.contains("<redacted>"));
    }

    @Test
    public void cleanMessageFastPathReturnsSameInstance() {
        // 全深层无敏感字段：零遍历快路径，直接返回原实例
        BeginGameRq request = BeginGameRq.newBuilder()
                .setAccountId(1L)
                .setZoneId(1001)
                .build();
        assertSame(request, ProtoLogSanitizer.sanitize(request));
    }

    @Test
    public void disabledSwitchPassesThrough() {
        // 开关关闭（默认）：不脱敏，原样返回同一实例 / 原始文本
        ProtoLogSanitizer.setEnabled(false);
        RpcRequest request = RpcRequest.newBuilder()
                .setBody(ByteString.copyFromUtf8(SECRET_BODY))
                .build();
        String log = ProtoLogSanitizer.safeLog(request);
        assertTrue(log.contains(SECRET_BODY));
        assertSame(request, ProtoLogSanitizer.sanitize(request));
    }

    @Test
    public void nonProtoMessagePassesThrough() {
        String text = "plain log line";
        assertEquals(text, ProtoLogSanitizer.safeLog(text));
    }
}
