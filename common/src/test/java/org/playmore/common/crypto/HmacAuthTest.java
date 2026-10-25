package org.playmore.common.crypto;

import org.junit.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * {@link HmacAuth} 单元测试。
 *
 * @author playmore
 */
public class HmacAuthTest {

    private static final String SECRET = "a-strong-secret-for-hmac-256!!";
    private static final String METHOD = "POST";
    private static final String PATH = "/groovy/execute";
    private static final byte[] BODY = "{\"key\":\"value\"}".getBytes(StandardCharsets.UTF_8);

    @Test
    public void signShouldProduceNonEmptySignature() {
        long timestamp = System.currentTimeMillis();
        String signature = HmacAuth.sign(SECRET, METHOD, PATH, timestamp, BODY);
        assertNotNull(signature);
        assertFalse(signature.isEmpty());
    }

    @Test
    public void verifyShouldPassWithValidSignature() {
        long timestamp = System.currentTimeMillis();
        String signature = HmacAuth.sign(SECRET, METHOD, PATH, timestamp, BODY);
        assertTrue(HmacAuth.verify(SECRET, METHOD, PATH, timestamp, BODY, signature));
    }

    @Test
    public void verifyShouldFailWithWrongSecret() {
        long timestamp = System.currentTimeMillis();
        String signature = HmacAuth.sign(SECRET, METHOD, PATH, timestamp, BODY);
        assertFalse(HmacAuth.verify("wrong-secret", METHOD, PATH, timestamp, BODY, signature));
    }

    @Test
    public void verifyShouldFailWithTamperedBody() {
        long timestamp = System.currentTimeMillis();
        String signature = HmacAuth.sign(SECRET, METHOD, PATH, timestamp, BODY);
        byte[] otherBody = "tampered".getBytes(StandardCharsets.UTF_8);
        assertFalse(HmacAuth.verify(SECRET, METHOD, PATH, timestamp, otherBody, signature));
    }

    @Test
    public void verifyShouldFailWithTamperedPath() {
        long timestamp = System.currentTimeMillis();
        String signature = HmacAuth.sign(SECRET, METHOD, PATH, timestamp, BODY);
        assertFalse(HmacAuth.verify(SECRET, METHOD, "/other/path", timestamp, BODY, signature));
    }

    @Test
    public void verifyShouldFailWithExpiredTimestamp() {
        long oldTimestamp = System.currentTimeMillis() - 10 * 60 * 1000L;
        String signature = HmacAuth.sign(SECRET, METHOD, PATH, oldTimestamp, BODY);
        assertFalse(HmacAuth.verify(SECRET, METHOD, PATH, oldTimestamp, BODY, signature));
    }

    @Test
    public void verifyShouldFailWithFutureTimestamp() {
        long futureTimestamp = System.currentTimeMillis() + 10 * 60 * 1000L;
        String signature = HmacAuth.sign(SECRET, METHOD, PATH, futureTimestamp, BODY);
        assertFalse(HmacAuth.verify(SECRET, METHOD, PATH, futureTimestamp, BODY, signature));
    }

    @Test
    public void verifyShouldFailWithWrongSignature() {
        long timestamp = System.currentTimeMillis();
        assertFalse(HmacAuth.verify(SECRET, METHOD, PATH, timestamp, BODY, "deadbeef"));
    }

    @Test
    public void verifyShouldFailWithNullSignature() {
        long timestamp = System.currentTimeMillis();
        assertFalse(HmacAuth.verify(SECRET, METHOD, PATH, timestamp, BODY, null));
    }

    @Test
    public void verifyShouldPassWithCustomTimestampWindow() {
        long oldTimestamp = System.currentTimeMillis() - 10 * 60 * 1000L;
        String signature = HmacAuth.sign(SECRET, METHOD, PATH, oldTimestamp, BODY);
        assertTrue(HmacAuth.verify(SECRET, METHOD, PATH, oldTimestamp, BODY, signature, 20 * 60 * 1000L));
    }
}
