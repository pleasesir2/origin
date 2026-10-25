package org.playmore.api.lock.config;

import com.typesafe.config.ConfigFactory;
import org.junit.After;
import org.junit.Test;
import org.playmore.common.concurrent.lock.UpgradePolicy;
import org.playmore.common.lock.LockRole;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class LockConfigTest {

    @After
    public void tearDown() {
        LockConfig.resetForTest();
    }

    @Test
    public void parseGameShapedConfig() {
        LockConfig cfg = LockConfig.parse(ConfigFactory.parseString("""
                enabled = true
                role = "FULL"
                namespaces {
                  PLAYER_ASSET { upgrade-policy = "forbid", blocking-allowed = true }
                }
                local { capture-stack = true }
                nested-transfer-enabled = false
                """));
        assertTrue(cfg.enabled());
        assertEquals(LockRole.FULL, cfg.role());
        assertEquals(UpgradePolicy.FORBID, cfg.namespaces().get("PLAYER_ASSET").upgradePolicy());
        assertTrue(cfg.namespaces().get("PLAYER_ASSET").blockingAllowed());
        assertTrue(cfg.local().captureStack());
        assertFalse(cfg.nestedTransferEnabled());
        assertEquals(UpgradePolicy.FORBID, cfg.defaultsSettings().upgradePolicy());
        assertTrue(cfg.defaultsSettings().blockingAllowed());
    }

    @Test
    public void parseUpgradePolicyAndBlocking() {
        LockConfig cfg = LockConfig.parse(ConfigFactory.parseString("""
                defaults {
                  upgrade-policy = instant-only
                  blocking-allowed = false
                  stripe-count = 16
                }
                namespaces {
                  SAMPLE_NS { blocking-allowed = false }
                }
                """));
        assertEquals(UpgradePolicy.INSTANT_ONLY, cfg.defaultsSettings().upgradePolicy());
        assertFalse(cfg.defaultsSettings().blockingAllowed());
        assertEquals(16, cfg.defaultsSettings().stripeCount());
        assertFalse(cfg.namespaces().get("SAMPLE_NS").blockingAllowed());
    }

    @Test(expected = IllegalStateException.class)
    public void reserveUpgradePolicyRejected() {
        LockConfig.parse(ConfigFactory.parseString("""
                defaults { upgrade-policy = reserve }
                """));
    }

    /** doc/54 §6.1：遗留键（fence/owner/queue-timeout/owner-directory）出现即启动失败。 */
    @Test(expected = IllegalStateException.class)
    public void legacyFenceKeyRejected() {
        LockConfig.parse(ConfigFactory.parseString("""
                namespaces { X { fence = "NONE" } }
                """));
    }

    @Test(expected = IllegalStateException.class)
    public void legacyQueueTimeoutRejected() {
        LockConfig.parse(ConfigFactory.parseString("""
                local { queue-timeout-millis = 2000 }
                """));
    }

    @Test(expected = IllegalStateException.class)
    public void legacyOwnerDirectoryRejected() {
        LockConfig.parse(ConfigFactory.parseString("""
                owner-directory { coordinator-shard-count = 2 }
                """));
    }

    /** doc/54 收口：capability 签发验签机制删除，capability 键出现即启动失败 */
    @Test(expected = IllegalStateException.class)
    public void legacyCapabilityBlockRejected() {
        LockConfig.parse(ConfigFactory.parseString("""
                capability { mode = "HMAC", active-secret = "x" }
                """));
    }
}
