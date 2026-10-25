package org.playmore.hotfix.version;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.InputStream;
import java.security.MessageDigest;

/**
 * 类级原始字节码指纹（L2 版本守卫，补丁级）。
 * <p>
 * 关键性质：通过 ClassLoader <b>资源</b>读到的是 jar 里的原始 {@code .class} 文件，
 * 不是 JVM 内存中已被 redefine/retransform 过的定义——因此该指纹天然稳定，
 * 不会因为这个类先前打过补丁而漂移。
 * <p>
 * 用途：
 * <ul>
 *   <li>提交补丁时：编译节点为每个 fqcn 记录 {@code baselineSha256}，随补丁入库</li>
 *   <li>Apply 时：目标节点重算并与请求携带的基线比对，不一致则拒绝该类</li>
 *   <li>对账/重放时：不一致说明新 build 已改动该类（大概率修复已合入主干），
 *       补丁转 {@code PENDING_CONFIRM} 不自动重放</li>
 * </ul>
 *
 * @author playmore
 */
public final class ClassFingerprint {

    private static final Logger logger = LogManager.getLogger("HOTFIX");

    private ClassFingerprint() {
    }

    /**
     * 计算类在 jar（或 classes 目录）中的原始字节码 SHA-256。
     *
     * @param classLoader 读取资源用的 ClassLoader（一般为 AppClassLoader）
     * @param fqcn        类全限定名
     * @return 小写 hex SHA-256；类资源不存在（新增类）时返回 {@code null}
     */
    public static String sha256(ClassLoader classLoader, String fqcn) {
        String path = fqcn.replace('.', '/') + ".class";
        try (InputStream in = classLoader.getResourceAsStream(path)) {
            if (in == null) {
                return null;
            }
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] buf = new byte[8192];
            int n;
            while ((n = in.read(buf)) != -1) {
                digest.update(buf, 0, n);
            }
            return toHex(digest.digest());
        } catch (Exception e) {
            logger.warn("计算类指纹失败: {}", fqcn, e);
            return null;
        }
    }

    /**
     * 读取类在 jar（或 classes 目录）中的原始字节码。
     * <p>与 {@link #sha256} 同一路径语义：读到的是 jar 里的原始 {@code .class}，
     * 不是 JVM 内存中已被 redefine/retransform 过的定义，因此可安全用作
     * {@code ClassStructure.incompatibleReason} 的比对基线。</p>
     *
     * @return 原始字节码；类资源不存在（新增类）时返回 {@code null}
     */
    public static byte[] readOriginal(ClassLoader classLoader, String fqcn) {
        String path = fqcn.replace('.', '/') + ".class";
        try (InputStream in = classLoader.getResourceAsStream(path)) {
            if (in == null) {
                return null;
            }
            return in.readAllBytes();
        } catch (Exception e) {
            logger.warn("读取类原始字节码失败: {}", fqcn, e);
            return null;
        }
    }

    /**
     * 计算字节数组的 SHA-256（补丁内容指纹用）。
     */
    public static String sha256Bytes(byte[] bytes) {
        try {
            return toHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 不可用", e);
        }
    }

    private static String toHex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16)).append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }
}
