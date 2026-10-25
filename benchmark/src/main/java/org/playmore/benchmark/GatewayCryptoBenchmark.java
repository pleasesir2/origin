package org.playmore.benchmark;

import cn.hutool.crypto.symmetric.AES;
import org.apache.commons.lang3.RandomStringUtils;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.playmore.common.util.RSAUtils;
import org.playmore.gateway.util.CodecUtil;

import javax.crypto.Cipher;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.SecureRandom;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 网关会话加解密热路径基准（AES-GCM 协议升级验证，2026-08-19）。
 * <p>
 * <b>为什么必测</b>：会话加解密在<b>每条客户端消息</b>上执行且位于 Gateway EventLoop——
 * 3000 同时在线 × 上下行合计 ≈ 每秒 3 万次调用，每次多耗 1µs，单核每秒就多烧 30ms。
 * <p>
 * <b>对照组设计</b>：
 * <ul>
 *   <li>新实现走<b>生产真实路径</b> {@link CodecUtil}（AES/GCM/NoPadding + ThreadLocal Cipher）；</li>
 *   <li>旧实现<b>内联还原</b>重构前源码（hutool {@code AES} 共享实例 + 锁外 {@code setIv}
 *       + {@code nextAscii(16)} IV）做对照。</li>
 * </ul>
 * <b>达标线</b>（与升级方案一致）：
 * <ul>
 *   <li>GCM 1KB 单次 ≤ 5µs</li>
 *   <li>RSA-2048/OAEP 握手加密 ≤ 200µs</li>
 *   <li>RSA-2048 keygen ≤ 500ms（TokenPool 后台虚拟线程预生成池吸收）</li>
 * </ul>
 * <p>
 * 运行方式（单线程 = 单 eventloop 串行模型）：
 * <pre>
 *   mvn -pl benchmark package -DskipTests
 *   java -jar benchmark/target/benchmarks.jar GatewayCryptoBenchmark -wi 2 -i 3 -r 1 -w 1 -t 1
 * </pre>
 *
 * @author playmore
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Thread)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(value = 1, jvmArgs = {"-Xms512m", "-Xmx512m"})
@Threads(1)
public class GatewayCryptoBenchmark {

    /** 消息体大小：128B（心跳/小包）/ 1KB（常规）/ 4KB（批量）。 */
    @Param({"128", "1024", "4096"})
    public int payloadSize;

    private byte[] payload;

    // ====== 新实现（生产真实路径）状态 ======
    private SecretKeySpec gcmKey;

    // ====== 旧实现（内联还原重构前源码）状态 ======
    private AES legacyAes;

    // ====== RSA 握手状态（与消息大小无关，Setup 时生成一次） ======
    private byte[] sessionKeyBytes;
    private byte[] rsa1024PublicKey;
    private byte[] rsa2048PublicKey;
    private Cipher rsaPkcs1Cipher;
    private Cipher rsaOaepCipher;

    @Setup(Level.Trial)
    public void setup() throws Exception {
        payload = new byte[payloadSize];
        new SecureRandom().nextBytes(payload);

        // 新实现：AES-128 会话密钥（与 ConfirmTask 同源的 16 字节 SecureRandom）
        byte[] keyBytes = new byte[16];
        new SecureRandom().nextBytes(keyBytes);
        gcmKey = new SecretKeySpec(keyBytes, "AES");
        sessionKeyBytes = keyBytes;

        // 旧实现：hutool AES 共享实例（重构前 ConfirmTask 的构造方式）
        legacyAes = new AES(cn.hutool.crypto.Mode.CBC, cn.hutool.crypto.Padding.PKCS5Padding, keyBytes);
        legacyAes.setRandom(SecureRandom.getInstanceStrong());

        // RSA 握手：两档密钥长度各生成一对，取公钥
        rsa1024PublicKey = RSAUtils.getPublicKey(genKeyPair(1024));
        rsa2048PublicKey = RSAUtils.getPublicKey(genKeyPair(2048));
        rsaPkcs1Cipher = Cipher.getInstance("RSA");
        rsaOaepCipher = Cipher.getInstance("RSA/ECB/OAEPWithSHA-1AndMGF1Padding");
    }

    private static Map<String, Object> genKeyPair(int bits) throws Exception {
        KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
        gen.initialize(bits);
        KeyPair pair = gen.generateKeyPair();
        return Map.of("RSAPublicKey", pair.getPublic(), "RSAPrivateKey", pair.getPrivate());
    }

    // ======================== 会话加解密（每消息热路径，event-loop 上） ========================

    /** 新实现：GCM 加密（生产路径 CodecUtil.encrypt，nonce(12)‖密文‖tag）。 */
    @Benchmark
    public void gcmEncrypt(Blackhole bh) {
        bh.consume(CodecUtil.encrypt(payload, gcmKey));
    }

    /** 新实现：GCM 解密（生产路径 CodecUtil.decrypt）。 */
    @Benchmark
    public void gcmDecrypt(Blackhole bh) {
        bh.consume(CodecUtil.decrypt(CodecUtil.encrypt(payload, gcmKey), gcmKey));
    }

    /** 对照组：旧 CBC 加密（内联还原重构前 CodecUtil.encrypt）。 */
    @Benchmark
    public void legacyCbcEncrypt(Blackhole bh) {
        byte[] iv = RandomStringUtils.secure().nextAscii(16).getBytes(StandardCharsets.UTF_8);
        legacyAes.setIv(iv);
        byte[] data = legacyAes.encrypt(payload);
        byte[] r = new byte[iv.length + data.length];
        System.arraycopy(iv, 0, r, 0, iv.length);
        System.arraycopy(data, 0, r, iv.length, data.length);
        bh.consume(r);
    }

    /** 对照组：旧 CBC 解密（内联还原重构前 CodecUtil.decrypt）。 */
    @Benchmark
    public void legacyCbcDecrypt(Blackhole bh) {
        byte[] iv = RandomStringUtils.secure().nextAscii(16).getBytes(StandardCharsets.UTF_8);
        legacyAes.setIv(iv);
        byte[] data = legacyAes.encrypt(payload);
        byte[] frame = new byte[iv.length + data.length];
        System.arraycopy(iv, 0, frame, 0, iv.length);
        System.arraycopy(data, 0, frame, iv.length, data.length);
        // 还原旧 decrypt：拆 IV(16) → setIv → decrypt
        byte[] iv2 = new byte[16];
        byte[] body = new byte[frame.length - 16];
        System.arraycopy(frame, 0, iv2, 0, 16);
        System.arraycopy(frame, 16, body, 0, body.length);
        legacyAes.setIv(iv2);
        bh.consume(legacyAes.decrypt(body));
    }

    // ======================== RSA 握手加密（每连接一次，confirm Disruptor 线程） ========================

    /** 对照组：RSA-1024/PKCS1（旧基线）。 */
    @Benchmark
    public void rsa1024Pkcs1Handshake(Blackhole bh) throws Exception {
        rsaPkcs1Cipher.init(Cipher.ENCRYPT_MODE,
                java.security.KeyFactory.getInstance("RSA")
                        .generatePublic(new java.security.spec.X509EncodedKeySpec(rsa1024PublicKey)));
        bh.consume(rsaPkcs1Cipher.doFinal(sessionKeyBytes));
    }

    /** 对照：RSA-2048/PKCS1（量化密钥长度代价）。 */
    @Benchmark
    public void rsa2048Pkcs1Handshake(Blackhole bh) throws Exception {
        rsaPkcs1Cipher.init(Cipher.ENCRYPT_MODE,
                java.security.KeyFactory.getInstance("RSA")
                        .generatePublic(new java.security.spec.X509EncodedKeySpec(rsa2048PublicKey)));
        bh.consume(rsaPkcs1Cipher.doFinal(sessionKeyBytes));
    }

    /** 新实现：RSA-2048/OAEP（生产路径同算法 RSA/ECB/OAEPWithSHA-1AndMGF1Padding）。 */
    @Benchmark
    public void rsa2048OaepHandshake(Blackhole bh) throws Exception {
        rsaOaepCipher.init(Cipher.ENCRYPT_MODE,
                java.security.KeyFactory.getInstance("RSA")
                        .generatePublic(new java.security.spec.X509EncodedKeySpec(rsa2048PublicKey)));
        bh.consume(rsaOaepCipher.doFinal(sessionKeyBytes));
    }

    // ======================== RSA keygen（TokenPool 后台虚拟线程预生成池） ========================

    /** 对照组：RSA-1024 keygen（旧基线）。 */
    @Benchmark
    @BenchmarkMode(Mode.SingleShotTime)
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    public void keygen1024(Blackhole bh) throws Exception {
        bh.consume(genKeyPair(1024));
    }

    /** 新实现：RSA-2048 keygen（由 TokenPoolComponent 预生成池吸收）。 */
    @Benchmark
    @BenchmarkMode(Mode.SingleShotTime)
    @OutputTimeUnit(TimeUnit.MILLISECONDS)
    public void keygen2048(Blackhole bh) throws Exception {
        bh.consume(genKeyPair(2048));
    }

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(GatewayCryptoBenchmark.class.getSimpleName())
                .warmupIterations(2)
                .measurementIterations(3)
                .warmupTime(org.openjdk.jmh.runner.options.TimeValue.seconds(1))
                .measurementTime(org.openjdk.jmh.runner.options.TimeValue.seconds(1))
                .threads(1)
                .build();
        new Runner(opt).run();
    }
}
