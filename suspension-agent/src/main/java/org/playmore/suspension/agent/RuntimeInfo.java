package org.playmore.suspension.agent;

/**
 * 当前 JVM 运行时信息（FR-001 启动日志 + FR-002 兼容性校验输入）。
 *
 * @author playmore
 */
public final class RuntimeInfo {

    private final int featureVersion;
    private final String fullVersion;
    private final String vendor;
    private final String vmName;

    private RuntimeInfo(int featureVersion, String fullVersion, String vendor, String vmName) {
        this.featureVersion = featureVersion;
        this.fullVersion = fullVersion;
        this.vendor = vendor;
        this.vmName = vmName;
    }

    public static RuntimeInfo current() {
        Runtime.Version version = Runtime.version();
        return new RuntimeInfo(
                version.feature(),
                System.getProperty("java.version", "unknown"),
                System.getProperty("java.vendor", "unknown"),
                System.getProperty("java.vm.name", "unknown"));
    }

    /** 测试专用：构造虚拟的运行时信息。 */
    public static RuntimeInfo of(int featureVersion, String fullVersion, String vendor) {
        return new RuntimeInfo(featureVersion, fullVersion, vendor, "test");
    }

    public int featureVersion() {
        return featureVersion;
    }

    public String fullVersion() {
        return fullVersion;
    }

    public String vendor() {
        return vendor;
    }

    public String vmName() {
        return vmName;
    }

    @Override
    public String toString() {
        return "jdk=" + fullVersion + ", vendor=" + vendor + ", vm=" + vmName;
    }
}
