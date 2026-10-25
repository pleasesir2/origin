package org.playmore.common.net;

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;

/**
 * 基于 CIDR 白名单的来源 IP 访问控制。
 * <p>
 * 用于把高危管理接口（如远程 Groovy 执行）限制在管理内网。
 * 支持 IPv4 与 IPv6 CIDR，形如 {@code 10.0.0.0/8}、{@code 127.0.0.1/32}、{@code ::1/128}。
 * <p>
 * <b>安全前提</b>：调用方必须传入<b>TCP 层对端地址</b>，
 * 不得使用 {@code X-Forwarded-For} 等客户端可伪造的头部——否则白名单形同虚设。
 * <p>
 * <b>fail-closed</b>：IP 无法解析、CIDR 列表为空或格式非法时一律<b>拒绝</b>，
 * 与业务侧常见的 fail-open 相反：访问控制出错时应更保守，而非放行。
 *
 * @author playmore
 */
public final class IpAccessControl {

    private IpAccessControl() {
    }

    /**
     * 判断来源 IP 是否落在任一允许的 CIDR 内。
     *
     * @param ip           来源 IP（TCP 对端地址）
     * @param allowedCidrs 允许的 CIDR 列表
     * @return true=允许；ip 或列表非法时返回 false（fail-closed）
     */
    public static boolean isAllowed(String ip, List<String> allowedCidrs) {
        if (ip == null || ip.isBlank() || allowedCidrs == null || allowedCidrs.isEmpty()) {
            return false;
        }
        InetAddress address = parse(ip);
        if (address == null) {
            return false;
        }
        for (String cidr : allowedCidrs) {
            if (matches(address, cidr)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 判断地址是否匹配单个 CIDR。
     *
     * @param address 已解析的地址
     * @param cidr    CIDR 表达式；不含 '/' 时按单地址精确匹配
     */
    public static boolean matches(InetAddress address, String cidr) {
        if (address == null || cidr == null || cidr.isBlank()) {
            return false;
        }
        String trimmed = cidr.trim();
        int slash = trimmed.indexOf('/');
        String networkPart = slash < 0 ? trimmed : trimmed.substring(0, slash);
        InetAddress network = parse(networkPart);
        if (network == null) {
            return false;
        }
        // 地址族必须一致（IPv4 不与 IPv6 CIDR 互相匹配）
        if (address.getClass() != network.getClass()) {
            return false;
        }
        byte[] addrBytes = address.getAddress();
        byte[] netBytes = network.getAddress();
        if (addrBytes.length != netBytes.length) {
            return false;
        }

        int totalBits = addrBytes.length * 8;
        int prefix;
        if (slash < 0) {
            prefix = totalBits;
        } else {
            try {
                prefix = Integer.parseInt(trimmed.substring(slash + 1).trim());
            } catch (NumberFormatException e) {
                return false;
            }
            if (prefix < 0 || prefix > totalBits) {
                return false;
            }
        }

        int fullBytes = prefix / 8;
        for (int i = 0; i < fullBytes; i++) {
            if (addrBytes[i] != netBytes[i]) {
                return false;
            }
        }
        int remainingBits = prefix % 8;
        if (remainingBits != 0) {
            int mask = (0xFF << (8 - remainingBits)) & 0xFF;
            return (addrBytes[fullBytes] & mask) == (netBytes[fullBytes] & mask);
        }
        return true;
    }

    /**
     * 解析 IP 字面量为 {@link InetAddress}。
     * <p>
     * 只接受<b>字面量</b>：不做 DNS 解析，避免访问控制路径上出现网络阻塞与 DNS 欺骗。
     * IPv6 带 scope（如 {@code fe80::1%eth0}）与 IPv4 映射前缀会被规范化处理。
     *
     * @return 解析结果；非法输入返回 null
     */
    public static InetAddress parse(String ip) {
        if (ip == null || ip.isBlank()) {
            return null;
        }
        String value = ip.trim();
        // 去掉 IPv6 的 scope id（%eth0），InetAddress.getByName 对其处理依赖本机网卡
        int percent = value.indexOf('%');
        if (percent > 0) {
            value = value.substring(0, percent);
        }
        // 去掉方括号形式 [::1]
        if (value.startsWith("[") && value.endsWith("]")) {
            value = value.substring(1, value.length() - 1);
        }
        if (!isIpLiteral(value)) {
            return null;
        }
        try {
            InetAddress address = InetAddress.getByName(value);
            if (address instanceof Inet4Address || address instanceof Inet6Address) {
                return address;
            }
            return null;
        } catch (UnknownHostException e) {
            return null;
        }
    }

    /**
     * 粗判是否为 IP 字面量（含 ':' 视为 IPv6；否则要求全为数字与 '.'），
     * 用于在调用 {@link InetAddress#getByName(String)} 前排除主机名，避免触发 DNS。
     */
    private static boolean isIpLiteral(String value) {
        if (value.indexOf(':') >= 0) {
            // IPv6：只允许十六进制、':' 与 '.'（IPv4 映射）
            for (int i = 0; i < value.length(); i++) {
                char c = value.charAt(i);
                boolean ok = c == ':' || c == '.'
                        || (c >= '0' && c <= '9')
                        || (c >= 'a' && c <= 'f')
                        || (c >= 'A' && c <= 'F');
                if (!ok) {
                    return false;
                }
            }
            return true;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c != '.' && (c < '0' || c > '9')) {
                return false;
            }
        }
        return true;
    }
}
