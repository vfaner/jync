package com.qqmu.jync.util;

/**
 * Partial masking for connection endpoints and account names.
 *
 * <p>"Don't show production database addresses" is an audit requirement, not a binary：hiding
 * the cell entirely breaks troubleshooting and makes two instances indistinguishable on the
 * performance page. Each mask keeps enough shape to tell connections apart — an IPv4 keeps its
 * first two octets, a hostname its first label, an account its first two characters — while
 * removing what an attacker or a projector screenshot would find useful.
 */
public final class ConnectionMask {

    private ConnectionMask() {
    }

    /** {@code 10.20.*.*} / {@code db1.***} / {@code fe80:***}; null or blank passes through. */
    public static String host(String host) {
        if (host == null || host.isBlank()) {
            return host;
        }
        String value = host.trim();
        // IPv4: keep the network part, hide the host part.
        String[] octets = value.split("\\.");
        if (octets.length == 4) {
            boolean numeric = true;
            for (String octet : octets) {
                try {
                    Integer.parseInt(octet);
                } catch (NumberFormatException e) {
                    numeric = false;
                    break;
                }
            }
            if (numeric) {
                return octets[0] + "." + octets[1] + ".*.*";
            }
        }
        // IPv6 keeps the first two groups; anything else keeps the first label.
        if (value.indexOf(':') >= 0) {
            String[] groups = value.split(":");
            return groups.length >= 2 ? groups[0] + ":" + groups[1] + ":***" : "***";
        }
        int dot = value.indexOf('.');
        return dot > 0 ? value.substring(0, dot) + ".***" : value + ".***";
    }

    /** Ports never carry structure worth keeping. */
    private static String port(Integer port) {
        return port == null ? null : "****";
    }

    /** {@code ro***}; two characters or fewer are already close to nothing. */
    public static String username(String username) {
        if (username == null || username.isBlank()) {
            return username;
        }
        String value = username.trim();
        return value.length() <= 2 ? "***" : value.substring(0, 2) + "***";
    }

    /** {@code 10.20.*.*:****}; empty host stays empty. */
    public static String address(String host, Integer port) {
        if (host == null || host.isBlank()) {
            return "";
        }
        return port == null ? host(host) : host(host) + ":" + port(port);
    }

    /**
     * Masks a comma-separated broker list ({@code broker1:9092,broker2:9092}); an entry
     * without a port keeps the host mask only.
     */
    public static String bootstrapServers(String servers) {
        if (servers == null || servers.isBlank()) {
            return servers;
        }
        // RocketMQ accepts semicolon-separated NameServer lists and Kafka uses commas; both
        // separators are preserved as written so the masked value still parses the same way.
        StringBuilder out = new StringBuilder();
        int start = 0;
        for (int i = 0; i <= servers.length(); i++) {
            boolean end = i == servers.length();
            char separator = end ? 0 : servers.charAt(i);
            if (!end && separator != ',' && separator != ';') {
                continue;
            }
            String entry = servers.substring(start, i).trim();
            if (!entry.isEmpty()) {
                if (entry.startsWith("[")) {
                    int close = entry.indexOf(']');
                    out.append(close > 0
                            ? host(entry.substring(1, close)) + ":****" : host(entry));
                } else {
                    int colon = entry.lastIndexOf(':');
                    out.append(colon > 0
                            ? host(entry.substring(0, colon)) + ":****" : host(entry));
                }
            }
            if (!end) {
                out.append(separator);
            }
            start = i + 1;
        }
        return out.toString();
    }
}
