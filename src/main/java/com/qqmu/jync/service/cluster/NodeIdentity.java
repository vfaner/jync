package com.qqmu.jync.service.cluster;

import java.net.InetAddress;
import java.security.SecureRandom;
import java.time.Instant;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * This process's identity inside a Jync cluster.
 *
 * <p>The id is {@code host:port:instance}: the random per-process suffix is the collision
 * guard, because container images and cloned VMs can report the same host name and run on the
 * same port — {@code host:port} alone would let one node reclaim another's leases. The same id
 * is used by the sync lock, the ETL guard and the cluster node row, so a lease's owner can be
 * matched to a node on the cluster page.
 */
@Component
public class NodeIdentity {

    private final String host;
    private final int port;
    private final String id;
    private final String version;
    private final Instant startedAt = Instant.now();

    @org.springframework.beans.factory.annotation.Autowired
    public NodeIdentity(@Value("${server.port:8080}") int port,
                        @Value("${app.version:unknown}") String version) {
        this(hostName(), port, randomSuffix(), version);
    }

    /** Deterministic form for tests and for an old-style caller that supplied its own suffix. */
    NodeIdentity(String host, int port, String suffix, String version) {
        this.host = host;
        this.port = port;
        this.id = host + ":" + port + ":" + suffix;
        this.version = version;
    }

    public String id() {
        return id;
    }

    public String host() {
        return host;
    }

    public int port() {
        return port;
    }

    public String version() {
        return version;
    }

    public Instant startedAt() {
        return startedAt;
    }

    private static String hostName() {
        String host;
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            host = "unknown-host";
        }
        return host.length() > 120 ? host.substring(0, 120) : host;
    }

    /** Twelve hex chars from a strong generator, so distinct processes never share an id. */
    private static String randomSuffix() {
        byte[] bytes = new byte[6];
        new SecureRandom().nextBytes(bytes);
        StringBuilder sb = new StringBuilder(12);
        for (byte b : bytes) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16))
                    .append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }
}
