package com.qqmu.jync.service.cluster;

import java.net.InetAddress;
import java.security.SecureRandom;
import java.time.Instant;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.qqmu.jync.service.tls.TlsRuntimeState;

/**
 * This process's identity inside a Jync cluster.
 *
 * <p>The lease-owner id is {@code host:port:instance}: the random per-process suffix is the
 * collision guard, because container images and cloned VMs can report the same host name and
 * run on the same port — {@code host:port} alone would let one node reclaim another's leases.
 * The sync lock and the ETL guard use it.
 *
 * <p>The cluster <em>registry</em> row is keyed by {@link #registryId()}
 * ({@code host:httpPort:instance}). The HTTP port, not the serving port, is used on purpose
 * — enabling or disabling the app's HTTPS connector changes the serving port. The process
 * suffix keeps cloned live hosts from sharing one row; startup removes this host's stale
 * rows before registering the new process.
 *
 * <p>The {@code port} is the one this node is actually served on: the application's HTTPS
 * connector when a certificate is loaded (the HTTP port only redirects there), otherwise the
 * plain HTTP port. It is what the cluster page and the lease-owner ids show.
 */
@Component
public class NodeIdentity {

    /** Keeps the lease id within the 128-char metadata column and the AI owner prefix usable. */
    public static final int MAX_HOST_LENGTH = 100;

    private final String host;
    /** The serving port: HTTPS when the app's connector is active, otherwise HTTP. */
    private final int port;
    /** The stable HTTP port; the registry key uses it across TLS toggles. */
    private final int registryPort;
    private final String suffix;
    private final String id;
    private final String version;
    private final Instant startedAt = Instant.now();

    @Autowired
    public NodeIdentity(@Value("${server.port:8080}") int httpPort,
                        @Value("${app.version:unknown}") String version,
                        TlsRuntimeState tlsState) {
        this(hostName(), effectivePort(httpPort, tlsState), httpPort, randomSuffix(), version);
    }

    /** Test/legacy form without the TLS state: the configured HTTP port is the serving port. */
    public NodeIdentity(int port, String version) {
        this(hostName(), port, port, randomSuffix(), version);
    }

    /**
     * The port the node is served on: the app HTTPS connector's port when a certificate is
     * active, otherwise the plain HTTP port. The browser is redirected to the former, so that
     * is the address an operator should see in the cluster list.
     */
    static int effectivePort(int httpPort, TlsRuntimeState tlsState) {
        return tlsState == null ? httpPort
                : tlsState.active().map(config -> config.httpsPort()).orElse(httpPort);
    }

    /** Deterministic form for tests and for an old-style caller that supplied its own suffix. */
    NodeIdentity(String host, int port, String suffix, String version) {
        this(host, port, port, suffix, version);
    }

    /** Explicit serving/registry ports, for tests that exercise a TLS-served node. */
    NodeIdentity(String host, int servingPort, int registryPort, String suffix, String version) {
        this.host = host != null && host.length() > MAX_HOST_LENGTH
                ? host.substring(0, MAX_HOST_LENGTH) : host;
        this.port = servingPort;
        this.registryPort = registryPort;
        this.suffix = suffix;
        this.id = leaseId(host, servingPort, suffix);
        this.version = version;
    }

    /**
     * The lease-owner id must fit {@code sync_task.lock_owner} / {@code etl_run_lock.owner_id}
     * (128/160 chars). A long FQDN used to produce an id longer than the sync-task column;
     * keep the random suffix and truncate the host prefix instead of failing the lease insert.
     */
    static String leaseId(String host, int servingPort, String suffix) {
        String tail = ":" + servingPort + ":" + suffix;
        int room = Math.max(0, 128 - tail.length());
        String prefix = host == null ? "" : host;
        if (prefix.length() > room) {
            prefix = prefix.substring(0, room);
        }
        return prefix + tail;
    }

    public String id() {
        return id;
    }

    /** The process key used by the cluster registry row ({@code host:httpPort:instance}). */
    public String registryId() {
        // Include the process suffix: cloned hosts can share host:port while both are live.
        // A restart deletes its predecessor's rows by host/port before registering.
        return host + ":" + registryPort + ":" + suffix;
    }

    public String host() {
        return host;
    }

    /** The serving port (HTTPS when the app's connector is active, otherwise HTTP). */
    public int port() {
        return port;
    }

    /** The HTTP port used by the registry key across TLS toggles. */
    public int registryPort() {
        return registryPort;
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
        return host.length() > MAX_HOST_LENGTH ? host.substring(0, MAX_HOST_LENGTH) : host;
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
