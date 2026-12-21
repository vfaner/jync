package com.qqmu.jync.service.cdc;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.springframework.stereotype.Component;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.network.SSLMode;
import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.util.CryptoUtil;

import lombok.extern.slf4j.Slf4j;

/**
 * Assembles the {@link BinaryLogClient} for a CDC project (task book B1).
 *
 * <p>The Debezium fork keeps the com.github.shyiko package names and authenticates with
 * caching_sha2_password, so MySQL 8.4+ sources (which removed mysql_native_password)
 * work out of the box.
 *
 * <p>Deserializer compatibility modes pin the wire format for the row mapper:
 * <ul>
 *   <li>{@code DATE_AND_TIME_AS_LONG_MICRO} — temporal cells arrive as epoch-micros
 *       Longs; no java.util.Date timezone guesswork. TIME cells arrive as signed
 *       duration micros via {@link CdcEventDeserializers}, which replaces the stock
 *       TIME2 decoding that loses the sign of negative values.</li>
 *   <li>{@code INVALID_DATE_AND_TIME_AS_MIN_VALUE} — zero dates arrive as
 *       Long.MIN_VALUE, which the mapper turns into null + a warn counter.</li>
 *   <li>{@code CHAR_AND_BINARY_AS_BYTE_ARRAY} — char/binary cells arrive as raw
 *       bytes; the mapper decodes them with the column's own charset.</li>
 * </ul>
 *
 * <p>keepAlive is enabled and a 30s application-level heartbeat is requested so dead
 * peers surface as communication failures; reconnect policy (exponential backoff,
 * fatal classification) still lives entirely in {@link CdcConsumer} so there is
 * exactly one place that decides when to retry.
 */
@Slf4j
@Component
public class BinlogClientFactory {

    private final CryptoUtil cryptoUtil;
    private final SyncProperties properties;

    public BinlogClientFactory(CryptoUtil cryptoUtil, SyncProperties properties) {
        this.cryptoUtil = cryptoUtil;
        this.properties = properties;
    }

    /** The fake replica id this project presents: offset + projectId, never colliding internally. */
    public long serverIdFor(long projectId) {
        return properties.getCdc().getServerIdOffset() + projectId;
    }

    public BinaryLogClient createClient(DatabaseConfig source, long projectId, CdcPosition resumeFrom) {
        BinaryLogClient client = newClient(source);
        client.setServerId(serverIdFor(projectId));
        // #3 fix: without a heartbeat, a half-open TCP (NAT idle cut, source crash with
        // no FIN) leaves the event loop parked on a read — client.isConnected() stays
        // true, the consumer thread never wakes, and the lease never releases. A 30s
        // heartbeat forces the socket to see activity even when the source has no
        // transactions; a missed heartbeat surfaces as a communication failure and the
        // reconnect loop takes over.
        client.setKeepAlive(true);
        try {
            // Unit is MILLISECONDS. The value was 30 for a long time — a 30ms
            // heartbeat means ~33 events/second against an idle source and turns
            // every network hiccup into a reconnect storm.
            client.setHeartbeatInterval(TimeUnit.SECONDS.toMillis(30));
        } catch (java.lang.NoSuchMethodError | RuntimeException e) {
            // Older mysql-binlog-connector forks expose heartbeat only via socket options;
            // keepAlive(true) alone still lets TCP see dead peers — but say so loudly,
            // a silent catch here is how the unit bug stayed hidden.
            log.warn("setHeartbeatInterval unavailable ({}); falling back to keepAlive"
                    + " only — half-open sockets may linger longer", e.toString());
        }
        try {
            // One keepalive-owned reconnect attempt is enough to distinguish a transient
            // half-open socket from a dead server. Unlimited internal retries (the library
            // default 0) never notify the consumer, bypassing its backoff/classification;
            // after one failure onReconnectAbandoned hands the cause back to CdcConsumer.
            client.setKeepAliveMaxReconnectAttempts(1);
        } catch (java.lang.NoSuchMethodError | RuntimeException e) {
            log.warn("setKeepAliveMaxReconnectAttempts unavailable ({}); keeping the"
                    + " library default keepalive behavior", e.toString());
        }
        if (resumeFrom != null) {
            if (resumeFrom.getGtidSet() != null && !resumeFrom.getGtidSet().trim().isEmpty()) {
                client.setGtidSet(resumeFrom.getGtidSet().trim());
            } else {
                client.setBinlogFilename(resumeFrom.getBinlogFile());
                client.setBinlogPosition(resumeFrom.getBinlogPos() == null ? 4L : resumeFrom.getBinlogPos());
            }
        }
        return client;
    }

    /**
     * Switches an already configured client to the table-filtered row deserializer. Kept
     * separate from {@link #createClient} so existing constructor-based callers/tests that
     * build a client through the three-argument overload keep working unchanged.
     */
    static void applyTableFilter(BinaryLogClient client, SyncConfig config,
                                 String sourceSchema) {
        client.setEventDeserializer(CdcEventDeserializers.newClientDeserializer(
                CdcEventDeserializers.tableFilter(config, sourceSchema)));
    }

    /**
     * A one-shot stream for the capability probe: no keep-alive reconnect (a rejected
     * stream must fail once, not retry behind the probe's back) and an explicit position.
     */
    public BinaryLogClient createProbeClient(DatabaseConfig source, long serverId,
                                             String binlogFile, long position) {
        BinaryLogClient client = newClient(source);
        client.setServerId(serverId);
        client.setKeepAlive(false);
        client.setBinlogFilename(binlogFile);
        client.setBinlogPosition(position);
        return client;
    }

    /**
     * The port the binlog connection uses: the configured one, else the type's default —
     * the same rule {@code DataSourceManager.buildJdbcUrl} applies, so binlog and JDBC never
     * talk to different ports. {@code BinaryLogClient} keeps its port private, so this is the
     * only place the fallback can be asserted directly.
     */
    static int resolvePort(DatabaseConfig source) {
        return source.getPort() != null ? source.getPort() : source.getType().getDefaultPort();
    }

    private BinaryLogClient newClient(DatabaseConfig source) {
        Endpoint endpoint = endpointFor(source);
        BinaryLogClient client = new BinaryLogClient(endpoint.host(), endpoint.port(),
                source.getUsername(), cryptoUtil.decrypt(source.getPassword()));
        client.setSSLMode(sslModeFor(source));
        client.setEventDeserializer(deserializer());
        return client;
    }

    /**
     * The MySQL endpoint used by the binlog connection, resolved the same way JDBC resolves
     * its URL: a custom JDBC URL overrides the host/port form fields. Using the form fields
     * when a custom URL points elsewhere read the baseline GTID from one server and streamed
     * from another — the source then rejected the fresh GTID set as PURGED immediately.
     */
    record Endpoint(String host, int port) {
    }

    static Endpoint endpointFor(DatabaseConfig source) {
        String host = source == null ? null : source.getHost();
        int port = resolvePort(source);
        if (source != null && source.getCustomUrl() != null
                && !source.getCustomUrl().isBlank()) {
            Endpoint parsed = parseEndpoint(source.getCustomUrl(), source);
            if (parsed != null) {
                return parsed;
            }
        }
        String resolvedHost = host == null || host.trim().isEmpty()
                ? "localhost" : host.trim();
        return new Endpoint(resolvedHost, port);
    }

    private static Endpoint parseEndpoint(String url, DatabaseConfig source) {
        String trimmed = url.trim();
        int schemeEnd = trimmed.indexOf("://");
        if (schemeEnd < 0 || !trimmed.regionMatches(true, 0, "jdbc:", 0, 5)) {
            return null;
        }
        String rest = trimmed.substring(schemeEnd + 3);
        int slash = rest.indexOf('/');
        int query = rest.indexOf('?');
        int semi = rest.indexOf(';');
        int end = rest.length();
        for (int delimiter : new int[]{slash, query, semi}) {
            if (delimiter >= 0 && delimiter < end) {
                end = delimiter;
            }
        }
        String authority = rest.substring(0, end);
        int at = authority.lastIndexOf('@');
        if (at >= 0) {
            authority = authority.substring(at + 1);
        }
        if (authority.isEmpty() || authority.indexOf(',') >= 0
                || authority.indexOf('(') >= 0 || authority.indexOf('=') >= 0) {
            // Load-balanced comma lists and Connector/J's address=(protocol=tcp)(host=...)
            // syntax are not a plain host[:port]; fall back to the configured host/port.
            return null;
        }
        String host;
        int port = source.getType() == null
                ? DatabaseType.MYSQL.getDefaultPort()
                : source.getType().getDefaultPort();
        if (authority.startsWith("[")) {
            int close = authority.indexOf(']');
            if (close <= 1) {
                return null;
            }
            host = authority.substring(1, close);
            if (close + 1 < authority.length()) {
                if (authority.charAt(close + 1) != ':') {
                    return null;
                }
                Integer parsed = parsePort(authority.substring(close + 2), port);
                if (parsed == null) {
                    return null;
                }
                port = parsed;
            }
        } else {
            int colon = authority.lastIndexOf(':');
            if (colon >= 0 && authority.indexOf(':') == colon) {
                host = authority.substring(0, colon);
                Integer parsed = parsePort(authority.substring(colon + 1), port);
                if (parsed == null) {
                    return null;
                }
                port = parsed;
            } else {
                host = authority;
            }
        }
        return host.isBlank() ? null : new Endpoint(host, port);
    }

    private static Integer parsePort(String text, int fallback) {
        if (text == null || text.isBlank()) {
            return fallback;
        }
        try {
            int parsed = Integer.parseInt(text.trim());
            return parsed >= 1 && parsed <= 65535 ? parsed : null;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * Mirrors the JDBC connection's TLS choice for the binlog replication connection.
     * Managed MySQL such as RDS/Aurora can require TLS ({@code require_secure_transport=ON});
     * the JDBC pool may be configured with {@code useSSL=true} / {@code sslMode=...} through
     * the custom URL or extra parameters, while BinaryLogClient defaults to DISABLED and
     * would otherwise be rejected by the same server. The preset URL's default
     * {@code useSSL=false} stays in force unless the operator explicitly overrides it.
     */
    static SSLMode sslModeFor(DatabaseConfig source) {
        Map<String, String> params = new LinkedHashMap<>();
        collectConnectionParams(source == null ? null : source.getCustomUrl(), params);
        collectConnectionParams(source == null ? null : source.getExtraParams(), params);
        String explicit = params.get("sslmode");
        if (explicit != null && !explicit.isBlank()) {
            try {
                return SSLMode.valueOf(explicit.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException ignored) {
                // Let JDBC report an invalid value; keep a safe default for the stream.
            }
        }
        Boolean useSsl = boolParam(params.get("usessl"));
        Boolean requireSsl = boolParam(params.get("requiressl"));
        Boolean verifyCert = boolParam(params.get("verifyservercertificate"));
        boolean customUrl = source != null && source.getCustomUrl() != null
                && !source.getCustomUrl().isBlank();
        // Jync's preset MySQL URL carries useSSL=false; a custom URL without any SSL
        // parameter leaves Connector/J's default sslMode=PREFERRED in force. Mirror that
        // default so the binlog connection makes the same TLS decision as the JDBC pool.
        if (useSsl == null && !customUrl) {
            useSsl = Boolean.FALSE;
        }
        // Same precedence as Connector/J DefaultPropertySet's legacy translation:
        // useSSL=false wins; verifyServerCertificate -> VERIFY_CA; requireSSL -> REQUIRED;
        // useSSL=true alone -> PREFERRED (fall back to plaintext when the server has no TLS).
        if (Boolean.FALSE.equals(useSsl)) {
            return SSLMode.DISABLED;
        }
        if (Boolean.TRUE.equals(verifyCert)) {
            return SSLMode.VERIFY_CA;
        }
        if (Boolean.TRUE.equals(requireSsl)) {
            return SSLMode.REQUIRED;
        }
        if (Boolean.TRUE.equals(useSsl)) {
            return SSLMode.PREFERRED;
        }
        return customUrl ? SSLMode.PREFERRED : SSLMode.DISABLED;
    }

    private static void collectConnectionParams(String text, Map<String, String> out) {
        if (text == null || text.isBlank()) {
            return;
        }
        for (String token : text.trim().split("[?&;]")) {
            int eq = token.indexOf('=');
            if (eq <= 0) {
                continue;
            }
            String key = token.substring(0, eq).trim().toLowerCase(Locale.ROOT);
            String value = token.substring(eq + 1).trim();
            if (!key.isEmpty()) {
                out.put(key, value);
            }
        }
    }

    private static Boolean boolParam(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "true", "1", "yes", "on" -> Boolean.TRUE;
            case "false", "0", "no", "off" -> Boolean.FALSE;
            default -> null;
        };
    }

    private static EventDeserializer deserializer() {
        // Ruling R5 completion: CdcEventDeserializers replaces the stock TIME2 wire
        // decoding, which drops the sign of negative durations (-10:30:00 arrives as
        // +1013:34:00). The same deserializer decodes compressed payloads so a transaction
        // split across a TRANSACTION_PAYLOAD does not silently regress to the stock decoder.
        return CdcEventDeserializers.newClientDeserializer();
    }
}
