package com.qqmu.jync.util;

import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;

/**
 * Configuration-only identity of the physical database instance behind Jync's metadata store,
 * used to detect when a sync endpoint shares that instance.
 *
 * <p>When the metadata store and a source/target sit on the same database server, a large
 * initial full load can exhaust that server's memory, connections, disk or binlog space and
 * take the metadata store down with it. Such a project gets a visible advisory and a lower
 * full-load parallelism cap; the check never dials either database, so a hostname alias that
 * cannot be resolved from configuration alone simply goes undetected.
 */
public final class MetadataStoreEndpoint {

    /**
     * Full-load workers allowed when a source or target shares the metadata store's physical
     * instance by default; configurable through
     * {@code sync.metadata-shared-instance-parallelism-cap}. Two halves the peak connections
     * and load on an instance that also serves every Jync page.
     */
    public static final int SHARED_INSTANCE_PARALLELISM_CAP = 2;

    private static final Pattern ORACLE = Pattern.compile(
            "^jdbc:oracle:[^:]+:@(?://)?(\\[[^\\]]+\\]|[^/:;?]+)(?::(\\d+))?(?:[/:;?].*)?$",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern SQLSERVER = Pattern.compile(
            "^jdbc:sqlserver://(\\[[^\\]]+\\]|[^/:;?\\\\]+)(?::(\\d+))?(?:[;/?].*)?$",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern URL = Pattern.compile(
            "^jdbc:([a-z0-9]+)://(?:[^/@]+@)?(\\[[^\\]]+\\]|[^/:?#;]+)(?::(\\d+))?(?:[/?#;].*)?$",
            Pattern.CASE_INSENSITIVE);

    private static final Map<String, Integer> DEFAULT_PORTS = Map.ofEntries(
            Map.entry("mysql", 3306),
            Map.entry("mariadb", 3306),
            Map.entry("postgresql", 5432),
            Map.entry("opengauss", 5432),
            Map.entry("gaussdb", 8000),
            Map.entry("kingbase8", 54321),
            Map.entry("kingbase", 54321),
            Map.entry("dm", 5236),
            Map.entry("yasdb", 1688),
            Map.entry("oracle", 1521),
            Map.entry("sqlserver", 1433));

    private MetadataStoreEndpoint() {
    }

    /**
     * Whether {@code config} points at the same host and port as the metadata JDBC URL.
     * Returns false when either side cannot be parsed (for example the default H2 file store).
     */
    public static boolean sharesInstance(String metadataJdbcUrl, DatabaseConfig config) {
        String metadata = endpointOfUrl(metadataJdbcUrl);
        return metadata != null && metadata.equals(endpointOfConfig(config));
    }

    /** Normalized {@code host:port} of a JDBC URL, or null when it has no network endpoint. */
    public static String endpointOfUrl(String jdbcUrl) {
        if (jdbcUrl == null || jdbcUrl.isBlank()) {
            return null;
        }
        String url = jdbcUrl.trim();
        if (url.toLowerCase(Locale.ROOT).startsWith("jdbc:h2:")) {
            // H2 metadata is a local file store in every default deployment; its file path is
            // not a database server endpoint.
            return null;
        }
        Matcher oracle = ORACLE.matcher(url);
        if (oracle.matches()) {
            return endpoint(oracle.group(1), oracle.group(2), "oracle");
        }
        Matcher sqlserver = SQLSERVER.matcher(url);
        if (sqlserver.matches()) {
            return endpoint(sqlserver.group(1), sqlserver.group(2), "sqlserver");
        }
        Matcher general = URL.matcher(url);
        if (general.matches()) {
            return endpoint(general.group(2), general.group(3),
                    general.group(1).toLowerCase(Locale.ROOT));
        }
        return null;
    }

    /** Normalized {@code host:port} of a saved connection, or null when it has no endpoint. */
    public static String endpointOfConfig(DatabaseConfig config) {
        if (config == null) {
            return null;
        }
        if (config.getCustomUrl() != null && !config.getCustomUrl().isBlank()) {
            return endpointOfUrl(config.getCustomUrl());
        }
        String host = config.getHost() == null ? "" : config.getHost().trim();
        if (host.isEmpty()) {
            host = "localhost";
        }
        DatabaseType type = config.effectiveType();
        Integer port = config.getPort();
        if (port == null && type != null && type.getDefaultPort() > 0) {
            port = type.getDefaultPort();
        }
        return normalizeHost(host) + (port == null || port <= 0 ? "" : ":" + port);
    }

    private static String endpoint(String host, String portText, String scheme) {
        String normalizedHost = normalizeHost(host);
        if (normalizedHost.isEmpty()) {
            return null;
        }
        Integer port = null;
        if (portText != null && !portText.isBlank()) {
            try {
                port = Integer.parseInt(portText);
            } catch (NumberFormatException ignored) {
                // Fall through to the scheme default.
            }
        }
        if (port == null) {
            port = DEFAULT_PORTS.get(scheme);
        }
        return normalizedHost + (port == null ? "" : ":" + port);
    }

    private static String normalizeHost(String host) {
        if (host == null) {
            return "";
        }
        String value = host.trim().toLowerCase(Locale.ROOT);
        if (value.startsWith("[") && value.endsWith("]")) {
            value = value.substring(1, value.length() - 1);
        }
        if ("127.0.0.1".equals(value) || "::1".equals(value)
                || "0:0:0:0:0:0:0:1".equals(value)) {
            return "localhost";
        }
        return value;
    }
}
