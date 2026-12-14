package com.qqmu.jync.util;

import java.util.Locale;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;

/**
 * Best-effort physical identity of a configured database endpoint for UI advisories.
 * Two different {@link DatabaseConfig} rows can point at the same physical database
 * (different credentials or pool sizes); connection-level checks miss that contention.
 * Purely configuration-derived — never dials the database on a page render.
 */
public final class DatabaseEndpointKey {

    private DatabaseEndpointKey() {
    }

    /** Normalized key, or null when the config carries no identity. */
    public static String of(DatabaseConfig config) {
        if (config == null) {
            return null;
        }
        DatabaseType type = config.effectiveType();
        String typeKey = type == null ? "" : type.name();
        String customUrl = config.getCustomUrl();
        if (customUrl != null && !customUrl.isBlank()) {
            return typeKey + "|url|" + normalizeUrl(customUrl);
        }
        String host = config.getHost() == null ? ""
                : config.getHost().trim().toLowerCase(Locale.ROOT);
        if (host.isEmpty()) {
            host = "localhost";
        }
        String port = config.getPort() == null ? "" : String.valueOf(config.getPort());
        String db = config.getDatabaseName() == null ? ""
                : config.getDatabaseName().trim().toLowerCase(Locale.ROOT);
        return typeKey + "|" + host + "|" + port + "|" + db;
    }

    /**
     * Instance-level identity: same host/port/type (ignoring the database name), used to
     * share instance-wide diagnostics such as the pg_replication_slots summary across
     * projects reading different databases of the same server. Custom URLs are keyed by
     * their full normalized form because the host/database cannot be split reliably.
     */
    public static String instanceOf(DatabaseConfig config) {
        if (config == null) {
            return null;
        }
        DatabaseType type = config.effectiveType();
        String typeKey = type == null ? "" : type.name();
        String customUrl = config.getCustomUrl();
        if (customUrl != null && !customUrl.isBlank()) {
            return typeKey + "|url|" + normalizeUrl(customUrl);
        }
        String host = config.getHost() == null ? ""
                : config.getHost().trim().toLowerCase(Locale.ROOT);
        if (host.isEmpty()) {
            host = "localhost";
        }
        String port = config.getPort() == null ? "" : String.valueOf(config.getPort());
        return typeKey + "|" + host + "|" + port;
    }

    private static String normalizeUrl(String customUrl) {
        String url = customUrl.trim().toLowerCase(Locale.ROOT);
        int query = url.indexOf('?');
        if (query >= 0) {
            url = url.substring(0, query);
        }
        return url;
    }
}
