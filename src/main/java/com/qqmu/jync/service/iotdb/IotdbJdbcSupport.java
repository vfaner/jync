package com.qqmu.jync.service.iotdb;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.ConcurrentHashMap;

/**
 * JDBC facts shared by the Apache IoTDB source connector.
 */
public final class IotdbJdbcSupport {

    /**
     * A successful probe is remembered per JDBC URL: metadata listing and ETL probe/query
     * checks otherwise run {@code SHOW VARIABLES} on every table or query, which an ordinary
     * source account is denied (falling back to a server-clock query each time). The server
     * precision only changes in its configuration file and after a restart, so a short TTL
     * is safe while still picking up a fixed server without restarting Jync. Failures are
     * never cached: a misconfigured server must keep failing visibly and succeed as soon as
     * it is corrected.
     */
    private static final long PRECISION_CACHE_TTL_MS = 10 * 60 * 1000L;
    private static final int PRECISION_CACHE_MAX_ENTRIES = 256;
    private static final ConcurrentHashMap<String, Long> PRECISION_CACHE =
            new ConcurrentHashMap<>();

    private IotdbJdbcSupport() {
    }

    /** Clears cached probe results; intended for tests that reuse the same mocked URL. */
    static void clearPrecisionCache() {
        PRECISION_CACHE.clear();
    }

    /**
     * Jync binds and compares IoTDB time values as {@code java.sql.Timestamp}, and the 2.0.10
     * PreparedStatement sends millisecond values. A server configured with microsecond or
     * nanosecond precision would round a TIMESTAMP cursor boundary at the source relation,
     * silently dropping rows, so reject it before reading any table.
     */
    public static void requireMillisecondPrecision(Connection conn) throws SQLException {
        String cacheKey = precisionCacheKey(conn);
        if (cacheKey != null) {
            Long expiresAt = PRECISION_CACHE.get(cacheKey);
            if (expiresAt != null) {
                if (expiresAt > System.currentTimeMillis()) {
                    return;
                }
                PRECISION_CACHE.remove(cacheKey, expiresAt);
            }
        }
        String precision = null;
        SQLException showFailure = null;
        try {
            precision = readShowVariablesPrecision(conn);
        } catch (SQLException e) {
            showFailure = e;
        }
        if (precision == null) {
            try {
                precision = readNowPrecision(conn);
            } catch (SQLException e) {
                if (showFailure != null) {
                    e.addSuppressed(showFailure);
                }
                throw e;
            }
        }
        if (!"ms".equalsIgnoreCase(precision.trim())) {
            throw new SQLException("Apache IoTDB timestamp_precision=" + precision
                    + " is not supported by Jync; only millisecond (ms) precision is supported."
                    + " Set timestamp_precision=ms in the IoTDB server configuration before syncing.");
        }
        if (cacheKey != null) {
            if (PRECISION_CACHE.size() >= PRECISION_CACHE_MAX_ENTRIES) {
                long now = System.currentTimeMillis();
                PRECISION_CACHE.entrySet().removeIf(e -> e.getValue() <= now);
                if (PRECISION_CACHE.size() >= PRECISION_CACHE_MAX_ENTRIES) {
                    PRECISION_CACHE.clear();
                }
            }
            PRECISION_CACHE.put(cacheKey, System.currentTimeMillis() + PRECISION_CACHE_TTL_MS);
        }
    }

    /** The connection's JDBC URL, or null when the driver cannot supply one (no caching). */
    private static String precisionCacheKey(Connection conn) {
        try {
            if (conn.getMetaData() == null) {
                return null;
            }
            String url = conn.getMetaData().getURL();
            return url == null || url.isBlank() ? null : url;
        } catch (SQLException | RuntimeException e) {
            return null;
        }
    }

    /**
     * {@code SHOW VARIABLES} is the exact answer, but IoTDB requires the SYSTEM privilege for
     * it; an ordinary read-only source account is denied. Returning null lets the caller use
     * the unprivileged time-magnitude fallback instead.
     */
    private static String readShowVariablesPrecision(Connection conn) throws SQLException {
        try (Statement statement = conn.createStatement();
             ResultSet rs = statement.executeQuery("SHOW VARIABLES")) {
            while (rs.next()) {
                if ("TimestampPrecision".equalsIgnoreCase(rs.getString(1))) {
                    String value = rs.getString(2);
                    return value == null ? null : value.trim();
                }
            }
        }
        return null;
    }

    /**
     * Reads the server clock, which is always accessible to a data reader through
     * information_schema, and classifies its epoch magnitude as milliseconds (about 1e12),
     * microseconds (about 1e15) or nanoseconds (about 1e18). A hundredfold clock-skew guard
     * keeps the three cases separated without depending on the client's clock being exact.
     */
    private static String readNowPrecision(Connection conn) throws SQLException {
        try (Statement statement = conn.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT now() FROM information_schema.databases LIMIT 1")) {
            if (!rs.next()) {
                throw new SQLException("Apache IoTDB returned no value for now(); Jync requires"
                        + " millisecond (ms) timestamp precision.");
            }
            long value = rs.getLong(1);
            if (rs.wasNull()) {
                throw new SQLException("Apache IoTDB returned a NULL now(); Jync requires"
                        + " millisecond (ms) timestamp precision.");
            }
            long wall = Math.max(1L, Math.abs(System.currentTimeMillis()));
            long magnitude = Math.abs(value);
            int shifts = 0;
            while (magnitude > wall * 100L && shifts < 2) {
                magnitude /= 1000L;
                shifts++;
            }
            return shifts == 0 ? "ms" : shifts == 1 ? "us" : "ns";
        }
    }

    public static String nullKeyMessage(String table, String column) {
        return "Apache IoTDB table \"" + table + "\" has a NULL TAG in key column \"" + column
                + "\"; TAG columns form the device identity and cannot be stored as a NULL"
                + " relational primary key. Fix the source data or exclude the table.";
    }

    public static String keyLengthMessage(String table, String column, int maxChars,
                                          int actual) {
        return "Apache IoTDB table \"" + table + "\" has a TAG value of " + actual
                + " characters in key column \"" + column + "\"; Jync maps TAG key columns to at"
                + " most " + maxChars + " characters so the composite primary key fits its target"
                + " index. Shorten the TAG value or exclude the table.";
    }
}
