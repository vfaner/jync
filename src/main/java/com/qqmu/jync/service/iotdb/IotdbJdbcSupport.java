package com.qqmu.jync.service.iotdb;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * JDBC facts shared by the Apache IoTDB source connector.
 */
public final class IotdbJdbcSupport {

    /**
     * The 2.0.10 driver defaults an untouched Statement to 5000 rows per fetch RPC and maps
     * {@code setFetchSize(0)} to 5000 as well. Jync's generic budgets (1000 incremental / ETL,
     * 2000 full load) are lower than that default, so forcing them on IoTDB would shrink every
     * fetchResults batch and multiply the Thrift round trips for no benefit. Never go below
     * the driver's own default; an operator who configured a larger value keeps it.
     */
    public static final int MIN_FETCH_SIZE = 5000;

    /**
     * A successful probe is remembered per JDBC URL: metadata listing and ETL probe/query
     * checks otherwise run {@code SHOW VARIABLES} on every table or query, which an ordinary
     * source account is denied (falling back to a server-clock query each time). The server
     * precision only changes in its configuration file and after a restart, so a short TTL
     * is safe while still picking up a changed server without restarting Jync; one minute
     * keeps a ms -&gt; us/ns change from silently passing for long while still removing the
     * per-table/per-query probe. Failures are never cached: a misconfigured server must keep
     * failing visibly and succeed as soon as it is corrected.
     */
    private static final long PRECISION_CACHE_TTL_MS = 60 * 1000L;
    private static final int PRECISION_CACHE_MAX_ENTRIES = 256;
    /** Bounds the two tiny precision probes so a wedged server cannot hang a sync cycle. */
    static final int PRECISION_PROBE_TIMEOUT_SECONDS = 30;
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
            DatabaseMetaData meta = conn.getMetaData();
            if (meta == null) {
                return null;
            }
            String url = meta.getURL();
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
        try (Statement statement = conn.createStatement()) {
            statement.setQueryTimeout(PRECISION_PROBE_TIMEOUT_SECONDS);
            try (ResultSet rs = statement.executeQuery("SHOW VARIABLES")) {
                while (rs.next()) {
                    if ("TimestampPrecision".equalsIgnoreCase(rs.getString(1))) {
                        String value = rs.getString(2);
                        return value == null ? null : value.trim();
                    }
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
        try (Statement statement = conn.createStatement()) {
            statement.setQueryTimeout(PRECISION_PROBE_TIMEOUT_SECONDS);
            try (ResultSet rs = statement.executeQuery(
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
    }

    /**
     * Lightweight round-trip query used by HikariCP validation and Jync's connection/health
     * checks. IoTDB 2.0.10's Connection.isValid only returns !isClosed and never contacts
     * the server, so relying on it reports a dead server as healthy and lets stale pooled
     * connections pass validation. The query is readable even by an ordinary data account
     * without SYSTEM privilege.
     */
    public static final String VALIDATION_QUERY =
            "SELECT now() FROM information_schema.databases LIMIT 1";

    /** Executes {@link #VALIDATION_QUERY} and fails when the server returns no row. */
    public static void validateConnection(Connection conn, int timeoutSeconds)
            throws SQLException {
        try (Statement statement = conn.createStatement()) {
            if (timeoutSeconds > 0) {
                statement.setQueryTimeout(timeoutSeconds);
            }
            try (ResultSet rs = statement.executeQuery(VALIDATION_QUERY)) {
                if (!rs.next()) {
                    throw new SQLException("Apache IoTDB validation query returned no row");
                }
            }
        }
    }

    /**
     * Replaces JDBC {@code ?} placeholders with validated SQL literals for a plain
     * {@code Statement}. The 2.0.10 PreparedStatement already interpolates every parameter
     * client-side, but its result set returns values in table-schema order while its
     * ResultSetMetaData reports the SELECT order, so a projection whose order differs from
     * the table maps values to the wrong columns. Statements return columns in the requested
     * order; queries executed through them inline their parameters with this helper instead.
     */
    public static String inlineParameters(String sql, List<Object> params) throws SQLException {
        if (params == null) {
            params = List.of();
        }
        StringBuilder out = new StringBuilder(sql.length() + 64);
        int next = 0;
        boolean single = false;
        boolean dbl = false;
        boolean backtick = false;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            // IoTDB string literals escape a quote by doubling it; backslash is an ordinary
            // character. Treating backslash as an escape here desynchronised the quote state
            // for a literal such as 'a\''b' and left later ? placeholders unreplaced.
            if (c == '\'' && !dbl && !backtick) {
                single = !single;
                out.append(c);
                continue;
            }
            if (c == '"' && !single && !backtick) {
                dbl = !dbl;
                out.append(c);
                continue;
            }
            if (c == '`' && !single && !dbl) {
                backtick = !backtick;
                out.append(c);
                continue;
            }
            if (c == '?' && !single && !dbl && !backtick) {
                if (next >= params.size()) {
                    throw new SQLException("No bound parameter for SQL placeholder #"
                            + (next + 1));
                }
                out.append(sqlLiteral(params.get(next++)));
            } else {
                out.append(c);
            }
        }
        if (next != params.size()) {
            throw new SQLException("Bound parameter count " + params.size()
                    + " does not match SQL placeholders " + next);
        }
        return out.toString();
    }

    /** Renders one Jync-bound value as an IoTDB SQL literal after validating its type. */
    public static String sqlLiteral(Object value) throws SQLException {
        if (value == null) {
            return "NULL";
        }
        if (value instanceof java.sql.Timestamp ts) {
            // Driver setTimestamp sends the wall clock unquoted; IoTDB rejects a quoted string
            // compared with a TIMESTAMP column ("TIMESTAMP < STRING" / "<= STRING") and its
            // parser requires the full hh:mm:ss form (LocalDateTime.toString omits ":00").
            return java.time.format.DateTimeFormatter.ISO_LOCAL_DATE_TIME
                    .format(ts.toLocalDateTime());
        }
        if (value instanceof java.time.LocalDateTime ldt) {
            return java.time.format.DateTimeFormatter.ISO_LOCAL_DATE_TIME.format(ldt);
        }
        if (value instanceof java.sql.Date d) {
            return quoteLiteral(d.toString());
        }
        if (value instanceof java.time.LocalDate d) {
            return quoteLiteral(d.toString());
        }
        if (value instanceof java.sql.Time t) {
            return quoteLiteral(t.toString());
        }
        if (value instanceof java.time.LocalTime t) {
            return quoteLiteral(t.toString());
        }
        if (value instanceof Boolean b) {
            return b ? "true" : "false";
        }
        if (value instanceof java.math.BigDecimal bd) {
            return bd.toPlainString();
        }
        if (value instanceof Double d && !Double.isFinite(d)) {
            throw new SQLException("Cannot inline a non-finite numeric value: " + d);
        }
        if (value instanceof Float f && !Float.isFinite(f)) {
            throw new SQLException("Cannot inline a non-finite numeric value: " + f);
        }
        if (value instanceof Number n) {
            return n.toString();
        }
        if (value instanceof CharSequence text) {
            return quoteLiteral(text.toString());
        }
        if (value instanceof byte[] bytes) {
            StringBuilder hex = new StringBuilder(bytes.length * 2 + 3).append("X'");
            for (byte b : bytes) {
                hex.append(Character.forDigit((b >>> 4) & 0xF, 16))
                        .append(Character.forDigit(b & 0xF, 16));
            }
            return hex.append('\'').toString();
        }
        throw new SQLException("Cannot inline parameter of type "
                + value.getClass().getName() + " into IoTDB SQL");
    }

    private static String quoteLiteral(String text) {
        return "'" + text.replace("'", "''") + "'";
    }

    /**
     * Maps the driver's result-set type code onto the type Jync's IoTDB metadata reader
     * uses. The driver reports FLOAT (6) for IoTDB's 32-bit FLOAT, while the reader maps it
     * to Types.REAL so targets use REAL/float4 instead of widening to DOUBLE; ETL probes and
     * cursors read result metadata directly, so they apply the same normalization here.
     */
    public static int normalizeJdbcType(int jdbcType) {
        return jdbcType == java.sql.Types.FLOAT ? java.sql.Types.REAL : jdbcType;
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
