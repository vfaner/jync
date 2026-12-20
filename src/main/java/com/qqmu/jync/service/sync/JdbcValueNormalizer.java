package com.qqmu.jync.service.sync;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.qqmu.jync.model.DatabaseType;

/**
 * Reads product-specific column types into portable Java values.
 *
 * <p>{@code getObject} hands back driver-private classes for several vendor types —
 * Oracle's {@code XMLTYPE}/{@code INTERVAL}, SQL Server's {@code DateTimeOffset},
 * geometry objects — and no non-native target driver can bind those. The text or WKB
 * payload is what every target can store, and it matches the portable type the column is
 * mapped to.
 */
public final class JdbcValueNormalizer {

    /** Sentinel: the column is not a vendor type; the caller keeps its normal read path. */
    public static final Object UNHANDLED = new Object();

    /**
     * MySQL cannot bind a streamed JSON parameter (it arrives as a binary string and the
     * server rejects it), so JSON is always materialized. Warn when a single document is
     * large enough to matter for the heap; rate-limited because one bad table repeats.
     */
    private static final int JSON_MATERIALIZE_WARN_CHARS = 16 * 1024 * 1024;
    private static final long JSON_WARN_INTERVAL_MS = 60_000L;
    private static final Logger LOG = LoggerFactory.getLogger(JdbcValueNormalizer.class);
    private static final AtomicLong LAST_JSON_WARN = new AtomicLong();
    /** Spatial class -> public STAsBinary() method (reflection lookup once per driver class). */
    private static final java.util.Map<Class<?>, java.util.Optional<java.lang.reflect.Method>>
            SPATIAL_WKB_METHODS = new java.util.concurrent.ConcurrentHashMap<>();

    private JdbcValueNormalizer() {
    }

    public static Object read(ResultSet rs, int idx, int jdbcType, String typeName,
                       DatabaseType sourceType) throws SQLException {
        return readNormalized(rs, idx, jdbcType, normalizedTypeName(typeName), sourceType);
    }

    /**
     * As {@link #read}, with the type name already normalized. The row plan resolves the
     * normalized name once per table, so the per-cell path does not allocate two
     * upper-cased strings for every vendor-typed value.
     */
    public static Object readNormalized(ResultSet rs, int idx, int jdbcType, String name,
                                        DatabaseType sourceType) throws SQLException {
        if (name == null) {
            return UNHANDLED;
        }
        switch (name) {
            case "XMLTYPE":
                return xmlTypeText(rs, idx);
            case "UNIQUEIDENTIFIER":
            case "XML":
            case "SQL_VARIANT":
            case "ROWID":
            case "UROWID":
            case "HIERARCHYID":
            case "INTERVALYM":
            case "INTERVALDS":
            case "INTERVAL YEAR TO MONTH":
            case "INTERVAL DAY TO SECOND":
            case "ENUM":
            case "SET":
            case "JSON":
            case "JSONB": {
                String json = rs.getString(idx);
                if (json != null && json.length() > JSON_MATERIALIZE_WARN_CHARS) {
                    long now = System.currentTimeMillis();
                    long last = LAST_JSON_WARN.get();
                    if (now - last > JSON_WARN_INTERVAL_MS
                            && LAST_JSON_WARN.compareAndSet(last, now)) {
                        LOG.warn("Materialized a JSON value of {} characters; JSON values are"
                                + " read into JVM memory rather than streamed, so very large"
                                + " documents increase heap use. Consider excluding the column"
                                + " or raising the heap.", json.length());
                    }
                }
                return json;
            }
            case "MONEY":
            case "SMALLMONEY": {
                // pgjdbc renders money with the locale's currency/grouping text
                // ($1,234.56, 1.234,56 €); getBigDecimal rejects the grouped form, so any
                // value >= 1000 failed the table. Parse the same text CDC does; fall back
                // to the literal (the binder sends it as text) if it is not a number.
                String text = rs.getString(idx);
                if (text == null) {
                    return null;
                }
                try {
                    return com.qqmu.jync.util.MoneyText.parse(text);
                } catch (NumberFormatException notMoney) {
                    return text;
                }
            }
            case "DECFLOAT":
                return rs.getBigDecimal(idx);
            case "GEOMETRY":
            case "GEOGRAPHY":
                // SQL Server's driver hands back WKB bytes. pgjdbc does not know the
                // PostGIS type and returns the server's text output — hex EWKB without
                // the \x prefix — through getBytes as its ASCII bytes, so the baseline
                // would store text in the bytea/BLOB column. Decode it to the same bytes
                // CDC produces.
                // Only pgjdbc's own behaviour is verified here. A PG-compatible fork may
                // return real WKB bytes from getBytes, and reading those as text would
                // corrupt the value; forks keep the old byte path.
                if (sourceType == DatabaseType.POSTGRESQL) {
                    return ewkbOrText(rs.getString(idx));
                }
                if (sourceType == DatabaseType.SQLSERVER) {
                    return sqlServerSpatialWkb(rs, idx);
                }
                return rs.getBytes(idx);
            case "DATETIMEOFFSET":
            case "TIMESTAMPTZ":
                return offsetDateTime(rs, idx);
            case "TIMESTAMP WITH TIME ZONE":
                // Oracle reports the SQL-standard spelling with its vendor code -101;
                // missing this alias left the driver-private oracle.sql.TIMESTAMPTZ object
                // in the row. A driver that reports the standard code (2014) keeps the
                // existing instant read path in JdbcRowMapper.
                return jdbcType == Types.TIMESTAMP_WITH_TIMEZONE
                        ? UNHANDLED : offsetDateTime(rs, idx);
            case "TIMESTAMPLTZ":
                // Session-timezone dependent; the timestamp the driver renders is the most
                // faithful portable form.
                return rs.getTimestamp(idx);
            case "TIMESTAMP WITH LOCAL TIME ZONE":
                return jdbcType == Types.TIMESTAMP_WITH_TIMEZONE
                        ? UNHANDLED : rs.getTimestamp(idx);
            default:
                return UNHANDLED;
        }
    }

    /**
     * SQL Server's getBytes/getObject returns the proprietary CLR serialization, not OGC
     * WKB; call STAsBinary() on the driver's Geometry/Geography object (reflectively: the
     * driver is runtime-scoped) so every non-SQLServer target receives standard WKB.
     */
    private static Object sqlServerSpatialWkb(ResultSet rs, int idx) throws SQLException {
        Object value = rs.getObject(idx);
        if (value == null) {
            // A SQL NULL yields null from both getters; a driver/mock whose getObject is
            // unavailable can still expose the raw bytes through getBytes.
            return rs.getBytes(idx);
        }
        if (value instanceof byte[] bytes) {
            return bytes;
        }
        try {
            java.lang.reflect.Method stAsBinary = SPATIAL_WKB_METHODS.computeIfAbsent(
                    value.getClass(), cls -> {
                        try {
                            return java.util.Optional.of(cls.getMethod("STAsBinary"));
                        } catch (ReflectiveOperationException | RuntimeException missing) {
                            return java.util.Optional.empty();
                        }
                    }).orElse(null);
            if (stAsBinary != null) {
                Object wkb = stAsBinary.invoke(value);
                if (wkb instanceof byte[] bytes) {
                    return bytes;
                }
            }
        } catch (ReflectiveOperationException | RuntimeException e) {
            LOG.debug("Could not convert SQL Server spatial value to WKB ({}); falling back"
                    + " to raw bytes", e.toString());
        }
        return rs.getBytes(idx);
    }

    /** Hex EWKB text to bytes; anything that is not plain even-length hex stays as text. */
    private static Object ewkbOrText(String raw) {
        if (raw == null) {
            return null;
        }
        String body = raw.trim();
        if (body.isEmpty() || body.length() % 2 != 0) {
            return raw;
        }
        byte[] out = new byte[body.length() / 2];
        for (int i = 0; i < out.length; i++) {
            int hi = Character.digit(body.charAt(i * 2), 16);
            int lo = Character.digit(body.charAt(i * 2 + 1), 16);
            if (hi < 0 || lo < 0) {
                return raw;
            }
            out[i] = (byte) ((hi << 4) | lo);
        }
        return out;
    }

    /** Whether a name already produced by {@link #normalizedTypeName} has a reader rule. */
    public static boolean handlesNormalized(String name) {
        if (name == null) {
            return false;
        }
        switch (name) {
            case "UNIQUEIDENTIFIER":
            case "XML":
            case "XMLTYPE":
            case "SQL_VARIANT":
            case "ROWID":
            case "UROWID":
            case "HIERARCHYID":
            case "INTERVALYM":
            case "INTERVALDS":
            case "INTERVAL YEAR TO MONTH":
            case "INTERVAL DAY TO SECOND":
            case "ENUM":
            case "SET":
            case "JSON":
            case "JSONB":
            case "MONEY":
            case "SMALLMONEY":
            case "DECFLOAT":
            case "GEOMETRY":
            case "GEOGRAPHY":
            case "DATETIMEOFFSET":
            case "TIMESTAMPTZ":
            case "TIMESTAMP WITH TIME ZONE":
            case "TIMESTAMPLTZ":
            case "TIMESTAMP WITH LOCAL TIME ZONE":
                return true;
            default:
                return false;
        }
    }

    /**
     * Oracle's thin driver needs the separate {@code xdb} jar to render {@code XMLTYPE} as
     * text; without it {@code getString} throws {@link NoClassDefFoundError} for
     * {@code oracle.xdb.XMLType}. The column's CLOB representation is readable either way,
     * so that is the fallback. Reading it whole is deliberate: the target column is a
     * character LOB and the text is the value.
     */
    private static Object xmlTypeText(ResultSet rs, int idx) throws SQLException {
        try {
            return rs.getString(idx);
        } catch (SQLException | NoClassDefFoundError e) {
            java.sql.Clob clob = rs.getClob(idx);
            if (clob == null) {
                return null;
            }
            try {
                return clob.getSubString(1, (int) clob.length());
            } finally {
                clob.free();
            }
        }
    }

    /**
     * {@code getObject(OffsetDateTime.class)} keeps the offset; drivers that do not support
     * it fall back to the driver's own text, which an ISO-aware target parses.
     */
    private static Object offsetDateTime(ResultSet rs, int idx) throws SQLException {
        try {
            OffsetDateTime value = rs.getObject(idx, OffsetDateTime.class);
            return value;
        } catch (SQLException | AbstractMethodError | UnsupportedOperationException e) {
            return rs.getString(idx);
        }
    }

    /**
     * The canonical spelling callers may cache; null for an absent type name. A
     * parenthesized modifier is removed: Oracle reports {@code TIMESTAMP(6) WITH TIME
     * ZONE}, and the vendor switches below name the unmodified type.
     */
    public static String normalizedTypeName(String typeName) {
        if (typeName == null) {
            return null;
        }
        // Remove EVERY parenthesized modifier: Oracle reports INTERVAL DAY(2) TO SECOND(6),
        // whose second group was left behind by the old single-group strip and stopped the
        // name from matching the vendor switch.
        return typeName.trim().toUpperCase(Locale.ROOT)
                .replaceAll("\\([^)]*\\)", " ")
                .replaceAll("\\s+", " ")
                .trim();
    }

}
