package com.qqmu.jync.service.sync;

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import lombok.extern.slf4j.Slf4j;

/** Reads rows into portable maps and binds them back onto prepared statements. */
@Slf4j
public final class JdbcRowMapper {

    private JdbcRowMapper() {
    }

    /** Column names in result-set order. */
    public static List<String> columnNames(ResultSetMetaData md) throws SQLException {
        int count = md.getColumnCount();
        List<String> names = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            // getColumnLabel honours aliases; getColumnName does not on every driver.
            names.add(md.getColumnLabel(i));
        }
        return names;
    }

    /** JDBC types in result-set order, used to bind nulls with the right type. */
    public static List<Integer> columnTypes(ResultSetMetaData md) throws SQLException {
        int count = md.getColumnCount();
        List<Integer> types = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            types.add(md.getColumnType(i));
        }
        return types;
    }

    /** Database-specific type names in result-set order (e.g. "YEAR", "DATETIME"). */
    public static List<String> columnTypeNames(ResultSetMetaData md) throws SQLException {
        int count = md.getColumnCount();
        List<String> names = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            names.add(md.getColumnTypeName(i));
        }
        return names;
    }

    /**
     * Materializes the current row. LOBs are read eagerly into byte arrays and strings,
     * because a {@code Blob} handle becomes invalid once the result set advances, and rows
     * are buffered into batches before being written.
     *
     * <p>Without the per-column type name: same read, for callers that have none.
     */
    public static Map<String, Object> readRow(ResultSet rs, List<String> columns,
                                              List<Integer> types) throws SQLException {
        return readRow(rs, columns, types, null);
    }

    /**
     * Reads one row into a column-name keyed map, with the database type name per column so
     * columns whose JDBC type misreports the value (MySQL YEAR and DATETIME) can be read by
     * their real type.
     */
    public static Map<String, Object> readRow(ResultSet rs, List<String> columns,
                                              List<Integer> types, List<String> typeNames)
            throws SQLException {
        return readRow(rs, columns, types, typeNames, null);
    }

    /**
     * As the 4-arg form but with the source product, so family-specific driver-private
     * values can be read as text: PostgreSQL enums ({@code Types.OTHER} named after the
     * enum) arrive as {@code PGobject} and arrays ({@code Types.ARRAY}, type name
     * {@code "_int4"}) as {@code PgArray}. The generated target columns are TEXT/CLOB, and
     * no non-PG driver — nor a PG text column — accepts those driver-private objects.
     */
    public static Map<String, Object> readRow(ResultSet rs, List<String> columns,
                                              List<Integer> types, List<String> typeNames,
                                              com.qqmu.jync.model.DatabaseType sourceType)
            throws SQLException {
        return readRowInto(rs, columns, types, typeNames, sourceType, new LinkedHashMap<>());
    }

    /**
     * A reusable reader for callers looping over rows: the per-column plan (LOB mode,
     * vendor normalizer) is built once, so the loop does no per-row name/type resolution.
     * The 5-arg {@link #readRow} derives that plan on every call — the right thing for a
     * one-off row, the wrong thing for a baseline scan.
     */
    public static RowReader reader(List<String> columns, List<Integer> types,
                                   List<String> typeNames,
                                   com.qqmu.jync.model.DatabaseType sourceType) {
        return new RowReader(RowReadPlan.of(columns, types, typeNames, null), sourceType);
    }

    /** @see #reader(java.util.List, java.util.List, java.util.List, com.qqmu.jync.model.DatabaseType) */
    public static final class RowReader {
        private final RowReadPlan plan;
        private final com.qqmu.jync.model.DatabaseType sourceType;

        private RowReader(RowReadPlan plan, com.qqmu.jync.model.DatabaseType sourceType) {
            this.plan = plan;
            this.sourceType = sourceType;
        }

        /** Reads one row into a fresh map; the map is owned by the caller. */
        public Map<String, Object> read(ResultSet rs) throws SQLException {
            return readRowInto(rs, plan, sourceType, new LinkedHashMap<>(), null);
        }
    }

    /**
     * As the 5-arg form, but filling a caller-owned map: every row of a large load would
     * otherwise allocate its own {@code LinkedHashMap}, and the write loops have no use for
     * the previous row once it has been bound. The map is cleared first, so the result is
     * indistinguishable from a freshly built one.
     *
     * @param row scratch map, reused across rows; cleared before filling
     */
    public static Map<String, Object> readRowInto(ResultSet rs, List<String> columns,
                                                  List<Integer> types, List<String> typeNames,
                                                  com.qqmu.jync.model.DatabaseType sourceType,
                                                  Map<String, Object> row)
            throws SQLException {
        return readRowInto(rs, columns, types, typeNames, sourceType, row,
                com.qqmu.jync.service.lob.LobReadPolicy.disabled(), null);
    }

    /**
     * As the 6-arg form, but with a per-table LOB read policy.
     *
     * <p>Columns the policy marks as large are read through
     * {@code getCharacterStream}/{@code getBinaryStream}, never {@code getString}/
     * {@code getBytes}: those are the calls that materialize the entire value. Values
     * below the inline threshold still come back as plain {@code String}/{@code byte[]},
     * so the batch path is unaffected for ordinary rows. A value that overflows becomes a
     * one-shot (or spilled) {@code LobValue}, and the writer must execute its row before
     * advancing the cursor.
     *
     * @param spillSession required only when the policy's large mode is {@code SPILL}
     */
    public static Map<String, Object> readRowInto(ResultSet rs, List<String> columns,
                                                  List<Integer> types, List<String> typeNames,
                                                  com.qqmu.jync.model.DatabaseType sourceType,
                                                  Map<String, Object> row,
                                                  com.qqmu.jync.service.lob.LobReadPolicy policy,
                                                  com.qqmu.jync.service.lob.LobSpillSession spillSession)
            throws SQLException {
        // Convenience for one-off reads: a caller looping over rows should build the plan
        // once outside the loop instead.
        return readRowInto(rs, RowReadPlan.of(columns, types, typeNames, policy),
                sourceType, row, spillSession);
    }

    /**
     * As the policy form, with the per-column decisions already resolved for this table.
     *
     * <p>The hot path passes a plan built once per table: the LOB mode and the
     * vendor-normalizer decision are functions of the column, so resolving them per row
     * only costs an allocation on every value.
     */
    public static Map<String, Object> readRowInto(ResultSet rs, RowReadPlan plan,
                                                  com.qqmu.jync.model.DatabaseType sourceType,
                                                  Map<String, Object> row,
                                                  com.qqmu.jync.service.lob.LobSpillSession spillSession)
            throws SQLException {
        row.clear();
        for (int i = 0; i < plan.size(); i++) {
            if (plan.skip(i)) {
                // The target computes this column; walking the position keeps later
                // columns aligned while avoiding a pointless getter (and a huge read).
                continue;
            }
            String column = plan.column(i);
            int idx = i + 1;
            int type = plan.type(i);
            String typeName = plan.typeName(i);
            com.qqmu.jync.service.lob.LobReadPolicy.Mode mode = plan.mode(i);
            Object value;
            if (mode == com.qqmu.jync.service.lob.LobReadPolicy.Mode.INLINE) {
                String vendorName = plan.vendorName(i);
                Object normalized = vendorName != null
                        ? JdbcValueNormalizer.readNormalized(rs, idx, type, vendorName, sourceType)
                        : JdbcValueNormalizer.UNHANDLED;
                value = normalized != JdbcValueNormalizer.UNHANDLED
                        ? normalized
                        : readValue(rs, idx, type, typeName, sourceType);
            } else if (isTextType(type)) {
                try {
                    java.io.Reader reader = rs.getCharacterStream(idx);
                    value = reader == null ? null : com.qqmu.jync.service.lob.LobStreams
                            .readText(reader, plan.policy(), spillSession);
                } catch (java.io.IOException e) {
                    throw new SQLException("Failed to stream text column " + column, e);
                }
            } else if (isBinaryType(type)) {
                try {
                    java.io.InputStream stream = rs.getBinaryStream(idx);
                    value = stream == null ? null : com.qqmu.jync.service.lob.LobStreams
                            .readBinary(stream, plan.policy(), spillSession);
                } catch (java.io.IOException e) {
                    throw new SQLException("Failed to stream binary column " + column, e);
                }
            } else {
                // A size above the threshold on a non-LOB type (INTEGER with a bogus
                // precision, say) has no safe stream getter; read it as usual.
                value = readValue(rs, idx, type, typeName, sourceType);
            }
            if (sourceType == com.qqmu.jync.model.DatabaseType.IOTDB) {
                plan.validateIotdbKey(i, value);
            }
            row.put(column, value);
        }
        return row;
    }

    private static boolean isTextType(int type) {
        switch (type) {
            case Types.CHAR:
            case Types.VARCHAR:
            case Types.LONGVARCHAR:
            case Types.NCHAR:
            case Types.NVARCHAR:
            case Types.LONGNVARCHAR:
            case Types.CLOB:
            case Types.NCLOB:
                return true;
            default:
                return false;
        }
    }

    private static boolean isBinaryType(int type) {
        switch (type) {
            case Types.BINARY:
            case Types.VARBINARY:
            case Types.LONGVARBINARY:
            case Types.BLOB:
                return true;
            default:
                return false;
        }
    }

    /**
     * Reads one column with the getter its JDBC type needs. Split out of {@link #readRowInto}
     * so the vendor-type normalization above stays the first thing the reader sees.
     *
     * <p>Public because the ETL extraction cursor reads through the same method: a column
     * whose JDBC type misreports its value (MySQL {@code YEAR} reported as {@code DATE}) or
     * comes back as a driver-private object (PostgreSQL json/enum/array) must be read the
     * same way on both paths, or the copy path drifts from what the sync reader guarantees.
     */
    public static Object readValue(ResultSet rs, int idx, int type, String typeName,
                                   com.qqmu.jync.model.DatabaseType sourceType)
            throws SQLException {
        Object value;
        switch (type) {
            case Types.BLOB:
            case Types.LONGVARBINARY:
            case Types.VARBINARY:
            case Types.BINARY:
                value = rs.getBytes(idx);
                break;
            case Types.CLOB:
            case Types.NCLOB:
            case Types.LONGVARCHAR:
            case Types.LONGNVARCHAR:
                value = rs.getString(idx);
                break;
            case Types.CHAR:
            case Types.VARCHAR:
            case Types.NCHAR:
            case Types.NVARCHAR:
                // TDengine reports VARCHAR and BINARY with the same JDBC type and type
                // name, and getObject answers byte[] for both; only getString yields the
                // text a character target expects. Other sources keep their getObject.
                value = sourceType == com.qqmu.jync.model.DatabaseType.TDENGINE
                        ? rs.getString(idx) : rs.getObject(idx);
                break;
            case Types.DECIMAL:
                // TDengine's BIGINT UNSIGNED comes back from getObject as a BigInteger,
                // which pgjdbc refuses to bind. getBigDecimal is valid for both it and
                // genuine DECIMAL(p, s) columns.
                value = sourceType == com.qqmu.jync.model.DatabaseType.TDENGINE
                        ? rs.getBigDecimal(idx) : rs.getObject(idx);
                break;
            case Types.BIGINT:
                value = rs.getObject(idx);
                // MySQL BIGINT UNSIGNED above 2^63-1 arrives as a BigInteger; the target
                // column is DECIMAL, and the SQL Server bulk stream casts every numeric
                // cell to BigDecimal (a BigInteger there is a ClassCastException).
                if (value instanceof java.math.BigInteger integer) {
                    value = new BigDecimal(integer);
                }
                break;
            case Types.TIMESTAMP:
            case Types.TIMESTAMP_WITH_TIMEZONE:
                value = readTemporal(rs, idx, type, typeName, sourceType);
                break;
            case Types.DATE:
                if (sourceType == com.qqmu.jync.model.DatabaseType.IOTDB) {
                    // IoTDB returns a sentinel Date for SQL NULL and only wasNull() tells it
                    // apart from a real 1970-01-01 value.
                    java.sql.Date date = rs.getDate(idx);
                    value = rs.wasNull() ? null : date;
                    break;
                }
                if (isPostgresFamily(sourceType)) {
                    // A PostgreSQL date can be 'infinity'/'-infinity' too; readTemporal's
                    // sentinel-year note applies, and the target placeholder casts ?::date.
                    String literal = rs.getString(idx);
                    if (isPostgresInfinity(literal)) {
                        value = literal.trim();
                        break;
                    }
                }
                if (isMysqlSource(sourceType) && !isMysqlYear(typeName)) {
                    // Legacy MySQL data keeps '0000-00-00' zero dates; every temporal getter
                    // throws "Zero date value prohibited", but the literal is the faithful
                    // carrier (a MySQL target takes it verbatim). Finite dates keep the Date
                    // binding the other targets rely on.
                    String literal = rs.getString(idx);
                    if (isZeroDateLiteral(literal)) {
                        value = literal.trim();
                        break;
                    }
                }
                if (isMysqlYear(typeName)) {
                    // YEAR reports DATE but carries an integer year; getDate produced a
                    // "2026-01-01" literal the integer target could not parse. getInt is
                    // the only primitive read here, so it is the only one that needs the
                    // wasNull check — every object-returning getter already yields null
                    // for SQL NULL, and checking all of them cost a call per column.
                    int year = rs.getInt(idx);
                    value = rs.wasNull() ? null : year;
                } else {
                    value = rs.getDate(idx);
                }
                break;
            case Types.OTHER:
                if (isPostgresFamily(sourceType)) {
                    // Every PG-only OTHER (json/jsonb/uuid/xml plus enums and geometry
                    // types) builds onto a TEXT/CLOB target — getObject would hand the
                    // target driver a private PGobject it cannot infer. The text payload
                    // is the universal landing form; json/uuid also bind to native target
                    // columns through their assignment casts.
                    value = rs.getString(idx);
                } else if (isPgTextBorneOther(typeName)) {
                    // Source family unknown (older call paths): the known text-borne
                    // names still take the safe read.
                    value = rs.getString(idx);
                } else {
                    value = rs.getObject(idx);
                }
                break;
            case Types.ARRAY:
                if (isPostgresFamily(sourceType)) {
                    // PG arrays report ARRAY with internal names like "_int4"; the
                    // generated column is TEXT/CLOB and accepts the "{1,2,3}" literal,
                    // while a PgArray object is rejected by every target driver.
                    value = rs.getString(idx);
                } else {
                    value = rs.getObject(idx);
                }
                break;
            case Types.STRUCT:
                // A PostgreSQL composite type arrives as a pgjdbc PGobject no target driver
                // can bind. Its text form (the composite literal) is what the baseline
                // writes; CDC already delivers the same text.
                value = isPostgresFamily(sourceType) ? rs.getString(idx) : rs.getObject(idx);
                break;
            case Types.BIT:
                if (sourceType != null
                        && sourceType.getFamily()
                                == com.qqmu.jync.model.DatabaseType.DialectFamily.POSTGRES
                        && typeName != null && "bit".equalsIgnoreCase(typeName.trim())) {
                    // pgjdbc returns PostgreSQL bit(n) as a PGobject whose text is the
                    // 0/1 string; no target driver can bind that object. The target
                    // column is the integer BIT(n>1) maps to, so hand it the number.
                    // "bool" also reports Types.BIT and keeps its Boolean.
                    value = pgBitValue(rs.getString(idx));
                    break;
                }
                value = rs.getObject(idx);
                // Connector/J reports MySQL TINYINT(1) as BIT and hands the cell over as
                // Boolean, so 2..127 collapse to true — a status column stored 5 comes
                // back as 1 and no rebaseline can fix it. Docker 实测 (8.4.11 + Connector/J
                // 8.0.33): TINYINT(1) and a genuine BIT(1) are indistinguishable in the
                // metadata (both jdbc=BIT, typeName=BIT, precision=1), and getInt on a real
                // BIT(1) returns the identical 0/1 — so every boolean-collapsed MySQL cell
                // is re-read numerically. The same collapse exists on every MySQL-protocol
                // product (MariaDB's driver reports it as jdbc BOOLEAN; Doris goes through
                // Connector/J), which is what DatabaseType#tinyIntOneIsNumeric names.
                // BIT(n>1) arrives as byte[] and keeps that form.
                if (value instanceof Boolean && sourceType != null
                        && sourceType.tinyIntOneIsNumeric()) {
                    value = rs.getInt(idx);
                }
                break;
            case Types.TIME:
            case Types.TIME_WITH_TIMEZONE:
                // Ruling R5: rs.getTime cannot carry MySQL's TIME domain — Connector/J's
                // SqlTimeValueFactory REJECTS hours<0 or >=24 with a DataReadException
                // (which parked whole baselines over one extreme row), and the write side
                // wraps them through a SimpleDateFormat("HH:mm:ss"). getString yields the
                // server's literal (sign, full hour range, fraction), which bindValue
                // sends back verbatim; normal values keep their exact stored form.
                value = rs.getString(idx);
                break;
            default:
                value = rs.getObject(idx);
        }
        return value;
    }

    /**
     * Reads a timestamp column with the representation its zone semantics need.
     *
     * <p>JDBC {@code Types.TIMESTAMP} means a timestamp <em>without</em> time zone: the value
     * is a wall clock, and {@link ResultSet#getTimestamp(int)} is the wrong accessor for it.
     * That accessor builds a {@link Timestamp} by reading the wall clock in the JVM's default
     * zone, and wherever the zone's rules have no such local time — Asia/Shanghai before 1949
     * has six of them (1941-03-15 00:00, 1947-04-15 00:00, 1948-05-01 00:00, …) — the rules
     * move it forward by an hour. Oracle 11g → 19c syncs copied every such DATE/TIMESTAMP
     * value as the next hour. {@code getObject(idx, LocalDateTime.class)} returns the stored
     * wall clock untouched.
     *
     * <p>Zone-aware columns stay instants: MySQL's {@code TIMESTAMP}, and
     * {@code TIMESTAMPTZ}/{@code DATETIMEOFFSET}/{@code TIMESTAMP WITH TIME ZONE} (which the
     * vendor normalizer reads as {@code OffsetDateTime}, but a plain metadata read still
     * lands here). MySQL {@code DATETIME} keeps its server literal, as before.
     */
    public static Object readTemporal(ResultSet rs, int idx, int jdbcType, String typeName,
                                      com.qqmu.jync.model.DatabaseType sourceType)
            throws SQLException {
        if (isPostgresFamily(sourceType)
                && (jdbcType == Types.TIMESTAMP || jdbcType == Types.TIMESTAMP_WITH_TIMEZONE)) {
            // PgJDBC does not throw on infinity: it maps it to a sentinel year (292269055
            // for -infinity) that the same column rejects on write as out of range. The
            // text literal is the only faithful carrier; the PostgreSQL placeholder cast
            // (?::timestamp / ?::timestamptz) turns it back into infinity on the target.
            String literal = rs.getString(idx);
            if (isPostgresInfinity(literal)) {
                return literal.trim();
            }
        }
        if (sourceType == com.qqmu.jync.model.DatabaseType.IOTDB) {
            // Read raw epoch milliseconds through getLong and build the Timestamp ourselves.
            // The 2.0.10 driver's getTimestamp(int) calls RpcUtils.convertToTimestamp, whose
            // getMilliSecond/getNanoSecond use truncating division and remainder: any
            // pre-1970 timestamp with a fractional millisecond (e.g. 1969-12-31T23:59:59.123)
            // yields a negative nanos and throws IllegalArgumentException
            // "nanos > 999999999 or < 0". Jync enforces ms precision before reading, so the
            // raw long is already epoch millis and new Timestamp(millis) is exact for both
            // positive and negative values. getObject(idx, LocalDateTime.class) is also
            // unsupported by the driver.
            long millis = rs.getLong(idx);
            return rs.wasNull() ? null : new Timestamp(millis);
        }
        if (jdbcType == Types.TIMESTAMP_WITH_TIMEZONE) {
            return rs.getTimestamp(idx);
        }
        if (isMysqlDatetime(typeName)) {
            // Connector/J converts DATETIME from the server session zone to the
            // JVM zone inside getTimestamp, shifting the wall clock. The server
            // literal is the displayed wall time and must survive verbatim; the
            // bind side casts it explicitly (?::timestamp on PG-family targets).
            return rs.getString(idx);
        }
        if (sourceType != null
                && sourceType.getFamily() == com.qqmu.jync.model.DatabaseType
                        .DialectFamily.MYSQL) {
            // MySQL-protocol TIMESTAMP carries the session wall clock. getTimestamp
            // reinterprets it in connectionTimeZone (the templates pin serverTimezone=UTC),
            // shifting it by the session offset when the server runs in another zone — the
            // preview showed 05:06 for a stored 21:06 and the content audit flagged every
            // row. getString returns the literal the server displayed; the target DATETIME
            // binds it verbatim, exactly like the DATETIME branch above. Probed correct
            // under every connection tz setting.
            return rs.getString(idx);
        }
        if (isZoneAwareTimestampName(typeName)) {
            return rs.getTimestamp(idx);
        }
        return readWallClock(rs, idx);
    }

    /**
     * The stored wall clock, or the driver's instant when it has no JDBC 4.2 typed getter.
     * The fallback keeps old drivers working; a modern driver returns the exact time.
     */
    private static Object readWallClock(ResultSet rs, int idx) throws SQLException {
        try {
            return rs.getObject(idx, LocalDateTime.class);
        } catch (SQLFeatureNotSupportedException | AbstractMethodError
                | UnsupportedOperationException e) {
            return rs.getTimestamp(idx);
        } catch (SQLException e) {
            // A driver that advertises the overload but cannot produce the type ends up
            // here (some packaged GPL/legacy builds). Same fallback as above.
            return rs.getTimestamp(idx);
        }
    }

    /**
     * Type names whose value carries its own offset, whatever JDBC type they report.
     *
     * <p>Runs once per temporal value, so it compares in place: upper-casing the name first
     * allocated a throwaway string for every timestamp cell of every row.
     */
    private static boolean isZoneAwareTimestampName(String typeName) {
        if (typeName == null) {
            return false;
        }
        String n = typeName.trim();
        return "TIMESTAMPTZ".equalsIgnoreCase(n) || "DATETIMEOFFSET".equalsIgnoreCase(n)
                || "TIMESTAMP WITH TIME ZONE".equalsIgnoreCase(n);
    }

    private static boolean isMysqlYear(String typeName) {
        return typeName != null && "YEAR".equalsIgnoreCase(typeName.trim());
    }

    private static boolean isMysqlDatetime(String typeName) {
        return typeName != null && "DATETIME".equalsIgnoreCase(typeName.trim());
    }

    static boolean isPostgresFamily(com.qqmu.jync.model.DatabaseType sourceType) {
        return sourceType != null
                && sourceType.getFamily() == com.qqmu.jync.model.DatabaseType.DialectFamily.POSTGRES;
    }

    /** MySQL's legacy zero date: date part all zero, optional all-zero time and fraction. */
    private static final java.util.regex.Pattern ZERO_DATE_LITERAL =
            java.util.regex.Pattern.compile("0000-00-00( 00:00:00(\\.0{1,9})?)?");

    static boolean isZeroDateLiteral(String literal) {
        return literal != null && ZERO_DATE_LITERAL.matcher(literal.trim()).matches();
    }

    static boolean isMysqlSource(com.qqmu.jync.model.DatabaseType sourceType) {
        return sourceType != null
                && sourceType.getFamily() == com.qqmu.jync.model.DatabaseType.DialectFamily.MYSQL;
    }

    /** PostgreSQL's special date/timestamp literals; the driver's sentinel years are not. */
    static boolean isPostgresInfinity(String literal) {
        if (literal == null) {
            return false;
        }
        String text = literal.trim();
        return "infinity".equalsIgnoreCase(text) || "-infinity".equalsIgnoreCase(text);
    }

    /** MySQL-protocol targets, where {@code BOOLEAN} is really {@code TINYINT(1)}. */
    private static boolean isMysqlFamily(com.qqmu.jync.service.converter.SqlDialect targetDialect) {
        return targetDialect != null
                && targetDialect.family() == com.qqmu.jync.model.DatabaseType.DialectFamily.MYSQL;
    }

    private static boolean isPgTextBorneOther(String typeName) {
        if (typeName == null) {
            return false;
        }
        String n = typeName.trim().toLowerCase(java.util.Locale.ROOT);
        return n.equals("json") || n.equals("jsonb") || n.equals("uuid")
                || n.equals("xml");
    }

    /**
     * Binds values onto a statement in the given order.
     *
     * @param bindOrder column names in the order the statement expects them, which may
     *                  repeat a column when the dialect names it more than once
     * @param types     JDBC type per column name, so nulls carry a type the driver accepts
     */
    public static void bind(PreparedStatement ps, Map<String, Object> row, List<String> bindOrder,
                            Map<String, Integer> types) throws SQLException {
        bind(ps, row, bindOrder, types, null);
    }

    /**
     * As the 4-arg form but knowing the target dialect, so a target whose driver cannot
     * implicitly convert text into a temporal column gets the reader's MySQL wall-clock
     * text parsed back into a {@code java.sql} temporal value first
     * ({@link com.qqmu.jync.service.converter.SqlDialect#requiresTypedTemporalBind()}).
     */
    public static void bind(PreparedStatement ps, Map<String, Object> row, List<String> bindOrder,
                            Map<String, Integer> types,
                            com.qqmu.jync.service.converter.SqlDialect targetDialect)
            throws SQLException {
        bind(ps, row, bindOrder, types, targetDialect, null);
    }

    /**
     * Case-folded view of a row map, keyed by upper-cased column name. Used when a target
     * spells a column differently from the source result metadata (Vastbase, DM, ...), so
     * every writer resolves values identically instead of silently reading null.
     */
    static Map<String, Object> foldedColumns(Map<String, Object> row) {
        Map<String, Object> folded = new java.util.HashMap<>(Math.max(16, row.size() * 2));
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            if (entry.getKey() != null) {
                folded.putIfAbsent(entry.getKey().toUpperCase(java.util.Locale.ROOT),
                        entry.getValue());
            }
        }
        return folded;
    }

    /**
     * As the 5-arg form, collecting any temporary LOB the target dialect must create so the
     * caller can free it once the batch has executed.
     */
    public static void bind(PreparedStatement ps, Map<String, Object> row, List<String> bindOrder,
                            Map<String, Integer> types,
                            com.qqmu.jync.service.converter.SqlDialect targetDialect,
                            com.qqmu.jync.service.lob.LobBinder.Tracker lobTracker)
            throws SQLException {
        bind(ps, row, bindOrder, types, targetDialect, lobTracker, Set.of());
    }

    /**
     * As the 6-arg form, plus the target columns the catalog declared as the A-compatibility
     * {@code blob} type. Those values go through the driver's blob path ({@code setBlob})
     * instead of {@code setBytes}: the driver declares the two differently, and a batch whose
     * target column is {@code blob} rejects the {@code bytea} payload with
     * "incorrect binary data format in bind parameter N".
     */
    public static void bind(PreparedStatement ps, Map<String, Object> row, List<String> bindOrder,
                            Map<String, Integer> types,
                            com.qqmu.jync.service.converter.SqlDialect targetDialect,
                            com.qqmu.jync.service.lob.LobBinder.Tracker lobTracker,
                            Set<String> blobColumns)
            throws SQLException {
        Map<String, Object> folded = null;
        boolean typedTemporal = targetDialect != null
                && targetDialect.requiresTypedTemporalBind();
        for (int i = 0; i < bindOrder.size(); i++) {
            String column = bindOrder.get(i);
            Object value = row.get(column);
            if (value == null && !row.containsKey(column)) {
                // The target may spell a column differently from the source result set
                // (Vastbase lower-cased a quoted name, DM reports upper case). Build the
                // folded view once per row: scanning the row for every missed bind was
                // O(columns^2) on exactly the tables where every binding misses.
                if (folded == null) {
                    folded = foldedColumns(row);
                }
                value = folded.get(column == null ? null
                        : column.toUpperCase(java.util.Locale.ROOT));
            }
            int idx = i + 1;
            // Empty for almost every table; when it is not, the set compares case-insensitively
            // so this costs no per-row string on the hot bind path.
            boolean blobTarget = !blobColumns.isEmpty() && column != null
                    && blobColumns.contains(column);
            Integer targetType = types.get(column);
            if (value == null) {
                bindNull(ps, idx, targetType, targetDialect, blobTarget);
            } else {
                bindValue(ps, idx, value, targetType, typedTemporal,
                        targetDialect, lobTracker, blobTarget);
            }
        }
    }


    /**
     * Binds one already-resolved cell for the CDC dense-row fast path: the caller looked up
     * the value by array index and cached the JDBC type, so no Map lookups happen here.
     */
    public static void bindCell(PreparedStatement ps, int idx, Object value,
                                Integer targetType,
                                com.qqmu.jync.service.converter.SqlDialect targetDialect,
                                com.qqmu.jync.service.lob.LobBinder.Tracker lobTracker,
                                boolean blobTarget) throws SQLException {
        bindCell(ps, idx, value, targetType,
                targetDialect != null && targetDialect.requiresTypedTemporalBind(),
                targetDialect, lobTracker, blobTarget);
    }

    /**
     * As above with {@code typedTemporal} resolved once by a caller binding a whole row or
     * batch: avoids a dialect method call on every cell.
     */
    public static void bindCell(PreparedStatement ps, int idx, Object value,
                                Integer targetType, boolean typedTemporal,
                                com.qqmu.jync.service.converter.SqlDialect targetDialect,
                                com.qqmu.jync.service.lob.LobBinder.Tracker lobTracker,
                                boolean blobTarget) throws SQLException {
        if (value == null) {
            bindNull(ps, idx, targetType, targetDialect, blobTarget);
            return;
        }
        bindValue(ps, idx, value, targetType, typedTemporal,
                targetDialect, lobTracker, blobTarget);
    }

    /**
     * Binds a SQL NULL with a type the target driver will accept.
     *
     * <p>GaussDB's driver maps {@link Types#BLOB} to the A-compatibility {@code blob} type
     * while {@code setBytes} declares {@code bytea}. With {@code batchMode=on} the whole
     * batch column takes its type from the first row, so a NULL bound as a blob followed by
     * a row carrying bytes makes the server decode those bytes as blob binary —
     * "incorrect binary data format in bind parameter N". Binding the NULL through
     * {@code setBytes(idx, null)} declares the same type as the rows that carry a value.
     * Only dialects whose driver has this bytea/blob split opt in; everyone else keeps the
     * typed {@code setNull}, which Oracle in particular requires.
     */
    public static void bindNull(PreparedStatement ps, int idx, Integer targetType,
                                com.qqmu.jync.service.converter.SqlDialect targetDialect)
            throws SQLException {
        bindNull(ps, idx, targetType, targetDialect, false);
    }

    /**
     * As the 4-arg form, with {@code blobTarget} saying the catalog declared this column as
     * the A-compatibility {@code blob} type. The NULL then carries {@code Types.BLOB}, the
     * same parameter type the rows that hold a value declare through {@code setBlob} — a
     * batch types each column from its first row, so mixing the two types breaks that row.
     */
    public static void bindNull(PreparedStatement ps, int idx, Integer targetType,
                                com.qqmu.jync.service.converter.SqlDialect targetDialect,
                                boolean blobTarget)
            throws SQLException {
        if (blobTarget) {
            ps.setNull(idx, Types.BLOB);
            return;
        }
        if (targetType != null && targetType == Types.BLOB
                && targetDialect != null && targetDialect.bindsBinaryLobAsBytes()) {
            ps.setBytes(idx, null);
            return;
        }
        // pgjdbc maps setNull(BLOB) and setNull(CLOB) to Oid.OID (not BYTEA/TEXT), and the
        // server rejects an OID-typed NULL assigned to a text/bytea column with 42804.
        // NCHAR/NVARCHAR/NCLOB are not in pgjdbc's setNull switch at all. Use the BYTEA /
        // VARCHAR forms for the whole PostgreSQL family.
        if (targetDialect != null
                && targetDialect.family()
                        == com.qqmu.jync.model.DatabaseType.DialectFamily.POSTGRES) {
            if (targetType != null && targetType == Types.BLOB) {
                ps.setBytes(idx, null);
                return;
            }
            if (targetType != null && (targetType == Types.CLOB || targetType == Types.NCLOB
                    || targetType == Types.NCHAR || targetType == Types.NVARCHAR
                    || targetType == Types.LONGNVARCHAR)) {
                ps.setNull(idx, Types.LONGVARCHAR);
                return;
            }
        }
        // Some drivers (Oracle in particular) reject setObject(idx, null) without a type.
        ps.setNull(idx, targetType == null ? Types.NULL : targetType);
    }

    private static void bindValue(PreparedStatement ps, int idx, Object value,
                                  Integer targetType, boolean typedTemporal,
                                  com.qqmu.jync.service.converter.SqlDialect targetDialect,
                                  com.qqmu.jync.service.lob.LobBinder.Tracker lobTracker,
                                  boolean blobTarget)
            throws SQLException {
        // A value above the target's inline ceiling (Oracle's MERGE binds placeholders as
        // LONGs once they outgrow VARCHAR2's 4000 bytes) needs a server-side temporary LOB;
        // an empty string into a CLOB must go the same way, because Oracle binds '' as NULL.
        if (com.qqmu.jync.service.lob.LobBinder.bind(ps, idx, value, targetType,
                targetDialect, lobTracker, blobTarget)) {
            return;
        }
        // Normalize the java.time types some drivers return so every target accepts them.
        if (value instanceof Instant) {
            ps.setTimestamp(idx, Timestamp.from((Instant) value));
        } else if (value instanceof LocalDateTime) {
            if (targetDialect != null && targetDialect.bindsWallClockAsTimestampObject()) {
                ps.setObject(idx, Timestamp.valueOf((LocalDateTime) value));
            } else {
                bindWallClock(ps, idx, (LocalDateTime) value, usesUtcCalendar(targetDialect));
            }
        } else if (value instanceof java.time.OffsetDateTime offset) {
            // A TIMESTAMP WITH TIME ZONE target (SQL Server DATETIMEOFFSET, PostgreSQL
            // timestamptz, Oracle TSTZ) must receive the value with its offset. Converting
            // to java.sql.Timestamp makes mssql-jdbc send DATETIME2, which SQL Server
            // stores as +00:00 — the source offset is lost and the instant shifts by the
            // JVM zone offset. Drivers that publish JDBC 4.2 accept the object directly.
            if (targetType != null && targetType == Types.TIMESTAMP_WITH_TIMEZONE) {
                ps.setObject(idx, offset);
            } else {
                ps.setTimestamp(idx, Timestamp.from(offset.toInstant()));
            }
        } else if (value instanceof java.time.ZonedDateTime zoned) {
            if (targetType != null && targetType == Types.TIMESTAMP_WITH_TIMEZONE) {
                ps.setObject(idx, zoned.toOffsetDateTime());
            } else {
                ps.setTimestamp(idx, Timestamp.from(zoned.toInstant()));
            }
        } else if (value instanceof java.time.LocalDate) {
            ps.setDate(idx, java.sql.Date.valueOf((java.time.LocalDate) value));
        } else if (value instanceof java.time.LocalTime) {
            ps.setTime(idx, java.sql.Time.valueOf((java.time.LocalTime) value));
        } else if (value instanceof byte[]) {
            byte[] bytes = (byte[]) value;
            // MySQL BIT(n>1) arrives as a big-endian byte array but is built onto an
            // integer target: decode it as the unsigned integer it represents. BIT(1)
            // may also arrive as a 1-byte array headed for a boolean column. Genuine
            // binary columns (BINARY/VARBINARY/BLOB) keep the raw bytes.
            Object decoded = decodeBitBytes(bytes, targetType);
            if (decoded instanceof java.math.BigInteger integer) {
                if (targetDialect == null || !targetDialect.bindsNumbersWithTargetType()
                        || !bindNumberWithTargetType(ps, idx, integer, targetType)) {
                    ps.setObject(idx, integer);
                }
            } else if (decoded instanceof Boolean flag) {
                ps.setBoolean(idx, flag);
            } else if (blobTarget) {
                // The catalog says this column is the A-compatibility blob type: the driver
                // declares setBytes as bytea, and the server then decodes the payload as
                // blob. setBlob names the column's own type (and the driver streams the
                // bytes), so the batch keeps one parameter type per column.
                ps.setBlob(idx, new java.io.ByteArrayInputStream(bytes), bytes.length);
            } else {
                ps.setBytes(idx, bytes);
            }
        } else if (value instanceof Number
                && targetDialect != null && targetDialect.bindsNumbersWithTargetType()
                && bindNumberWithTargetType(ps, idx, (Number) value, targetType)) {
            // Bound with the target column's type; see SqlDialect#bindsNumbersWithTargetType.
        } else if (value instanceof Boolean && isNumericType(targetType)) {
            // A BIT(1) source value arriving as Boolean must be accepted by an integer
            // target; PostgreSQL-family drivers do not coerce Boolean→INTEGER.
            ps.setObject(idx, (Boolean) value ? 1 : 0);
        } else if (value instanceof Number && isBooleanType(targetType)
                && !isMysqlFamily(targetDialect)) {
            // Connector/J reports MySQL TINYINT(1) as BIT, so the target column is boolean;
            // the JDBC read path hands the cell over as Boolean, but the binlog decoder
            // delivers TINY as Integer 0/1. PostgreSQL-family drivers reject int4 bound
            // into a boolean column, so a numeric image becomes the flag it means —
            // nonzero is true, the server's own integer-to-boolean cast rule.
            //
            // A MySQL-family target is the exception: its BIT mapping IS TINYINT(1), which
            // holds 2..127. Coercing there turned a status of 5 into 1 on every write, so
            // the number is kept and setObject sends it through unchanged. Boolean targets
            // on every other family still need the flag (dialect null keeps the old path).
            ps.setBoolean(idx, ((Number) value).doubleValue() != 0d);
        } else if (value instanceof java.math.BigInteger integer
                && (targetType == null || isNumericType(targetType))) {
            // A unsigned 64-bit value (MySQL BIGINT UNSIGNED, PG bit(64)) exceeds signed
            // long. A plain setObject lets the target driver's own coercion truncate it —
            // mssql-jdbc's RPC path takes BigInteger.longValue() — so bind the exact
            // decimal the target column holds.
            ps.setBigDecimal(idx, new BigDecimal(integer));
        } else if (value instanceof CharSequence timeChars && targetType != null
                && (targetType == Types.TIME || targetType == Types.TIME_WITH_TIMEZONE)
                && isTimetzLiteral(timeChars.toString())) {
            // A time WITH an offset (PG timetz). A PG TIMETZ target parses the literal with
            // its offset (stringtype=unspecified); elsewhere the plain TIME column cannot
            // hold a zone, so only the offset is dropped. Converting to java.sql.Time first
            // made a PG target attach its own session offset instead.
            //
            // The source's PG timetz reports JDBC TIME, so the bind type is TIME even when
            // the same-family target column IS timetz. A PG target therefore keeps the
            // offset for both shapes — its plain TIME column ignores the offset anyway,
            // while dropping it stored the value under the session offset and lost the
            // original zone.
            boolean pgTarget = targetDialect != null
                    && targetDialect.family() == com.qqmu.jync.model.DatabaseType.DialectFamily.POSTGRES;
            String timeText = timeChars.toString();
            ps.setObject(idx, targetType == Types.TIME_WITH_TIMEZONE || pgTarget
                    ? timeText
                    : TRAILING_UTC_OFFSET.matcher(timeText.trim()).replaceFirst("").trim());
        } else if (typedTemporal && value instanceof CharSequence
                && targetType != null && CursorTypes.isTemporal(targetType)) {
            // The reader hands MySQL DATETIME/TIME over as the server's wall-clock text
            // (see readRow). MySQL, T-SQL and DB2 convert that literal implicitly and the
            // PostgreSQL family casts it (?::timestamp), but Oracle's VARCHAR2 →
            // DATE/TIMESTAMP conversion runs through the session's NLS format and rejects
            // it — ORA-01843 "not a valid month". Those targets get the text parsed back
            // into a real timestamp here. Text that is not a plain SQL literal — MySQL
            // TIME's -838:59:59, which no java.sql temporal can carry — still binds
            // verbatim, exactly as it did before.
            //
            // The target column must actually BE temporal: a VARCHAR2 target is where the
            // source's own text column lands, and binding it as a Timestamp would make
            // Oracle re-render it through NLS_TIMESTAMP_FORMAT
            // ("2026-10-13 12:34:56" → "13-10月-26 12.34.56.000000 下午"). Only text that
            // merely looks like a timestamp is at risk, and it must survive verbatim.
            LocalDateTime parsed = wallClockFromText((String) value);
            java.time.OffsetDateTime offsetValue = null;
            if (parsed == null && targetType == Types.TIMESTAMP_WITH_TIMEZONE) {
                // Oracle/DM redo prints TIMESTAMP WITH TIME ZONE as ISO text with an
                // offset. Sent as a String, an Oracle target parses it through the target
                // session's NLS_TIMESTAMP_TZ_FORMAT and rejects it (ORA-01843/01861);
                // handing the driver an OffsetDateTime keeps both the value and the
                // offset independent of session NLS.
                offsetValue = offsetDateTimeFromText((String) value);
            }
            if (parsed == null && (targetType == Types.TIME
                    || targetType == Types.TIMESTAMP)) {
                // A TIME column reaches the binder as the server's literal text on every
                // source (see readValue), and Oracle has no TIME type: structure sync
                // creates it as TIMESTAMP. Bound verbatim, Oracle parses "12:34:56"
                // through NLS_TIMESTAMP_FORMAT and rejects the batch — docker 实测
                // 23ai Free: ORA-01843 "指定的月份无效", the time-of-day sibling of the
                // DATETIME failure above. The parsed value carries 1970-01-01, the same
                // anchor the driver applies to a java.sql.Time bound to Oracle DATE, so
                // native temporal sources land identically.
                parsed = wallClockFromTimeOfDay((String) value);
            }
            if (offsetValue != null) {
                ps.setObject(idx, offsetValue);
            } else if (parsed == null) {
                ps.setObject(idx, value);
            } else if (targetDialect != null
                    && targetDialect.bindsWallClockAsTimestampObject()) {
                ps.setObject(idx, Timestamp.valueOf(parsed));
            } else {
                bindWallClock(ps, idx, parsed, usesUtcCalendar(targetDialect));
            }
        } else if (value instanceof CharSequence && isNumericType(targetType)) {
            // Oracle/DM redo text carries every numeric column as a literal string
            // (OracleLiteralConverters keeps the server's text verbatim), so a CDC row
            // arrives here with e.g. "42" for a NUMBER column. Bound as a String, pgjdbc
            // sends VARCHAR(oid type) and PostgreSQL refuses the assignment — "column ...
            // is of type integer but expression is of type character varying" — where a
            // numeric actually binds. Parsing keeps the text's own scale (12.50 stays
            // 12.50) and a literal that is not a plain decimal — BINARY_DOUBLE's
            // "Infinity"/"NaN" — still binds verbatim, exactly as it did before.
            BigDecimal numeric = parseDecimal((String) value);
            if (numeric == null) {
                ps.setObject(idx, value);
            } else {
                ps.setObject(idx, numeric);
            }
        } else if (value instanceof CharSequence && isUnicodeTextType(targetType)) {
            // SQL Server presets run with sendStringParametersAsUnicode=false so varchar
            // predicates stay index-seekable; a String bound through setObject is then
            // encoded in the database codepage and loses characters outside it. Jync maps
            // strings to NVARCHAR targets, so name that parameter type explicitly.
            ps.setNString(idx, value.toString());
        } else {
            ps.setObject(idx, value);
        }
    }

    /** PostgreSQL bit(n) text ({@code 1010}) as its unsigned integer value. */
    static Object pgBitValue(String raw) {
        if (raw == null) {
            return null;
        }
        String body = raw.trim();
        if (body.isEmpty()) {
            return raw;
        }
        for (int i = 0; i < body.length(); i++) {
            char c = body.charAt(i);
            if (c != '0' && c != '1') {
                return raw;
            }
        }
        return new java.math.BigInteger(body, 2);
    }

    private static boolean isUnicodeTextType(Integer type) {
        return type != null && (type == Types.NCHAR || type == Types.NVARCHAR
                || type == Types.LONGNVARCHAR);
    }

    /** The literal as a {@code BigDecimal}, or null when it is not a plain decimal. */
    private static BigDecimal parseDecimal(String text) {
        String t = text.trim();
        if (t.isEmpty()) {
            return null;
        }
        try {
            return new BigDecimal(t);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * Writes a zone-less timestamp as the wall clock it is.
     *
     * <p>{@code setObject(idx, LocalDateTime)} sends the literal through unchanged on a
     * driver that treats {@code java.time} values as zone-less. Some drivers instead read
     * them in the JVM's zone and move a pre-1949 Shanghai gap time forward an hour; for
     * those ({@code viaUtcCalendar}) the same fields go through {@code setTimestamp} with a
     * UTC calendar, which the driver renders literally.
     */
    private static final ThreadLocal<java.util.Calendar> UTC_CALENDAR =
            ThreadLocal.withInitial(() -> java.util.Calendar.getInstance(
                    java.util.TimeZone.getTimeZone("UTC")));

    public static void bindWallClock(PreparedStatement ps, int idx, LocalDateTime value,
                                     boolean viaUtcCalendar) throws SQLException {
        if (viaUtcCalendar) {
            // Calendar is mutable, but setTimestamp consumes it synchronously on this thread,
            // so one per thread is safe — and a 10M-row load with two timestamp columns no
            // longer allocates 20M GregorianCalendars for the GC to collect.
            ps.setTimestamp(idx, Timestamp.from(value.toInstant(java.time.ZoneOffset.UTC)),
                    UTC_CALENDAR.get());
            return;
        }
        try {
            ps.setObject(idx, value);
        } catch (SQLFeatureNotSupportedException | AbstractMethodError
                | UnsupportedOperationException e) {
            ps.setTimestamp(idx, Timestamp.valueOf(value));
        } catch (SQLException e) {
            ps.setTimestamp(idx, Timestamp.valueOf(value));
        }
    }

    /**
     * Binds one value onto a target statement through the same normalization a row write
     * uses: the temporary-LOB diversion first, then the {@code java.time} and vendor-value
     * conversions described in {@link #bindValue}.
     *
     * <p>Public for the ETL copy loop, which has no {@code Map} row to hand to
     * {@link #bind(PreparedStatement, Map, List, Map, com.qqmu.jync.service.converter.SqlDialect,
     * com.qqmu.jync.service.lob.LobBinder.Tracker)}. Bound as a bare {@code setObject} — what
     * the ETL writer did before — a MySQL {@code BIT(n>1)} byte array lands in an integer
     * target column as bytes, and a Boolean into a PostgreSQL integer column is rejected.
     */
    public static void bindTargetValue(PreparedStatement ps, int idx, Object value,
                                       Integer targetType,
                                       com.qqmu.jync.service.converter.SqlDialect targetDialect,
                                       com.qqmu.jync.service.lob.LobBinder.Tracker lobTracker)
            throws SQLException {
        bindTargetValue(ps, idx, value, targetType, targetDialect, lobTracker, false);
    }

    /**
     * As the 6-arg form, with {@code blobTarget} saying the target catalog declared this
     * column as the A-compatibility {@code blob} type (see
     * {@link com.qqmu.jync.service.converter.SqlDialect#bindsACompatibilityBlobColumns()}).
     * The ETL copy loop binds positionally and resolves the marker once per written column.
     */
    public static void bindTargetValue(PreparedStatement ps, int idx, Object value,
                                       Integer targetType,
                                       com.qqmu.jync.service.converter.SqlDialect targetDialect,
                                       com.qqmu.jync.service.lob.LobBinder.Tracker lobTracker,
                                       boolean blobTarget)
            throws SQLException {
        bindValue(ps, idx, value, targetType,
                targetDialect != null && targetDialect.requiresTypedTemporalBind(),
                targetDialect, lobTracker, blobTarget);
    }

    /**
     * Binds a query parameter, sending a zone-less wall clock through the driver's
     * {@code java.time} support or its UTC-calendar rendering as the dialect requires (see
     * {@link com.qqmu.jync.service.converter.SqlDialect#bindsZoneLessTemporalThroughUtcCalendar()}).
     * Every other value goes through {@code setObject} unchanged.
     */
    public static void bindParameter(PreparedStatement ps, int idx, Object value,
                                     com.qqmu.jync.service.converter.SqlDialect dialect)
            throws SQLException {
        if (value instanceof CharSequence text && dialect != null
                && dialect.family() == com.qqmu.jync.model.DatabaseType.DialectFamily.SQLSERVER
                && hasNonAscii(text)) {
            // SQL Server presets set sendStringParametersAsUnicode=false so varchar
            // predicates stay index-seekable. A non-ASCII string bound through setObject is
            // encoded in the database code page and characters outside it become '?', which
            // corrupts a keyset boundary (the next page can repeat or skip rows). ASCII
            // values keep the varchar path; non-ASCII uses NVARCHAR for this parameter.
            ps.setNString(idx, text.toString());
            return;
        }
        if (value instanceof LocalDateTime wall) {
            if (dialect != null && dialect.bindsWallClockAsTimestampObject()) {
                // ClickHouse JDBC applies the JVM zone to LocalDateTime; the Timestamp object
                // is sent literally and keeps the cursor boundary where the source put it.
                ps.setObject(idx, Timestamp.valueOf(wall));
                return;
            }
            if (usesUtcCalendar(dialect)) {
                bindWallClock(ps, idx, wall, true);
                return;
            }
        }
        ps.setObject(idx, value);
    }

    private static boolean hasNonAscii(CharSequence value) {
        for (int i = 0; i < value.length(); i++) {
            if (value.charAt(i) > 0x7F) {
                return true;
            }
        }
        return false;
    }

    private static boolean usesUtcCalendar(
            com.qqmu.jync.service.converter.SqlDialect dialect) {
        return dialect != null && dialect.bindsZoneLessTemporalThroughUtcCalendar();
    }

    /**
     * The ETL resume-key counterpart of
     * {@link com.qqmu.jync.service.converter.SqlDialect#bindsWallClockAsTimestampObject()}:
     * ClickHouse JDBC moves {@code LocalDateTime} by the JVM zone, so the continuation bound
     * must travel as a Timestamp object.
     */
    public static boolean bindsWallClockThroughTimestampObject(
            com.qqmu.jync.model.DatabaseType type) {
        // IoTDB's PreparedStatement rejects setObject(LocalDateTime) ("Can't infer the SQL
        // type") while setObject(Timestamp) works; the ETL resume key and the sync cursor
        // bounds therefore travel as Timestamp objects.
        return type == com.qqmu.jync.model.DatabaseType.CLICKHOUSE
                || type == com.qqmu.jync.model.DatabaseType.IOTDB;
    }

    /**
     * Whether wall-clock values bound to a product of this type need the fixed-offset
     * calendar. Mirrors {@link com.qqmu.jync.service.converter.SqlDialect
     * #bindsZoneLessTemporalThroughUtcCalendar()} for call sites that only have the
     * {@link com.qqmu.jync.model.DatabaseType} at hand — the ETL resume key is bound
     * against the source connection before a dialect is resolved.
     */
    public static boolean bindsZoneLessThroughUtcCalendar(
            com.qqmu.jync.model.DatabaseType type) {
        if (type == null) {
            return false;
        }
        com.qqmu.jync.model.DatabaseType.DialectFamily family = type.getFamily();
        return family == com.qqmu.jync.model.DatabaseType.DialectFamily.ORACLE
                || family == com.qqmu.jync.model.DatabaseType.DialectFamily.POSTGRES;
    }

    /**
     * The literal as a wall clock, or null when it is not "yyyy-MM-dd HH:mm:ss[.f…]".
     *
     * <p>Deliberately not {@code Timestamp.valueOf}: that re-reads the literal in the
     * default zone and moves historical gap times (e.g. "1948-05-01 00:00:00" in
     * Asia/Shanghai) forward by an hour.
     */
    private static LocalDateTime wallClockFromText(String text) {
        String t = text.trim();
        if (t.length() < 19 || (t.charAt(10) != ' ' && t.charAt(10) != 'T')) {
            return null;
        }
        try {
            return LocalDateTime.parse(t.replace(' ', 'T'));
        } catch (java.time.format.DateTimeParseException e) {
            return null;
        }
    }

    /** Date the driver itself uses when a {@code java.sql.Time} lands on an Oracle DATE. */
    private static final String TIME_OF_DAY_ANCHOR = "1970-01-01 ";

    /** {@code HH:mm:ss[.f…]} with a two-digit hour; see {@link #wallClockFromTimeOfDay}. */
    private static final java.util.regex.Pattern TIME_OF_DAY_PATTERN =
            java.util.regex.Pattern.compile("([01]\\d|2[0-3]):[0-5]\\d:[0-5]\\d(\\.\\d{1,9})?");

    /** Trailing UTC offset of a PG {@code timetz} literal: {@code +08}, {@code +0530}, {@code +05:30}. */
    private static final java.util.regex.Pattern TRAILING_UTC_OFFSET =
            java.util.regex.Pattern.compile("[+-]\\d{2}(:?\\d{2})?$");

    /** A time-of-day text carrying an explicit UTC offset, e.g. {@code 10:00:00+05:30}. */
    private static boolean isTimetzLiteral(String text) {
        String t = text.trim();
        java.util.regex.Matcher offset = TRAILING_UTC_OFFSET.matcher(t);
        if (!offset.find() || offset.start() == 0) {
            return false;
        }
        return TIME_OF_DAY_PATTERN.matcher(t.substring(0, offset.start())).matches();
    }

    /**
     * The literal as a wall clock on {@value #TIME_OF_DAY_ANCHOR}, or null when it is not a
     * clock time {@code HH:mm:ss[.f…]}. Deliberately strict about the hour of day: the MySQL
     * extended domain (hours past 23, negative values) has no temporal form, and pretending
     * otherwise would write a date the source never meant.
     */
    private static LocalDateTime wallClockFromTimeOfDay(String text) {
        // A timetz literal carries its offset; the port is a plain TIME/TIMESTAMP on every
        // non-PG target, which cannot hold it. The PG TIMETZ target keeps the original
        // string instead (handled before this helper is reached).
        String t = TRAILING_UTC_OFFSET.matcher(text.trim()).replaceFirst("").trim();
        // Two-digit hours only: LocalDateTime.parse reads fixed offsets, so "9:05:07" would
        // be misparsed rather than rejected. Compiled once — String.matches recompiled the
        // pattern for every text value bound to a temporal target.
        if (!TIME_OF_DAY_PATTERN.matcher(t).matches()) {
            return null;
        }
        try {
            return LocalDateTime.parse((TIME_OF_DAY_ANCHOR + t).replace(' ', 'T'));
        } catch (java.time.format.DateTimeParseException e) {
            return null;
        }
    }

    /**
     * An ISO timestamp with an offset, in either {@code 2026-01-01T00:00:00+08:00} or the
     * space-separated Oracle/LogMiner form {@code 2026-01-01 00:00:00.123 +08:00}. Returns
     * null for anything else so the caller keeps its existing fallback.
     */
    static java.time.OffsetDateTime offsetDateTimeFromText(String text) {
        String t = text.trim();
        int space = t.indexOf(' ');
        if (space > 0 && space < 11) {
            // "2026-10-12 04:29:23.261316000 +08:00": the first space is the date/time
            // separator; the one before the offset is removed too.
            t = t.substring(0, space) + "T" + t.substring(space + 1).replace(" ", "");
        } else {
            // Already ISO ("2026-10-12T..."), possibly with a space before the offset.
            t = t.replace(" ", "");
        }
        try {
            return java.time.OffsetDateTime.parse(t);
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** Boolean-like target columns: {@code BOOLEAN} and the {@code BIT} a MySQL source reports. */
    private static boolean isBooleanType(Integer jdbcType) {
        return jdbcType != null && (jdbcType == Types.BIT || jdbcType == Types.BOOLEAN);
    }

    /**
     * The byte[] → numeric/boolean coercion the batch bind applies; the COPY and BulkCopy
     * fast paths bypass {@link PreparedStatement}, so they share it instead of sending the
     * raw BIT(n&gt;1) bytes to a numeric target (which failed every segment).
     *
     * @return the BigInteger/Boolean the target type expects, or null for a genuine binary
     *         column that must keep its bytes
     */
    public static Object decodeBitBytes(byte[] bytes, Integer targetType) {
        if (isNumericType(targetType)) {
            return new java.math.BigInteger(1, bytes);
        }
        if (targetType != null && (targetType == Types.BIT || targetType == Types.BOOLEAN)
                && bytes.length == 1) {
            return bytes[0] != 0;
        }
        return null;
    }

    private static boolean isNumericType(Integer jdbcType) {
        if (jdbcType == null) {
            return false;
        }
        switch (jdbcType) {
            case Types.TINYINT:
            case Types.SMALLINT:
            case Types.INTEGER:
            case Types.BIGINT:
            case Types.FLOAT:
            case Types.REAL:
            case Types.DOUBLE:
            case Types.NUMERIC:
            case Types.DECIMAL:
                return true;
            default:
                return false;
        }
    }

    /**
     * Binds a number with the target column's JDBC type when that is a safe, lossless
     * widening/narrowing for this value; returns false (caller falls through to the
     * carrier-type bind) when it is not.
     *
     * <p>Only dialects that ask for it take this path — GaussDB, whose batch packet types
     * every column from the first row. A value that does not fit the column (a
     * {@code Long} beyond int4, a fractional decimal into an integer) is left alone: the
     * database is a better judge of that error than a silent truncation here.
     */
    private static boolean bindNumberWithTargetType(PreparedStatement ps, int idx, Number number,
                                                    Integer targetType) throws SQLException {
        if (targetType == null) {
            return false;
        }
        switch (targetType) {
            case Types.BIGINT:
                if (isIntegralCarrier(number) && fitsLong(number)) {
                    ps.setLong(idx, number.longValue());
                    return true;
                }
                return false;
            case Types.INTEGER:
                if (isIntegralCarrier(number) && fitsLong(number)) {
                    long value = number.longValue();
                    if (value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE) {
                        ps.setInt(idx, (int) value);
                        return true;
                    }
                }
                return false;
            case Types.SMALLINT:
            case Types.TINYINT:
                if (isIntegralCarrier(number) && fitsLong(number)) {
                    long value = number.longValue();
                    if (value >= Short.MIN_VALUE && value <= Short.MAX_VALUE) {
                        ps.setShort(idx, (short) value);
                        return true;
                    }
                }
                return false;
            case Types.NUMERIC:
            case Types.DECIMAL:
                if (isNonFinite(number)) {
                    // NaN/Infinity have no decimal form; leave the driver to reject or
                    // convert instead of throwing NumberFormatException inside bind().
                    return false;
                }
                ps.setBigDecimal(idx, toBigDecimal(number));
                return true;
            case Types.DOUBLE:
            case Types.FLOAT:
                ps.setDouble(idx, number.doubleValue());
                return true;
            case Types.REAL:
                ps.setFloat(idx, number.floatValue());
                return true;
            default:
                return false;
        }
    }

    private static boolean isIntegralCarrier(Number number) {
        return number instanceof Byte || number instanceof Short || number instanceof Integer
                || number instanceof Long || number instanceof java.math.BigInteger;
    }

    /** {@code longValue()} is lossless for a BigInteger only inside the signed 64-bit range. */
    private static boolean fitsLong(Number number) {
        return !(number instanceof java.math.BigInteger)
                || ((java.math.BigInteger) number).bitLength() <= 63;
    }

    private static boolean isNonFinite(Number number) {
        return (number instanceof Double d && !Double.isFinite(d))
                || (number instanceof Float f && !Float.isFinite(f));
    }

    private static BigDecimal toBigDecimal(Number number) {
        if (number instanceof BigDecimal decimal) {
            return decimal;
        }
        if (number instanceof java.math.BigInteger integer) {
            return new BigDecimal(integer);
        }
        if (isIntegralCarrier(number)) {
            return BigDecimal.valueOf(number.longValue());
        }
        return new BigDecimal(number.toString());
    }

    private static final java.time.format.DateTimeFormatter WALL_CLOCK_FORMAT =
            java.time.format.DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss");

    /**
     * The wall clock as {@code yyyy-MM-dd HH:mm:ss[.f…]}, with trailing fraction zeros
     * trimmed, so it parses back through {@link LocalDateTime#parse} unchanged.
     *
     * <p>The fraction is appended because {@code LocalDateTime.toString()} omits a zero
     * seconds component and local time formatting would otherwise drop sub-second values.
     */
    public static String wallClockToString(LocalDateTime value) {
        String text = value.format(WALL_CLOCK_FORMAT);
        int nanos = value.getNano();
        if (nanos == 0) {
            return text;
        }
        String fraction = String.format(java.util.Locale.ROOT, "%09d", nanos);
        int end = fraction.length();
        while (end > 0 && fraction.charAt(end - 1) == '0') {
            end--;
        }
        return text + "." + fraction.substring(0, end);
    }

    /** Renders a cursor value as text for durable storage in the progress row. */
    public static String cursorToString(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof byte[]) {
            // SQL Server rowversion / timestamp watermarks arrive as 8-byte arrays.
            // Store the canonical hex text so cursorFromString can rebind the same bytes
            // back into the binary column on the next cycle.
            byte[] bytes = (byte[]) value;
            StringBuilder hex = new StringBuilder(bytes.length * 2);
            for (byte b : bytes) {
                hex.append(Character.forDigit((b >> 4) & 0xF, 16))
                        .append(Character.forDigit(b & 0xF, 16));
            }
            return hex.toString();
        }
        if (value instanceof Timestamp) {
            // ISO-8601 in UTC, so the stored value is unambiguous across restarts and
            // across a server timezone change.
            return ((Timestamp) value).toInstant().toString();
        }
        if (value instanceof java.sql.Date) {
            // ISO date text, not an instant: a DATE column has no time of day, so encoding
            // midnight UTC and decoding the instant through the target's timezone could move
            // the wall date a day. The string round-trips through Date.valueOf with no
            // timezone anywhere.
            return ((java.sql.Date) value).toLocalDate().toString();
        }
        if (value instanceof java.sql.Time) {
            // "HH:mm:ss" — no date part to disambiguate; this is what cursorFromString
            // expects back for a TIME cursor column.
            return value.toString();
        }
        if (value instanceof java.time.LocalTime) {
            // Normalize through java.sql.Time so the text always carries seconds
            // (LocalTime.toString() omits ":00" — Time.valueOf would reject it).
            return java.sql.Time.valueOf((java.time.LocalTime) value).toString();
        }
        if (value instanceof java.time.LocalDate) {
            return value.toString();
        }
        if (value instanceof Instant) {
            return value.toString();
        }
        if (value instanceof LocalDateTime) {
            // Keep the wall-clock text itself. A LocalDateTime is explicitly zone-less: the
            // old toInstant(UTC) invented a UTC zone on write, but on bind the Timestamp went
            // back through the driver in its own session/JVM zone, so the window edge shifted
            // by that offset and rows fell out of the window. Rendering through
            // Timestamp.valueOf would re-read the wall clock in the default zone and move a
            // historical gap time forward by an hour, so the text is produced directly.
            return wallClockToString((LocalDateTime) value);
        }
        return String.valueOf(value);
    }

    /**
     * Parses a stored cursor back into a bindable value.
     *
     * @param jdbcType the type of the cursor column, which decides the representation
     */
    public static Object cursorFromString(String stored, int jdbcType) {
        if (stored == null || stored.isBlank()) {
            return null;
        }
        // SQL Server rowversion / timestamp watermarks: stored as a hex string, bound back
        // as byte[]. Hex text is 0-9a-f only; reject anything else so a corrupted value
        // fails safe (warn + null) rather than throwing mid-cycle.
        if (jdbcType == Types.BINARY || jdbcType == Types.VARBINARY
                || jdbcType == Types.LONGVARBINARY) {
            String hex = stored.trim();
            if (hex.length() % 2 != 0) {
                log.warn("Unparseable stored binary cursor '{}'; treating as absent", stored);
                return null;
            }
            try {
                byte[] bytes = new byte[hex.length() / 2];
                for (int i = 0; i < bytes.length; i++) {
                    int hi = Character.digit(hex.charAt(i * 2), 16);
                    int lo = Character.digit(hex.charAt(i * 2 + 1), 16);
                    if (hi < 0 || lo < 0) {
                        throw new NumberFormatException("non-hex char");
                    }
                    bytes[i] = (byte) ((hi << 4) | lo);
                }
                return bytes;
            } catch (NumberFormatException e) {
                log.warn("Unparseable stored binary cursor '{}'; treating as absent", stored);
                return null;
            }
        }
        if (CursorTypes.isTemporal(jdbcType)) {
            // PostgreSQL's -infinity sentinel is a legal MAX() over a timestamp column (an
            // app writing it as the "unknown time" value makes every value -infinity). The
            // row path already carries the literal and the ?::timestamp placeholder casts
            // it back, so the watermark binds the same way; as the smallest possible bound
            // the window advances normally once a finite value arrives.
            //
            // +infinity deliberately stays unparseable: a window bounded by it shrinks to
            // nothing (col > infinity matches no row), so accepting it as a cursor would
            // silently freeze the table instead of surfacing the data problem.
            String literal = stored.trim();
            if ("-infinity".equalsIgnoreCase(literal)) {
                return literal;
            }
            // MySQL-protocol sources keep legacy '0000-00-00' zero dates verbatim (the
            // temporal getters throw on them). As a cursor it is the smallest possible
            // bound and binds back to MySQL as text; only such sources can produce it.
            if (ZERO_DATE_LITERAL.matcher(literal).matches()) {
                return literal;
            }
            if (jdbcType == Types.TIME || jdbcType == Types.TIME_WITH_TIMEZONE) {
                // TIME columns are stored as the server's literal text (see cursorToString
                // and ruling R5). A TIME cursor legally holds values java.sql.Time cannot
                // carry: hours >= 24 do NOT make Time.valueOf throw — they silently wrap
                // into epoch days (838:59:59 → a Time whose toString is 22:59:59), and
                // negative/fractional literals throw outright. TIMETZ additionally carries
                // an offset that java.sql.Time cannot represent, so it always stays text.
                String trimmed = stored.trim();
                String pattern = jdbcType == Types.TIME_WITH_TIMEZONE
                        ? "-?\\d{1,3}:\\d{2}:\\d{2}(\\.\\d{1,9})?([+-]\\d{2}(:?\\d{2})?)?"
                        : "-?\\d{1,3}:\\d{2}:\\d{2}(\\.\\d{1,9})?";
                if (trimmed.matches(pattern)) {
                    if (jdbcType == Types.TIME_WITH_TIMEZONE) {
                        return trimmed;
                    }
                    try {
                        java.sql.Time parsed = java.sql.Time.valueOf(trimmed);
                        if (parsed.toString().equals(trimmed)) {
                            return parsed;
                        }
                    } catch (Exception ignored) {
                        // negative or fractional: fall through to the literal
                    }
                    return trimmed;
                }
                log.warn("Unparseable stored time cursor '{}'; treating as absent", stored);
                return null;
            }
            if (jdbcType == Types.DATE) {
                // DATE columns are ISO date text ("2026-01-01").
                try {
                    return java.sql.Date.valueOf(stored.trim());
                } catch (Exception ignored) {
                    // Tolerate a pre-fix cursor written as a midnight-UTC instant; decode it
                    // in UTC, symmetric with how the old writer encoded it.
                    try {
                        return java.sql.Date.valueOf(Instant.parse(stored.trim())
                                .atZone(java.time.ZoneOffset.UTC).toLocalDate());
                    } catch (Exception e) {
                        log.warn("Unparseable stored date cursor '{}'; treating as absent", stored);
                        return null;
                    }
                }
            }
            try {
                return Timestamp.from(Instant.parse(stored));
            } catch (Exception e) {
                // Wall-clock forms are zone-less and must NOT go through Timestamp.valueOf:
                // it re-reads them in the default zone and moves historical gap times
                // (Asia/Shanghai before 1949) forward by an hour on every window bind.
                try {
                    return LocalDateTime.parse(stored.trim().replace(' ', 'T'));
                } catch (Exception ignored) {
                    log.warn("Unparseable stored cursor '{}'; treating as absent", stored);
                    return null;
                }
            }
        }
        // PostgreSQL NUMERIC (14+) has ±Infinity, and pgjdbc hands it back from getObject
        // as a Double whose text is "-Infinity". Only the negative sentinel is usable as a
        // window bound (it binds through ?::numeric and the window advances once a finite
        // value arrives); positive infinity and NaN can never advance a window, so they
        // stay errors on purpose.
        if ("-infinity".equalsIgnoreCase(stored.trim())) {
            return stored.trim();
        }
        try {
            return Long.parseLong(stored.trim());
        } catch (NumberFormatException e) {
            try {
                return new java.math.BigDecimal(stored.trim());
            } catch (NumberFormatException ignored) {
                log.warn("Unparseable numeric cursor '{}'; treating as absent", stored);
                return null;
            }
        }
    }

    /** Small helper so the mapper does not depend on the monitor package. */
    static final class CursorTypes {
        static boolean isTemporal(int jdbcType) {
            return jdbcType == Types.TIMESTAMP
                    || jdbcType == Types.TIMESTAMP_WITH_TIMEZONE
                    || jdbcType == Types.DATE
                    || jdbcType == Types.TIME
                    || jdbcType == Types.TIME_WITH_TIMEZONE;
        }
    }
}
