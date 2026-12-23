package com.qqmu.jync.service.sync;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Renders JDBC rows as PostgreSQL/openGauss {@code COPY ... FROM STDIN BINARY} streams.
 * Used for openGauss A-compatibility targets where CSV COPY input loses empty-string vs
 * NULL distinction. Only types whose binary wire encoding is stable and unambiguously
 * mapped are supported; callers keep unsupported tables on the batched writer.
 */
public final class PgCopyBinaryRenderer {

    private static final byte[] SIGNATURE = {
            'P', 'G', 'C', 'O', 'P', 'Y', '\n', (byte) 0xff, '\r', '\n', 0
    };
    public static final byte[] HEADER = header();
    public static final byte[] TRAILER = {(byte) 0xff, (byte) 0xff};
    private static final LocalDate PG_EPOCH_DATE = LocalDate.of(2000, 1, 1);
    private static final LocalDateTime PG_EPOCH_TIMESTAMP =
            LocalDateTime.of(2000, 1, 1, 0, 0);
    private static final Instant PG_EPOCH_INSTANT = Instant.parse("2000-01-01T00:00:00Z");
    private static final Pattern TIME_TEXT = Pattern.compile(
            "^(\\d{1,2}):(\\d{2})(?::(\\d{2}))?(?:\\.(\\d{1,9}))?$");
    private static final Pattern OFFSET_SUFFIX = Pattern.compile(
            "(?i)(Z|[+-]\\d{2}(?::?\\d{2})?)$");

    private PgCopyBinaryRenderer() {
    }

    private static byte[] header() {
        byte[] out = new byte[19];
        System.arraycopy(SIGNATURE, 0, out, 0, SIGNATURE.length);
        // flags (int32) and header extension length (int32) are both zero.
        return out;
    }

    /**
     * JDBC type used by the binary COPY encoder for a target column, derived from the target
     * catalog's type name when the driver reports a generic or text bind type. PG-family
     * products share the COPY protocol but not every target type mapping: jsonb/json/uuid
     * carry their own binary forms while a text column holding the same source text must be
     * sent as plain UTF-8; arrays and zoned time types are normalized to their wire branch.
     */
    public static int targetJdbcType(int driverJdbcType, String targetTypeName) {
        String name = targetTypeName == null ? ""
                : targetTypeName.trim().toLowerCase(java.util.Locale.ROOT)
                        .replaceAll("\\s+", " ");
        if ("jsonb".equals(name) || "json".equals(name) || "uuid".equals(name)) {
            return Types.OTHER;
        }
        if (name.startsWith("_") || name.endsWith("[]")) {
            return Types.ARRAY;
        }
        if ("timetz".equals(name) || "time with time zone".equals(name)) {
            return Types.TIME_WITH_TIMEZONE;
        }
        if ("timestamptz".equals(name) || "timestamp with time zone".equals(name)) {
            return Types.TIMESTAMP_WITH_TIMEZONE;
        }
        return driverJdbcType;
    }

    /** Whether one JDBC type has a safe binary COPY encoder. */
    public static boolean supports(Integer jdbcType) {
        if (jdbcType == null) {
            return false;
        }
        switch (jdbcType) {
            case Types.BOOLEAN:
            case Types.BIT:
            case Types.TINYINT:
            case Types.SMALLINT:
            case Types.INTEGER:
            case Types.BIGINT:
            case Types.NUMERIC:
            case Types.DECIMAL:
            case Types.CHAR:
            case Types.VARCHAR:
            case Types.LONGVARCHAR:
            case Types.NCHAR:
            case Types.NVARCHAR:
            case Types.LONGNVARCHAR:
            case Types.DATE:
            case Types.TIME:
            case Types.TIME_WITH_TIMEZONE:
            case Types.TIMESTAMP:
            case Types.TIMESTAMP_WITH_TIMEZONE:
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
     * Type-name aware support check: {@code Types.OTHER} carries distinct PostgreSQL
     * wire formats (uuid, json, jsonb). Callers that only pass JDBC codes keep the old
     * conservative behaviour and fall back to the batched writer for Types.OTHER.
     */
    public static boolean supports(Integer jdbcType, String typeName) {
        if (jdbcType == null) {
            return false;
        }
        if (jdbcType == Types.OTHER) {
            if (typeName == null) {
                return false;
            }
            String name = typeName.trim().toLowerCase(java.util.Locale.ROOT);
            return "uuid".equals(name) || "json".equals(name) || "jsonb".equals(name);
        }
        if (jdbcType == Types.ARRAY) {
            return arrayElement(typeName) != null;
        }
        if (jdbcType == Types.BIT && typeName != null) {
            // PostgreSQL's bit/varbit columns share JDBC Types.BIT but use a length-prefixed
            // bit-string wire format, not the one-byte boolean encoding below.
            String name = typeName.trim().toLowerCase(java.util.Locale.ROOT);
            if ("bit".equals(name) || name.startsWith("bit(")
                    || "varbit".equals(name) || name.startsWith("varbit(")
                    || "bit varying".equals(name)) {
                return false;
            }
        }
        return supports(jdbcType);
    }

    public static boolean supportsAll(List<Integer> types) {
        return supportsAll(types, null);
    }

    public static boolean supportsAll(List<Integer> types, List<String> typeNames) {
        if (types == null) {
            return false;
        }
        for (int i = 0; i < types.size(); i++) {
            String name = typeNames != null && i < typeNames.size()
                    ? typeNames.get(i) : null;
            if (!supports(types.get(i), name)) {
                return false;
            }
        }
        return true;
    }

    public static boolean supportsAll(Map<String, Integer> typeByColumn,
                                      List<String> columns) {
        return supportsAll(typeByColumn, null, columns);
    }

    public static boolean supportsAll(Map<String, Integer> typeByColumn,
                                      Map<String, String> typeNameByColumn,
                                      List<String> columns) {
        if (typeByColumn == null || columns == null) {
            return false;
        }
        for (String column : columns) {
            String typeName = typeNameByColumn == null ? null : typeNameByColumn.get(column);
            if (!supports(typeByColumn.get(column), typeName)) {
                return false;
            }
        }
        return true;
    }

    /** Renders one positional row into {@code out}; returns the bytes appended. */
    public static long writeRow(ByteArrayOutputStream out, Object[] values,
                                List<Integer> types) throws SQLException {
        return writeRow(out, values, types, null);
    }

    public static long writeRow(ByteArrayOutputStream out, Object[] values,
                                List<Integer> types, List<String> typeNames)
            throws SQLException {
        if (values == null || types == null || values.length != types.size()) {
            throw new SQLException("binary COPY row shape does not match column types");
        }
        int before = out.size();
        writeShort(out, values.length);
        for (int i = 0; i < values.length; i++) {
            String typeName = typeNames != null && i < typeNames.size()
                    ? typeNames.get(i) : null;
            writeField(out, values[i], types.get(i), typeName, i + 1);
        }
        return out.size() - before;
    }

    public static byte[] renderRow(Object[] values, List<Integer> types) throws SQLException {
        return renderRow(values, types, null);
    }

    public static byte[] renderRow(Object[] values, List<Integer> types,
                                   List<String> typeNames) throws SQLException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(64);
        writeRow(out, values, types, typeNames);
        return out.toByteArray();
    }

    /** Renders one named row into {@code out}; returns the bytes appended. */
    public static long writeRow(ByteArrayOutputStream out, Map<String, Object> row,
                                List<String> columns, Integer[] types) throws SQLException {
        return writeRow(out, row, columns, types, null);
    }

    public static long writeRow(ByteArrayOutputStream out, Map<String, Object> row,
                                List<String> columns, Integer[] types, String[] typeNames)
            throws SQLException {
        if (row == null || columns == null || types == null
                || columns.size() != types.length) {
            throw new SQLException("binary COPY row shape does not match column types");
        }
        int before = out.size();
        writeShort(out, columns.size());
        Map<String, Object> folded = null;
        for (int i = 0; i < columns.size(); i++) {
            String typeName = typeNames != null && i < typeNames.length
                    ? typeNames[i] : null;
            String column = columns.get(i);
            Object value = row.get(column);
            if (value == null && !row.containsKey(column)) {
                if (folded == null) {
                    folded = JdbcRowMapper.foldedColumns(row);
                }
                value = folded.get(column == null ? null
                        : column.toUpperCase(java.util.Locale.ROOT));
            }
            writeField(out, value, types[i], typeName, i + 1);
        }
        return out.size() - before;
    }

    private static void writeField(ByteArrayOutputStream out, Object value, Integer jdbcType,
                                   String typeName, int column) throws SQLException {
        if (value == null) {
            writeInt(out, -1);
            return;
        }
        if (jdbcType == null) {
            throw new SQLException("binary COPY column " + column + " has no JDBC type");
        }
        try {
            switch (jdbcType) {
                case Types.BOOLEAN:
                case Types.BIT: {
                    boolean flag = binaryBoolean(value);
                    writeInt(out, 1);
                    out.write(flag ? 1 : 0);
                    return;
                }
                case Types.TINYINT:
                case Types.SMALLINT: {
                    long n = toLong(value);
                    if (n < Short.MIN_VALUE || n > Short.MAX_VALUE) {
                        throw new SQLException("smallint value out of range");
                    }
                    writeInt(out, 2);
                    writeShort(out, (int) n);
                    return;
                }
                case Types.INTEGER: {
                    long n = toLong(value);
                    if (n < Integer.MIN_VALUE || n > Integer.MAX_VALUE) {
                        throw new SQLException("integer value out of range");
                    }
                    writeInt(out, 4);
                    writeInt(out, (int) n);
                    return;
                }
                case Types.BIGINT: {
                    long n = toLong(value);
                    writeInt(out, 8);
                    writeLong(out, n);
                    return;
                }
                case Types.NUMERIC:
                case Types.DECIMAL: {
                    byte[] special = specialNumeric(value);
                    byte[] encoded = special != null ? special
                            : encodeNumeric(toBigDecimal(value));
                    writeInt(out, encoded.length);
                    out.write(encoded, 0, encoded.length);
                    return;
                }
                case Types.DATE: {
                    Integer infinityDays = infinityDays(value);
                    if (infinityDays != null) {
                        writeInt(out, 4);
                        writeInt(out, infinityDays);
                        return;
                    }
                    LocalDate date;
                    if (value instanceof java.sql.Date d) {
                        date = d.toLocalDate();
                    } else if (value instanceof LocalDate d) {
                        date = d;
                    } else if (value instanceof LocalDateTime dt) {
                        date = dt.toLocalDate();
                    } else if (value instanceof java.sql.Timestamp ts) {
                        date = ts.toLocalDateTime().toLocalDate();
                    } else {
                        date = LocalDate.parse(value.toString().trim());
                    }
                    long days = ChronoUnit.DAYS.between(PG_EPOCH_DATE, date);
                    if (days < Integer.MIN_VALUE || days > Integer.MAX_VALUE) {
                        throw new SQLException("date value out of range");
                    }
                    writeInt(out, 4);
                    writeInt(out, (int) days);
                    return;
                }
                case Types.TIMESTAMP: {
                    Long infinityMicros = infinityMicros(value);
                    if (infinityMicros != null) {
                        writeInt(out, 8);
                        writeLong(out, infinityMicros);
                        return;
                    }
                    LocalDateTime timestamp;
                    if (value instanceof java.sql.Timestamp ts) {
                        timestamp = ts.toLocalDateTime();
                    } else if (value instanceof LocalDateTime dt) {
                        timestamp = dt;
                    } else if (value instanceof java.sql.Date d) {
                        timestamp = d.toLocalDate().atStartOfDay();
                    } else if (value instanceof LocalDate d) {
                        timestamp = d.atStartOfDay();
                    } else {
                        timestamp = java.sql.Timestamp.valueOf(value.toString()).toLocalDateTime();
                    }
                    long micros = ChronoUnit.MICROS.between(PG_EPOCH_TIMESTAMP, timestamp);
                    writeInt(out, 8);
                    writeLong(out, micros);
                    return;
                }
                case Types.CHAR:
                case Types.VARCHAR:
                case Types.LONGVARCHAR:
                case Types.NCHAR:
                case Types.NVARCHAR:
                case Types.LONGNVARCHAR: {
                    byte[] bytes = value.toString().getBytes(StandardCharsets.UTF_8);
                    writeInt(out, bytes.length);
                    out.write(bytes, 0, bytes.length);
                    return;
                }
                case Types.TIME: {
                    long micros = localTimeMicros(value);
                    writeInt(out, 8);
                    writeLong(out, micros);
                    return;
                }
                case Types.TIME_WITH_TIMEZONE: {
                    TimeWithZone twz = timeWithZone(value);
                    writeInt(out, 12);
                    writeLong(out, twz.micros());
                    writeInt(out, -twz.offsetSeconds());
                    return;
                }
                case Types.TIMESTAMP_WITH_TIMEZONE: {
                    Long infinityMicros = infinityMicros(value);
                    if (infinityMicros != null) {
                        writeInt(out, 8);
                        writeLong(out, infinityMicros);
                        return;
                    }
                    Instant instant = instantValue(value);
                    long micros = ChronoUnit.MICROS.between(PG_EPOCH_INSTANT, instant);
                    writeInt(out, 8);
                    writeLong(out, micros);
                    return;
                }
                case Types.OTHER: {
                    String name = typeName == null ? ""
                            : typeName.trim().toLowerCase(java.util.Locale.ROOT);
                    if ("uuid".equals(name)) {
                        byte[] bytes = uuidBytes(value);
                        writeInt(out, bytes.length);
                        out.write(bytes, 0, bytes.length);
                        return;
                    }
                    if ("json".equals(name) || "jsonb".equals(name)) {
                        byte[] bytes = value instanceof byte[] raw ? raw
                                : value.toString().getBytes(StandardCharsets.UTF_8);
                        if ("jsonb".equals(name)) {
                            byte[] withVersion = new byte[bytes.length + 1];
                            withVersion[0] = 1;
                            System.arraycopy(bytes, 0, withVersion, 1, bytes.length);
                            bytes = withVersion;
                        }
                        writeInt(out, bytes.length);
                        out.write(bytes, 0, bytes.length);
                        return;
                    }
                    throw new SQLException("unsupported binary COPY OTHER type " + typeName);
                }
                case Types.ARRAY: {
                    ArrayElement element = arrayElement(typeName);
                    if (element == null) {
                        throw new SQLException("unsupported binary COPY ARRAY type " + typeName);
                    }
                    byte[] encoded = encodeArray(value, element);
                    writeInt(out, encoded.length);
                    out.write(encoded, 0, encoded.length);
                    return;
                }
                case Types.BINARY:
                case Types.VARBINARY:
                case Types.LONGVARBINARY:
                case Types.BLOB: {
                    byte[] bytes;
                    if (value instanceof byte[] b) {
                        bytes = b;
                    } else {
                        throw new SQLException("binary COPY binary column requires byte[]");
                    }
                    writeInt(out, bytes.length);
                    out.write(bytes, 0, bytes.length);
                    return;
                }
                default:
                    throw new SQLException("unsupported binary COPY JDBC type " + jdbcType);
            }
        } catch (SQLException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new SQLException("cannot encode binary COPY column " + column + ": "
                    + e.getMessage(), e);
        }
    }

    private record ArrayElement(int oid, String kind) {
    }

    private static final Map<String, Optional<ArrayElement>> ARRAY_ELEMENT_CACHE =
            new ConcurrentHashMap<>();

    private static ArrayElement arrayElement(String typeName) {
        if (typeName == null) {
            return null;
        }
        String raw = typeName.trim().toLowerCase(java.util.Locale.ROOT);
        return ARRAY_ELEMENT_CACHE.computeIfAbsent(raw,
                key -> Optional.ofNullable(resolveArrayElement(key))).orElse(null);
    }

    private static ArrayElement resolveArrayElement(String raw) {
        String name = raw.replaceAll("\\s+", " ");
        if (name.startsWith("_")) {
            name = name.substring(1);
        } else if (name.endsWith("[]")) {
            name = name.substring(0, name.length() - 2).trim();
        } else {
            // Only PostgreSQL-style array type names are binary-encoded; H2's
            // "INTEGER ARRAY" maps onto a portable text column cross-family, so it
            // must keep the batched bind path.
            return null;
        }
        return switch (name) {
            case "bool", "boolean" -> new ArrayElement(16, "bool");
            case "int2", "smallint" -> new ArrayElement(21, "int2");
            case "int4", "int", "integer" -> new ArrayElement(23, "int4");
            case "int8", "bigint" -> new ArrayElement(20, "int8");
            case "float4", "real" -> new ArrayElement(700, "float4");
            case "float8", "double", "double precision" -> new ArrayElement(701, "float8");
            case "numeric", "decimal" -> new ArrayElement(1700, "numeric");
            case "text" -> new ArrayElement(25, "text");
            case "varchar", "character varying", "nvarchar", "varchar2" ->
                    new ArrayElement(1043, "text");
            case "char", "character", "bpchar", "nchar" ->
                    new ArrayElement(1042, "text");
            case "uuid" -> new ArrayElement(2950, "uuid");
            case "json" -> new ArrayElement(114, "json");
            case "jsonb" -> new ArrayElement(3802, "jsonb");
            case "date" -> new ArrayElement(1082, "date");
            case "time" -> new ArrayElement(1083, "time");
            case "timestamp" -> new ArrayElement(1114, "timestamp");
            case "timestamptz", "timestamp with time zone" ->
                    new ArrayElement(1184, "timestamptz");
            default -> null;
        };
    }

    private static byte[] encodeArray(Object value, ArrayElement element)
            throws SQLException {
        List<Object> elements = arrayElements(value);
        boolean hasNull = elements.stream().anyMatch(java.util.Objects::isNull);
        ByteArrayOutputStream out = new ByteArrayOutputStream(32 + elements.size() * 8);
        if (elements.isEmpty()) {
            writeInt(out, 0);
            writeInt(out, 0);
            writeInt(out, element.oid());
            return out.toByteArray();
        }
        writeInt(out, 1);
        writeInt(out, hasNull ? 1 : 0);
        writeInt(out, element.oid());
        writeInt(out, elements.size());
        writeInt(out, 1);
        for (Object item : elements) {
            if (item == null) {
                writeInt(out, -1);
                continue;
            }
            byte[] bytes = encodeArrayElement(item, element.kind());
            writeInt(out, bytes.length);
            out.write(bytes, 0, bytes.length);
        }
        return out.toByteArray();
    }

    private static List<Object> arrayElements(Object value) throws SQLException {
        if (value instanceof java.sql.Array sqlArray) {
            Object array = sqlArray.getArray();
            return arrayElements(array);
        }
        if (value != null && value.getClass().isArray()) {
            int length = java.lang.reflect.Array.getLength(value);
            List<Object> elements = new ArrayList<>(length);
            for (int i = 0; i < length; i++) {
                Object item = java.lang.reflect.Array.get(value, i);
                if (item != null && item.getClass().isArray()) {
                    throw new SQLException("multi-dimensional arrays are not supported");
                }
                elements.add(item);
            }
            return elements;
        }
        String text = value == null ? "{}" : value.toString().trim();
        if (!text.startsWith("{") || !text.endsWith("}")) {
            throw new SQLException("unsupported ARRAY literal '" + value + "'");
        }
        String body = text.substring(1, text.length() - 1);
        List<Object> elements = new ArrayList<>();
        StringBuilder token = new StringBuilder();
        boolean quoted = false;
        boolean tokenQuoted = false;
        boolean tokenStarted = false;
        for (int i = 0; i < body.length(); i++) {
            char c = body.charAt(i);
            if (quoted) {
                if (c == '\\' && i + 1 < body.length()) {
                    token.append(body.charAt(++i));
                } else if (c == '"') {
                    quoted = false;
                } else {
                    token.append(c);
                }
                continue;
            }
            if (c == '"') {
                quoted = true;
                tokenQuoted = true;
                tokenStarted = true;
            } else if (c == ',') {
                elements.add(arrayToken(token, tokenQuoted, tokenStarted));
                token.setLength(0);
                tokenQuoted = false;
                tokenStarted = false;
            } else if (c == '{' || c == '}') {
                throw new SQLException("multi-dimensional arrays are not supported");
            } else {
                tokenStarted = true;
                if (c == '\\' && i + 1 < body.length()) {
                    token.append(body.charAt(++i));
                } else {
                    token.append(c);
                }
            }
        }
        if (quoted) {
            throw new SQLException("unterminated quoted ARRAY element");
        }
        if (tokenStarted) {
            elements.add(arrayToken(token, tokenQuoted, tokenStarted));
        }
        return elements;
    }

    private static Object arrayToken(StringBuilder token, boolean quoted, boolean started) {
        String text = token.toString();
        if (!quoted) {
            String trimmed = text.trim();
            if (!started || trimmed.isEmpty() || trimmed.equalsIgnoreCase("NULL")) {
                return null;
            }
            return trimmed;
        }
        return text;
    }

    private static byte[] encodeArrayElement(Object value, String kind) throws SQLException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        switch (kind) {
            case "bool" -> out.write(binaryBoolean(value) ? 1 : 0);
            case "int2" -> {
                long n = toLong(value);
                if (n < Short.MIN_VALUE || n > Short.MAX_VALUE) {
                    throw new SQLException("smallint array element out of range");
                }
                writeShort(out, (int) n);
            }
            case "int4" -> writeInt(out, Math.toIntExact(toLong(value)));
            case "int8" -> writeLong(out, toLong(value));
            case "float4" -> writeInt(out, Float.floatToIntBits(toFloat(value)));
            case "float8" -> writeLong(out, Double.doubleToLongBits(toDouble(value)));
            case "numeric" -> {
                byte[] special = specialNumeric(value);
                byte[] bytes = special != null ? special
                        : encodeNumeric(toBigDecimal(value));
                out.write(bytes, 0, bytes.length);
            }
            case "text" -> {
                byte[] bytes = value.toString().getBytes(StandardCharsets.UTF_8);
                out.write(bytes, 0, bytes.length);
            }
            case "uuid" -> {
                byte[] bytes = uuidBytes(value);
                out.write(bytes, 0, bytes.length);
            }
            case "json" -> {
                byte[] bytes = value.toString().getBytes(StandardCharsets.UTF_8);
                out.write(bytes, 0, bytes.length);
            }
            case "jsonb" -> {
                byte[] bytes = value.toString().getBytes(StandardCharsets.UTF_8);
                out.write(1);
                out.write(bytes, 0, bytes.length);
            }
            case "date" -> {
                Integer infinityDays = infinityDays(value);
                if (infinityDays != null) {
                    writeInt(out, infinityDays);
                } else {
                    LocalDate date = dateValue(value);
                    writeInt(out, (int) ChronoUnit.DAYS.between(PG_EPOCH_DATE, date));
                }
            }
            case "time" -> writeLong(out, localTimeMicros(value));
            case "timestamp" -> {
                Long infinityMicros = infinityMicros(value);
                if (infinityMicros != null) {
                    writeLong(out, infinityMicros);
                } else {
                    LocalDateTime ts = localDateTimeValue(value);
                    writeLong(out, ChronoUnit.MICROS.between(PG_EPOCH_TIMESTAMP, ts));
                }
            }
            case "timestamptz" -> {
                Long infinityMicros = infinityMicros(value);
                if (infinityMicros != null) {
                    writeLong(out, infinityMicros);
                } else {
                    writeLong(out, ChronoUnit.MICROS.between(PG_EPOCH_INSTANT,
                            instantValue(value)));
                }
            }
            default -> throw new SQLException("unsupported binary COPY array element " + kind);
        }
        return out.toByteArray();
    }

    private static boolean binaryBoolean(Object value) throws SQLException {
        if (value instanceof Boolean b) {
            return b;
        }
        if (value instanceof Number n) {
            return n.doubleValue() != 0d;
        }
        if (value instanceof byte[] bytes) {
            for (byte b : bytes) {
                if (b != 0) {
                    return true;
                }
            }
            return false;
        }
        String text = value.toString().trim();
        if ("1".equals(text) || "t".equalsIgnoreCase(text)
                || "true".equalsIgnoreCase(text) || "y".equalsIgnoreCase(text)
                || "yes".equalsIgnoreCase(text) || "on".equalsIgnoreCase(text)) {
            return true;
        }
        if ("0".equals(text) || "f".equalsIgnoreCase(text)
                || "false".equalsIgnoreCase(text) || "n".equalsIgnoreCase(text)
                || "no".equalsIgnoreCase(text) || "off".equalsIgnoreCase(text)) {
            return false;
        }
        throw new SQLException("invalid BOOLEAN value '" + value + "'");
    }

    private static float toFloat(Object value) {
        return value instanceof Number n ? n.floatValue()
                : Float.parseFloat(value.toString().trim());
    }

    private static double toDouble(Object value) {
        return value instanceof Number n ? n.doubleValue()
                : Double.parseDouble(value.toString().trim());
    }

    private static LocalDate dateValue(Object value) throws SQLException {
        if (value instanceof LocalDate d) {
            return d;
        }
        if (value instanceof java.sql.Date d) {
            return d.toLocalDate();
        }
        String text = value.toString().trim();
        try {
            return LocalDate.parse(text);
        } catch (RuntimeException ignored) {
            // openGauss stores DATE as a timestamp and renders a date array element as
            // "2026-01-02 00:00:00"; accept the timestamp form as its calendar date.
            try {
                return java.sql.Timestamp.valueOf(text).toLocalDateTime().toLocalDate();
            } catch (RuntimeException ignored2) {
                if (text.length() > 10) {
                    try {
                        return LocalDate.parse(text.substring(0, 10));
                    } catch (RuntimeException ignored3) {
                        // fall through to the descriptive error
                    }
                }
                throw new SQLException("invalid date array element '" + value + "'");
            }
        }
    }

    private static LocalDateTime localDateTimeValue(Object value) throws SQLException {
        if (value instanceof LocalDateTime dt) {
            return dt;
        }
        if (value instanceof java.sql.Timestamp ts) {
            return ts.toLocalDateTime();
        }
        if (value instanceof java.sql.Date d) {
            return d.toLocalDate().atStartOfDay();
        }
        String text = value.toString().trim();
        try {
            return java.sql.Timestamp.valueOf(text).toLocalDateTime();
        } catch (RuntimeException ignored) {
            // openGauss reports DATE[] as a timestamp array in JDBC metadata (and stores
            // its DATE as a timestamp); a date-only token converts to midnight.
            try {
                return LocalDate.parse(text).atStartOfDay();
            } catch (RuntimeException e) {
                throw new SQLException("invalid timestamp array element '" + value + "'");
            }
        }
    }

    private record TimeWithZone(long micros, int offsetSeconds) {
    }

    private static long localTimeMicros(Object value) throws SQLException {
        LocalTime time;
        if (value instanceof LocalTime lt) {
            time = lt;
        } else if (value instanceof java.sql.Time sqlTime) {
            time = sqlTime.toLocalTime();
        } else if (value instanceof OffsetTime ot) {
            time = ot.toLocalTime();
        } else if (value instanceof LocalDateTime ldt) {
            time = ldt.toLocalTime();
        } else {
            return parseTimeMicros(value.toString());
        }
        return time.toNanoOfDay() / 1_000L;
    }

    private static TimeWithZone timeWithZone(Object value) throws SQLException {
        if (value instanceof OffsetTime ot) {
            return new TimeWithZone(ot.toLocalTime().toNanoOfDay() / 1_000L,
                    ot.getOffset().getTotalSeconds());
        }
        String text = value.toString().trim();
        Matcher offsetMatcher = OFFSET_SUFFIX.matcher(text);
        if (!offsetMatcher.find()) {
            throw new SQLException("TIME WITH TIME ZONE value has no offset: " + text);
        }
        String offsetText = offsetMatcher.group(1);
        String timeText = text.substring(0, offsetMatcher.start()).trim();
        int offsetSeconds;
        if ("Z".equalsIgnoreCase(offsetText)) {
            offsetSeconds = 0;
        } else {
            int sign = offsetText.charAt(0) == '-' ? -1 : 1;
            String body = offsetText.substring(1).replace(":", "");
            int hours = Integer.parseInt(body.substring(0, 2));
            int minutes = body.length() >= 4 ? Integer.parseInt(body.substring(2, 4)) : 0;
            offsetSeconds = sign * (hours * 3600 + minutes * 60);
        }
        return new TimeWithZone(parseTimeMicros(timeText), offsetSeconds);
    }

    private static long parseTimeMicros(String raw) throws SQLException {
        String text = raw.trim();
        Matcher matcher = TIME_TEXT.matcher(text);
        if (!matcher.matches()) {
            throw new SQLException("unsupported TIME literal '" + raw + "'");
        }
        int hours = Integer.parseInt(matcher.group(1));
        int minutes = Integer.parseInt(matcher.group(2));
        int seconds = matcher.group(3) == null ? 0 : Integer.parseInt(matcher.group(3));
        String fraction = matcher.group(4);
        int micros = 0;
        if (fraction != null) {
            micros = Integer.parseInt((fraction + "000000").substring(0, 6));
        }
        if (hours < 0 || hours > 24 || minutes > 59 || seconds > 59
                || (hours == 24 && (minutes != 0 || seconds != 0 || micros != 0))) {
            throw new SQLException("TIME value out of PostgreSQL range: " + raw);
        }
        return ((hours * 3600L + minutes * 60L + seconds) * 1_000_000L) + micros;
    }

    private static Instant instantValue(Object value) throws SQLException {
        if (value instanceof Instant instant) {
            return instant;
        }
        if (value instanceof OffsetDateTime odt) {
            return odt.toInstant();
        }
        if (value instanceof ZonedDateTime zdt) {
            return zdt.toInstant();
        }
        if (value instanceof java.sql.Timestamp ts) {
            return ts.toInstant();
        }
        if (value instanceof LocalDateTime ldt) {
            return ldt.toInstant(ZoneOffset.UTC);
        }
        String text = value.toString().trim();
        try {
            return OffsetDateTime.parse(text).toInstant();
        } catch (RuntimeException ignored) {
            // try Instant / text with SQL space separator
        }
        try {
            return Instant.parse(text);
        } catch (RuntimeException ignored) {
            // try replacing first space with T
        }
        try {
            return OffsetDateTime.parse(text.replace(' ', 'T')).toInstant();
        } catch (RuntimeException e) {
            throw new SQLException("unsupported TIMESTAMP WITH TIME ZONE literal '"
                    + text + "'");
        }
    }

    private static byte[] uuidBytes(Object value) throws SQLException {
        if (value instanceof byte[] bytes) {
            if (bytes.length != 16) {
                throw new SQLException("UUID binary value has length " + bytes.length);
            }
            return bytes;
        }
        UUID uuid;
        try {
            uuid = value instanceof UUID u ? u : UUID.fromString(value.toString().trim());
        } catch (RuntimeException e) {
            throw new SQLException("invalid UUID value '" + value + "'");
        }
        byte[] out = new byte[16];
        long msb = uuid.getMostSignificantBits();
        long lsb = uuid.getLeastSignificantBits();
        for (int i = 0; i < 8; i++) {
            out[i] = (byte) (msb >>> (56 - i * 8));
            out[8 + i] = (byte) (lsb >>> (56 - i * 8));
        }
        return out;
    }

    private static long toLong(Object value) {
        if (value instanceof Boolean b) {
            return b ? 1L : 0L;
        }
        if (value instanceof Number n) {
            if (value instanceof BigDecimal bd) {
                return bd.longValueExact();
            }
            return n.longValue();
        }
        return Long.parseLong(value.toString().trim());
    }

    /**
     * PostgreSQL numeric wire encoding for its three special values. They have no
     * BigDecimal representation, so the ordinary encoder cannot carry them.
     */
    static byte[] specialNumeric(Object value) {
        if (value == null) {
            return null;
        }
        String text;
        if (value instanceof Double d) {
            if (Double.isNaN(d)) {
                text = "NaN";
            } else if (Double.isInfinite(d)) {
                text = d > 0 ? "Infinity" : "-Infinity";
            } else {
                return null;
            }
        } else if (value instanceof Float f) {
            if (Float.isNaN(f)) {
                text = "NaN";
            } else if (Float.isInfinite(f)) {
                text = f > 0 ? "Infinity" : "-Infinity";
            } else {
                return null;
            }
        } else {
            text = value.toString().trim();
        }
        if ("NaN".equalsIgnoreCase(text)) {
            return new byte[]{0, 0, 0, 0, (byte) 0xC0, 0, 0, 0};
        }
        if ("Infinity".equalsIgnoreCase(text) || "+Infinity".equalsIgnoreCase(text)
                || "Inf".equalsIgnoreCase(text) || "+Inf".equalsIgnoreCase(text)) {
            return new byte[]{0, 0, 0, 0, (byte) 0xD0, 0, 0, 0x20};
        }
        if ("-Infinity".equalsIgnoreCase(text) || "-Inf".equalsIgnoreCase(text)) {
            return new byte[]{0, 0, 0, 0, (byte) 0xF0, 0, 0, 0x20};
        }
        return null;
    }

    private static Integer infinityDays(Object value) {
        String text = value == null ? "" : value.toString().trim();
        if ("infinity".equalsIgnoreCase(text) || "+infinity".equalsIgnoreCase(text)) {
            return Integer.MAX_VALUE;
        }
        if ("-infinity".equalsIgnoreCase(text)) {
            return Integer.MIN_VALUE;
        }
        return null;
    }

    private static Long infinityMicros(Object value) {
        String text = value == null ? "" : value.toString().trim();
        if ("infinity".equalsIgnoreCase(text) || "+infinity".equalsIgnoreCase(text)) {
            return Long.MAX_VALUE;
        }
        if ("-infinity".equalsIgnoreCase(text)) {
            return Long.MIN_VALUE;
        }
        return null;
    }

    private static BigDecimal toBigDecimal(Object value) {
        if (value instanceof BigDecimal bd) {
            return bd;
        }
        if (value instanceof Boolean b) {
            return b ? BigDecimal.ONE : BigDecimal.ZERO;
        }
        if (value instanceof Number n) {
            return new BigDecimal(n.toString());
        }
        return new BigDecimal(value.toString().trim());
    }

    /**
     * PostgreSQL binary numeric: ndigits, weight, sign, dscale, then base-10000 digits.
     */
    static byte[] encodeNumeric(BigDecimal input) throws SQLException {
        BigDecimal value = input.scale() < 0 ? input.setScale(0) : input;
        int dscale = value.scale();
        boolean negative = value.signum() < 0;
        BigDecimal abs = value.abs();
        String unscaled = abs.unscaledValue().toString();
        int scale = abs.scale();
        String intPart;
        String fracPart;
        if (scale == 0) {
            intPart = unscaled;
            fracPart = "";
        } else if (unscaled.length() <= scale) {
            intPart = "0";
            fracPart = "0".repeat(scale - unscaled.length()) + unscaled;
        } else {
            intPart = unscaled.substring(0, unscaled.length() - scale);
            fracPart = unscaled.substring(unscaled.length() - scale);
        }
        int intGroups = (intPart.length() + 3) / 4;
        String paddedInt = "0".repeat(intGroups * 4 - intPart.length()) + intPart;
        int fracGroups = (fracPart.length() + 3) / 4;
        String paddedFrac = fracPart + "0".repeat(fracGroups * 4 - fracPart.length());
        List<Integer> groups = new ArrayList<>(intGroups + fracGroups);
        for (int i = 0; i < paddedInt.length(); i += 4) {
            groups.add(Integer.parseInt(paddedInt.substring(i, i + 4)));
        }
        for (int i = 0; i < paddedFrac.length(); i += 4) {
            groups.add(Integer.parseInt(paddedFrac.substring(i, i + 4)));
        }
        int weight = intGroups - 1;
        int start = 0;
        while (start < groups.size() && groups.get(start) == 0) {
            start++;
            weight--;
        }
        int ndigits = groups.size() - start;
        if (ndigits == 0) {
            weight = 0;
        }
        if (ndigits > Short.MAX_VALUE || weight < Short.MIN_VALUE
                || weight > Short.MAX_VALUE || dscale > Short.MAX_VALUE) {
            throw new SQLException("numeric value too large for binary COPY");
        }
        byte[] out = new byte[8 + ndigits * 2];
        int offset = 0;
        writeShortTo(out, offset, ndigits);
        writeShortTo(out, offset + 2, weight);
        writeShortTo(out, offset + 4, negative ? 0x4000 : 0x0000);
        writeShortTo(out, offset + 6, dscale);
        offset += 8;
        for (int i = start; i < groups.size(); i++) {
            writeShortTo(out, offset, groups.get(i));
            offset += 2;
        }
        return out;
    }

    private static void writeShort(ByteArrayOutputStream out, int value) {
        out.write((value >>> 8) & 0xff);
        out.write(value & 0xff);
    }

    private static void writeInt(ByteArrayOutputStream out, int value) {
        out.write((value >>> 24) & 0xff);
        out.write((value >>> 16) & 0xff);
        out.write((value >>> 8) & 0xff);
        out.write(value & 0xff);
    }

    private static void writeLong(ByteArrayOutputStream out, long value) {
        out.write((int) (value >>> 56) & 0xff);
        out.write((int) (value >>> 48) & 0xff);
        out.write((int) (value >>> 40) & 0xff);
        out.write((int) (value >>> 32) & 0xff);
        out.write((int) (value >>> 24) & 0xff);
        out.write((int) (value >>> 16) & 0xff);
        out.write((int) (value >>> 8) & 0xff);
        out.write((int) value & 0xff);
    }

    private static void writeShortTo(byte[] data, int offset, int value) {
        data[offset] = (byte) (value >>> 8);
        data[offset + 1] = (byte) value;
    }
}
