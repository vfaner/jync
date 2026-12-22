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
import java.util.UUID;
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
        for (int i = 0; i < columns.size(); i++) {
            String typeName = typeNames != null && i < typeNames.length
                    ? typeNames[i] : null;
            writeField(out, row.get(columns.get(i)), types[i], typeName, i + 1);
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
                    boolean flag;
                    if (value instanceof Boolean b) {
                        flag = b;
                    } else if (value instanceof Number n) {
                        flag = n.doubleValue() != 0d;
                    } else {
                        flag = Boolean.parseBoolean(value.toString());
                    }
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
                    byte[] encoded = encodeNumeric(toBigDecimal(value));
                    writeInt(out, encoded.length);
                    out.write(encoded, 0, encoded.length);
                    return;
                }
                case Types.DATE: {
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
