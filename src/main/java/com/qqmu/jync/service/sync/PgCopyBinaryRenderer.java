package com.qqmu.jync.service.sync;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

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
            case Types.TIMESTAMP:
            case Types.BINARY:
            case Types.VARBINARY:
            case Types.LONGVARBINARY:
            case Types.BLOB:
                return true;
            default:
                return false;
        }
    }

    public static boolean supportsAll(List<Integer> types) {
        if (types == null) {
            return false;
        }
        for (Integer type : types) {
            if (!supports(type)) {
                return false;
            }
        }
        return true;
    }

    public static boolean supportsAll(Map<String, Integer> typeByColumn,
                                      List<String> columns) {
        if (typeByColumn == null || columns == null) {
            return false;
        }
        for (String column : columns) {
            if (!supports(typeByColumn.get(column))) {
                return false;
            }
        }
        return true;
    }

    /** Renders one positional row into {@code out}; returns the bytes appended. */
    public static long writeRow(ByteArrayOutputStream out, Object[] values,
                                List<Integer> types) throws SQLException {
        if (values == null || types == null || values.length != types.size()) {
            throw new SQLException("binary COPY row shape does not match column types");
        }
        int before = out.size();
        writeShort(out, values.length);
        for (int i = 0; i < values.length; i++) {
            writeField(out, values[i], types.get(i), i + 1);
        }
        return out.size() - before;
    }

    public static byte[] renderRow(Object[] values, List<Integer> types) throws SQLException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(64);
        writeRow(out, values, types);
        return out.toByteArray();
    }

    /** Renders one named row into {@code out}; returns the bytes appended. */
    public static long writeRow(ByteArrayOutputStream out, Map<String, Object> row,
                                List<String> columns, Integer[] types) throws SQLException {
        if (row == null || columns == null || types == null
                || columns.size() != types.length) {
            throw new SQLException("binary COPY row shape does not match column types");
        }
        int before = out.size();
        writeShort(out, columns.size());
        for (int i = 0; i < columns.size(); i++) {
            writeField(out, row.get(columns.get(i)), types[i], i + 1);
        }
        return out.size() - before;
    }

    private static void writeField(ByteArrayOutputStream out, Object value, Integer jdbcType,
                                   int column) throws SQLException {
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
