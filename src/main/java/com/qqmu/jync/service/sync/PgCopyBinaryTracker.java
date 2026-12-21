package com.qqmu.jync.service.sync;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Tracks the last row's primary-key values in a PostgreSQL/openGauss {@code COPY ... TO
 * STDOUT BINARY} stream without decoding the full row payload. The source projection puts
 * primary-key columns first; this parser walks the binary header/tuples, keeps only the PK
 * prefix bytes, and converts the final row to typed keyset values.
 */
final class PgCopyBinaryTracker implements PgCopyTracker {

    private static final byte[] SIGNATURE = {
            'P', 'G', 'C', 'O', 'P', 'Y', '\n', (byte) 0xff, '\r', '\n', 0
    };
    private static final LocalDate PG_EPOCH_DATE = LocalDate.of(2000, 1, 1);
    private static final LocalDateTime PG_EPOCH_TIMESTAMP =
            LocalDateTime.of(2000, 1, 1, 0, 0);

    private enum State {
        HEADER, EXTENSION, FIELD_COUNT, FIELD_LENGTH, FIELD_DATA, DONE
    }

    private final int[] pkJdbcTypes;
    private final String[] pkTypeNames;
    private final int pkCount;
    private byte[][] currentBuffers;
    private int[] currentLengths;
    private byte[][] lastBuffers;
    private int[] lastLengths;
    private boolean lastRowPresent;
    private long rows;

    private State state = State.HEADER;
    private final byte[] header = new byte[19];
    private int headerPos;
    private long extensionRemaining;
    private final byte[] shortBuf = new byte[2];
    private int shortPos;
    private final byte[] intBuf = new byte[4];
    private int intPos;
    private int fieldCount;
    private int fieldIndex;
    private int fieldBytesRemaining;

    PgCopyBinaryTracker(List<Integer> jdbcTypes, List<String> typeNames) {
        int size = jdbcTypes == null ? 0 : jdbcTypes.size();
        this.pkCount = size;
        this.pkJdbcTypes = new int[size];
        this.pkTypeNames = new String[size];
        for (int i = 0; i < size; i++) {
            this.pkJdbcTypes[i] = jdbcTypes.get(i) == null ? Types.OTHER : jdbcTypes.get(i);
            this.pkTypeNames[i] = typeNames != null && i < typeNames.size()
                    ? typeNames.get(i) : null;
        }
        this.currentBuffers = new byte[size][];
        this.currentLengths = new int[size];
        this.lastBuffers = new byte[size][];
        this.lastLengths = new int[size];
    }

    @Override
    public void feed(byte[] data, int length) throws SQLException {
        for (int i = 0; i < length; i++) {
            accept(data[i]);
        }
    }

    private void accept(byte b) throws SQLException {
        switch (state) {
            case HEADER -> {
                if (headerPos < SIGNATURE.length && b != SIGNATURE[headerPos]) {
                    throw malformed("bad binary COPY signature");
                }
                header[headerPos++] = b;
                if (headerPos == header.length) {
                    int extLen = readInt(header, 15);
                    if (extLen < 0) {
                        throw malformed("negative binary COPY header extension length");
                    }
                    if (extLen == 0) {
                        state = State.FIELD_COUNT;
                    } else {
                        extensionRemaining = extLen;
                        state = State.EXTENSION;
                    }
                }
            }
            case EXTENSION -> {
                if (--extensionRemaining == 0) {
                    state = State.FIELD_COUNT;
                }
            }
            case FIELD_COUNT -> {
                shortBuf[shortPos++] = b;
                if (shortPos == 2) {
                    shortPos = 0;
                    int fields = readShort(shortBuf, 0);
                    if (fields == -1) {
                        state = State.DONE;
                        return;
                    }
                    if (fields < pkCount || fields <= 0) {
                        throw malformed("tuple has " + fields + " field(s), expected at least "
                                + pkCount);
                    }
                    fieldCount = fields;
                    fieldIndex = 0;
                    intPos = 0;
                    state = State.FIELD_LENGTH;
                }
            }
            case FIELD_LENGTH -> {
                intBuf[intPos++] = b;
                if (intPos == 4) {
                    intPos = 0;
                    int len = readInt(intBuf, 0);
                    if (len == -1) {
                        if (fieldIndex < pkCount) {
                            throw malformed("primary-key column " + (fieldIndex + 1)
                                    + " is NULL");
                        }
                        finishField();
                        return;
                    }
                    if (len < -1) {
                        throw malformed("negative field length " + len);
                    }
                    fieldBytesRemaining = len;
                    if (fieldIndex < pkCount) {
                        currentLengths[fieldIndex] = 0;
                        if (currentBuffers[fieldIndex] == null) {
                            currentBuffers[fieldIndex] = new byte[32];
                        }
                    }
                    if (len == 0) {
                        finishField();
                    } else {
                        state = State.FIELD_DATA;
                    }
                }
            }
            case FIELD_DATA -> {
                if (fieldIndex < pkCount) {
                    append(fieldIndex, b);
                }
                if (--fieldBytesRemaining == 0) {
                    finishField();
                }
            }
            case DONE -> {
                // Binary COPY ends with a -1 tuple count; any trailing bytes are ignored.
            }
        }
    }

    private void finishField() throws SQLException {
        fieldIndex++;
        if (fieldIndex >= fieldCount) {
            byte[][] buffers = lastBuffers;
            lastBuffers = currentBuffers;
            currentBuffers = buffers;
            int[] lengths = lastLengths;
            lastLengths = currentLengths;
            currentLengths = lengths;
            lastRowPresent = true;
            rows++;
            fieldIndex = 0;
            shortPos = 0;
            state = State.FIELD_COUNT;
        } else {
            intPos = 0;
            state = State.FIELD_LENGTH;
        }
    }

    private void append(int field, byte b) {
        byte[] buffer = currentBuffers[field];
        int length = currentLengths[field];
        if (length == buffer.length) {
            buffer = Arrays.copyOf(buffer, buffer.length * 2);
            currentBuffers[field] = buffer;
        }
        buffer[length] = b;
        currentLengths[field] = length + 1;
    }

    @Override
    public void finish() throws SQLException {
        // PostgreSQL ends the stream with a -1 tuple count; openGauss 5.0 omits that final
        // two-byte terminator and ends cleanly at a tuple boundary. Accept both shapes.
        if (state == State.DONE || (state == State.FIELD_COUNT && shortPos == 0)) {
            return;
        }
        throw malformed("truncated binary COPY stream");
    }

    @Override
    public long rows() {
        return rows;
    }

    @Override
    public List<Object> lastPk() throws SQLException {
        if (!lastRowPresent) {
            return null;
        }
        List<Object> values = new ArrayList<>(pkCount);
        for (int i = 0; i < pkCount; i++) {
            values.add(convert(i, lastBuffers[i], lastLengths[i]));
        }
        return values;
    }

    private Object convert(int index, byte[] buffer, int length) throws SQLException {
        int jdbcType = pkJdbcTypes[index];
        String typeName = pkTypeNames[index];
        try {
            switch (jdbcType) {
                case Types.TINYINT:
                case Types.SMALLINT:
                    if (length == 1) {
                        return (int) buffer[0];
                    }
                    requireLength(length, 2, jdbcType, typeName);
                    return (int) readShort(buffer, 0);
                case Types.INTEGER:
                    requireLength(length, 4, jdbcType, typeName);
                    return readInt(buffer, 0);
                case Types.BIGINT:
                    requireLength(length, 8, jdbcType, typeName);
                    return readLong(buffer);
                case Types.NUMERIC:
                case Types.DECIMAL:
                    return readNumeric(buffer, length);
                case Types.DATE: {
                    requireLength(length, 4, jdbcType, typeName);
                    return Date.valueOf(PG_EPOCH_DATE.plusDays(readInt(buffer, 0)));
                }
                case Types.TIMESTAMP: {
                    requireLength(length, 8, jdbcType, typeName);
                    long micros = readLong(buffer);
                    return Timestamp.valueOf(PG_EPOCH_TIMESTAMP.plusNanos(
                            Math.multiplyExact(micros, 1_000L)));
                }
                case Types.CHAR:
                case Types.VARCHAR:
                case Types.LONGVARCHAR:
                case Types.NCHAR:
                case Types.NVARCHAR:
                case Types.LONGNVARCHAR:
                    return length == 0 ? "" : new String(buffer, 0, length,
                            StandardCharsets.UTF_8);
                case Types.OTHER:
                    if (typeName != null && "uuid".equalsIgnoreCase(typeName.trim())) {
                        requireLength(length, 16, jdbcType, typeName);
                        return formatUuid(buffer);
                    }
                    throw malformed("unsupported primary-key type " + jdbcType + " ("
                            + typeName + ")");
                default:
                    throw malformed("unsupported primary-key type " + jdbcType + " ("
                            + typeName + ")");
            }
        } catch (ArithmeticException | IllegalArgumentException e) {
            throw malformed("cannot decode binary primary-key column " + (index + 1));
        }
    }

    private BigDecimal readNumeric(byte[] buffer, int length) throws SQLException {
        if (length < 8 || (length - 8) % 2 != 0) {
            throw malformed("invalid binary numeric length " + length);
        }
        int ndigits = readShort(buffer, 0);
        int weight = readShort(buffer, 2);
        int sign = readUnsignedShort(buffer, 4);
        int dscale = readUnsignedShort(buffer, 6);
        if (ndigits < 0 || ndigits * 2 + 8 != length || sign == 0xC000 || sign == 0xD000
                || sign == 0xF000) {
            throw malformed("unsupported or malformed binary numeric");
        }
        BigInteger unscaled = BigInteger.ZERO;
        for (int i = 0; i < ndigits; i++) {
            int digit = readUnsignedShort(buffer, 8 + i * 2);
            if (digit > 9999) {
                throw malformed("invalid binary numeric digit");
            }
            unscaled = unscaled.multiply(BigInteger.valueOf(10_000))
                    .add(BigInteger.valueOf(digit));
        }
        int exponent = weight - ndigits + 1;
        BigDecimal value = new BigDecimal(unscaled).scaleByPowerOfTen(exponent * 4);
        if (dscale >= 0 && value.scale() != dscale) {
            try {
                value = value.setScale(dscale, RoundingMode.UNNECESSARY);
            } catch (ArithmeticException e) {
                throw malformed("binary numeric does not match declared scale");
            }
        }
        if (sign == 0x4000) {
            value = value.negate();
        } else if (sign != 0x0000) {
            throw malformed("unsupported binary numeric sign 0x"
                    + Integer.toHexString(sign));
        }
        return value;
    }

    private static String formatUuid(byte[] buffer) {
        String hex = java.util.HexFormat.of().formatHex(buffer, 0, 16);
        return hex.substring(0, 8) + "-" + hex.substring(8, 12) + "-" + hex.substring(12, 16)
                + "-" + hex.substring(16, 20) + "-" + hex.substring(20);
    }

    private static void requireLength(int length, int expected, int jdbcType, String typeName)
            throws SQLException {
        if (length != expected) {
            throw malformed("binary primary-key value has length " + length + ", expected "
                    + expected + " for " + jdbcType + " (" + typeName + ")");
        }
    }

    private static int readShort(byte[] data, int offset) {
        return (short) (((data[offset] & 0xff) << 8) | (data[offset + 1] & 0xff));
    }

    private static int readUnsignedShort(byte[] data, int offset) {
        return ((data[offset] & 0xff) << 8) | (data[offset + 1] & 0xff);
    }

    private static int readInt(byte[] data, int offset) {
        return ((data[offset] & 0xff) << 24)
                | ((data[offset + 1] & 0xff) << 16)
                | ((data[offset + 2] & 0xff) << 8)
                | (data[offset + 3] & 0xff);
    }

    private static long readLong(byte[] data) {
        return ((long) readInt(data, 0) << 32) | (readInt(data, 4) & 0xffffffffL);
    }

    private static SQLException malformed(String detail) {
        return new SQLException("invalid COPY binary stream while tracking primary key: "
                + detail);
    }
}
