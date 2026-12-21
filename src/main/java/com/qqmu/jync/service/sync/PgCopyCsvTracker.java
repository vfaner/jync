package com.qqmu.jync.service.sync;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * Tracks the last row's primary-key values in a PostgreSQL/Kingbase {@code COPY ... TO
 * STDOUT CSV} stream without decoding or re-rendering the row payload.
 *
 * <p>The same-family COPY passthrough streams bytes directly from the source server to the
 * target server. The chunked full-load loop still needs the keyset boundary of the page for
 * its checkpoint; the CSV projection puts the primary-key columns first, and this scanner
 * extracts just those leading fields while the bytes flow through to the target. Every byte
 * is still inspected so quoted newlines/commas cannot split a row, but only the PK prefix is
 * buffered and only the final row is converted to typed values.
 */
final class PgCopyCsvTracker implements PgCopyTracker {

    private static final int INITIAL_PK_FIELD_BYTES = 32;

    private final int[] pkJdbcTypes;
    private final String[] pkTypeNames;
    private final int pkCount;

    private byte[][] currentBuffers;
    private int[] currentLengths;
    private boolean[] currentQuoted;
    private byte[][] lastBuffers;
    private int[] lastLengths;
    private boolean[] lastQuoted;

    private int field;
    private boolean fieldStarted;
    private boolean fieldQuoted;
    private boolean inQuotes;
    private boolean pendingQuote;
    private boolean afterQuote;
    private boolean rowActive;
    private boolean lastRowPresent;
    private long rows;

    PgCopyCsvTracker(List<Integer> jdbcTypes, List<String> typeNames) {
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
        this.currentQuoted = new boolean[size];
        this.lastBuffers = new byte[size][];
        this.lastLengths = new int[size];
        this.lastQuoted = new boolean[size];
    }

    /** Whether the passthrough can recover a typed keyset boundary for this PK column. */
    static boolean supportsPkColumn(int jdbcType, String typeName) {
        switch (jdbcType) {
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
                break;
            case Types.OTHER:
                // PostgreSQL/Kingbase native uuid has a deterministic byte-wise order and
                // COPY emits its canonical text, so it is safe as a keyset boundary too.
                if (!isUuidTypeName(typeName)) {
                    return false;
                }
                break;
            default:
                return false;
        }
        if (jdbcType == Types.TIMESTAMP) {
            String normalized = typeName == null ? ""
                    : typeName.trim().toLowerCase(Locale.ROOT);
            // A timezone-bearing timestamp's COPY text needs the source session offset;
            // leave those keys on the JDBC reader that already handles their types.
            if (normalized.contains("time zone") || normalized.contains("timestamptz")) {
                return false;
            }
        }
        return true;
    }

    private static boolean isUuidTypeName(String typeName) {
        return typeName != null && "uuid".equalsIgnoreCase(typeName.trim());
    }

    /** Feeds one source COPY chunk; arbitrary chunk boundaries are supported. */
    public void feed(byte[] data, int length) throws SQLException {
        for (int i = 0; i < length; i++) {
            byte b = data[i];
            if (inQuotes) {
                if (pendingQuote) {
                    pendingQuote = false;
                    if (b == '"') {
                        append(b);
                        continue;
                    }
                    inQuotes = false;
                    afterQuote = true;
                    // Current byte is the delimiter/row end after the closing quote.
                } else {
                    if (b == '"') {
                        pendingQuote = true;
                    } else {
                        append(b);
                    }
                    continue;
                }
            }
            if (afterQuote) {
                if (b == ',') {
                    rowActive = true;
                    finishField();
                    afterQuote = false;
                    continue;
                }
                if (b == '\n') {
                    finishRow();
                    continue;
                }
                if (b == '\r') {
                    continue;
                }
                throw malformed("unexpected byte after a quoted field");
            }
            if (b == '"' && !fieldStarted) {
                rowActive = true;
                inQuotes = true;
                fieldStarted = true;
                fieldQuoted = true;
                continue;
            }
            if (b == ',') {
                rowActive = true;
                finishField();
                continue;
            }
            if (b == '\n') {
                finishRow();
                continue;
            }
            if (b == '\r') {
                continue;
            }
            rowActive = true;
            fieldStarted = true;
            append(b);
        }
    }

    /**
     * Finishes the stream and decodes the last row's PK values. COPY emits a trailing
     * newline; a final row without one is completed here as well.
     */
    public void finish() throws SQLException {
        if (pendingQuote) {
            pendingQuote = false;
            inQuotes = false;
            afterQuote = true;
        }
        if (inQuotes) {
            throw malformed("unterminated quoted field");
        }
        if (rowActive) {
            finishField();
            finishRow();
        }
    }

    public long rows() {
        return rows;
    }

    /** Typed PK values of the last consumed row, or null when the stream had no rows. */
    public List<Object> lastPk() throws SQLException {
        if (!lastRowPresent) {
            return null;
        }
        List<Object> values = new ArrayList<>(pkCount);
        for (int i = 0; i < pkCount; i++) {
            boolean sqlNull = lastLengths[i] == 0 && !lastQuoted[i];
            if (sqlNull) {
                throw malformed("primary-key column " + (i + 1) + " is NULL");
            }
            String text = lastLengths[i] == 0 ? ""
                    : new String(lastBuffers[i], 0, lastLengths[i], StandardCharsets.UTF_8);
            values.add(convert(i, text));
        }
        return values;
    }

    private Object convert(int index, String text) throws SQLException {
        try {
            switch (pkJdbcTypes[index]) {
                case Types.TINYINT:
                case Types.SMALLINT:
                case Types.INTEGER:
                    return Integer.valueOf(text.trim());
                case Types.BIGINT:
                    return Long.valueOf(text.trim());
                case Types.NUMERIC:
                case Types.DECIMAL:
                    return new BigDecimal(text.trim());
                case Types.DATE:
                    return Date.valueOf(text.trim());
                case Types.TIMESTAMP:
                    return Timestamp.valueOf(text.trim());
                case Types.CHAR:
                case Types.VARCHAR:
                case Types.LONGVARCHAR:
                case Types.NCHAR:
                case Types.NVARCHAR:
                case Types.LONGNVARCHAR:
                    return text;
                case Types.OTHER:
                    if (isUuidTypeName(pkTypeNames[index])) {
                        return text;
                    }
                    throw malformed("unsupported primary-key type " + pkJdbcTypes[index]
                            + " (" + pkTypeNames[index] + ")");
                default:
                    throw malformed("unsupported primary-key type " + pkJdbcTypes[index]
                            + " (" + pkTypeNames[index] + ")");
            }
        } catch (IllegalArgumentException e) {
            throw malformed("cannot parse primary-key value '" + text + "'");
        }
    }

    private void append(byte b) {
        if (field >= pkCount) {
            return;
        }
        byte[] buffer = currentBuffers[field];
        if (buffer == null) {
            buffer = new byte[INITIAL_PK_FIELD_BYTES];
            currentBuffers[field] = buffer;
        }
        int length = currentLengths[field];
        if (length == buffer.length) {
            buffer = Arrays.copyOf(buffer, buffer.length * 2);
            currentBuffers[field] = buffer;
        }
        buffer[length] = b;
        currentLengths[field] = length + 1;
    }

    private void finishField() {
        if (field < pkCount) {
            currentQuoted[field] = fieldQuoted;
        }
        field++;
        if (field < pkCount) {
            currentLengths[field] = 0;
            currentQuoted[field] = false;
        }
        fieldStarted = false;
        fieldQuoted = false;
    }

    private void finishRow() throws SQLException {
        if (!rowActive) {
            resetRowState();
            return;
        }
        // Every caller reaches here before the last field was explicitly closed.
        finishField();
        if (field < pkCount) {
            throw malformed("row has " + field + " field(s), expected at least " + pkCount);
        }
        byte[][] buffers = lastBuffers;
        lastBuffers = currentBuffers;
        currentBuffers = buffers;
        int[] lengths = lastLengths;
        lastLengths = currentLengths;
        currentLengths = lengths;
        boolean[] quoted = lastQuoted;
        lastQuoted = currentQuoted;
        currentQuoted = quoted;
        lastRowPresent = true;
        rows++;
        resetRowState();
    }

    private void resetRowState() {
        field = 0;
        fieldStarted = false;
        fieldQuoted = false;
        inQuotes = false;
        pendingQuote = false;
        afterQuote = false;
        rowActive = false;
        if (pkCount > 0) {
            currentLengths[0] = 0;
            currentQuoted[0] = false;
        }
    }

    private SQLException malformed(String detail) {
        return new SQLException("invalid COPY CSV stream while tracking primary key: "
                + detail);
    }
}
