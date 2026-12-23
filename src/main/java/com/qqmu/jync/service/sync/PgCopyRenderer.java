package com.qqmu.jync.service.sync;

import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.List;
import java.util.Map;

/**
 * Renders one row as a {@code COPY ... FROM STDIN CSV} line.
 *
 * <p>CSV (not the text format) because its quoting rules are unambiguous. Strings are quoted
 * only when the grammar needs it (comma, quote, CR/LF, edge whitespace, the empty string, or
 * a lone {@code \.} that would read as the end-of-data marker) — plain text goes out bare and
 * COPY's CSV reader takes it literally, which keeps baselines several percent smaller. NULL
 * is the unquoted empty field, so the empty string must stay quoted to remain distinct. Byte
 * arrays go out as PG's {@code \x} hex form, which bytea accepts unquoted; temporals use
 * their ISO-ish {@code toString}; booleans and numbers print as-is.
 */
public final class PgCopyRenderer {

    /** Immutable and thread-safe: one instance instead of one allocation per binary cell. */
    private static final java.util.HexFormat HEX = java.util.HexFormat.of();

    private PgCopyRenderer() {
    }

    /** ETL variant: positional values with parallel JDBC types. */
    public static byte[] renderRow(Object[] values, List<Integer> types) {
        StringBuilder line = new StringBuilder(64);
        for (int i = 0; i < values.length; i++) {
            if (i > 0) {
                line.append(',');
            }
            appendField(line, values[i], types.get(i));
        }
        line.append('\n');
        return line.toString().getBytes(StandardCharsets.UTF_8);
    }

    public static byte[] renderRow(Map<String, Object> row, List<String> bindOrder,
                            Map<String, Integer> typeByColumn) {
        Integer[] types = new Integer[bindOrder.size()];
        for (int i = 0; i < bindOrder.size(); i++) {
            types[i] = typeByColumn.get(bindOrder.get(i));
        }
        return renderRow(row, bindOrder, types);
    }

    /**
     * Positional row into a reusable builder; returns the rendered UTF-8 byte count. Used
     * by ETL COPY segments to avoid one byte[] allocation per row.
     */
    public static long renderRow(Object[] values, List<Integer> types, StringBuilder line) {
        line.setLength(0);
        long bytes = 0L;
        for (int i = 0; i < values.length; i++) {
            if (i > 0) {
                line.append(',');
                bytes++;
            }
            bytes += appendField(line, values[i], types.get(i));
        }
        line.append('\n');
        return bytes + 1L;
    }

    /** As above with the per-column JDBC types resolved once for the whole segment. */
    public static byte[] renderRow(Map<String, Object> row, List<String> bindOrder,
                                   Integer[] types) {
        StringBuilder line = new StringBuilder(64);
        renderRow(row, bindOrder, types, line);
        return line.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Renders one row into the reusable builder and returns the UTF-8 byte count of the
     * emitted line. The COPY writer then copies the chars into a reusable char[] and lets
     * its UTF-8 encoder append to the segment buffer, so the hot path allocates neither a
     * per-row StringBuilder nor a per-row String/byte[]; returning the count from the render
     * scan removes the second full-line {@code utf8Length} pass the segment budget paid.
     */
    public static long renderRow(Map<String, Object> row, List<String> bindOrder,
                                 Integer[] types, StringBuilder line) {
        line.setLength(0);
        long bytes = 0L;
        Map<String, Object> folded = null;
        for (int i = 0; i < bindOrder.size(); i++) {
            if (i > 0) {
                line.append(',');
                bytes++;
            }
            String column = bindOrder.get(i);
            Object value = row.get(column);
            if (value == null && !row.containsKey(column)) {
                if (folded == null) {
                    folded = JdbcRowMapper.foldedColumns(row);
                }
                value = folded.get(column == null ? null
                        : column.toUpperCase(java.util.Locale.ROOT));
            }
            bytes += appendField(line, value, types[i]);
        }
        line.append('\n');
        return bytes + 1L;
    }

    /**
     * Appends one field directly and returns its UTF-8 byte length. Returning a String per
     * cell forced an allocation for every numeric/boolean cell and another scan in the
     * quoting check; appending in place keeps full-load rendering allocation-light while
     * emitting exactly the same CSV.
     */
    private static long appendField(StringBuilder line, Object value, Integer jdbcType) {
        if (value == null) {
            return 0L;                      // unquoted empty = NULL in CSV
        }
        // A streamed value has no textual form; its toString is the object identity.
        // The COPY gate already excludes such tables (RowReadPlan.mayStreamLobValue),
        // so reaching this point is a plan/value mismatch: fail loudly instead of
        // silently writing "com.qqmu.jync.service.lob.OneShotLobValue@1a2b" into the
        // target column.
        if (value instanceof com.qqmu.jync.service.lob.LobValue) {
            throw new IllegalStateException(
                    "streamed LOB value cannot be rendered as a COPY field");
        }
        if (value instanceof byte[] bytes) {
            // MySQL BIT(n>1) arrives as bytes but is built onto an integer target; COPY has
            // no bind conversion, so apply the same rule as the JDBC batch path. Sending
            // the hex form made every COPY segment of that table fail on the target.
            Object decoded = JdbcRowMapper.decodeBitBytes(bytes, jdbcType);
            if (decoded instanceof java.math.BigInteger integer) {
                String text = integer.toString();
                line.append(text);
                return text.length();
            }
            if (decoded instanceof Boolean flag) {
                return appendBoolean(line, flag);
            }
            line.append("\\x").append(HEX.formatHex(bytes));
            return 2L + 2L * bytes.length;
        }
        if (value instanceof Boolean flag) {
            if (isNumericType(jdbcType)) {
                // MariaDB/Connector-J can report TINYINT(1) as Boolean while the PG target
                // column is SMALLINT; the batched binder converts Boolean->1/0, and COPY
                // must emit the same or every segment fails with "true is not a smallint".
                line.append(flag ? '1' : '0');
                return 1L;
            }
            return appendBoolean(line, flag);
        }
        if (value instanceof java.sql.Timestamp timestamp) {
            // Timestamp.toString() is JVM-local wall time with no offset. For a
            // timestamptz target PostgreSQL would interpret it in the session timezone,
            // shifting the instant whenever JVM and server zones differ; emit the instant
            // with an explicit UTC offset instead.
            String text = jdbcType != null && jdbcType == Types.TIMESTAMP_WITH_TIMEZONE
                    ? timestamp.toInstant().toString()
                    : timestamp.toString();
            line.append(text);
            return text.length();
        }
        if (value instanceof Number number) {
            if (isBooleanType(jdbcType)) {
                return appendBoolean(line, number.doubleValue() != 0d);
            }
            if (number instanceof Integer || number instanceof Long
                    || number instanceof Short || number instanceof Byte) {
                int start = line.length();
                line.append(number.toString());
                return line.length() - start;
            }
            if (number instanceof java.math.BigDecimal || number instanceof java.math.BigInteger) {
                String text = number.toString();
                line.append(text);
                return text.length();
            }
        }
        if (value instanceof Number || value instanceof java.time.temporal.Temporal
                || value instanceof java.sql.Date || value instanceof java.sql.Time) {
            // JDBC scalar toString forms (numbers, ISO temporals) are ASCII.
            String text = value.toString();
            line.append(text);
            return text.length();
        }
        if (jdbcType != null && (jdbcType == Types.BINARY || jdbcType == Types.VARBINARY)) {
            String hex = HEX.formatHex(value.toString().getBytes(StandardCharsets.UTF_8));
            line.append("\\x").append(hex);
            return 2L + hex.length();
        }
        return appendMaybeQuoted(line, value.toString());
    }

    private static long appendBoolean(StringBuilder line, boolean flag) {
        if (flag) {
            line.append("true");
            return 4L;
        }
        line.append("false");
        return 5L;
    }

    private static boolean isNumericType(Integer jdbcType) {
        if (jdbcType == null) {
            return false;
        }
        return switch (jdbcType) {
            case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT,
                    Types.FLOAT, Types.REAL, Types.DOUBLE, Types.NUMERIC, Types.DECIMAL -> true;
            default -> false;
        };
    }

    private static boolean isBooleanType(Integer jdbcType) {
        return jdbcType != null
                && (jdbcType == Types.BOOLEAN || jdbcType == Types.BIT);
    }

    /**
     * Quotes only when the CSV grammar requires it: a comma, quote, CR or LF changes the
     * field layout, edge whitespace could be trimmed by the parser or a downstream reader,
     * the empty string must stay distinguishable from NULL, and a lone {@code \.} would be
     * read as COPY's end-of-data marker. Everything else goes out bare. Returns the UTF-8
     * byte length, counting it in the same scan as the quoting decision.
     */
    private static long appendMaybeQuoted(StringBuilder line, String value) {
        int length = value.length();
        if (length == 0) {
            line.append("\"\"");
            return 2L;
        }
        boolean needsQuote = value.startsWith("\\.");
        long utf8 = 0L;
        if (!needsQuote) {
            for (int i = 0; i < length; i++) {
                char c = value.charAt(i);
                if (c == ',' || c == '"' || c == '\n' || c == '\r') {
                    needsQuote = true;
                    break;
                }
                if (c < 0x80) {
                    utf8 += 1L;
                } else if (c < 0x800) {
                    utf8 += 2L;
                } else if (Character.isHighSurrogate(c) && i + 1 < length
                        && Character.isLowSurrogate(value.charAt(i + 1))) {
                    utf8 += 4L;
                    i++;
                } else {
                    utf8 += 3L;
                }
            }
            if (!needsQuote) {
                needsQuote = Character.isWhitespace(value.charAt(0))
                        || Character.isWhitespace(value.charAt(length - 1));
            }
        }
        if (!needsQuote) {
            line.append(value);
            return utf8;
        }
        line.append('"');
        long bytes = 2L; // opening + closing quote
        for (int i = 0; i < length; i++) {
            char c = value.charAt(i);
            if (c == '"') {
                line.append('"');
                bytes++;
            }
            line.append(c);
            if (c < 0x80) {
                bytes += 1L;
            } else if (c < 0x800) {
                bytes += 2L;
            } else if (Character.isHighSurrogate(c) && i + 1 < length
                    && Character.isLowSurrogate(value.charAt(i + 1))) {
                line.append(value.charAt(++i));
                bytes += 4L;
            } else {
                bytes += 3L;
            }
        }
        line.append('"');
        return bytes;
    }
}
