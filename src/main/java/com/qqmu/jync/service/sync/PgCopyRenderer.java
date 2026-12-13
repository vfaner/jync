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
            line.append(renderField(values[i], types.get(i)));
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

    /** As above with the per-column JDBC types resolved once for the whole segment. */
    public static byte[] renderRow(Map<String, Object> row, List<String> bindOrder,
                                   Integer[] types) {
        StringBuilder line = new StringBuilder(64);
        renderRow(row, bindOrder, types, line);
        return line.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Renders one CSV line into a reusable builder. The COPY writer then copies the chars
     * into a reusable char[] and lets its UTF-8 encoder append to the segment buffer, so the
     * hot path allocates neither a per-row StringBuilder nor a per-row String/byte[].
     */
    public static void renderRow(Map<String, Object> row, List<String> bindOrder,
                                 Integer[] types, StringBuilder line) {
        line.setLength(0);
        for (int i = 0; i < bindOrder.size(); i++) {
            if (i > 0) {
                line.append(',');
            }
            line.append(renderField(row.get(bindOrder.get(i)), types[i]));
        }
        line.append('\n');
    }

    private static String renderField(Object value, Integer jdbcType) {
        if (value == null) {
            return "";                      // unquoted empty = NULL in CSV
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
                return integer.toString();
            }
            if (decoded instanceof Boolean flag) {
                return flag ? "true" : "false";
            }
            return "\\x" + hex(bytes);
        }
        if (value instanceof Boolean flag) {
            return flag ? "true" : "false";
        }
        if (value instanceof Number || value instanceof java.time.temporal.Temporal
                || value instanceof java.sql.Date || value instanceof java.sql.Time
                || value instanceof java.sql.Timestamp) {
            return value.toString();
        }
        if (jdbcType != null && (jdbcType == Types.BINARY || jdbcType == Types.VARBINARY)) {
            return "\\x" + hex(value.toString().getBytes(StandardCharsets.UTF_8));
        }
        return maybeQuote(value.toString());
    }

    /**
     * Quotes only when the CSV grammar requires it: a comma, quote, CR or LF changes the
     * field layout, edge whitespace could be trimmed by the parser or a downstream reader,
     * the empty string must stay distinguishable from NULL, and a lone {@code \.} would be
     * read as COPY's end-of-data marker. Everything else goes out bare.
     */
    private static String maybeQuote(String value) {
        if (value.isEmpty()) {
            return "\"\"";
        }
        boolean needsQuote = value.startsWith("\\.");
        for (int i = 0; i < value.length() && !needsQuote; i++) {
            char c = value.charAt(i);
            needsQuote = c == ',' || c == '"' || c == '\n' || c == '\r';
        }
        if (!needsQuote) {
            needsQuote = Character.isWhitespace(value.charAt(0))
                    || Character.isWhitespace(value.charAt(value.length() - 1));
        }
        return needsQuote ? '"' + value.replace("\"", "\"\"") + '"' : value;
    }

    private static String hex(byte[] bytes) {
        return HEX.formatHex(bytes);
    }
}
