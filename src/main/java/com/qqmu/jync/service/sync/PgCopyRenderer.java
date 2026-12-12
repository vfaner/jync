package com.qqmu.jync.service.sync;

import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.List;
import java.util.Map;

/**
 * Renders one row as a {@code COPY ... FROM STDIN CSV} line.
 *
 * <p>CSV (not the text format) because its quoting rules are unambiguous: strings are always
 * quoted with {@code "} doubled inside, so empty string and NULL stay distinguishable (NULL is
 * the unquoted empty field). Byte arrays go out as PG's {@code \x} hex form, which bytea
 * accepts in CSV input unquoted; temporals use their ISO-ish {@code toString}, which the
 * server parses for timestamp/date/time columns; booleans and numbers print as-is.
 */
public final class PgCopyRenderer {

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
        StringBuilder line = new StringBuilder(64);
        for (int i = 0; i < bindOrder.size(); i++) {
            if (i > 0) {
                line.append(',');
            }
            line.append(renderField(row.get(bindOrder.get(i)),
                    typeByColumn.get(bindOrder.get(i))));
        }
        line.append('\n');
        return line.toString().getBytes(StandardCharsets.UTF_8);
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
        return quote(value.toString());
    }

    /** Always-quoted string field: preserves empty-vs-NULL and every special character. */
    private static String quote(String value) {
        return '"' + value.replace("\"", "\"\"") + '"';
    }

    private static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }
}
