package com.qqmu.jync.service.cdc;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import lombok.extern.slf4j.Slf4j;

/** Small shared helpers for optional UPDATE pre-images; unused when the target keeps it off. */
@Slf4j
public final class CdcBeforeImages {

    private CdcBeforeImages() {
    }

    /**
     * Records whether a requested UPDATE pre-image was available. Missing images are normal
     * for engines/configurations that cannot supply a complete old row; count them and warn
     * at most once per minute per project so the operator knows before was silently omitted.
     */
    public static void record(CdcRuntimeStats stats, boolean requested, Map<String, Object> before,
                       String context) {
        if (!requested || stats == null) {
            return;
        }
        if (before != null) {
            stats.addBeforeEmitted(1);
        } else if (stats.recordBeforeOmitted()) {
            log.warn("{}: includeBefore is enabled but the source provided no complete old"
                    + " row; omitting before (check binlog_row_image / REPLICA IDENTITY FULL"
                    + " / supplemental logging / capture columns)", context);
        }
    }

    /** Records a target-side size guard omitting before; logs at most once per minute. */
    public static void recordOversize(CdcRuntimeStats stats, String context) {
        if (stats != null && stats.recordBeforeOversize()) {
            log.warn("{}: before image exceeds the target size limit; omitting before"
                    + " (raise beforeMaxBytes or reduce row size)", context);
        }
    }

    /** Records a combined max-request guard omitting before; the remedy differs. */
    public static void recordRequestOversize(CdcRuntimeStats stats, String context) {
        if (stats != null && stats.recordBeforeOversize()) {
            log.warn("{}: record with before exceeds the max request size; omitting before"
                    + " (raise maxRequestBytes or reduce row size)", context);
        }
    }

    public static boolean utf8Exceeds(String json, int maxBytes) {
        if (maxBytes <= 0 || json == null) {
            return false;
        }
        int bytes = 0;
        int length = json.length();
        for (int i = 0; i < length; i++) {
            char c = json.charAt(i);
            if (c < 0x80) {
                bytes += 1;
            } else if (c < 0x800) {
                bytes += 2;
            } else if (Character.isHighSurrogate(c) && i + 1 < length
                    && Character.isLowSurrogate(json.charAt(i + 1))) {
                bytes += 4;
                i++;
            } else {
                bytes += 3;
            }
            if (bytes > maxBytes) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when one value in a before-image row already exceeds {@code maxBytes} once
     * encoded into the event (JSON text / bytea representation). A definite single-value
     * overrun lets the capture side omit before before buffering it; smaller values leave
     * the exact combined-record guard to the target.
     */
    public static boolean anyValueExceeds(Map<String, Object> row, int maxBytes) {
        if (row == null || row.isEmpty() || maxBytes <= 0) {
            return false;
        }
        for (Object value : row.values()) {
            if (value instanceof CharSequence text) {
                int length = text.length();
                if (length > maxBytes) {
                    return true;
                }
                if (length * 3L > maxBytes && utf8Exceeds(text.toString(), maxBytes)) {
                    return true;
                }
            } else if (value instanceof byte[] bytes && bytes.length > maxBytes) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether key + value + Jync's four record headers exceed the Kafka max request size.
     * 256 bytes covers the fixed header keys/record framing; the actual key length matters
     * for long composite primary keys, so it is counted rather than a blind 1 KiB margin.
     */
    public static boolean requestExceeds(String key, String value, int maxRequestBytes,
                                         String table, String schema, Long projectId) {
        if (maxRequestBytes <= 0 || value == null) {
            return false;
        }
        long total = utf8Length(value) + utf8Length(key) + 256L
                + utf8Length(table) + utf8Length(schema)
                + utf8Length(String.valueOf(projectId));
        return total > maxRequestBytes;
    }

    private static long utf8Length(String text) {
        return text == null ? 0L
                : text.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
    }

    /** True when the old image carries every column of the binding (complete row). */
    public static boolean containsAllColumns(Map<String, Object> row, CdcTableBinding binding) {
        if (row == null || row.isEmpty() || binding == null) {
            return false;
        }
        for (String column : binding.columnNames()) {
            if (!row.containsKey(column)) {
                return false;
            }
        }
        return true;
    }

    /** Applies one binding's buffered net upserts, using the before-aware overload if needed. */
    static void apply(CdcTargetTransaction target, CdcTransactionBuffer tx,
                      CdcTableBinding binding, List<Map<String, Object>> rows)
            throws SQLException {
        if (target == null || rows == null || rows.isEmpty()) {
            return;
        }
        if (tx == null || !tx.tracksBefore()) {
            target.applyUpserts(binding, rows);
            return;
        }
        List<Map<String, Object>> befores = new ArrayList<>(rows.size());
        boolean any = false;
        for (Map<String, Object> row : rows) {
            Map<String, Object> before = tx.beforeFor(binding, row);
            befores.add(before);
            if (before != null) {
                any = true;
            }
        }
        if (any) {
            target.applyUpsertsWithBefore(binding, rows, befores);
        } else {
            target.applyUpserts(binding, rows);
        }
    }
}
