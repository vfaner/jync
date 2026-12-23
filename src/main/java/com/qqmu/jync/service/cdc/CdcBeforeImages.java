package com.qqmu.jync.service.cdc;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import com.qqmu.jync.service.lob.LobValue;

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

    /**
     * As the four-argument form, with the context built only when a warning is actually
     * emitted: UPDATE-heavy streams call this for every row, so concatenating the table
     * label on the happy path was pure per-row allocation.
     */
    public static void record(CdcRuntimeStats stats, boolean requested, Map<String, Object> before,
                              String operation, CdcTableBinding binding) {
        if (!requested || stats == null) {
            return;
        }
        if (before != null) {
            stats.addBeforeEmitted(1);
            return;
        }
        if (stats.recordBeforeOmitted()) {
            String table = binding == null ? "(unknown table)" : binding.qualifiedName();
            log.warn("{} on {}: includeBefore is enabled but the source provided no complete old"
                    + " row; omitting before (check binlog_row_image / REPLICA IDENTITY FULL"
                    + " / supplemental logging / capture columns)", operation, table);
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
            } else if (value instanceof LobValue lob && lob.length() > maxBytes) {
                // A spilled value is already at least this large before JSON escaping; the
                // encoded form can only grow, so it is a definite overrun. TEXT length() is
                // in chars and UTF-8 bytes are never fewer than chars.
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
        // Measure without encoding: a large JSON payload is already in memory, and
        // value.getBytes(UTF_8) would allocate a second copy of it just to count bytes.
        long remaining = maxRequestBytes - 256L;
        remaining -= utf8LengthCapped(table, remaining);
        if (remaining < 0) {
            return true;
        }
        remaining -= utf8LengthCapped(schema, remaining);
        if (remaining < 0) {
            return true;
        }
        remaining -= utf8LengthCapped(String.valueOf(projectId), remaining);
        if (remaining < 0) {
            return true;
        }
        remaining -= utf8LengthCapped(key, remaining);
        if (remaining < 0) {
            return true;
        }
        return utf8LengthCapped(value, remaining) > remaining;
    }

    /**
     * UTF-8 byte length without allocating an encoded copy; stops once {@code limit} is
     * exceeded and returns {@code limit + 1} (the caller only compares against the limit).
     */
    private static long utf8LengthCapped(String text, long limit) {
        if (text == null) {
            return 0L;
        }
        if (limit < 0) {
            return limit + 1;
        }
        long bytes = 0L;
        int length = text.length();
        for (int i = 0; i < length; i++) {
            char c = text.charAt(i);
            if (c < 0x80) {
                bytes += 1;
            } else if (c < 0x800) {
                bytes += 2;
            } else if (Character.isHighSurrogate(c) && i + 1 < length
                    && Character.isLowSurrogate(text.charAt(i + 1))) {
                bytes += 4;
                i++;
            } else {
                bytes += 3;
            }
            if (bytes > limit) {
                return limit + 1;
            }
        }
        return bytes;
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

    /** Applies one binding's buffered net upserts using the canonical keys already owned by the buffer. */
    static void apply(CdcTargetTransaction target, CdcTransactionBuffer tx,
                      CdcTableBinding binding,
                      Map<List<Object>, Map<String, Object>> entries) throws SQLException {
        if (target == null || entries == null || entries.isEmpty()) {
            return;
        }
        if (tx == null || !tx.tracksBefore()) {
            target.applyUpserts(binding, new ArrayList<>(entries.values()));
            return;
        }
        List<Map<String, Object>> rows = new ArrayList<>(entries.size());
        List<Map<String, Object>> befores = new ArrayList<>(entries.size());
        boolean any = false;
        for (Map.Entry<List<Object>, Map<String, Object>> entry : entries.entrySet()) {
            rows.add(entry.getValue());
            Map<String, Object> before = tx.beforeForKey(binding, entry.getKey());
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

    /** Compatibility path for callers that only have the row list. */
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
