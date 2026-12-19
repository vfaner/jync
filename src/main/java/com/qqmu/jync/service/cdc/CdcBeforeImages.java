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

    public static boolean utf8Exceeds(String json, int maxBytes) {
        return maxBytes > 0 && json != null
                && json.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > maxBytes;
    }

    /** Leaves headroom for the record key and headers when checking the combined value. */
    public static boolean requestExceeds(String value, int maxRequestBytes) {
        if (maxRequestBytes <= 0 || value == null) {
            return false;
        }
        int budget = Math.max(0, maxRequestBytes - 1_024);
        return value.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > budget;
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
