package com.qqmu.jync.service.cdc;

import java.util.List;

import org.slf4j.Logger;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;

/**
 * Target capabilities that govern whether partial row images (a CDC stream missing
 * unchanged columns) can be applied safely.
 *
 * <p>Only a single direct JDBC target has an update-only statement path that leaves
 * omitted target columns untouched. Fan-out transports, Redis projections and
 * Kafka/RocketMQ targets carry complete-row events: a partial image published there would
 * either overwrite omitted fields with NULL (JSON/event consumers) or break the event
 * contract, so those targets keep the skip-and-count behaviour.
 */
public final class CdcTargetCapabilities {

    private CdcTargetCapabilities() {
    }

    public static boolean supportsPartialUpdates(Project project, SyncConfig config) {
        if (project == null || project.getTargetKindOrDefault() != SyncTargetKind.JDBC) {
            return false;
        }
        if (config == null) {
            return true;
        }
        return isEmpty(config.getFanoutTargetDbIds())
                && isEmpty(config.getFanoutKafkaTargetIds());
    }

    private static boolean isEmpty(List<Long> ids) {
        return ids == null || ids.isEmpty();
    }

    /** Stable "schema.table" or "table" label used by the missing-column counters/logs. */
    static String tableKey(CdcTableBinding binding) {
        if (binding == null) {
            return "(unknown table)";
        }
        return binding.getDatabase() == null || binding.getDatabase().isBlank()
                ? binding.getTable() : binding.getDatabase() + "." + binding.getTable();
    }

    /**
     * Records partial UPDATE rows whose key matched no target row, counts them in the
     * missing-column tally and warns when the per-table throttle allows. Centralized so
     * MySQL, PostgreSQL, LogMiner and SQL Server report the same numbers and wording.
     */
    static void recordMissedPartialUpdates(CdcRuntimeStats stats, CdcTableBinding binding,
                                           int missed, long warnIntervalMs, Logger log) {
        if (missed <= 0) {
            return;
        }
        String tableKey = tableKey(binding);
        CdcRuntimeStats.MissingLobHit hit = stats.recordMissingLob(tableKey, missed,
                warnIntervalMs);
        stats.addSkippedUnsupported(missed);
        if (hit.warnDue()) {
            log.warn("{} partial UPDATE(s) on {} matched no target row and were skipped;"
                    + " run a full sync of the table to catch up.", missed, tableKey);
        }
    }
}
