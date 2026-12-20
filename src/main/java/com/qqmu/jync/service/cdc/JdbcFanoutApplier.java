package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntSupplier;

import com.qqmu.jync.service.fanout.CdcBindingResolver;
import com.qqmu.jync.service.fanout.ChangeEvent;
import com.qqmu.jync.service.fanout.EventApplier;
import com.qqmu.jync.service.sync.ColumnCleanser;
import com.qqmu.jync.service.sync.SyncContext;

import lombok.extern.slf4j.Slf4j;

/**
 * One fan-out target's write side: groups a source transaction's row events by table binding,
 * applies upserts before deletes, and commits once against this target's connection.
 *
 * <p>Each target owns its connection and transaction; the capture never writes a target
 * directly. A failure throws out of {@link #applyTransaction}, so the worker stops this
 * target without acknowledging the transaction (at-least-once on retry).
 */
@Slf4j
public final class JdbcFanoutApplier implements EventApplier {

    private final SyncContext targetCtx;
    private final CdcBindingResolver bindings;
    private final CdcWritePlanCache plans;
    private final CdcEventApplier applier;
    private final CdcRuntimeStats stats;
    /** One long-lived connection per worker thread so prepared statements survive commits. */
    private Connection connection;
    private boolean originalAutoCommit = true;
    /** nanoTime of the last commit/open; an idle handle is probed before reuse. */
    private long lastUsedNanos;
    /** Compiled column rules by binding identity; most tables have no rules. */
    private final Map<CdcTableBinding, ColumnCleanser> cleansers = new java.util.HashMap<>();

    public JdbcFanoutApplier(SyncContext targetCtx, CdcRuntimeStats stats,
                             CdcBindingResolver bindings) {
        this(targetCtx, stats, bindings, 0);
    }

    public JdbcFanoutApplier(SyncContext targetCtx, CdcRuntimeStats stats,
                             CdcBindingResolver bindings, int queryTimeoutSeconds) {
        this(targetCtx, stats, bindings, queryTimeoutSeconds, null);
    }

    public JdbcFanoutApplier(SyncContext targetCtx, CdcRuntimeStats stats,
                             CdcBindingResolver bindings, int queryTimeoutSeconds,
                             IntSupplier batchSize) {
        this.targetCtx = targetCtx;
        this.bindings = bindings;
        this.stats = stats;
        // Same knob as the single-target path: a locked target row must fail the transaction
        // instead of parking this target's worker (and its backlog) indefinitely. Table
        // counters are claimed once after commit: every target applies the same transaction.
        this.plans = new CdcWritePlanCache(targetCtx);
        this.applier = new CdcEventApplier(targetCtx, stats, queryTimeoutSeconds,
                this.plans, false, batchSize);
    }

    @Override
    public void applyTransaction(String transactionId, String commitPosition,
                                 List<ChangeEvent> events) throws Exception {
        Map<CdcTableBinding, List<Map<String, Object>>> upserts = new LinkedHashMap<>();
        Map<CdcTableBinding, List<Map<String, Object>>> deletes = new LinkedHashMap<>();
        Map<CdcTableBinding, Boolean> truncates = new LinkedHashMap<>();
        String lastSchema = null;
        String lastTable = null;
        CdcTableBinding lastBinding = null;
        boolean haveLast = false;
        for (ChangeEvent event : events) {
            CdcTableBinding binding;
            if (haveLast && java.util.Objects.equals(lastSchema, event.schema())
                    && java.util.Objects.equals(lastTable, event.table())) {
                binding = lastBinding;
            } else {
                binding = bindings.resolve(event.schema(), event.table());
                lastSchema = event.schema();
                lastTable = event.table();
                lastBinding = binding;
                haveLast = true;
            }
            if (event.operation() == ChangeEvent.ChangeOperation.TRUNCATE) {
                if (binding != null) {
                    truncates.merge(binding, event.truncateRestartIdentity(),
                            Boolean::logicalOr);
                } else {
                    log.debug("Fan-out target skips TRUNCATE for {}.{}: no applicable binding",
                            event.schema(), event.table());
                }
                continue;
            }
            if (binding == null || !binding.isApplicable()) {
                log.debug("Fan-out target skips {}.{}: no applicable binding",
                        event.schema(), event.table());
                continue;
            }
            Map<String, Object> row = event.operation() == ChangeEvent.ChangeOperation.DELETE
                    && event.oldRow() != null ? event.oldRow() : event.row();
            if (row == null) {
                continue;
            }
            // Copy only when the table has column rules: CdcEventApplier cleanses values IN
            // PLACE and RepairingEventApplier replays the same events after a successful
            // repair, so a non-idempotent rule must operate on a private copy. A no-op
            // cleanser leaves the event's own map untouched and avoids per-row copying.
            ColumnCleanser cleanser = cleansers.computeIfAbsent(binding,
                    b -> plans.cleanser(b.getTable()));
            Map<String, Object> target = cleanser.isNoOp() ? row : new LinkedHashMap<>(row);
            if (event.operation() == ChangeEvent.ChangeOperation.DELETE) {
                deletes.computeIfAbsent(binding, b -> new ArrayList<>()).add(target);
            } else {
                upserts.computeIfAbsent(binding, b -> new ArrayList<>()).add(target);
            }
        }
        if (upserts.isEmpty() && deletes.isEmpty() && truncates.isEmpty()) {
            return;
        }
        Connection conn = connection;
        try {
            long now = System.nanoTime();
            if (conn == null || !CdcConnectionLiveness.isUsable(conn, lastUsedNanos, now)) {
                closeConnectionQuietly();
                conn = openConnection();
            }
            for (Map.Entry<CdcTableBinding, Boolean> e : truncates.entrySet()) {
                applier.applyTruncate(conn, e.getKey(), Boolean.TRUE.equals(e.getValue()));
            }
            for (Map.Entry<CdcTableBinding, List<Map<String, Object>>> e : upserts.entrySet()) {
                applier.applyUpserts(conn, e.getKey(), e.getValue());
            }
            for (Map.Entry<CdcTableBinding, List<Map<String, Object>>> e : deletes.entrySet()) {
                applier.applyDeletes(conn, e.getKey(), e.getValue());
            }
            conn.commit();
            lastUsedNanos = System.nanoTime();
            countOnce(transactionId == null ? commitPosition : transactionId, upserts, deletes);
        } catch (SQLException | RuntimeException e) {
            if (conn != null) {
                rollback(conn);
            }
            // A failed connection is suspect: discard it so the retry/replacement worker
            // opens a fresh one rather than reusing a broken auto-commit-false session.
            closeConnectionQuietly();
            throw e;
        }
    }

    private Connection openConnection() throws SQLException {
        Connection opened = targetCtx.getConnectionProvider().open(targetCtx.getTargetConfig());
        boolean original = true;
        try {
            original = opened.getAutoCommit();
            opened.setAutoCommit(false);
        } catch (SQLException | RuntimeException e) {
            try {
                opened.close();
            } catch (SQLException ignored) {
                // Discard the half-configured connection.
            }
            throw e;
        }
        this.originalAutoCommit = original;
        this.connection = opened;
        this.lastUsedNanos = System.nanoTime();
        return opened;
    }

    private void closeConnectionQuietly() {
        Connection current = connection;
        connection = null;
        lastUsedNanos = 0L;
        if (current == null) {
            return;
        }
        applier.closeCachedStatements();
        try {
            if (originalAutoCommit) {
                current.setAutoCommit(true);
            }
        } catch (SQLException ignored) {
            // Broken or already closed; closing below releases it.
        }
        close(current);
    }

    @Override
    public void close() {
        closeConnectionQuietly();
    }

    @Override
    public void applyDdl(ChangeEvent event) {
        // Schema changes are applied by the capture-side structure sync / per-table repair;
        // a target worker must not execute arbitrary source DDL on its own.
        log.debug("Fan-out target received DDL for {}.{}: {}", event.schema(), event.table(),
                event.ddlSql());
    }

    private void countOnce(String transactionId,
                           Map<CdcTableBinding, List<Map<String, Object>>> upserts,
                           Map<CdcTableBinding, List<Map<String, Object>>> deletes) {
        if (stats == null) {
            return;
        }
        for (Map.Entry<CdcTableBinding, List<Map<String, Object>>> e : upserts.entrySet()) {
            if (stats.claimFanoutTableMetric(transactionId, e.getKey().getTable(), true)) {
                stats.addTableUpserts(e.getKey().getTable(), e.getValue().size());
            }
        }
        for (Map.Entry<CdcTableBinding, List<Map<String, Object>>> e : deletes.entrySet()) {
            if (stats.claimFanoutTableMetric(transactionId, e.getKey().getTable(), false)) {
                stats.addTableDeletes(e.getKey().getTable(), e.getValue().size());
            }
        }
    }

    private static void rollback(Connection conn) {
        try {
            conn.rollback();
        } catch (SQLException e) {
            log.debug("Fan-out target rollback failed: {}", e.toString());
        }
    }

    private static void close(Connection conn) {
        try {
            conn.close();
        } catch (SQLException e) {
            log.debug("Fan-out target connection close failed: {}", e.toString());
        }
    }
}
