package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.IntSupplier;

import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.lob.LobBinder;
import com.qqmu.jync.service.lob.LobValue;
import com.qqmu.jync.service.sync.ColumnCleanser;
import com.qqmu.jync.service.sync.EmulatedUpsert;
import com.qqmu.jync.service.sync.JdbcRowMapper;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.util.CollectionUtil;
import com.qqmu.jync.util.JdbcUtil;
import com.qqmu.jync.util.TargetTableVerifier;

import lombok.extern.slf4j.Slf4j;

/**
 * Applies buffered CDC row changes to the target through the same dialect SQL the
 * polling write engine uses (task book B5): idempotent upserts for INSERT/UPDATE
 * after-images, delete-by-PK batches for DELETE events.
 *
 * <p>Idempotency is the whole point — at-least-once delivery replays the overlap window,
 * so a row already present must converge instead of colliding. Targets whose dialect has
 * no single-statement upsert ({@link GenericSqlDialect}), and key-only tables on dialects
 * whose upsert cannot assign a key column (openGauss/GaussDB), get the same
 * update-then-insert emulation the polling engine uses; every other dialect's native upsert
 * is batched.
 *
 * <p>Deliberately transaction-dumb: no setAutoCommit, no commit, no rollback. The
 * consumer owns the transaction so that one XID (binlog transaction boundary) maps to
 * exactly one target commit followed by one position persist — data first, position
 * second, the contract that makes at-least-once replay safe.
 */
@Slf4j
public final class CdcEventApplier {

    private final SyncContext ctx;
    private final CdcRuntimeStats stats;

    /**
     * Bound on how long one apply statement may run, in seconds; {@code <= 0} disables it.
     * Same knob and same semantics as the polling write engine (SyncProperties
     * {@code query-timeout-seconds} via {@link JdbcUtil#applyQueryTimeout}), so a locked
     * target table cannot park the consumer thread — and the whole CDC pipeline behind
     * it — indefinitely.
     */
    private final int queryTimeoutSeconds;

    /**
     * Statements, bind types and column rules this run reuses across transactions; the
     * factory hands over one per run so a burst of transactions builds each statement once.
     */
    private final CdcWritePlanCache plans;
    /** False for fan-out targets: the shared capture stats count a transaction once. */
    private final boolean countTableMetrics;

    /**
     * Read for every JDBC batch, not captured once: the system settings page and the AI
     * assistant update {@code sync.batch-size} while a CDC consumer keeps running.
     */
    private final IntSupplier batchSize;

    /**
     * Heap budget for binary LOBs materialized by {@link LobBinder} on openGauss/GaussDB
     * while they wait in the JDBC batch; {@code <= 0} disables the extra flush. A CDC
     * transaction can carry hundreds of megabytes of spilled LOBs (the row/byte budget
     * counts a spill handle as a few dozen bytes), and each bound row keeps its byte[]
     * alive until {@code executeBatch}. The value mirrors the LOB batch budget's default
     * ({@code sync.lob.batch-max-bytes}); the consumer does not carry SyncProperties here.
     */
    private final long materializedBatchBytes;
    /** Resolved once per applier: the target dialect either needs typed temporal binds or not. */
    private final boolean typedTemporalBinds;

    static final long DEFAULT_MATERIALIZED_BATCH_BYTES = 16L * 1024 * 1024;

    /** Bound on cached statements per kind (upserts/updates/deletes) per applier. */
    private static final int MAX_CACHED_STATEMENTS = 2048;

    /**
     * Run-scoped statements on the applier's current target connection. The sequential
     * scoped path reuses one applier across transactions and the parallel session keeps one
     * applier per worker, so keeping the PreparedStatement avoids a Parse/describe on every
     * flushed group (dominant for small streaming transactions). Keyed by immutable plan
     * identity; a new connection or a schema-error invalidation discards the whole cache.
     */
    private Connection statementConnection;
    private final Map<Object, PreparedStatement> cachedUpserts = new IdentityHashMap<>();
    private final Map<Object, PreparedStatement> cachedUpdates = new IdentityHashMap<>();
    private final Map<Object, PreparedStatement> cachedDeletes = new IdentityHashMap<>();
    private final Map<Object, PreparedStatement> cachedEmulatedInserts = new IdentityHashMap<>();
    private final Map<Object, PreparedStatement> cachedEmulatedUpdates = new IdentityHashMap<>();
    private final Map<Object, PreparedStatement> cachedEmulatedExists = new IdentityHashMap<>();

    /**
     * Returns the cached statement for (connection, plan), preparing it once with the
     * query timeout. Any connection change closes the previous generation first.
     */
    private PreparedStatement cachedStatement(Connection conn, Object plan, String sql,
                                              Map<Object, PreparedStatement> cache)
            throws SQLException {
        if (statementConnection != conn) {
            closeCachedStatements();
            statementConnection = conn;
        }
        PreparedStatement ps = cache.get(plan);
        if (ps != null) {
            try {
                if (!ps.isClosed()) {
                    return ps;
                }
            } catch (SQLException ignored) {
                // Treat an unreadable statement as closed and prepare a fresh one.
            }
            cache.remove(plan);
            closeStatementQuietly(ps);
        }
        if (cache.size() >= MAX_CACHED_STATEMENTS) {
            closeMap(cache);
        }
        ps = conn.prepareStatement(sql);
        try {
            JdbcUtil.applyQueryTimeout(ps, queryTimeoutSeconds);
        } catch (RuntimeException e) {
            closeStatementQuietly(ps);
            throw e;
        }
        cache.put(plan, ps);
        return ps;
    }

    /** Closes every cached statement and forgets the connection generation. */
    void closeCachedStatements() {
        closeMap(cachedUpserts);
        closeMap(cachedUpdates);
        closeMap(cachedDeletes);
        closeMap(cachedEmulatedInserts);
        closeMap(cachedEmulatedUpdates);
        closeMap(cachedEmulatedExists);
        statementConnection = null;
    }

    private static void closeMap(Map<Object, PreparedStatement> cache) {
        for (PreparedStatement ps : cache.values()) {
            closeStatementQuietly(ps);
        }
        cache.clear();
    }

    private static void closeStatementQuietly(PreparedStatement ps) {
        if (ps == null) {
            return;
        }
        try {
            ps.close();
        } catch (SQLException | RuntimeException ignored) {
            // Best effort; the connection is being replaced or torn down anyway.
        }
    }

    /** No-timeout convenience overload; existing call sites keep their behavior. */
    public CdcEventApplier(SyncContext ctx, CdcRuntimeStats stats) {
        this(ctx, stats, 0);
    }

    public CdcEventApplier(SyncContext ctx, CdcRuntimeStats stats, int queryTimeoutSeconds) {
        this(ctx, stats, queryTimeoutSeconds, new CdcWritePlanCache(ctx));
    }

    CdcEventApplier(SyncContext ctx, CdcRuntimeStats stats, int queryTimeoutSeconds,
                    CdcWritePlanCache plans) {
        this(ctx, stats, queryTimeoutSeconds, plans, true);
    }

    CdcEventApplier(SyncContext ctx, CdcRuntimeStats stats, int queryTimeoutSeconds,
                    CdcWritePlanCache plans, boolean countTableMetrics) {
        this(ctx, stats, queryTimeoutSeconds, plans, countTableMetrics, ctx::getBatchSize);
    }

    CdcEventApplier(SyncContext ctx, CdcRuntimeStats stats, int queryTimeoutSeconds,
                    CdcWritePlanCache plans, boolean countTableMetrics,
                    IntSupplier batchSize) {
        this(ctx, stats, queryTimeoutSeconds, plans, countTableMetrics, batchSize,
                DEFAULT_MATERIALIZED_BATCH_BYTES);
    }

    CdcEventApplier(SyncContext ctx, CdcRuntimeStats stats, int queryTimeoutSeconds,
                    CdcWritePlanCache plans, boolean countTableMetrics,
                    IntSupplier batchSize, long materializedBatchBytes) {
        this.ctx = ctx;
        this.stats = stats;
        this.queryTimeoutSeconds = queryTimeoutSeconds;
        this.plans = plans;
        this.countTableMetrics = countTableMetrics;
        this.batchSize = batchSize == null ? ctx::getBatchSize : batchSize;
        this.materializedBatchBytes = materializedBatchBytes;
        this.typedTemporalBinds = ctx.getTargetDialect() != null
                && ctx.getTargetDialect().requiresTypedTemporalBind();
    }

    /** The live batch budget; a non-positive supplier value falls back to the run context. */
    private int currentBatchSize() {
        int value = batchSize.getAsInt();
        return value > 0 ? value : ctx.getBatchSize();
    }

    /**
     * Empties the target table for a source TRUNCATE. Executed inside the consumer's target
     * transaction together with the rows that followed it in the same source transaction.
     * A TRUNCATE refused because other target tables reference it falls back to
     * {@code DELETE FROM}, matching the full-load truncate path.
     */
    public void applyTruncate(Connection targetConn, CdcTableBinding binding,
                              boolean restartIdentity) throws SQLException {
        if (binding == null) {
            return;
        }
        String targetTable = binding.getTargetTable();
        String truncateSql = ctx.getTargetDialect().getTruncateSql(ctx.getTargetSchema(),
                targetTable, restartIdentity);
        try {
            executeTruncateStatement(targetConn, truncateSql);
            log.info("Truncated target table {} for a source CDC TRUNCATE", targetTable);
        } catch (SQLException e) {
            if (isMissingTable(e)) {
                throw targetTableMissing(binding, e);
            }
            if (!truncateRefusedByForeignKey(e)) {
                throw e;
            }
            String deleteSql = "DELETE FROM " + ctx.getTargetDialect()
                    .qualify(ctx.getTargetSchema(), targetTable);
            log.warn("TRUNCATE failed for target table {} ({}); falling back to DELETE",
                    targetTable, e.getMessage());
            try {
                executeTruncateStatement(targetConn, deleteSql);
                log.info("Deleted all rows from target table {} for a source CDC TRUNCATE",
                        targetTable);
            } catch (SQLException fallback) {
                if (isMissingTable(fallback)) {
                    throw targetTableMissing(binding, fallback);
                }
                fallback.addSuppressed(e);
                throw fallback;
            }
        }
    }

    /** Whether TRUNCATE was refused because another table references this one. */
    private static boolean truncateRefusedByForeignKey(SQLException failure) {
        for (SQLException e = failure; e != null;
             e = e.getNextException() == e ? null : e.getNextException()) {
            String message = e.getMessage() == null ? ""
                    : e.getMessage().toLowerCase(java.util.Locale.ROOT);
            if (e.getErrorCode() == 1701 || e.getErrorCode() == 4712
                    || message.contains("foreign key")
                    || message.contains("ora-02266")
                    || message.contains("referenced by")
                    || message.contains("referencing")
                    || message.contains("references")) {
                return true;
            }
        }
        return false;
    }

    private void executeTruncateStatement(Connection targetConn, String sql)
            throws SQLException {
        try (Statement statement = targetConn.createStatement()) {
            JdbcUtil.applyQueryTimeout(statement, queryTimeoutSeconds);
            statement.execute(sql);
        }
    }

    public void applyUpserts(Connection targetConn, CdcTableBinding binding,
                             List<Map<String, Object>> rows) throws SQLException {
        applyUpserts(targetConn, binding, rows, false);
    }

    /**
     * @param rowsCleansed the caller already ran the table's column rules on these rows;
     *                     used by the parallel apply path when a rolled-back attempt is
     *                     retried with the same row maps (a non-idempotent rule such as
     *                     HASH_SHA256 must run exactly once).
     */
    void applyUpserts(Connection targetConn, CdcTableBinding binding,
                              List<Map<String, Object>> rows, boolean rowsCleansed)
            throws SQLException {
        if (rows.isEmpty()) {
            return;
        }
        if (!rowsCleansed) {
            cleanse(binding, rows);
        }
        List<String> columns = projectColumns(targetConn, binding);
        CdcWritePlanCache.UpsertPlan plan = plans.upsertPlan(binding, columns, targetConn);
        long started = System.nanoTime();
        try {
            write(targetConn, plan, rows);
        } catch (SQLException e) {
            closeCachedStatements();
            // A dropped target table is not a transient disconnect: reconnecting replays the
            // same transaction against the same absent table forever. Name it so the
            // consumer can recreate that one table and replay from the same position.
            if (isMissingTable(e)) {
                throw targetTableMissing(binding, e);
            }
            if (isGeneratedColumnError(e)) {
                // The target grew a generated/computed column after this plan was built
                // (or the first catalog read failed). Drop the cached write list and let
                // the replay rebuild it with the column omitted.
                plans.invalidateAll();
                stats.invalidateTargetColumns();
                stats.addSchemaMismatch();
                log.warn("Target {} rejected a write because of a generated column; the"
                                + " write plan is reloaded and the transaction replayed: {}",
                        binding.getTargetTable(), e.getMessage());
                throw new SQLException("cdc schema mismatch: target generated column: "
                        + e.getMessage(), e);
            }
            if (!isMissingColumn(e)) {
                throw e;
            }
            // The target lacks a column the source has, so the two have drifted: a DDL ran
            // after this consumer started, or somebody changed the target by hand. Turning
            // the projection on makes the replayed transaction drop the missing column
            // instead of failing again — the other columns still converge through the
            // idempotent upsert, and the omission stays visible on the panel.
            stats.forceProjection();
            stats.invalidateTargetColumns();
            stats.addSchemaMismatch();
            log.warn("Target {} is missing a column the source has; the transaction is replayed"
                    + " with that column projected away: {}",
                    binding.getTargetTable(), e.getMessage());
            // The sentinel prefix lets the consumer recognise this as a recoverable schema
            // mismatch: the transaction is replayed (the position does not move), and the
            // projection above makes the replay succeed.
            throw new SQLException("cdc schema mismatch: " + e.getMessage(), e);
        } catch (RuntimeException e) {
            // A renderer/binder/driver RuntimeException can leave addBatch entries on the
            // cached PreparedStatement; close/clear the cache so the next transaction on this
            // connection cannot execute the failed transaction's stale rows.
            closeCachedStatements();
            throw e;
        } finally {
            long elapsed = System.nanoTime() - started;
            stats.recordApplyBatch(elapsed, rows.size());
            if (countTableMetrics) {
                stats.recordTableApply(binding.getTable(), elapsed, rows.size());
            }
        }
        if (countTableMetrics) {
            // Per-table accumulation also feeds the global rows-applied total.
            stats.addTableUpserts(binding.getTable(), rows.size());
        }
    }

    /**
     * Applies rows whose unchanged TOASTed columns the source stream could not reproduce:
     * an UPDATE touching only the columns the row carries, so the target keeps its current
     * value for every omitted column. A row the target does not have cannot be inserted
     * without those values, so it is counted as missed and the caller reports it as a
     * missing-LOB skip (the table needs a reload).
     *
     * @return rows that matched no target row
     */
    public int applyPartialUpdates(Connection targetConn, CdcTableBinding binding,
                                   List<Map<String, Object>> rows) throws SQLException {
        if (rows.isEmpty()) {
            return 0;
        }
        cleanse(binding, rows);
        List<String> pkColumns = List.copyOf(binding.pkNames());
        if (pkColumns.isEmpty()) {
            return rows.size();   // unreachable in CDC: a keyless table has no update target
        }
        List<String> targetColumns = projectColumns(targetConn, binding);
        // Reused for bind types and A-compatibility blob columns; the UPDATE statements are
        // built per distinct column set below (there are at most a handful per transaction).
        CdcWritePlanCache.UpsertPlan base = plans.upsertPlan(binding, targetColumns, targetConn);
        // base.columns is the WRITABLE projection: target generated/computed columns are
        // already omitted there. Building the UPDATE from targetColumns would name them and
        // fail with the very error the filter exists to avoid.
        List<String> writableColumns = base.columns;
        Map<List<String>, List<Map<String, Object>>> groups = new LinkedHashMap<>();
        int[] columnIndexes = base.columnIndexes;
        for (Map<String, Object> row : rows) {
            List<String> present = new ArrayList<>(writableColumns.size());
            if (columnIndexes != null && row instanceof CompactRow compact
                    && (compact.schema == base.rowSchema
                            || compact.schema.sameColumns(base.rowSchema))) {
                for (int i = 0; i < columnIndexes.length; i++) {
                    if (compact.values[columnIndexes[i]] != CompactRow.ABSENT) {
                        present.add(writableColumns.get(i));
                    }
                }
            } else {
                for (String column : writableColumns) {
                    if (row.containsKey(column)) {
                        present.add(column);
                    }
                }
            }
            groups.computeIfAbsent(present, k -> new ArrayList<>()).add(row);
        }
        int missed = 0;
        long started = System.nanoTime();
        String existsSql = ctx.getTargetDialect().getSelectByPkSql(ctx.getTargetSchema(),
                binding.getTargetTable(), pkColumns);
        // Prepared lazily: most partial UPDATE batches report a positive row count for
        // every row, so the existence probe is never executed and preparing it up front
        // was an extra parse round trip on every transaction.
        try (LazyExists exists = new LazyExists(targetConn, existsSql)) {
            for (Map.Entry<List<String>, List<Map<String, Object>>> group : groups.entrySet()) {
                List<String> present = group.getKey();
                CdcWritePlanCache.UpdatePlan update =
                        plans.updatePlan(binding, present, pkColumns, base.types,
                                base.blobColumns);
                if (update == null) {
                    continue;   // only key columns survived: the UPDATE changed nothing usable
                }
                PreparedStatement ps = cachedStatement(targetConn, update, update.sql,
                        cachedUpdates);
                missed += applyPartialGroup(ps, exists, group.getValue(), pkColumns, base,
                        update);
            }
        } catch (SQLException e) {
            closeCachedStatements();
            if (isMissingTable(e)) {
                throw targetTableMissing(binding, e);
            }
            if (isGeneratedColumnError(e)) {
                plans.invalidateAll();
                stats.invalidateTargetColumns();
                stats.addSchemaMismatch();
                log.warn("Target {} rejected a partial update because of a generated column;"
                                + " the write plan is reloaded and the transaction replayed: {}",
                        binding.getTargetTable(), e.getMessage());
                throw new SQLException("cdc schema mismatch: target generated column: "
                        + e.getMessage(), e);
            }
            if (!isMissingColumn(e)) {
                throw e;
            }
            stats.forceProjection();
            stats.invalidateTargetColumns();
            stats.addSchemaMismatch();
            log.warn("Target {} is missing a column the source has; the transaction is replayed"
                    + " with that column projected away: {}",
                    binding.getTargetTable(), e.getMessage());
            throw new SQLException("cdc schema mismatch: " + e.getMessage(), e);
        } catch (RuntimeException e) {
            closeCachedStatements();
            throw e;
        } finally {
            long elapsed = System.nanoTime() - started;
            stats.recordApplyBatch(elapsed, rows.size());
            if (countTableMetrics) {
                stats.recordTableApply(binding.getTable(), elapsed, rows.size());
            }
        }
        if (countTableMetrics) {
            stats.addTableUpserts(binding.getTable(), rows.size() - missed);
        }
        return missed;
    }

    /**
     * Applies one column-set group of partial updates. A single row keeps the historical
     * executeUpdate path; a batch of rows uses addBatch/executeBatch in bounded chunks so a
     * large transaction does not pay one network round trip per row. LOB trackers stay
     * alive until the batch executes, then are released before any missing-row check.
     */
    private void bindPartialRow(PreparedStatement ps, Map<String, Object> row,
                                CdcWritePlanCache.UpdatePlan update,
                                CdcWritePlanCache.UpsertPlan base,
                                LobBinder.Tracker lobTracker) throws SQLException {
        if (update.bindIndexes != null && row instanceof CompactRow compact
                && (compact.schema == update.rowSchema
                        || compact.schema.sameColumns(update.rowSchema))) {
            int[] indexes = update.bindIndexes;
            for (int i = 0; i < indexes.length; i++) {
                JdbcRowMapper.bindCell(ps, i + 1, compact.valueAt(indexes[i]),
                        update.bindTypes[i], typedTemporalBinds, ctx.getTargetDialect(),
                        lobTracker, update.blobTargets[i]);
            }
            return;
        }
        JdbcRowMapper.bind(ps, row, update.bindOrder, base.types,
                ctx.getTargetDialect(), lobTracker, base.blobColumns);
    }

    private int applyPartialGroup(PreparedStatement ps, LazyExists exists,
                                  List<Map<String, Object>> rows, List<String> pkColumns,
                                  CdcWritePlanCache.UpsertPlan base,
                                  CdcWritePlanCache.UpdatePlan update)
            throws SQLException {
        if (rows.size() == 1) {
            Map<String, Object> row = rows.get(0);
            LobBinder.Tracker lobTracker = LobBinder.newTracker();
            try {
                bindPartialRow(ps, row, update, base, lobTracker);
                int updated;
                try {
                    updated = ps.executeUpdate();
                } catch (SQLException e) {
                    if (com.qqmu.jync.service.sync.DataSyncService.isPacketTooLarge(e)) {
                        throw packetTooLarge(e);
                    }
                    throw e;
                }
                if (updated == 0
                        && !rowExists(exists.get(), row, pkColumns, base)) {
                    return 1;
                }
                return 0;
            } finally {
                lobTracker.releaseAll();
            }
        }
        int batchLimit = Math.max(1, currentBatchSize());
        int missed = 0;
        List<Map<String, Object>> batch = new ArrayList<>(Math.min(batchLimit, rows.size()));
        List<LobBinder.Tracker> trackers = new ArrayList<>(Math.min(batchLimit, rows.size()));
        try {
            for (Map<String, Object> row : rows) {
                LobBinder.Tracker lobTracker = LobBinder.newTracker();
                try {
                    bindPartialRow(ps, row, update, base, lobTracker);
                    ps.addBatch();
                } catch (SQLException | RuntimeException e) {
                    lobTracker.releaseAll();
                    throw e;
                }
                batch.add(row);
                trackers.add(lobTracker);
                if (batch.size() >= batchLimit) {
                    missed += flushPartialBatch(ps, exists, batch, trackers, pkColumns, base,
                            update);
                    batch.clear();
                    trackers.clear();
                }
            }
            if (!batch.isEmpty()) {
                missed += flushPartialBatch(ps, exists, batch, trackers, pkColumns, base,
                        update);
                batch.clear();
                trackers.clear();
            }
            return missed;
        } finally {
            for (LobBinder.Tracker tracker : trackers) {
                tracker.releaseAll();
            }
        }
    }

    private int flushPartialBatch(PreparedStatement ps, LazyExists exists,
                                  List<Map<String, Object>> batch,
                                  List<LobBinder.Tracker> trackers, List<String> pkColumns,
                                  CdcWritePlanCache.UpsertPlan base,
                                  CdcWritePlanCache.UpdatePlan update)
            throws SQLException {
        int[] counts;
        try {
            try {
                counts = ps.executeBatch();
            } catch (java.sql.BatchUpdateException e) {
                SQLException cause = e.getNextException();
                if (cause == null && e.getCause() instanceof SQLException se) {
                    cause = se;
                }
                if (cause != null) {
                    throw new SQLException(cause.getMessage(), cause.getSQLState(),
                            cause.getErrorCode(), cause);
                }
                throw e;
            }
        } catch (SQLException e) {
            if (com.qqmu.jync.service.sync.DataSyncService.isPacketTooLarge(e)) {
                try {
                    ps.clearBatch();
                } catch (SQLException ignored) {
                    // Broken connection fails again on the rebind below.
                }
                if (batch.size() <= 1) {
                    throw packetTooLarge(e);
                }
                // Free the original batch's temporary LOBs before rebinding halves.
                for (LobBinder.Tracker tracker : trackers) {
                    tracker.releaseAll();
                }
                int mid = batch.size() / 2;
                return applyPartialGroup(ps, exists, batch.subList(0, mid), pkColumns, base,
                        update)
                        + applyPartialGroup(ps, exists, batch.subList(mid, batch.size()),
                                pkColumns, base, update);
            }
            throw e;
        } finally {
            for (LobBinder.Tracker tracker : trackers) {
                tracker.releaseAll();
            }
        }
        int missed = 0;
        for (int i = 0; i < counts.length; i++) {
            int count = counts[i];
            if (count == Statement.EXECUTE_FAILED) {
                // Some drivers report per-command failure in the count array instead of
                // throwing; advancing the position here would silently drop this row.
                throw new SQLException("CDC partial update batch command failed for target"
                        + " table " + base.targetTable);
            }
            if ((count == 0 || count == Statement.SUCCESS_NO_INFO)
                    && !rowExists(exists.get(), batch.get(i), pkColumns, base)) {
                // 0 is ambiguous (MySQL reports changed rows); only a missing key counts as
                // a partial update the target could not reach. SUCCESS_NO_INFO drivers do
                // not report per-row counts, so verify only those rows explicitly.
                missed++;
            }
        }
        return missed;
    }

    /**
     * Lazily prepares the existence probe used when a partial UPDATE's JDBC count is
     * ambiguous. Closed with the surrounding apply call; a null SQL keeps the probe absent.
     */
    private final class LazyExists implements AutoCloseable {
        private final Connection connection;
        private final String sql;
        private PreparedStatement statement;
        private boolean attempted;

        LazyExists(Connection connection, String sql) {
            this.connection = connection;
            this.sql = sql;
        }

        PreparedStatement get() throws SQLException {
            if (!attempted) {
                attempted = true;
                if (sql != null) {
                    statement = connection.prepareStatement(sql);
                    JdbcUtil.applyQueryTimeout(statement, queryTimeoutSeconds);
                }
            }
            return statement;
        }

        @Override
        public void close() throws SQLException {
            if (statement != null) {
                statement.close();
            }
        }
    }

    /** Whether the target still holds this row; only consulted when an UPDATE matched none. */
    private boolean rowExists(PreparedStatement exists, Map<String, Object> row,
                              List<String> pkColumns, CdcWritePlanCache.UpsertPlan plan)
            throws SQLException {
        if (exists == null) {
            return false;
        }
        LobBinder.Tracker tracker = LobBinder.newTracker();
        try {
            JdbcRowMapper.bind(exists, row, pkColumns, plan.types, ctx.getTargetDialect(),
                    tracker, plan.blobColumns);
            try (ResultSet rs = exists.executeQuery()) {
                return rs.next();
            }
        } finally {
            tracker.releaseAll();
        }
    }

    /** The actual write, shared by the first attempt and the projected replay. */
    private void write(Connection targetConn, CdcWritePlanCache.UpsertPlan plan,
                       List<Map<String, Object>> rows) throws SQLException {
        // SQL Server identity columns: the full load arms IDENTITY_INSERT around its write;
        // CDC did not, so the baseline created IDENTITY(1,1) and the first streamed insert
        // of the explicit key failed with error 544. Arm it for this plan and always turn it
        // off again — the setting is session-scoped, not transaction-scoped.
        String identityOn = plan.identityInsert
                ? ctx.getTargetDialect().getSetIdentityInsertSql(ctx.getTargetSchema(),
                        plan.targetTable, true)
                : null;
        String identityOff = plan.identityInsert
                ? ctx.getTargetDialect().getSetIdentityInsertSql(ctx.getTargetSchema(),
                        plan.targetTable, false)
                : null;
        if (identityOn != null) {
            executeIdentityStatement(targetConn, identityOn);
        }
        try {
            // Same dispatch as the polling engine: emulate only when there is a key to
            // update by; a keyless binding (unreachable in CDC — the handler gates on
            // isApplicable) degrades to the plain-INSERT branch rather than an update with
            // an empty WHERE.
            if (plan.emulated) {
                applyEmulatedUpserts(targetConn, plan, rows);
            } else {
                applyNativeUpserts(targetConn, plan, rows);
            }
        } finally {
            if (identityOff != null) {
                try {
                    executeIdentityStatement(targetConn, identityOff);
                } catch (SQLException e) {
                    // The connection is usually broken here; the failure will surface on
                    // the next statement. Leaving it ON only blocks a different table's ON
                    // (error 8107) on the same session.
                    log.warn("Could not turn IDENTITY_INSERT off for {}: {}",
                            plan.targetTable, e.getMessage());
                }
            }
        }
    }

    private void executeIdentityStatement(Connection targetConn, String sql)
            throws SQLException {
        try (Statement statement = targetConn.createStatement()) {
            JdbcUtil.applyQueryTimeout(statement, queryTimeoutSeconds);
            statement.execute(sql);
        }
    }

    /**
     * Whether the database rejected the write because a column does not exist.
     *
     * <p>MySQL reports 1054 / SQLSTATE 42S22, PostgreSQL 42703, SQL Server 207, Oracle 904;
     * the wording check covers the drivers that drop the vendor code. Only a genuinely
     * missing column may be projected away — anything else stays a hard failure.
     */
    static boolean isMissingColumn(SQLException failure) {
        for (SQLException current = failure; current != null;
                current = current.getNextException() == current
                        ? null : current.getNextException()) {
            String state = current.getSQLState();
            int code = current.getErrorCode();
            if ("42S22".equals(state) || "42122".equals(state)
                    || code == 1054 || code == 207 || code == 904 || code == 42703) {
                return true;
            }
            String message = current.getMessage();
            if (message != null && message.toLowerCase(Locale.ROOT).contains("unknown column")) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the write named a generated/computed column. Every product reports this with
     * its own code: PostgreSQL 428C9 ("cannot insert a non-DEFAULT value"), MySQL 3105,
     * SQL Server 271, Oracle ORA-54013. Recognizing it lets the applier drop the cached
     * write plan and replay with the column omitted instead of striking out.
     */
    static boolean isGeneratedColumnError(SQLException failure) {
        for (SQLException current = failure; current != null;
                current = current.getNextException() == current
                        ? null : current.getNextException()) {
            if ("428C9".equals(current.getSQLState())
                    || current.getErrorCode() == 3105
                    || current.getErrorCode() == 54013) {
                return true;
            }
            // SQL Server 271 is matched by message, not by code alone: Oracle ORA-00271
            // ("some files need media recovery") uses the same number.
            String message = current.getMessage();
            if (message != null) {
                String lower = message.toLowerCase(Locale.ROOT);
                if (lower.contains("generated column") || lower.contains("virtual column")
                        || lower.contains("non-default value")
                        || lower.contains("computed column")) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Whether the database rejected the write because the target table does not exist.
     *
     * <p>Same detection model as the ETL loader's table probe ({@code EtlSqlSupport}), so a
     * dropped table is recognised on every target family the loader can create one for:
     * SQLSTATE first (Oracle and DM keep 42000 for everything and distinguish by vendor
     * code), then the vendor codes, then the wording the analytic engines and HANA use.
     * Only a genuinely absent table may be handed to the repair path — a permission error,
     * a lock timeout or a missing database (MySQL 1049, SQL Server 4060) stays a hard
     * failure, because creating a table there would either be rejected or create it in the
     * wrong place.
     */
    static boolean isMissingTable(SQLException failure) {
        // One detection model for the whole product: the ETL loader's probe knows every
        // family the repair path can create a table for, TDengine's vendor code included.
        return com.qqmu.jync.service.etl.EtlSqlSupport.isMissingTable(failure);
    }

    /**
     * Source columns the target actually has.
     *
     * <p>A skipped DDL leaves the source one or more columns ahead of the target. Writing the
     * source layout verbatim then fails the whole transaction with {@code Unknown column},
     * the position never advances and the stream parks in ERROR after replaying the same
     * transaction forever. Projecting away only the columns the target lacks keeps the stream
     * moving (the other columns still converge through the idempotent upsert) until an
     * operator aligns the target; the skipped DDL stays in the change log and the omission is
     * counted on the panel, so the temporary gap is never silent.
     *
     * <p>The projection is applied to the SQL column list only — never to the row maps, which
     * are replayed under at-least-once, and never to the binding, whose layout signature is
     * persisted with the position.
     */
    private List<String> projectColumns(Connection targetConn, CdcTableBinding binding) {
        List<String> columns = binding.columnNames();
        // Without a DDL in this stream the target layout equals the source one, so reading
        // the target dictionary on every transaction would be pure overhead. The projection
        // only runs when a DDL was skipped, or when a write proved the two have drifted.
        if (!stats.projectionRequired()) {
            return columns;
        }
        // Dictionary lookups need the target's catalog/schema convention. Without a target
        // type (hand-built contexts in unit tests) keep the source layout untouched.
        if (ctx.getTargetType() == null) {
            return columns;
        }
        // The connection id is part of the key: every fan-out target has its own
        // SyncContext (same schema/type) but a different target table layout, and one
        // target's missing column must never be projected away on a healthy one.
        String cacheKey = (ctx.getTargetConfig() == null ? ""
                        : String.valueOf(ctx.getTargetConfig().getId()))
                + "|" + ctx.getTargetSchema() + "|" + binding.getTargetTable()
                + "|" + ctx.getTargetType();
        Map<String, String> targetNames = stats.cachedTargetColumns(cacheKey);
        if (targetNames == null) {
            try {
                targetNames = TargetTableVerifier.columnNamesByUpperName(targetConn,
                        ctx.getTargetSchema(), binding.getTargetTable(), ctx.getTargetType(),
                        ctx.targetPreservesIdentifierCase(binding.getTargetTable()));
            } catch (SQLException | RuntimeException e) {
                // Metadata must never stop the stream: a target we cannot inspect writes
                // exactly as before and lets the database decide.
                log.debug("Cannot read the columns of target {}; keeping the source layout: {}",
                        binding.getTargetTable(), e.toString());
                return columns;
            }
            if (targetNames == null || targetNames.isEmpty()) {
                return columns;
            }
            // The target's shape rarely changes on its own, so the answer is kept for a
            // while instead of being read again on every transaction.
            stats.cacheTargetColumns(cacheKey, targetNames);
        }
        List<String> kept = new ArrayList<>();
        List<String> pruned = new ArrayList<>();
        for (String column : columns) {
            if (targetNames.containsKey(column.toUpperCase(Locale.ROOT))) {
                kept.add(column);
            } else {
                pruned.add(column);
            }
        }
        if (pruned.isEmpty()) {
            return columns;
        }
        // A missing primary key cannot be projected away: neither the upsert's key nor
        // delete-by-PK would identify a row. Leave the layout alone so the database rejects
        // the write, the position stays put and the transaction replays.
        for (String pk : binding.pkNames()) {
            if (CollectionUtil.containsIgnoreCase(pruned, pk)) {
                log.warn("Target {} is missing primary key column {}; not projecting columns"
                        + " — the write will fail and replay until the target is aligned",
                        binding.getTargetTable(), pk);
                return columns;
            }
        }
        // The gap is recorded under the SOURCE table: a replay reads the source and lets the
        // project's own table mapping resolve the target name.
        stats.recordPrunedGap(binding.getTable(), pruned);
        if (stats.recordPrunedColumns(pruned.size())) {
            // Name the exact schema and table: "the target" is ambiguous when source and
            // target live in different databases, and the operator has to know which one
            // to alter before the missing values can be replayed.
            log.warn("CDC writes only the columns the target has: {} are missing on target {}.{}"
                    + " and their values are NOT replicated. Align that exact schema (see the"
                    + " skipped DDL in the change log) — the next transaction then picks them up."
                    + " Columns the target has: {}",
                    pruned, targetSchemaName(), binding.getTargetTable(),
                    presentColumns(targetNames));
        }
        return kept;
    }

    /** The schema the target connection actually resolves to. */
    private String targetSchemaName() {
        String schema = ctx.getTargetSchema();
        if (schema != null && !schema.isBlank()) {
            return schema;
        }
        return ctx.getTargetConfig() == null ? "?" : ctx.getTargetConfig().getDatabaseName();
    }

    /** The target's column names, sorted and capped so the log line stays readable. */
    private static List<String> presentColumns(Map<String, String> targetNames) {
        List<String> present = new ArrayList<>(new TreeSet<>(targetNames.keySet()));
        return present.size() > 40 ? present.subList(0, 40) : present;
    }

    private void bindDeleteRow(PreparedStatement ps, Map<String, Object> row,
                               CdcWritePlanCache.DeletePlan plan) throws SQLException {
        if (row instanceof CompactRow compact) {
            int[] indexes = null;
            if (plan.keyBindIndexes != null
                    && (compact.schema == plan.keyRowSchema
                            || compact.schema.sameColumns(plan.keyRowSchema))) {
                indexes = plan.keyBindIndexes;
            } else if (plan.bindIndexes != null
                    && (compact.schema == plan.rowSchema
                            || compact.schema.sameColumns(plan.rowSchema))) {
                indexes = plan.bindIndexes;
            }
            if (indexes != null) {
                for (int i = 0; i < indexes.length; i++) {
                    JdbcRowMapper.bindCell(ps, i + 1, compact.valueAt(indexes[i]),
                            plan.bindTypes[i], typedTemporalBinds, ctx.getTargetDialect(),
                            null, plan.blobTargets[i]);
                }
                return;
            }
        }
        JdbcRowMapper.bind(ps, row, plan.pkColumns, plan.types, ctx.getTargetDialect(),
                null, plan.blobColumns);
    }

    public void applyDeletes(Connection targetConn, CdcTableBinding binding,
                             List<Map<String, Object>> rows) throws SQLException {
        applyDeletes(targetConn, binding, rows, false);
    }

    void applyDeletes(Connection targetConn, CdcTableBinding binding,
                              List<Map<String, Object>> rows, boolean rowsCleansed)
            throws SQLException {
        if (rows.isEmpty()) {
            return;
        }
        // A cleansed primary key must be transformed the same way the upsert was, or the
        // delete would look for a row the target does not hold.
        if (!rowsCleansed) {
            cleanse(binding, rows);
        }
        CdcWritePlanCache.DeletePlan plan = plans.deletePlan(binding, targetConn);
        long started = System.nanoTime();
        int batchLimit = Math.max(1, currentBatchSize());
        try {
            PreparedStatement ps = cachedStatement(targetConn, plan, plan.sql, cachedDeletes);
            List<Map<String, Object>> batchRows =
                    new ArrayList<>(Math.min(batchLimit, rows.size()));
            for (Map<String, Object> row : rows) {
                bindDeleteRow(ps, row, plan);
                ps.addBatch();
                batchRows.add(row);
                if (batchRows.size() >= batchLimit) {
                    executeDeleteBatch(ps, plan, batchRows);
                    batchRows.clear();
                }
            }
            if (!batchRows.isEmpty()) {
                executeDeleteBatch(ps, plan, batchRows);
            }
        } catch (SQLException e) {
            closeCachedStatements();
            // Delete-only traffic must reach the same verdict as an upsert; otherwise a
            // dropped table stays invisible until an insert happens to arrive.
            if (isMissingTable(e)) {
                throw targetTableMissing(binding, e);
            }
            throw e;
        } catch (RuntimeException e) {
            closeCachedStatements();
            throw e;
        } finally {
            long elapsed = System.nanoTime() - started;
            stats.recordApplyBatch(elapsed, rows.size());
            if (countTableMetrics) {
                stats.recordTableApply(binding.getTable(), elapsed, rows.size());
            }
        }
        if (countTableMetrics) {
            stats.addTableDeletes(binding.getTable(), rows.size());
        }
    }

    private void executeDeleteBatch(PreparedStatement ps, CdcWritePlanCache.DeletePlan plan,
                                    List<Map<String, Object>> batch) throws SQLException {
        try {
            int[] counts = ps.executeBatch();
            if (containsExecuteFailed(counts)) {
                throw new SQLException("CDC delete batch command failed for target table "
                        + plan.targetTable);
            }
        } catch (SQLException e) {
            if (!com.qqmu.jync.service.sync.DataSyncService.isPacketTooLarge(e)) {
                throw e;
            }
            try {
                ps.clearBatch();
            } catch (SQLException ignored) {
                // A closed/broken connection fails again on the rebind below.
            }
            if (batch.size() <= 1) {
                throw packetTooLarge(e);
            }
            int mid = batch.size() / 2;
            rebindAndExecuteDeletes(ps, plan, batch.subList(0, mid));
            rebindAndExecuteDeletes(ps, plan, batch.subList(mid, batch.size()));
        }
    }

    private static boolean containsExecuteFailed(int[] counts) {
        if (counts == null) {
            return false;
        }
        for (int count : counts) {
            if (count == Statement.EXECUTE_FAILED) {
                return true;
            }
        }
        return false;
    }

    private void rebindAndExecuteDeletes(PreparedStatement ps,
                                         CdcWritePlanCache.DeletePlan plan,
                                         List<Map<String, Object>> rows) throws SQLException {
        for (Map<String, Object> row : rows) {
            bindDeleteRow(ps, row, plan);
            ps.addBatch();
        }
        executeDeleteBatch(ps, plan, rows);
    }

    /** Names the absent target table for the classifier and the targeted repair. */
    private CdcTargetTableMissingException targetTableMissing(CdcTableBinding binding,
                                                              SQLException cause) {
        return new CdcTargetTableMissingException(binding.getTable(), binding.getTargetTable(),
                ctx.getTargetSchema(), cause);
    }

    /**
     * Applies the project's column rules to the buffered rows in place.
     *
     * <p>In-place is safe under at-least-once because every consumer drops its buffer when
     * an apply fails and replays the transaction by re-reading the source stream, so the
     * same row map is never cleansed twice. A future retry path that re-applies the SAME
     * list must copy first: non-idempotent rules such as STRIP_PREFIX would otherwise run
     * twice on values that are already clean.
     */
    private void cleanse(CdcTableBinding binding, List<Map<String, Object>> rows) {
        ColumnCleanser cleanser = plans.cleanser(binding.getTable());
        if (cleanser.isNoOp()) {
            return;
        }
        for (Map<String, Object> row : rows) {
            cleanser.apply(row);
        }
    }

    /** Runs the table's column rules once for a caller that retries rows on another try. */
    void cleanseRows(CdcTableBinding binding, List<Map<String, Object>> rows) {
        cleanse(binding, rows);
    }

    /**
     * Binds one row against a cached plan. CompactRow rows matching the binding schema use
     * the plan's precomputed array positions and JDBC types (no per-cell name/type map
     * lookups); every other row shape keeps the generic name-keyed binder.
     */
    private void bindUpsertRow(PreparedStatement ps, Map<String, Object> row,
                               CdcWritePlanCache.UpsertPlan plan,
                               LobBinder.Tracker lobTracker) throws SQLException {
        if (plan.bindIndexes != null && row instanceof CompactRow compact
                && (compact.schema == plan.rowSchema
                        || compact.schema.sameColumns(plan.rowSchema))) {
            int[] indexes = plan.bindIndexes;
            for (int i = 0; i < indexes.length; i++) {
                JdbcRowMapper.bindCell(ps, i + 1, compact.valueAt(indexes[i]),
                        plan.bindTypes[i], typedTemporalBinds, ctx.getTargetDialect(),
                        lobTracker, plan.blobTargets[i]);
            }
            return;
        }
        JdbcRowMapper.bind(ps, row, plan.bindOrder, plan.types,
                ctx.getTargetDialect(), lobTracker, plan.blobColumns);
    }

    /** The normal path: one idempotent statement per row, executed in JDBC batches. */
    private void applyNativeUpserts(Connection targetConn, CdcWritePlanCache.UpsertPlan plan,
                                    List<Map<String, Object>> rows) throws SQLException {
        // Temporary LOBs live until the batch is executed; they are freed right after.
        LobBinder.Tracker lobTracker = LobBinder.newTracker();
        boolean materializesBinary = ctx.getTargetDialect() != null
                && ctx.getTargetDialect().bindsBinaryLobAsBytes();
        // Bytes of materialized binary LOBs currently sitting in the JDBC batch.
        long pendingLobBytes = 0L;
        int batchLimit = Math.max(1, currentBatchSize());
        PreparedStatement ps = cachedStatement(targetConn, plan, plan.sql, cachedUpserts);
        try {
            List<Map<String, Object>> batchRows =
                    new ArrayList<>(Math.min(batchLimit, rows.size()));
            for (int i = 0; i < rows.size(); i++) {
                Map<String, Object> row = rows.get(i);
                long rowLobBytes = materializesBinary ? materializedBinaryBytes(row) : 0L;
                if (!batchRows.isEmpty() && materializedBatchBytes > 0
                        && pendingLobBytes + rowLobBytes > materializedBatchBytes) {
                    // Draining by size only, order preserved: the transaction still commits
                    // once; only the number of executeBatch calls grows.
                    executeUpsertBatch(ps, plan, batchRows, lobTracker);
                    lobTracker.releaseAll();
                    batchRows.clear();
                    pendingLobBytes = 0L;
                }
                bindUpsertRow(ps, row, plan, lobTracker);
                ps.addBatch();
                batchRows.add(row);
                pendingLobBytes += rowLobBytes;
                if (batchRows.size() >= batchLimit) {
                    executeUpsertBatch(ps, plan, batchRows, lobTracker);
                    lobTracker.releaseAll();
                    batchRows.clear();
                    pendingLobBytes = 0L;
                }
            }
            if (!batchRows.isEmpty()) {
                executeUpsertBatch(ps, plan, batchRows, lobTracker);
            }
        } finally {
            lobTracker.releaseAll();
        }
    }

    /**
     * Executes the JDBC batch already bound into {@code ps}; if MySQL rejects it with
     * max_allowed_packet (1153), clears the batch and re-executes the same rows in halves
     * inside the caller's transaction (upserts/deletes are idempotent). A single row that
     * still does not fit raises an actionable TRANSACTION_TOO_LARGE error instead of
     * reconnecting and replaying the identical oversized batch forever.
     */
    private void executeUpsertBatch(PreparedStatement ps, CdcWritePlanCache.UpsertPlan plan,
                                    List<Map<String, Object>> batch,
                                    LobBinder.Tracker tracker) throws SQLException {
        try {
            int[] counts = ps.executeBatch();
            if (containsExecuteFailed(counts)) {
                throw new SQLException("CDC upsert batch command failed for target table "
                        + plan.targetTable);
            }
        } catch (SQLException e) {
            if (!com.qqmu.jync.service.sync.DataSyncService.isPacketTooLarge(e)) {
                throw e;
            }
            try {
                ps.clearBatch();
            } catch (SQLException ignored) {
                // A closed/broken connection fails again on the rebind below.
            }
            if (batch.size() <= 1) {
                throw packetTooLarge(e);
            }
            tracker.releaseAll();
            int mid = batch.size() / 2;
            rebindAndExecuteUpserts(ps, plan, batch.subList(0, mid), tracker);
            rebindAndExecuteUpserts(ps, plan, batch.subList(mid, batch.size()), tracker);
        }
    }

    private void rebindAndExecuteUpserts(PreparedStatement ps,
                                         CdcWritePlanCache.UpsertPlan plan,
                                         List<Map<String, Object>> rows,
                                         LobBinder.Tracker tracker) throws SQLException {
        for (Map<String, Object> row : rows) {
            bindUpsertRow(ps, row, plan, tracker);
            ps.addBatch();
        }
        executeUpsertBatch(ps, plan, rows, tracker);
        tracker.releaseAll();
    }

    private static SQLException packetTooLarge(SQLException cause) {
        return new SQLException("CDC row exceeds the target max_allowed_packet; raise"
                + " max_allowed_packet on the target or reduce the row size: "
                + cause.getMessage(), cause);
    }

    /**
     * Approximate bytes a row's binary {@link LobValue}s will hold once the binder
     * materializes them for openGauss/GaussDB. Spilled values report their real file size;
     * an unknown length ({@code -1}, a one-shot stream) contributes nothing — CDC buffers
     * are spilled, so those lengths are known.
     */
    static long materializedBinaryBytes(Map<String, Object> row) {
        long total = 0L;
        if (row instanceof CompactRow compact) {
            for (Object value : compact.values) {
                if (value instanceof LobValue lob && lob.kind() == LobValue.Kind.BINARY
                        && lob.length() > 0L) {
                    total += lob.length();
                }
            }
            Map<String, Object> overflow = compact.overflowEntries();
            if (overflow != null) {
                for (Object value : overflow.values()) {
                    if (value instanceof LobValue lob && lob.kind() == LobValue.Kind.BINARY
                            && lob.length() > 0L) {
                        total += lob.length();
                    }
                }
            }
            return total;
        }
        for (Object value : row.values()) {
            if (value instanceof LobValue lob && lob.kind() == LobValue.Kind.BINARY
                    && lob.length() > 0L) {
                total += lob.length();
            }
        }
        return total;
    }

    /**
     * Fallback for targets without a native upsert, mirroring the polling engine: try
     * UPDATE by key, INSERT only when the update matched nothing. Per-row rather than
     * batched — the update's row count decides whether the insert runs — but still
     * idempotent, and still inside the caller's transaction.
     */
    private void applyEmulatedUpserts(Connection targetConn, CdcWritePlanCache.UpsertPlan plan,
                                      List<Map<String, Object>> rows) throws SQLException {
        com.qqmu.jync.service.converter.SqlDialect generic = ctx.getTargetDialect();
        String existsSql = plan.pkColumns.isEmpty() ? null
                : generic.getSelectByPkSql(
                        ctx.getTargetSchema(), plan.targetTable, plan.pkColumns);
        PreparedStatement insert = cachedStatement(targetConn, plan, plan.sql,
                cachedEmulatedInserts);
        PreparedStatement update = plan.updateSql == null ? null
                : cachedStatement(targetConn, plan, plan.updateSql, cachedEmulatedUpdates);
        PreparedStatement exists = existsSql == null ? null
                : cachedStatement(targetConn, plan, existsSql, cachedEmulatedExists);
        for (Map<String, Object> row : rows) {
            // Each statement binds its own temporary LOBs; the row may bind twice
            // (update then insert, or update again after a unique violation).
            LobBinder.Tracker lobTracker = LobBinder.newTracker();
            try {
                EmulatedUpsert.Outcome outcome = EmulatedUpsert.apply(insert, update, exists,
                        false, true, (statement, kind) -> {
                            switch (kind) {
                                case EXISTS -> JdbcRowMapper.bind(statement, row,
                                        plan.pkColumns, plan.types, ctx.getTargetDialect(),
                                        null, plan.blobColumns);
                                case UPDATE -> JdbcRowMapper.bind(statement, row,
                                        plan.updateBindOrder, plan.types,
                                        ctx.getTargetDialect(), lobTracker,
                                        plan.blobColumns);
                                case INSERT -> JdbcRowMapper.bind(statement, row,
                                        plan.columns, plan.types,
                                        ctx.getTargetDialect(), lobTracker,
                                        plan.blobColumns);
                            }
                        });
                if (outcome == EmulatedUpsert.Outcome.NOOP) {
                    log.debug("Row already present in {}; re-delivery is a no-op",
                            plan.targetTable);
                }
            } finally {
                lobTracker.releaseAll();
            }
        }
    }
}
