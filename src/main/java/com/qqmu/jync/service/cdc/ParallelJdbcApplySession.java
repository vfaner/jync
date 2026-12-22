package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntSupplier;

import com.qqmu.jync.service.lob.LobValue;
import com.qqmu.jync.service.sync.SyncContext;

import lombok.extern.slf4j.Slf4j;

/**
 * Applies one source transaction to a JDBC target with one worker connection per table group.
 *
 * <p>The engine keeps the single source replication slot and the single position: only the
 * target write side is parallelised. A table always maps to the same worker within a
 * transaction, so its operations keep submission order (full upserts, partial updates,
 * deletes); operations across workers are independent. The commit is a barrier: the caller
 * commits only after every worker succeeded, and any failure rolls all worker transactions
 * back and rethrows — the position does not move, so the idempotent replay is safe.
 *
 * <p>Small or single-table transactions stay on one connection (no extra borrow, no thread
 * hop). A parallel failure is transparently retried once sequentially in submission order,
 * which preserves correctness for targets with cross-table foreign keys or ordering
 * constraints that the old sequential path honoured. One-shot or spilled {@link LobValue}
 * rows execute immediately before the callback returns, because the producer releases their
 * spill files at the transaction boundary.
 */
@Slf4j
final class ParallelJdbcApplySession implements AutoCloseable {

    /** Below this many rows the thread/connection fan-out costs more than it saves. */
    static final long MIN_PARALLEL_ROWS = 64L;

    private final SyncContext ctx;
    private final CdcRuntimeStats stats;
    private final CdcEventApplier[] appliers;
    private final int workerCount;
    private final boolean scoped;
    private final Connection[] scopedConnections;
    private final boolean[] scopedBroken;
    private final long[] scopedLastUsedNanos;
    private final AtomicBoolean fallbackWarned = new AtomicBoolean();
    private final ParallelFallbackCooldown cooldown;
    /** target schema/table -> whether it participates in a cross-table foreign key. */
    private final ConcurrentHashMap<String, Boolean> crossTableForeignKeys =
            new ConcurrentHashMap<>();
    private volatile ExecutorService executor;
    private volatile boolean closed;

    ParallelJdbcApplySession(SyncContext ctx, CdcRuntimeStats stats, int queryTimeoutSeconds,
                             CdcWritePlanCache plans, IntSupplier batchSize, int workerCount,
                             boolean scoped, long cooldownMs) {
        this(ctx, stats, queryTimeoutSeconds, plans, batchSize, workerCount, scoped,
                cooldownMs, System::nanoTime);
    }

    ParallelJdbcApplySession(SyncContext ctx, CdcRuntimeStats stats, int queryTimeoutSeconds,
                             CdcWritePlanCache plans, IntSupplier batchSize, int workerCount,
                             boolean scoped, long cooldownMs,
                             java.util.function.LongSupplier nanoClock) {
        this.ctx = ctx;
        this.stats = stats;
        this.cooldown = new ParallelFallbackCooldown(cooldownMs, nanoClock);
        this.workerCount = Math.max(1, workerCount);
        this.scoped = scoped;
        this.appliers = new CdcEventApplier[this.workerCount];
        for (int i = 0; i < this.workerCount; i++) {
            appliers[i] = new CdcEventApplier(ctx, stats, queryTimeoutSeconds, plans, true,
                    batchSize);
        }
        this.scopedConnections = new Connection[this.workerCount];
        this.scopedBroken = new boolean[this.workerCount];
        this.scopedLastUsedNanos = new long[this.workerCount];
        stats.recordParallelApplyWorkers(this.workerCount);
    }

    /** Counts one sequential retry and logs the first one loudly, later ones at DEBUG. */
    void noteFallback(String reason) {
        stats.recordParallelApplyFallback(reason);
        if (cooldown.recordFallback()) {
            log.warn("CDC parallel apply paused for {} ms after repeated fallbacks (last: {})",
                    cooldown.cooldownMillis(), reason);
        } else if (fallbackWarned.compareAndSet(false, true)) {
            log.warn("CDC parallel apply fell back to sequential execution ({}); further"
                    + " fallbacks for this consumer log at DEBUG", reason);
        } else {
            log.debug("CDC parallel apply fell back to sequential execution ({})", reason);
        }
    }

    void noteParallelSuccess() {
        cooldown.recordSuccess();
    }

    CdcTargetTransaction openTransaction() {
        return new Tx();
    }

    int workerFor(String table) {
        String norm = table == null ? "" : table.toLowerCase(Locale.ROOT);
        int h = norm.hashCode();
        h ^= (h >>> 16);
        return Math.floorMod(h, workerCount);
    }

    int workerFor(CdcTableBinding binding) {
        return workerFor(tableOf(binding));
    }

    /**
     * Whether the table takes part in a cross-table foreign key. Parallel worker
     * transactions can block each other on such constraints until the commit barrier (or
     * deadlock), so the batch is applied sequentially on one connection instead. Cached per
     * table for the run; metadata that cannot be read disables the parallel path.
     */
    boolean hasCrossTableForeignKey(Connection connection, CdcTableBinding binding) {
        String table = tableOf(binding);
        String schema = ctx.getTargetSchema();
        String key = (schema == null ? "" : schema.toLowerCase(Locale.ROOT)) + "|"
                + table.toLowerCase(Locale.ROOT);
        Boolean cached = crossTableForeignKeys.get(key);
        if (cached != null) {
            return cached;
        }
        boolean result = detectCrossTableForeignKey(connection, binding, table, schema);
        crossTableForeignKeys.put(key, result);
        return result;
    }

    private boolean detectCrossTableForeignKey(Connection connection, CdcTableBinding binding,
                                               String table, String configuredSchema) {
        // Oracle's JDBC DatabaseMetaData returned no FK rows for a real FK on ojdbc
        // 23 against Oracle Free 26ai, so the Oracle family asks ALL_CONSTRAINTS directly.
        // Anything unreadable is treated as "has FK" and stays sequential.
        if (ctx.getTargetType() != null
                && ctx.getTargetType().getFamily()
                        == com.qqmu.jync.model.DatabaseType.DialectFamily.ORACLE) {
            return oracleDictionaryHasForeignKey(connection, table, configuredSchema);
        }
        try {
            DatabaseMetaData meta = connection.getMetaData();
            String catalog = connection.getCatalog();
            String schema = configuredSchema;
            if (schema == null || schema.isBlank()) {
                try {
                    schema = connection.getSchema();
                } catch (SQLException ignored) {
                    schema = null;
                }
            }
            LinkedHashSet<String> catalogs = new LinkedHashSet<>();
            catalogs.add(catalog);
            catalogs.add(null);
            LinkedHashSet<String> schemas = new LinkedHashSet<>();
            if (schema != null && !schema.isBlank()) {
                schemas.add(schema);
            }
            schemas.add(null);
            LinkedHashSet<String> tables = new LinkedHashSet<>();
            tables.add(table);
            tables.add(table.toUpperCase(Locale.ROOT));
            tables.add(table.toLowerCase(Locale.ROOT));
            boolean metadataUsable = false;
            for (String cat : catalogs) {
                for (String sch : schemas) {
                    for (String tbl : tables) {
                        try {
                            try (ResultSet rs = meta.getImportedKeys(cat, sch, tbl)) {
                                metadataUsable = true;
                                while (rs.next()) {
                                    String parent = rs.getString("PKTABLE_NAME");
                                    if (parent != null && !parent.equalsIgnoreCase(tbl)) {
                                        return true;
                                    }
                                }
                            }
                            try (ResultSet rs = meta.getExportedKeys(cat, sch, tbl)) {
                                metadataUsable = true;
                                while (rs.next()) {
                                    String child = rs.getString("FKTABLE_NAME");
                                    if (child != null && !child.equalsIgnoreCase(tbl)) {
                                        return true;
                                    }
                                }
                            }
                        } catch (SQLException ignored) {
                            // Try the next catalog/schema/case combination.
                        }
                    }
                }
            }
            return !metadataUsable;
        } catch (SQLException | RuntimeException e) {
            return true;
        }
    }

    private boolean oracleDictionaryHasForeignKey(Connection connection, String table,
                                                  String configuredSchema) {
        String owner = configuredSchema;
        if (owner == null || owner.isBlank()) {
            try {
                owner = connection.getSchema();
            } catch (SQLException ignored) {
                owner = null;
            }
        }
        if (owner == null || owner.isBlank()) {
            try {
                owner = connection.getMetaData().getUserName();
            } catch (SQLException ignored) {
                owner = null;
            }
        }
        if (owner == null || owner.isBlank()) {
            return true;
        }
        String sql = "SELECT 1 FROM ALL_CONSTRAINTS C WHERE C.CONSTRAINT_TYPE = 'R'"
                + " AND C.OWNER IN (?, ?)"
                + " AND (C.TABLE_NAME IN (?, ?) OR C.R_CONSTRAINT_NAME IN"
                + " (SELECT P.CONSTRAINT_NAME FROM ALL_CONSTRAINTS P"
                + " WHERE P.OWNER = C.R_OWNER AND P.TABLE_NAME IN (?, ?)"
                + " AND P.CONSTRAINT_TYPE IN ('P', 'U'))) AND ROWNUM = 1";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            String upperOwner = owner.toUpperCase(Locale.ROOT);
            String exactOwner = stripQuotes(owner);
            ps.setString(1, upperOwner);
            ps.setString(2, exactOwner);
            String upperTable = table.toUpperCase(Locale.ROOT);
            String exactTable = stripQuotes(table);
            ps.setString(3, upperTable);
            ps.setString(4, exactTable);
            ps.setString(5, upperTable);
            ps.setString(6, exactTable);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        } catch (SQLException | RuntimeException e) {
            return true;
        }
    }

    private static String stripQuotes(String identifier) {
        if (identifier != null && identifier.length() >= 2
                && identifier.startsWith("\"") && identifier.endsWith("\"")) {
            return identifier.substring(1, identifier.length() - 1).replace("\"\"", "\"");
        }
        return identifier;
    }

    private Connection acquireScoped(int index) throws SQLException {
        synchronized (this) {
            if (closed) {
                throw new SQLException("CDC parallel apply session is closed");
            }
            long now = System.nanoTime();
            Connection current = scopedConnections[index];
            if (current != null && (scopedBroken[index]
                    || !CdcConnectionLiveness.isUsable(current,
                            scopedLastUsedNanos[index], now))) {
                appliers[index].closeCachedStatements();
                closeQuietly(current);
                current = null;
                scopedConnections[index] = null;
                scopedBroken[index] = false;
                scopedLastUsedNanos[index] = 0L;
            }
            if (current == null) {
                Connection opened = ctx.getConnectionProvider().open(ctx.getTargetConfig());
                try {
                    opened.setAutoCommit(false);
                } catch (SQLException | RuntimeException e) {
                    closeQuietly(opened);
                    throw e;
                }
                scopedConnections[index] = opened;
                scopedLastUsedNanos[index] = System.nanoTime();
                current = opened;
            } else {
                scopedLastUsedNanos[index] = now;
            }
            return current;
        }
    }

    private void discardScoped(int index, Connection connection) {
        synchronized (this) {
            appliers[index].closeCachedStatements();
            if (scopedConnections[index] == connection) {
                scopedConnections[index] = null;
                scopedLastUsedNanos[index] = 0L;
            }
            scopedBroken[index] = false;
            closeQuietly(connection);
        }
    }

    private ExecutorService executor() {
        ExecutorService current = executor;
        if (current != null) {
            return current;
        }
        synchronized (this) {
            if (executor == null) {
                AtomicInteger seq = new AtomicInteger();
                ThreadFactory factory = runnable -> {
                    Thread thread = new Thread(runnable,
                            "jync-cdc-apply-" + seq.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                };
                executor = Executors.newFixedThreadPool(workerCount, factory);
            }
            return executor;
        }
    }

    @Override
    public void close() {
        ExecutorService current;
        synchronized (this) {
            closed = true;
            current = executor;
            executor = null;
            for (int i = 0; i < workerCount; i++) {
                appliers[i].closeCachedStatements();
                closeQuietly(scopedConnections[i]);
                scopedConnections[i] = null;
                scopedBroken[i] = false;
                scopedLastUsedNanos[i] = 0L;
            }
        }
        if (current != null) {
            current.shutdownNow();
        }
    }

    private static boolean isClosed(Connection connection) {
        try {
            return connection.isClosed();
        } catch (SQLException e) {
            return true;
        }
    }

    private static void closeQuietly(Connection connection) {
        if (connection == null) {
            return;
        }
        try {
            connection.close();
        } catch (SQLException | RuntimeException ignored) {
            // Teardown is best-effort; the caller is already discarding the handle.
        }
    }

    private enum Kind { UPSERT, DELETE, TRUNCATE }

    /** Mutable only for {@link #cleansed}: a rolled-back parallel retry must not reapply rules. */
    private static final class Op {
        private final Kind kind;
        private final CdcTableBinding binding;
        private final List<Map<String, Object>> rows;
        private final boolean restartIdentity;
        private boolean cleansed;

        private Op(Kind kind, CdcTableBinding binding, List<Map<String, Object>> rows) {
            this(kind, binding, rows, false);
        }

        private Op(Kind kind, CdcTableBinding binding, List<Map<String, Object>> rows,
                   boolean restartIdentity) {
            this.kind = kind;
            this.binding = binding;
            this.rows = rows;
            this.restartIdentity = restartIdentity;
        }

        Kind kind() {
            return kind;
        }

        CdcTableBinding binding() {
            return binding;
        }

        List<Map<String, Object>> rows() {
            return rows;
        }

        boolean restartIdentity() {
            return restartIdentity;
        }
    }

    private final class Tx implements CdcTargetTransaction {

        private final List<Op> pending = new ArrayList<>();
        private final Connection[] connections = new Connection[ParallelJdbcApplySession.this
                .workerCount];
        private final boolean[] originalAutoCommit = new boolean[connections.length];
        private final boolean[] touched = new boolean[connections.length];
        private final boolean[] committedConnections = new boolean[connections.length];
        /** First execution locks this transaction to one connection (small/single-table tx). */
        private boolean singleConnectionMode;
        /** First execution chose the parallel layout; later batches stay on their workers. */
        private boolean parallelMode;
        private int pinnedWorker;
        /** False once an immediate (LOB/partial) operation returned to the caller. */
        private boolean replaySafe = true;
        /** At least one batch in this transaction was applied on multiple workers. */
        private boolean parallelApplied;
        private boolean committed;
        private boolean failed;
        private boolean closed;

        @Override
        public void applyUpserts(CdcTableBinding binding, List<Map<String, Object>> rows)
                throws SQLException {
            apply(Kind.UPSERT, binding, rows);
        }

        @Override
        public void applyDeletes(CdcTableBinding binding, List<Map<String, Object>> rows)
                throws SQLException {
            apply(Kind.DELETE, binding, rows);
        }

        @Override
        public void applyTruncate(CdcTableBinding binding, boolean restartIdentity)
                throws SQLException {
            apply(Kind.TRUNCATE, binding, List.of(), restartIdentity);
        }

        private void apply(Kind kind, CdcTableBinding binding,
                           List<Map<String, Object>> rows) throws SQLException {
            apply(kind, binding, rows, false);
        }

        private void apply(Kind kind, CdcTableBinding binding,
                           List<Map<String, Object>> rows, boolean restartIdentity)
                throws SQLException {
            if (kind != Kind.TRUNCATE && (rows == null || rows.isEmpty())) {
                return;
            }
            List<Map<String, Object>> safeRows = rows == null ? List.of() : rows;
            Op op = new Op(kind, binding, safeRows, restartIdentity);
            try {
                if (kind == Kind.TRUNCATE && (parallelMode || parallelApplied)) {
                    // TRUNCATE implicitly commits on MySQL/some targets; after parallel work
                    // has started on multiple connections it cannot be made atomic. Fail before
                    // touching the target so the caller rolls back and replays sequentially.
                    throw new SQLException("TRUNCATE cannot be applied after parallel work in"
                            + " the same CDC transaction; the transaction will be replayed on"
                            + " one connection");
                }
                if (kind != Kind.TRUNCATE && requiresImmediateExecution(safeRows)) {
                    executePending();
                    executeSync(op);
                    replaySafe = false;
                } else {
                    pending.add(op);
                }
            } catch (SQLException | RuntimeException | Error e) {
                failed = true;
                throw e;
            }
        }

        @Override
        public int applyPartialUpdates(CdcTableBinding binding,
                                       List<Map<String, Object>> rows) throws SQLException {
            if (rows == null || rows.isEmpty()) {
                return 0;
            }
            try {
                executePending();
                if (!singleConnectionMode && !parallelMode) {
                    singleConnectionMode = true;
                    pinnedWorker = session().workerFor(binding);
                }
                int index = singleConnectionMode ? pinnedWorker
                        : session().workerFor(binding);
                Connection connection = ensureConnection(index);
                touched[index] = true;
                replaySafe = false;
                return session().appliers[index].applyPartialUpdates(connection, binding, rows);
            } catch (SQLException | RuntimeException | Error e) {
                failed = true;
                throw e;
            }
        }

        /**
         * Executes a row carrying a LOB value (including a spill-file value) on this thread
         * before returning, so the caller may release the spill store right after the
         * callback. Earlier queued operations run first to preserve submission order.
         */
        private void executeSync(Op op) throws SQLException {
            if (!singleConnectionMode && !parallelMode) {
                singleConnectionMode = true;
                pinnedWorker = session().workerFor(op.binding());
            }
            int index = singleConnectionMode ? pinnedWorker
                    : session().workerFor(op.binding());
            Connection connection = ensureConnection(index);
            touched[index] = true;
            executeOp(index, connection, op);
        }

        private void executePending() throws SQLException {
            if (pending.isEmpty()) {
                return;
            }
            if (!singleConnectionMode && !parallelMode) {
                chooseMode();
            }
            if (singleConnectionMode) {
                executeSequential(pinnedWorker);
                pending.clear();
                return;
            }
            Map<Integer, List<Op>> groups = partitionByWorker();
            if (groups.size() <= 1) {
                int index = groups.keySet().iterator().next();
                for (Op op : groups.get(index)) {
                    Connection connection = ensureConnection(index);
                    touched[index] = true;
                    executeOp(index, connection, op);
                }
                pending.clear();
                return;
            }
            boolean canFallback = replaySafe;
            for (int index : groups.keySet()) {
                try {
                    ensureConnection(index);
                } catch (SQLException openFailure) {
                    if (canFallback) {
                        fallbackToSingleConnection("connection unavailable: "
                                + openFailure.getMessage());
                        return;
                    }
                    throw openFailure;
                }
            }
            for (int index : groups.keySet()) {
                touched[index] = true;
            }
            Throwable failure = runParallel(groups);
            if (failure == null) {
                parallelApplied = true;
                session().noteParallelSuccess();
                pending.clear();
                return;
            }
            boolean retryable = !(failure instanceof Error)
                    && !(failure instanceof InterruptedException);
            if (canFallback && retryable) {
                fallbackToSingleConnection("apply failed: " + failure.getMessage());
                return;
            }
            rethrow(failure);
        }

        /** Runs the pending operations once on one connection, in submission order. */
        private void fallbackToSingleConnection(String reason) throws SQLException {
            session().noteFallback(reason);
            rollbackAndDiscardAll();
            parallelMode = false;
            parallelApplied = false;
            singleConnectionMode = true;
            pinnedWorker = 0;
            executeSequential(pinnedWorker);
            pending.clear();
        }

        private void chooseMode() throws SQLException {
            int first = session().workerFor(pending.get(0).binding());
            pinnedWorker = first;
            boolean multipleWorkers = false;
            long rows = 0;
            for (Op op : pending) {
                rows += op.rows().size();
                if (!multipleWorkers
                        && session().workerFor(op.binding()) != first) {
                    multipleWorkers = true;
                }
            }
            if (!multipleWorkers || session().workerCount <= 1
                    || rows < MIN_PARALLEL_ROWS || !session().cooldown.allowParallel()) {
                singleConnectionMode = true;
                return;
            }
            // TRUNCATE is implicit-commit DDL on MySQL (and some other targets): dispatching
            // it beside other workers would commit it before the parallel commit barrier and
            // leave a failure unable to roll it back. Keep it on one connection in order.
            for (Op op : pending) {
                if (op.kind() == Kind.TRUNCATE) {
                    singleConnectionMode = true;
                    return;
                }
            }
            // Probe metadata once on the first worker connection before opening the rest:
            // tables linked by a foreign key run sequentially so worker transactions never
            // wait on each other's row locks across the commit barrier.
            Connection probe = ensureConnection(first);
            touched[first] = true;
            LinkedHashSet<String> checked = new LinkedHashSet<>();
            for (Op op : pending) {
                String table = tableOf(op.binding());
                if (!checked.add(table.toLowerCase(Locale.ROOT))) {
                    continue;
                }
                if (session().hasCrossTableForeignKey(probe, op.binding())) {
                    singleConnectionMode = true;
                    return;
                }
            }
            parallelMode = true;
        }

        private Map<Integer, List<Op>> partitionByWorker() {
            Map<Integer, List<Op>> groups = new LinkedHashMap<>();
            for (Op op : pending) {
                int index = session().workerFor(op.binding());
                groups.computeIfAbsent(index, k -> new ArrayList<>()).add(op);
            }
            return groups;
        }

        private void executeSequential(int index) throws SQLException {
            for (Op op : pending) {
                Connection connection = ensureConnection(index);
                touched[index] = true;
                executeOp(index, connection, op);
            }
        }

        private void executeOp(int index, Connection connection, Op op) throws SQLException {
            CdcEventApplier applier = session().appliers[index];
            if (op.kind() == Kind.TRUNCATE) {
                applier.applyTruncate(connection, op.binding(), op.restartIdentity());
                return;
            }
            if (!op.cleansed) {
                applier.cleanseRows(op.binding(), op.rows());
                op.cleansed = true;
            }
            if (op.kind() == Kind.UPSERT) {
                applier.applyUpserts(connection, op.binding(), op.rows(), true);
            } else {
                applier.applyDeletes(connection, op.binding(), op.rows(), true);
            }
        }

        private Throwable runParallel(Map<Integer, List<Op>> groups) throws SQLException {
            ExecutorService pool = session().executor();
            Map<Integer, Future<?>> futures = new LinkedHashMap<>();
            Throwable failure = null;
            for (Map.Entry<Integer, List<Op>> entry : groups.entrySet()) {
                int index = entry.getKey();
                List<Op> ops = entry.getValue();
                Connection connection = connections[index];
                try {
                    futures.put(index, pool.submit(() -> {
                        try {
                            for (Op op : ops) {
                                executeOp(index, connection, op);
                            }
                            return null;
                        } catch (SQLException | RuntimeException | Error e) {
                            // Release any locks this worker holds so a peer blocked on them
                            // finishes instead of waiting for the whole statement timeout.
                            try {
                                connection.rollback();
                            } catch (SQLException ignored) {
                                // The original failure is the one reported.
                            }
                            throw e;
                        }
                    }));
                } catch (RuntimeException e) {
                    failure = e;
                    break;
                }
            }
            return awaitFutures(futures, failure);
        }

        private Connection ensureConnection(int index) throws SQLException {
            Connection current = connections[index];
            if (current != null && !isClosed(current)) {
                return current;
            }
            if (current != null) {
                closeQuietly(current);
                connections[index] = null;
            }
            if (session().scoped) {
                Connection opened = session().acquireScoped(index);
                connections[index] = opened;
                return opened;
            }
            Connection opened = ctxProvider().open(ctxTargetConfig());
            boolean original = true;
            try {
                original = opened.getAutoCommit();
                opened.setAutoCommit(false);
            } catch (SQLException | RuntimeException e) {
                closeQuietly(opened);
                throw e;
            }
            originalAutoCommit[index] = original;
            connections[index] = opened;
            return opened;
        }

        private void rollbackAndDiscardAll() {
            for (int i = 0; i < connections.length; i++) {
                Connection connection = connections[i];
                if (connection == null) {
                    continue;
                }
                if (!committedConnections[i]) {
                    try {
                        connection.rollback();
                    } catch (SQLException ignored) {
                        // The apply failure is the error worth surfacing; discard below.
                    }
                }
                if (session().scoped) {
                    session().discardScoped(i, connection);
                } else {
                    closeQuietly(connection);
                }
                connections[i] = null;
                touched[i] = false;
                committedConnections[i] = false;
            }
        }

        @Override
        public void commit() throws SQLException {
            if (committed) {
                return;
            }
            try {
                executePending();
                List<Integer> active = new ArrayList<>();
                for (int i = 0; i < connections.length; i++) {
                    if (connections[i] != null && touched[i]
                            && !committedConnections[i]) {
                        active.add(i);
                    }
                }
                if (active.isEmpty()) {
                    markCommitted();
                    return;
                }
                if (active.size() == 1 || singleConnectionMode) {
                    for (int index : active) {
                        connections[index].commit();
                        committedConnections[index] = true;
                    }
                    markCommitted();
                    return;
                }
                Throwable failure = commitParallel(active);
                if (failure != null) {
                    rethrow(failure);
                }
                markCommitted();
            } catch (SQLException | RuntimeException | Error e) {
                failed = true;
                throw e;
            }
        }

        private void markCommitted() {
            committed = true;
            if (parallelApplied) {
                session().stats.recordParallelApplyBatch();
            }
        }

        private Throwable commitParallel(List<Integer> active) throws SQLException {
            ExecutorService pool = session().executor();
            Map<Integer, Future<?>> futures = new LinkedHashMap<>();
            Throwable failure = null;
            for (int index : active) {
                Connection connection = connections[index];
                try {
                    futures.put(index, pool.submit(() -> {
                        connection.commit();
                        committedConnections[index] = true;
                        return null;
                    }));
                } catch (RuntimeException e) {
                    failure = e;
                    break;
                }
            }
            return awaitFutures(futures, failure);
        }

        /**
         * Waits for every submitted task before returning so the caller never rolls back or
         * discards a connection a worker is still using. A stop interrupt is preserved for
         * the caller after the in-flight JDBC work reaches its own timeout.
         */
        private Throwable awaitFutures(Map<Integer, Future<?>> futures, Throwable failure) {
            boolean interrupted = false;
            for (Future<?> future : futures.values()) {
                while (true) {
                    try {
                        future.get();
                        break;
                    } catch (InterruptedException e) {
                        interrupted = true;
                        if (failure == null) {
                            failure = e;
                        }
                    } catch (ExecutionException e) {
                        if (failure == null) {
                            failure = e.getCause() == null ? e : e.getCause();
                        }
                        break;
                    }
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            return failure;
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            for (int i = 0; i < connections.length; i++) {
                Connection connection = connections[i];
                if (connection == null) {
                    continue;
                }
                boolean keepScoped = session().scoped && !failed && committed
                        && committedConnections[i];
                if (keepScoped) {
                    connections[i] = null;
                    continue;
                }
                if (!committedConnections[i]) {
                    try {
                        connection.rollback();
                    } catch (SQLException ignored) {
                        // Best-effort rollback; the connection is released below anyway.
                    }
                }
                if (session().scoped) {
                    if (failed || !committed) {
                        session().discardScoped(i, connection);
                    }
                } else {
                    try {
                        if (originalAutoCommit[i]) {
                            connection.setAutoCommit(true);
                        }
                    } catch (SQLException ignored) {
                        // Broken or already closed; dropping it below is what matters.
                    }
                    closeQuietly(connection);
                }
                connections[i] = null;
            }
            pending.clear();
        }

        private ParallelJdbcApplySession session() {
            return ParallelJdbcApplySession.this;
        }

        private com.qqmu.jync.service.sync.ConnectionProvider ctxProvider() {
            return session().ctx.getConnectionProvider();
        }

        private com.qqmu.jync.model.DatabaseConfig ctxTargetConfig() {
            return session().ctx.getTargetConfig();
        }
    }

    private static boolean requiresImmediateExecution(List<Map<String, Object>> rows) {
        for (Map<String, Object> row : rows) {
            if (row instanceof CompactRow compact) {
                for (Object value : compact.values) {
                    if (value instanceof LobValue) {
                        return true;
                    }
                }
                Map<String, Object> overflow = compact.overflowEntries();
                if (overflow != null) {
                    for (Object value : overflow.values()) {
                        if (value instanceof LobValue) {
                            return true;
                        }
                    }
                }
                continue;
            }
            for (Object value : row.values()) {
                if (value instanceof LobValue) {
                    return true;
                }
            }
        }
        return false;
    }

    private static String tableOf(CdcTableBinding binding) {
        return binding.getTargetTable() != null ? binding.getTargetTable() : binding.getTable();
    }

    private static void rethrow(Throwable failure) throws SQLException {
        if (failure instanceof SQLException sql) {
            throw sql;
        }
        if (failure instanceof RuntimeException runtime) {
            throw runtime;
        }
        if (failure instanceof Error error) {
            throw error;
        }
        throw new SQLException(failure);
    }
}
