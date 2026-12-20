package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.util.JdbcUtil;

/**
 * The JDBC target transaction the CDC consumers have always run, now in one place: borrow
 * one pooled connection, turn auto-commit off, apply the transaction's rows (upserts before
 * deletes), commit once, and give the connection back.
 *
 * <p>Both the lease re-check and the position advance happen after this handle is closed.
 * A crash in between replays the transaction against idempotent upserts (at-least-once).
 *
 * <p>The applier is deliberately transaction-dumb: this class owns begin/commit/rollback,
 * so one source transaction maps to exactly one target commit.
 */
public final class JdbcCdcTargetTransaction implements CdcTargetTransaction {

    private final Connection connection;
    private final CdcEventApplier applier;
    private final boolean originalAutoCommit;
    private final boolean shared;
    /** Marks the run-scoped connection suspect after a failed apply; null when not shared. */
    private final Runnable failureHook;
    private boolean committed;

    public JdbcCdcTargetTransaction(SyncContext ctx, CdcRuntimeStats stats,
                                    int queryTimeoutSeconds) throws SQLException {
        this(ctx, stats, queryTimeoutSeconds, new CdcWritePlanCache(ctx));
    }

    /**
     * @param plans the run's statement cache; one instance is handed to every transaction of
     *              the run so each upsert/delete statement is built once, not per commit
     */
    public JdbcCdcTargetTransaction(SyncContext ctx, CdcRuntimeStats stats,
                                    int queryTimeoutSeconds, CdcWritePlanCache plans)
            throws SQLException {
        this(ctx, stats, queryTimeoutSeconds, plans, null);
    }

    public JdbcCdcTargetTransaction(SyncContext ctx, CdcRuntimeStats stats,
                                    int queryTimeoutSeconds, CdcWritePlanCache plans,
                                    java.util.function.IntSupplier batchSize)
            throws SQLException {
        this.applier = new CdcEventApplier(ctx, stats, queryTimeoutSeconds, plans, true,
                batchSize);
        Connection opened = ctx.getConnectionProvider().open(ctx.getTargetConfig());
        boolean original = true;
        try {
            original = opened.getAutoCommit();
            opened.setAutoCommit(false);
        } catch (SQLException | RuntimeException e) {
            JdbcUtil.rollbackAndClose(opened);
            throw e;
        }
        this.connection = opened;
        this.originalAutoCommit = original;
        this.shared = false;
        this.failureHook = null;
    }

    /**
     * Run-scoped mode (opt-in): the factory owns {@code sharedConnection} for the whole
     * consumer run and this handle only commits/rolls back; {@link #close()} leaves the
     * connection checked out for the next source transaction. A failed apply marks it
     * suspect so the factory reopens it instead of reusing a broken handle.
     */
    public JdbcCdcTargetTransaction(SyncContext ctx, Connection sharedConnection,
                                    CdcRuntimeStats stats, int queryTimeoutSeconds,
                                    CdcWritePlanCache plans,
                                    java.util.function.IntSupplier batchSize,
                                    Runnable failureHook) throws SQLException {
        this(sharedConnection,
                new CdcEventApplier(ctx, stats, queryTimeoutSeconds, plans, true, batchSize),
                failureHook);
    }

    /**
     * Run-scoped mode with a reused applier: the applier keeps each plan's
     * PreparedStatement on the shared connection across source transactions, so small
     * streaming commits do not re-Parse the same upsert/delete statement every group.
     */
    JdbcCdcTargetTransaction(Connection sharedConnection, CdcEventApplier sharedApplier,
                             Runnable failureHook) throws SQLException {
        this.applier = sharedApplier;
        this.connection = sharedConnection;
        this.originalAutoCommit = sharedConnection.getAutoCommit();
        sharedConnection.setAutoCommit(false);
        this.shared = true;
        this.failureHook = failureHook;
    }


    @Override
    public void applyUpserts(CdcTableBinding binding, List<Map<String, Object>> rows)
            throws SQLException {
        try {
            applier.applyUpserts(connection, binding, rows);
        } catch (SQLException | RuntimeException e) {
            markSuspect();
            throw e;
        }
    }

    @Override
    public void applyDeletes(CdcTableBinding binding, List<Map<String, Object>> rows)
            throws SQLException {
        try {
            applier.applyDeletes(connection, binding, rows);
        } catch (SQLException | RuntimeException e) {
            markSuspect();
            throw e;
        }
    }

    @Override
    public void applyTruncate(CdcTableBinding binding, boolean restartIdentity)
            throws SQLException {
        try {
            applier.applyTruncate(connection, binding, restartIdentity);
        } catch (SQLException | RuntimeException e) {
            markSuspect();
            throw e;
        }
    }

    @Override
    public int applyPartialUpdates(CdcTableBinding binding, List<Map<String, Object>> rows)
            throws SQLException {
        try {
            return applier.applyPartialUpdates(connection, binding, rows);
        } catch (SQLException | RuntimeException e) {
            markSuspect();
            throw e;
        }
    }

    private void markSuspect() {
        if (failureHook != null) {
            failureHook.run();
        }
    }

    @Override
    public void commit() throws SQLException {
        try {
            connection.commit();
            committed = true;
        } catch (SQLException e) {
            markSuspect();
            throw e;
        }
    }

    @Override
    public void close() {
        if (!committed) {
            try {
                connection.rollback();
            } catch (SQLException ignored) {
                // The failure that brought us here is the one worth reporting; a broken
                // connection cannot be rolled back, and closing it still returns the seat.
            }
        }
        if (shared) {
            return;                  // the factory keeps it for the next source transaction
        }
        try {
            if (originalAutoCommit) {
                connection.setAutoCommit(true);
            }
        } catch (SQLException ignored) {
            // The connection may already be closed or broken; close() below is the point.
        }
        // 归还池连接：漏掉它，每个已提交事务都会永久占走一个目标池连接。
        try {
            connection.close();
        } catch (SQLException ignored) {
            // Nothing left to return.
        }
    }
}
