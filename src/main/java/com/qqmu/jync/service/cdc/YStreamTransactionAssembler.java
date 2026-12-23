package com.qqmu.jync.service.cdc;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;

/**
 * One source transaction's rows, as YStream delivers them.
 *
 * <p>YStream reports transaction boundaries explicitly ({@code YSTREAM_XACT} BEGIN / COMMIT /
 * SAVEPOINT / ROLLBACK_TO_SAVEPOINT), so the assembler is a fold plus a savepoint stack:
 * rows before a savepoint survive {@code ROLLBACK TO}, rows after it do not.
 *
 * <p>The savepoint snapshot is the folded buffer, not a row index. Folding (last write wins
 * per primary key) has already forgotten the row a later image replaced, so restoring "the
 * rows since the savepoint" is impossible; a copy of the folded state is the only honest
 * restore point. Rolling back keeps the savepoint (SQL semantics) — the same savepoint may
 * be rolled back to repeatedly, and each rollback restores the same snapshot.
 */
final class YStreamTransactionAssembler {

    private CdcTransactionBuffer buffer = new CdcTransactionBuffer();
    private boolean trackBefore;
    private CdcTransactionBudget budget;
    private final Deque<Savepoint> savepoints = new ArrayDeque<>();

    void setTrackBefore(boolean value) {
        this.trackBefore = value;
        buffer.trackBefore(value);
    }

    void setBudget(CdcTransactionBudget budget) {
        this.budget = budget;
        buffer.trackBudget(budget);
    }

    /** 一个 savepoint 快照及其 SSN；heldRows 用于回滚时退还预算。 */
    private record Savepoint(long ssn, CdcTransactionBuffer snapshot, int heldRows,
                             long budgetRows, long budgetBytes) {
    }

    /**
     * Starts a new transaction.
     *
     * @return {@code true} when the previous transaction still held rows — a source that
     *         rolled its whole transaction back leaves exactly this state, and the rows
     *         belong to a transaction that will never commit
     */
    boolean begin() {
        boolean discarded = !buffer.isEmpty();
        reset();
        return discarded;
    }

    void upsert(CdcTableBinding binding, Map<String, Object> row) {
        buffer.upsert(binding, row);
    }

    void upsert(CdcTableBinding binding, Map<String, Object> row,
                Map<String, Object> before) {
        buffer.upsert(binding, row, before);
    }

    void delete(CdcTableBinding binding, Map<String, Object> row) {
        buffer.delete(binding, row);
    }

    /**
     * Pushes a savepoint holding the current folded state.
     *
     * @return how many entries the snapshot copied — the caller charges that to the
     *         transaction budget, because the copies live on the heap until the commit
     */
    int savepoint() {
        return savepoint(0L);
    }

    int savepoint(long ssn) {
        int heldRows = buffer.size();
        long budgetRows = budget == null ? 0L : budget.usedRows();
        long budgetBytes = budget == null ? 0L : budget.usedBytes();
        savepoints.push(new Savepoint(ssn, buffer.copy(), heldRows, budgetRows, budgetBytes));
        return heldRows;
    }

    /** Budget released by a ROLLBACK TO SAVEPOINT. */
    record Rollback(int snapshotRows, long bufferedRows, long bufferedBytes,
                    boolean restoreBudget, long budgetRows, long budgetBytes) {
        static final Rollback NONE = new Rollback(0, 0L, 0L, false, 0L, 0L);

        Rollback(int snapshotRows, long bufferedRows, long bufferedBytes) {
            this(snapshotRows, bufferedRows, bufferedBytes, false, 0L, 0L);
        }
    }

    /** Restores the innermost savepoint; a stray rollback (no savepoint) is a no-op. */
    void rollbackToSavepoint() {
        rollbackToSavepoint(0L);
    }

    /**
     * Rolls back to the savepoint with the given SSN, discarding younger savepoints.
     *
     * @return total copied-entry count whose snapshots are now unreachable so the caller
     *         can release their transaction-budget charge
     */
    int rollbackToSavepoint(long ssn) {
        return rollbackToSavepointDetailed(ssn).snapshotRows();
    }

    /**
     * Rolls back to the savepoint with the given SSN, discarding younger savepoints. A
     * missing SSN is fatal: silently keeping the buffer would commit rows the source rolled
     * back. The returned counts cover both the younger snapshots that became unreachable
     * and the buffered rows discarded by the restore, so the caller can release both
     * transaction-budget charges.
     */
    Rollback rollbackToSavepointDetailed(long ssn) {
        if (ssn <= 0) {
            // No SSN available (runtime class without getSsn): restore the innermost
            // savepoint. Treating 0 as "older than every real SSN" popped the whole stack
            // and restored nothing, letting rolled-back rows commit.
            Savepoint top = savepoints.peekFirst();
            if (top == null) {
                return Rollback.NONE;
            }
            long[] discarded = buffer.discardedAgainst(top.snapshot());
            buffer.restoreFrom(top.snapshot(), false);
            return budgetRollback(0, discarded, top);
        }
        boolean found = false;
        for (Savepoint sp : savepoints) {
            if (sp.ssn() == ssn) {
                found = true;
                break;
            }
        }
        if (!found) {
            throw YStreamFatalException.blocked("ROLLBACK TO SAVEPOINT " + ssn
                    + " did not match any savepoint seen in this transaction; refusing to"
                    + " commit a buffer that may contain rolled-back rows — rebuild the"
                    + " baseline or switch the project to polling capture");
        }
        int releasedRows = 0;
        while (!savepoints.isEmpty() && savepoints.peekFirst().ssn() > ssn) {
            releasedRows += savepoints.pollFirst().heldRows();
        }
        Savepoint target = savepoints.peekFirst();
        long[] discarded = buffer.discardedAgainst(target.snapshot());
        buffer.restoreFrom(target.snapshot(), false);
        return budgetRollback(releasedRows, discarded, target);
    }

    boolean isEmpty() {
        return buffer.isEmpty();
    }

    /** Moves deletes/partial images from a stale binding to its refreshed one. */
    void rebind(CdcTableBinding from, CdcTableBinding to) {
        buffer.rebind(from, to);
    }

    /**
     * The transaction's rows, leaving the assembler ready for the next BEGIN. Swaps the
     * buffer instead of copying it: the caller consumes the returned buffer immediately,
     * and the next transaction starts with an empty container.
     */
    CdcTransactionBuffer take() {
        CdcTransactionBuffer taken = buffer;
        buffer = new CdcTransactionBuffer();
        buffer.trackBefore(trackBefore);
        buffer.trackBudget(budget);
        releaseSavepointSnapshotCharges();
        savepoints.clear();
        return taken;
    }

    private Rollback budgetRollback(int releasedRows, long[] discarded, Savepoint target) {
        if (budget == null) {
            return new Rollback(releasedRows, discarded[0], discarded[1]);
        }
        long rows = target.budgetRows() + budget.savepointChargeRows(target.heldRows());
        long bytes = target.budgetBytes() + budget.savepointChargeBytes(target.heldRows());
        return new Rollback(releasedRows, discarded[0], discarded[1], true, rows, bytes);
    }

    /**
     * Removes a shared charge (a flushed group window) from every open savepoint's captured
     * budget, so a later rollback to a savepoint created before that flush restores the
     * remaining open-transaction charge instead of re-adding rows already committed.
     */
    void discountBudgetFromSavepoints(long rows, long bytes) {
        if ((rows <= 0L && bytes <= 0L) || savepoints.isEmpty()) {
            return;
        }
        java.util.List<Savepoint> adjusted = new java.util.ArrayList<>(savepoints.size());
        for (Savepoint sp : savepoints) {
            adjusted.add(new Savepoint(sp.ssn(), sp.snapshot(), sp.heldRows(),
                    Math.max(0L, sp.budgetRows() - rows),
                    Math.max(0L, sp.budgetBytes() - bytes)));
        }
        savepoints.clear();
        for (int i = adjusted.size() - 1; i >= 0; i--) {
            savepoints.push(adjusted.get(i));
        }
    }

    /**
     * A committed/discarded transaction drops its savepoint stack, so the snapshot-copy
     * charge those savepoints held must be returned to the shared budget. Without this a
     * group-commit window keeps every committed transaction's snapshot rows charged until
     * the whole group flushes and can trip the transaction limit falsely.
     */
    private void releaseSavepointSnapshotCharges() {
        if (budget == null || savepoints.isEmpty()) {
            return;
        }
        long heldRows = 0L;
        for (Savepoint savepoint : savepoints) {
            heldRows += savepoint.heldRows();
        }
        if (heldRows > 0) {
            budget.releaseSavepointSnapshot(heldRows);
        }
    }

    /** Drops everything buffered, savepoints included — a savepoint may never cross a commit. */
    void reset() {
        releaseSavepointSnapshotCharges();
        buffer.clear();
        savepoints.clear();
    }
}
