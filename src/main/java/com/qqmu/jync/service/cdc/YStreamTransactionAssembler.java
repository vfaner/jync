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

    private final CdcTransactionBuffer buffer = new CdcTransactionBuffer();
    private final Deque<Savepoint> savepoints = new ArrayDeque<>();

    /** 一个 savepoint 快照及其 SSN；回滚按 SSN 匹配具体 savepoint。 */
    private record Savepoint(long ssn, CdcTransactionBuffer snapshot) {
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
        savepoints.push(new Savepoint(ssn, buffer.copy()));
        return heldRows;
    }

    /** Restores the innermost savepoint; a stray rollback (no savepoint) is a no-op. */
    void rollbackToSavepoint() {
        rollbackToSavepoint(0L);
    }

    /**
     * Rolls back to the savepoint with the given SSN, discarding younger savepoints. A stack
     * with no SSNs could only restore the most recent savepoint — a ROLLBACK TO an older one
     * would restore the wrong snapshot and resurrect rolled-back rows.
     */
    void rollbackToSavepoint(long ssn) {
        if (ssn <= 0) {
            // No SSN available (runtime class without getSsn): restore the innermost
            // savepoint. Treating 0 as "older than every real SSN" popped the whole stack
            // and restored nothing, letting rolled-back rows commit.
            Savepoint top = savepoints.peekFirst();
            if (top != null) {
                buffer.restoreFrom(top.snapshot());
            }
            return;
        }
        while (!savepoints.isEmpty() && savepoints.peekFirst().ssn() > ssn) {
            savepoints.pollFirst();
        }
        Savepoint target = savepoints.peekFirst();
        if (target != null) {
            buffer.restoreFrom(target.snapshot());
        }
    }

    boolean isEmpty() {
        return buffer.isEmpty();
    }

    /** Moves deletes/partial images from a stale binding to its refreshed one. */
    void rebind(CdcTableBinding from, CdcTableBinding to) {
        buffer.rebind(from, to);
    }

    /** The transaction's rows, leaving the assembler ready for the next BEGIN. */
    CdcTransactionBuffer take() {
        CdcTransactionBuffer taken = buffer.copy();
        reset();
        return taken;
    }

    /** Drops everything buffered, savepoints included — a savepoint may never cross a commit. */
    void reset() {
        buffer.clear();
        savepoints.clear();
    }
}
