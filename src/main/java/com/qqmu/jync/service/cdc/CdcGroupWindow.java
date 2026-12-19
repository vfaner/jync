package com.qqmu.jync.service.cdc;

/**
 * Accumulates several source transactions' folded buffers for one target commit.
 *
 * <p>Used by the session-oriented engines (Oracle/达梦 LogMiner and YStream) that commit
 * per source transaction by default. Adding a transaction folds it into the window with
 * {@link CdcTransactionBuffer#mergeFrom}, so a row's net effect across the window is its
 * last operation (an upsert after a delete resurrects it, a delete after an upsert removes
 * it). The window commits when it reaches its transaction or row budget, or when the caller
 * flushes it at a cursor boundary.
 *
 * <p>Single-threaded by contract (the consumer's drain loop), like the other CDC helpers.
 */
final class CdcGroupWindow {

    private CdcTransactionBuffer buffer = new CdcTransactionBuffer();
    private final int maxTransactions;
    private final long maxRows;
    private CdcTransactionBudget budget;
    private int transactions;
    private long rows;

    CdcGroupWindow(int maxTransactions, long maxRows) {
        this(maxTransactions, maxRows, null);
    }

    CdcGroupWindow(int maxTransactions, long maxRows, CdcTransactionBudget budget) {
        this.maxTransactions = Math.max(1, maxTransactions);
        this.maxRows = maxRows;
        setBudget(budget);
    }

    void setBudget(CdcTransactionBudget budget) {
        this.budget = budget;
        if (budget != null) {
            buffer.trackBudgetWithoutCharging(budget);
        }
    }

    /**
     * Folds one committed source transaction into the window. Empty transactions still
     * count towards the transaction budget: they carry a position that must eventually be
     * advanced (YStream commits with no row changes), even though they add no rows.
     */
    void add(CdcTransactionBuffer transaction) {
        transactions++;
        if (transaction == null || transaction.isEmpty()) {
            return;
        }
        buffer.mergeFrom(transaction);
        rows += transaction.size();
    }

    boolean shouldFlush() {
        return transactions > 0
                && (transactions >= maxTransactions || (maxRows > 0 && rows >= maxRows));
    }

    boolean isEmpty() {
        return buffer.isEmpty();
    }

    /** Whether any transaction (even an empty one) is folded into the window. */
    boolean hasTransactions() {
        return transactions > 0;
    }

    int size() {
        return buffer.size();
    }

    /**
     * Returns the window's folded buffer and resets the window. The buffer is swapped rather
     * than copied; row maps are immutable once buffered, so the caller may apply the result
     * while the next window starts filling.
     */
    CdcTransactionBuffer take() {
        CdcTransactionBuffer taken = buffer;
        buffer = new CdcTransactionBuffer();
        buffer.trackBefore(taken.tracksBefore());
        if (budget != null) {
            buffer.trackBudgetWithoutCharging(budget);
        }
        transactions = 0;
        rows = 0;
        return taken;
    }

    void clear() {
        buffer.clear();
        transactions = 0;
        rows = 0;
    }
}
