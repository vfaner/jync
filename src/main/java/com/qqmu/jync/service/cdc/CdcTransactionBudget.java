package com.qqmu.jync.service.cdc;

import java.util.Map;
import java.util.function.LongSupplier;

import com.qqmu.jync.config.SyncProperties;

/**
 * Bounds the memory one source transaction may buffer before Jync refuses it.
 *
 * <p>Every CDC engine applies one source transaction as one target commit, so its rows have
 * to sit in memory until the commit event arrives. A bulk {@code UPDATE}/{@code DELETE} or a
 * one-off data repair can therefore buffer millions of rows, exhaust the heap, and — because
 * {@code OutOfMemoryError} is caught by the handler's choke path and classified as
 * transient — reconnect and replay the very same transaction until the project parks in
 * ERROR. The cap turns that death spiral into one clear, fatal verdict a human can act on.
 *
 * <p>Counters are monotonic over the transaction: rows folded away by same-PK last-op-wins
 * are still counted. The cap is a safety valve, not an accounting figure — a transaction
 * that streamed more than the limit through one commit is the pathological case either way.
 * A limit of {@code 0} disables that dimension.
 *
 * <p>The budget also samples the JVM heap at transaction start so a trip can report the
 * observed heap growth: the byte estimate below underprices map entry overhead and differs
 * from what the transaction really cost. {@link CdcBudgetEscalation} uses it to decide
 * whether a raised limit would fit before replaying the transaction.
 */
final class CdcTransactionBudget {

    /**
     * Message fragment {@link CdcFailureClassifier} matches to park the project instead of
     * reconnecting: reconnecting replays the same transaction and fails the same way.
     */
    static final String TOO_LARGE_MARKER = "CDC transaction exceeds the configured buffer limit";

    /** Per-entry heap of a savepoint snapshot: map entry overhead plus the copied node. */
    private static final long SNAPSHOT_BYTES_PER_ROW = 48L;

    private final long maxRows;
    private final long maxBytes;
    /** Where the trip-time heap measurement comes from; a probe keeps the math testable. */
    private final LongSupplier usedHeap;
    private long startUsedHeap;
    private long rows;
    private long bytes;

    CdcTransactionBudget(long maxRows, long maxBytes) {
        this(maxRows, maxBytes, CdcBudgetEscalation::usedHeap);
    }

    CdcTransactionBudget(long maxRows, long maxBytes, LongSupplier usedHeap) {
        this.maxRows = Math.max(0L, maxRows);
        this.maxBytes = Math.max(0L, maxBytes);
        this.usedHeap = usedHeap;
        this.startUsedHeap = usedHeap.getAsLong();
    }

    /** The limits configured under {@code sync.cdc.*}. */
    static CdcTransactionBudget from(SyncProperties properties) {
        return new CdcTransactionBudget(properties.getCdc().getMaxTransactionRows(),
                properties.getCdc().getMaxTransactionBytes());
    }

    /** A budget that never trips; used by hand-built handlers in tests. */
    static CdcTransactionBudget unlimited() {
        return new CdcTransactionBudget(0L, 0L);
    }

    /**
     * Counts one buffered row and throws {@link CdcTransactionTooLargeException} once the
     * transaction crosses either limit.
     */
    void add(Map<String, Object> row) {
        if (maxRows == 0 && maxBytes == 0) {
            return;
        }
        rows++;
        bytes += estimateBytes(row);
        if ((maxRows > 0 && rows > maxRows) || (maxBytes > 0 && bytes > maxBytes)) {
            throw new CdcTransactionTooLargeException(rows, bytes, maxRows, maxBytes,
                    observedHeapGrowth());
        }
    }

    /**
     * Charges optional auxiliary state (an UPDATE before image) that is retained alongside
     * the row. Only the byte dimension applies: it is not a source row and must not count
     * against maxTransactionRows.
     */
    void addAuxiliaryBytes(Map<String, Object> row) {
        if ((maxRows == 0 && maxBytes == 0) || row == null) {
            return;
        }
        bytes += estimateBytes(row);
        if (maxBytes > 0 && bytes > maxBytes) {
            throw new CdcTransactionTooLargeException(rows, bytes, maxRows, maxBytes,
                    observedHeapGrowth());
        }
    }

    /** Charges queued auxiliary rows (op=3 before-images) against the row cap too. */
    void addAuxiliaryRows(long count) {
        if ((maxRows == 0 && maxBytes == 0) || count <= 0) {
            return;
        }
        rows += count;
        if (maxRows > 0 && rows > maxRows) {
            throw new CdcTransactionTooLargeException(rows, bytes, maxRows, maxBytes,
                    observedHeapGrowth());
        }
    }

    /** Releases queued auxiliary row charges when their paired op=4 consumes them. */
    void releaseAuxiliaryRows(long count) {
        if ((maxRows == 0 && maxBytes == 0) || count <= 0) {
            return;
        }
        rows = Math.max(0L, rows - count);
    }

    /** Releases auxiliary before-image bytes when the retained image is discarded. */
    void releaseAuxiliaryBytes(long bytes) {
        if (bytes <= 0L || (maxRows == 0 && maxBytes == 0)) {
            return;
        }
        this.bytes = Math.max(0L, this.bytes - bytes);
    }

    /** Heap the transaction demonstrably consumed since it started; never negative. */
    private long observedHeapGrowth() {
        long growth = usedHeap.getAsLong() - startUsedHeap;
        return Math.max(0L, growth);
    }

    /**
     * Counts the rows a savepoint just duplicated into a snapshot.
     *
     * <p>A savepoint has to copy the whole folded buffer, and the copies stay on the heap
     * until the transaction ends. A source transaction that sets a savepoint per row
     * therefore holds O(depth x rows) entries — everything the caller buffered, multiplied
     * by the number of open savepoints — while the row counter alone would still see a
     * modest transaction. Charging those copies here keeps the memory guard honest.
     *
     * @param heldRows entries the snapshot copied; nothing is charged for zero
     */
    void addSavepointSnapshot(long heldRows) {
        if ((maxRows == 0 && maxBytes == 0) || heldRows <= 0) {
            return;
        }
        rows += heldRows;
        // The snapshot copies the map/list layers but shares the row objects themselves, so
        // only the per-entry overhead is new heap.
        bytes += heldRows * SNAPSHOT_BYTES_PER_ROW;
        if ((maxRows > 0 && rows > maxRows) || (maxBytes > 0 && bytes > maxBytes)) {
            throw new CdcTransactionTooLargeException(rows, bytes, maxRows, maxBytes,
                    observedHeapGrowth(),
                    "a savepoint snapshot duplicated " + heldRows + " buffered row(s)");
        }
    }

    /** Row charge a savepoint snapshot of {@code heldRows} adds to this budget. */
    long savepointChargeRows(long heldRows) {
        return (maxRows == 0 && maxBytes == 0) ? 0L : Math.max(0L, heldRows);
    }

    /** Byte charge a savepoint snapshot of {@code heldRows} adds to this budget. */
    long savepointChargeBytes(long heldRows) {
        return (maxRows == 0 && maxBytes == 0) ? 0L
                : Math.max(0L, heldRows) * SNAPSHOT_BYTES_PER_ROW;
    }

    /**
     * Releases the copy charge of a savepoint snapshot that was replaced, released or
     * rolled back past. Original buffered rows stay charged (streamed rows are monotonic
     * over the transaction); only the duplicate map entries that no longer exist on the
     * heap are returned, so repeated SAVEPOINT/RELEASE cycles cannot trip the cap falsely.
     */
    void releaseSavepointSnapshot(long heldRows) {
        if ((maxRows == 0 && maxBytes == 0) || heldRows <= 0) {
            return;
        }
        rows = Math.max(0L, rows - heldRows);
        bytes = Math.max(0L, bytes - heldRows * SNAPSHOT_BYTES_PER_ROW);
    }

    /**
     * Releases the charge of rows discarded by ROLLBACK TO SAVEPOINT. Those rows are no
     * longer buffered; if the source replays them the new rows are charged again, so
     * keeping the old charge double-counts a retry loop against the limit.
     */
    void releaseRolledBackRows(long rolledBackRows, long rolledBackBytes) {
        if ((maxRows == 0 && maxBytes == 0)
                || (rolledBackRows <= 0 && rolledBackBytes <= 0)) {
            return;
        }
        rows = Math.max(0L, rows - Math.max(0L, rolledBackRows));
        bytes = Math.max(0L, bytes - Math.max(0L, rolledBackBytes));
    }

    /**
     * Restores the counters to the state captured at a savepoint. A rollback makes every
     * row, before-image and snapshot charge added after that point disappear together; a
     * per-object delta estimate cannot tell a merged partial row from a brand-new one.
     */
    void restore(long rows, long bytes) {
        this.rows = Math.max(0L, rows);
        this.bytes = Math.max(0L, bytes);
    }

    /** Current monotonic row charge; used to release a discarded transaction's delta. */
    long usedRows() {
        return rows;
    }

    /** Current monotonic byte charge; used to release a discarded transaction's delta. */
    long usedBytes() {
        return bytes;
    }

    /** Starts accounting for the next source transaction. */
    void reset() {
        rows = 0;
        bytes = 0;
        startUsedHeap = usedHeap.getAsLong();
    }

    /**
     * Rough heap footprint of one mapped row. Values above the spill threshold were already
     * replaced by a small replay handle, so only in-memory payloads need estimating.
     */
    static long estimateBytes(Map<String, Object> row) {
        if (row instanceof CompactRow compact) {
            // Compact row: object + shared schema ref + values array header, much smaller
            // than a hash map's per-entry nodes. The array has one slot per schema column
            // even when most are ABSENT (sparse UPDATE images), so count every slot.
            long size = 40L + 8L * compact.values.length;
            for (Object value : compact.values) {
                if (value != CompactRow.ABSENT) {
                    size += valueBytes(value);
                }
            }
            Map<String, Object> overflow = compact.overflowEntries();
            if (overflow != null) {
                for (Object value : overflow.values()) {
                    size += valueBytes(value);
                }
            }
            return size;
        }
        long size = 16L; // map entry overhead
        for (Object value : row.values()) {
            size += valueBytes(value);
        }
        return size;
    }

    private static long valueBytes(Object value) {
        if (value instanceof CharSequence text) {
            return 2L * text.length();
        }
        if (value instanceof byte[] binary) {
            return binary.length;
        }
        return 32L;
    }

    /** Fatal, non-transient: retrying replays the same transaction and cannot succeed. */
    static final class CdcTransactionTooLargeException extends IllegalStateException {
        private final long rows;
        private final long bytes;
        private final long maxRows;
        private final long maxBytes;
        private final long observedHeapGrowth;

        CdcTransactionTooLargeException(long rows, long bytes, long maxRows, long maxBytes,
                                        long observedHeapGrowth) {
            this(rows, bytes, maxRows, maxBytes, observedHeapGrowth, null);
        }

        CdcTransactionTooLargeException(long rows, long bytes, long maxRows, long maxBytes,
                                        long observedHeapGrowth, String detail) {
            super(message(rows, bytes, maxRows, maxBytes, observedHeapGrowth, detail));
            this.rows = rows;
            this.bytes = bytes;
            this.maxRows = maxRows;
            this.maxBytes = maxBytes;
            this.observedHeapGrowth = Math.max(0L, observedHeapGrowth);
        }

        /** Rows buffered when the budget tripped. */
        long rows() {
            return rows;
        }

        /** Estimated bytes buffered when the budget tripped. */
        long bytes() {
            return bytes;
        }

        long maxRows() {
            return maxRows;
        }

        long maxBytes() {
            return maxBytes;
        }

        /** Heap growth measured from transaction start to the trip; never negative. */
        long observedHeapGrowth() {
            return observedHeapGrowth;
        }

        private static String message(long rows, long bytes, long maxRows, long maxBytes,
                                      long observedHeapGrowth, String detail) {
            boolean rowTripped = maxRows > 0 && rows > maxRows;
            boolean byteTripped = maxBytes > 0 && bytes > maxBytes;
            String dimension = rowTripped && byteTripped ? "rows+bytes"
                    : rowTripped ? "rows" : "bytes";
            StringBuilder text = new StringBuilder(TOO_LARGE_MARKER)
                    .append(": ").append(rows).append(" row(s), about ").append(bytes)
                    .append(" byte(s) buffered for one source transaction")
                    .append(detail == null ? "" : "; " + detail)
                    .append(" (limits: ")
                    .append(describe(maxRows, "rows")).append(", ")
                    .append(describe(maxBytes, "bytes"))
                    .append("; tripped on ").append(dimension)
                    .append("; observed heap growth about ")
                    .append(Math.max(0L, observedHeapGrowth)).append(" byte(s))");
            // Suggest only the dimension(s) that actually crossed: raising the other one
            // does not help, and a number next to it reads like advice to change it too.
            text.append(". Suggested: ");
            boolean first = true;
            if (rowTripped) {
                text.append("sync.cdc.max-transaction-rows >= ")
                        .append(recommended(maxRows, rows));
                first = false;
            }
            if (byteTripped) {
                if (!first) {
                    text.append(", ");
                }
                text.append("sync.cdc.max-transaction-bytes >= ")
                        .append(recommended(maxBytes, bytes));
            }
            text.append(" with a JVM heap that holds them (about 3x the buffered estimate);"
                    + " if automatic escalation is enabled, it may already be at its ceiling"
                    + " (min(4x configured, configured share of max heap)), so raise both the"
                    + " limit and the JVM heap, apply the source transaction in smaller"
                    + " batches, or switch this project to polling capture.");
            return text.toString();
        }

        /** Half again the observed amount: room for a rerun, not a guess at a new ceiling. */
        private static long recommended(long limit, long trip) {
            if (limit <= 0) {
                return 0L;
            }
            long observed = Math.max(limit, trip);
            long grown = observed > Long.MAX_VALUE / 3 * 2 ? Long.MAX_VALUE : observed * 3 / 2;
            return Math.max(limit, grown);
        }

        private static String describe(long limit, String unit) {
            return limit == 0 ? "unlimited " + unit : limit + " " + unit;
        }
    }
}
