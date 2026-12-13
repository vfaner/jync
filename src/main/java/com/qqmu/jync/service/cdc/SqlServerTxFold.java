package com.qqmu.jync.service.cdc;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import lombok.extern.slf4j.Slf4j;

/**
 * P0-6: order-preserving fold of one drain's SQL Server CDC row events.
 *
 * <p>Rows must be accepted in source order — per capture instance that is
 * {@code ORDER BY __$start_lsn, __$seqval} (the drain SQL guarantees it). Within one
 * transaction (one {@code __$start_lsn}) the fold keeps, per binding, the NET effect
 * of everything that happened, using the same semantics as the MySQL handler's FIX C:
 *
 * <ul>
 *   <li>op=1 (delete) → the row's PK leaves the upsert list and enters the delete
 *       list: DELETE-then-INSERT of one PK ends as an upsert, not as a lost row;</li>
 *   <li>op=2 (insert) / op=4 (update-after) → the PK leaves the delete list and
 *       enters the upsert list;</li>
 *   <li>op=3 (update-before) → parked as this binding's before-image; the paired
 *       op=4 compares PKs and, when the PK moved, adds a delete of the OLD key —
 *       without it an UPDATE that changes the PK leaves a ghost row on the target.</li>
 * </ul>
 *
 * <p>Applying upserts before deletes per transaction makes even PK chains
 * (1→2→3 within one tx) land on the source's final state: upsert(3), delete(1),
 * delete(2) — a row 2 that pre-existed on the target is removed, exactly like the
 * source's UPDATE took it away.
 *
 * <p>Transactions iterate in txLsn ascending order (a {@code 0x}-prefixed fixed-width
 * lowercase hex string from {@code CONVERT(varchar, lsn, 1)} — lexicographic order IS
 * LSN order), so flushing in iteration order keeps {@code advanceLsn} monotonic even
 * when several capture instances contributed to one drain.
 */
@Slf4j
final class SqlServerTxFold {

    /** One binding's folded net changes inside one transaction, keyed by PK. */
    static final class Buffer {
        private final Map<List<Object>, Map<String, Object>> upserts = new LinkedHashMap<>();
        private final Map<List<Object>, Map<String, Object>> deletes = new LinkedHashMap<>();

        /** Net upserts in the order of each key's last occurrence; a fresh list per call. */
        List<Map<String, Object>> upserts() {
            return new ArrayList<>(upserts.values());
        }

        /** Net deletes in the order of each key's last occurrence; a fresh list per call. */
        List<Map<String, Object>> deletes() {
            return new ArrayList<>(deletes.values());
        }


        /**
         * Folds another transaction's net changes into this accumulator. Each Buffer holds
         * at most one operation per key, so applying the newer buffer's deletes then upserts
         * makes the later source transaction's operation win for every shared key. This is
         * what makes an opt-in group commit (several source transactions, one target
         * transaction) land on the same final state as per-transaction commits.
         */
        void mergeFrom(Buffer other) {
            for (Map.Entry<List<Object>, Map<String, Object>> e : other.deletes.entrySet()) {
                upserts.remove(e.getKey());
                deletes.put(e.getKey(), e.getValue());
            }
            for (Map.Entry<List<Object>, Map<String, Object>> e : other.upserts.entrySet()) {
                deletes.remove(e.getKey());
                upserts.put(e.getKey(), e.getValue());
            }
        }
    }

    /** txLsn (ascending) -> binding -> folded buffer. */
    private final TreeMap<String, Map<CdcTableBinding, Buffer>> byTx = new TreeMap<>();
    /** binding -> FIFO queue of op=3 before-images awaiting their paired op=4. A set-based
     *  UPDATE emits several op=3 rows before their op=4 counterparts; a single slot overwrote
     *  all but the last, mis-pairing moved-PK updates and leaving ghost rows on the target. */
    private final Map<CdcTableBinding, Deque<Map<String, Object>>> pendingBefore =
            new LinkedHashMap<>();

    /** txLsn -> per-transaction buffer cap; see {@link CdcTransactionBudget}. */
    private final Map<String, CdcTransactionBudget> budgets = new LinkedHashMap<>();
    private final long maxTransactionRows;
    private final long maxTransactionBytes;

    SqlServerTxFold() {
        this(0L, 0L);
    }

    SqlServerTxFold(long maxTransactionRows, long maxTransactionBytes) {
        this.maxTransactionRows = maxTransactionRows;
        this.maxTransactionBytes = maxTransactionBytes;
    }

    void accept(String txLsn, CdcTableBinding binding, int op, Map<String, Object> row) {
        switch (op) {
            case 3:
                // Update-before: never applied on its own; the paired op=4 decides whether
                // the old PK needs a delete. Queue FIFO so the k-th op=4 pairs with the k-th
                // op=3 — correct whether the capture interleaves per row or emits all op=3
                // then all op=4 (a single slot overwrote all but the last).
                pendingBefore.computeIfAbsent(binding, k -> new ArrayDeque<>()).addLast(row);
                return;
            case 4: {
                Buffer buf = buffer(txLsn, binding);
                appendUpsert(txLsn, buf, binding, row);
                Deque<Map<String, Object>> befores = pendingBefore.get(binding);
                Map<String, Object> before = befores == null || befores.isEmpty()
                        ? null : befores.pollFirst();
                if (befores != null && befores.isEmpty()) {
                    pendingBefore.remove(binding);
                }
                if (before != null && CdcPrimaryKey.changed(before, row, binding)) {
                    appendDelete(txLsn, buf, binding, before);
                }
                return;
            }
            case 1:
                appendDelete(txLsn, buffer(txLsn, binding), binding, row);
                return;
            case 2:
                appendUpsert(txLsn, buffer(txLsn, binding), binding, row);
                return;
            default:
                log.warn("Ignoring SQL Server CDC row with unknown __$operation {}"
                        + " on {}.{}", op, binding.getDatabase(), binding.getTable());
        }
    }

    /** Transactions in txLsn ascending order; values are the per-binding buffers. */
    Map<String, Map<CdcTableBinding, Buffer>> ordered() {
        return byTx;
    }

    private Buffer buffer(String txLsn, CdcTableBinding binding) {
        return byTx.computeIfAbsent(txLsn, k -> new LinkedHashMap<>())
                .computeIfAbsent(binding, k -> new Buffer());
    }

    private void appendUpsert(String txLsn, Buffer buf, CdcTableBinding binding,
                              Map<String, Object> row) {
        List<Object> key = CdcPrimaryKey.of(row, binding);
        // remove-then-put: the last image wins and moves to the end (source order), and
        // the fold stays linear regardless of how many keys a transaction touches.
        buf.deletes.remove(key);
        buf.upserts.remove(key);
        buf.upserts.put(key, row);
        budget(txLsn).add(row);
    }

    private void appendDelete(String txLsn, Buffer buf, CdcTableBinding binding,
                              Map<String, Object> row) {
        List<Object> key = CdcPrimaryKey.of(row, binding);
        buf.upserts.remove(key);
        buf.deletes.remove(key);
        buf.deletes.put(key, row);
        budget(txLsn).add(row);
    }

    /** Per-transaction accounting: one source transaction is applied as one target commit. */
    private CdcTransactionBudget budget(String txLsn) {
        return budgets.computeIfAbsent(txLsn,
                k -> new CdcTransactionBudget(maxTransactionRows, maxTransactionBytes));
    }
}
