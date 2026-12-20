package com.qqmu.jync.service.cdc;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
        /**
         * Keys of {@link #upserts} whose captured image omitted columns not in the capture
         * instance (or the source's unchanged LOBs): applied update-only by the applier.
         */
        private final Set<List<Object>> partialKeys = new LinkedHashSet<>();
        private boolean trackBefore;
        private Map<List<Object>, Map<String, Object>> beforeImages;

        Buffer() {
            this(false);
        }

        Buffer(boolean trackBefore) {
            this.trackBefore = trackBefore;
        }

        boolean tracksBefore() {
            return trackBefore;
        }

        Map<String, Object> beforeFor(CdcTableBinding binding, Map<String, Object> row) {
            if (!trackBefore || beforeImages == null || binding == null || row == null) {
                return null;
            }
            return beforeImages.get(CdcPrimaryKey.of(row, binding));
        }

        /** @return true when a non-null before image was newly retained. */
        private boolean rememberBefore(List<Object> key, Map<String, Object> before) {
            if (!trackBefore) {
                return false;
            }
            if (beforeImages == null) {
                beforeImages = new LinkedHashMap<>();
            }
            if (!beforeImages.containsKey(key)) {
                beforeImages.put(key, before);
                return before != null;
            }
            return false;
        }

        /** @return the previous retained before image (nullable) overwritten by this delete. */
        private Map<String, Object> rememberDelete(List<Object> key) {
            if (!trackBefore) {
                return null;
            }
            if (beforeImages == null) {
                beforeImages = new LinkedHashMap<>();
            }
            return beforeImages.put(key, null);
        }

        /** Net upserts (full and partial) in the order of each key's last occurrence. */
        List<Map<String, Object>> upserts() {
            return new ArrayList<>(upserts.values());
        }

        /** Net upserts carrying every binding column; normal upsert path. */
        List<Map<String, Object>> fullUpserts() {
            if (partialKeys.isEmpty()) {
                return upserts();
            }
            List<Map<String, Object>> rows = new ArrayList<>(upserts.size());
            for (Map.Entry<List<Object>, Map<String, Object>> entry : upserts.entrySet()) {
                if (!partialKeys.contains(entry.getKey())) {
                    rows.add(entry.getValue());
                }
            }
            return rows;
        }

        /** Net upserts whose image omitted columns; applied as update-only statements. */
        List<Map<String, Object>> partialUpserts() {
            if (partialKeys.isEmpty()) {
                return List.of();
            }
            List<Map<String, Object>> rows = new ArrayList<>(partialKeys.size());
            for (List<Object> key : partialKeys) {
                Map<String, Object> row = upserts.get(key);
                if (row != null) {
                    rows.add(row);
                }
            }
            return rows;
        }

        boolean isPartial(List<Object> key) {
            return partialKeys.contains(key);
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
            if (other.trackBefore) {
                this.trackBefore = true;
            }
            for (Map.Entry<List<Object>, Map<String, Object>> e : other.deletes.entrySet()) {
                rememberDelete(e.getKey());
                upserts.remove(e.getKey());
                partialKeys.remove(e.getKey());
                deletes.put(e.getKey(), e.getValue());
            }
            for (Map.Entry<List<Object>, Map<String, Object>> e : other.upserts.entrySet()) {
                deletes.remove(e.getKey());
                Map<String, Object> before = other.beforeImages == null
                        ? null : other.beforeImages.get(e.getKey());
                rememberBefore(e.getKey(), before);
                if (other.isPartial(e.getKey())) {
                    partialUpsert(e.getKey(), e.getValue());
                } else {
                    upsert(e.getKey(), e.getValue());
                }
            }
        }

        private void upsert(List<Object> key, Map<String, Object> row) {
            upserts.remove(key);
            partialKeys.remove(key);
            upserts.put(key, row);
        }

        private void partialUpsert(List<Object> key, Map<String, Object> row) {
            Map<String, Object> existing = upserts.remove(key);
            if (existing == null) {
                upserts.put(key, row);
                partialKeys.add(key);
                return;
            }
            upserts.put(key, mergeRow(existing, row));
            // Existing full stays full; existing partial stays partial.
        }
    }

    /** txLsn (ascending) -> binding -> folded buffer. */
    private final TreeMap<String, Map<CdcTableBinding, Buffer>> byTx = new TreeMap<>();
    /** binding -> FIFO queue of op=3 before-images awaiting their paired op=4. A set-based
     *  UPDATE emits several op=3 rows before their op=4 counterparts; a single slot overwrote
     *  all but the last, mis-pairing moved-PK updates and leaving ghost rows on the target. */
    private final Map<CdcTableBinding, PendingBefore> pendingBefore = new LinkedHashMap<>();

    /**
     * Queued op=3 images, indexed both in FIFO order and by normalized PK so an op=4
     * whose unchanged key matches finds its own before-image even when several rows of one
     * log record share __$seqval and the database returns them in arbitrary order.
     */
    private static final class PendingBefore {
        private record Entry(List<Object> key, Map<String, Object> row) { }

        private final ArrayDeque<Entry> all = new ArrayDeque<>();
        private final Map<List<Object>, ArrayDeque<Entry>> byKey = new LinkedHashMap<>();

        void add(List<Object> key, Map<String, Object> row) {
            Entry entry = new Entry(key, row);
            all.addLast(entry);
            byKey.computeIfAbsent(key, k -> new ArrayDeque<>()).addLast(entry);
        }

        Map<String, Object> pollMatching(List<Object> key) {
            ArrayDeque<Entry> queue = byKey.get(key);
            if (queue == null || queue.isEmpty()) {
                return null;
            }
            Entry entry = queue.pollFirst();
            if (queue.isEmpty()) {
                byKey.remove(key);
            }
            all.remove(entry);
            return entry.row();
        }

        Map<String, Object> pollFirst() {
            Entry entry = all.pollFirst();
            if (entry == null) {
                return null;
            }
            ArrayDeque<Entry> queue = byKey.get(entry.key());
            if (queue != null) {
                queue.remove(entry);
                if (queue.isEmpty()) {
                    byKey.remove(entry.key());
                }
            }
            return entry.row();
        }

        boolean isEmpty() {
            return all.isEmpty();
        }
    }

    /** txLsn -> per-transaction buffer cap; see {@link CdcTransactionBudget}. */
    private final Map<String, CdcTransactionBudget> budgets = new LinkedHashMap<>();
    private final long maxTransactionRows;
    private final long maxTransactionBytes;
    private boolean trackBefore;

    SqlServerTxFold() {
        this(0L, 0L);
    }

    SqlServerTxFold(long maxTransactionRows, long maxTransactionBytes) {
        this.maxTransactionRows = maxTransactionRows;
        this.maxTransactionBytes = maxTransactionBytes;
    }

    /** Enables tracking complete op=3 pre-images for the net upsert rows. */
    void setTrackBefore(boolean value) {
        this.trackBefore = value;
    }

    void accept(String txLsn, CdcTableBinding binding, int op, Map<String, Object> row) {
        accept(txLsn, binding, op, row, false);
    }

    /**
     * @param partial true when the row came from a capture instance that does not carry
     *                every binding column (op=4 update-after only; partial inserts are
     *                rejected by the scan loop)
     * @return false when the row was deliberately skipped (partial insert or key move),
     *         so the caller can count it as a missing-column skip
     */
    boolean accept(String txLsn, CdcTableBinding binding, int op, Map<String, Object> row,
                   boolean partial) {
        switch (op) {
            case 3:
                // Update-before: never applied on its own; the paired op=4 decides whether
                // the old PK needs a delete. Index by PK when possible and keep FIFO for
                // moved-key updates. Charge both byte and row caps now so an all-op3
                // emission cannot buffer a huge before-image set before the first op4.
                pendingBefore.computeIfAbsent(binding, k -> new PendingBefore())
                        .add(CdcPrimaryKey.of(row, binding), row);
                budget(txLsn).addAuxiliaryBytes(row);
                budget(txLsn).addAuxiliaryRows(1);
                return true;
            case 4: {
                PendingBefore befores = pendingBefore.get(binding);
                Map<String, Object> before = befores == null ? null
                        : befores.pollMatching(CdcPrimaryKey.of(row, binding));
                if (before == null && befores != null) {
                    before = befores.pollFirst();
                }
                if (befores != null && befores.isEmpty()) {
                    pendingBefore.remove(binding);
                }
                if (before != null) {
                    // The op3 enqueue charge is released here; if the image is retained as
                    // a before-image, appendUpsert charges it again in the buffer budget.
                    budget(txLsn).releaseAuxiliaryBytes(
                            CdcTransactionBudget.estimateBytes(before));
                    budget(txLsn).releaseAuxiliaryRows(1);
                }
                if (befores != null && befores.isEmpty()) {
                    pendingBefore.remove(binding);
                }
                boolean keyChanged = before != null
                        && CdcPrimaryKey.changed(before, row, binding);
                if (partial) {
                    if (keyChanged) {
                        // The new key has no target row yet; update-only cannot create it
                        // without the omitted columns. Skip the pair (old row stays on target).
                        return false;
                    }
                    appendPartialUpsert(txLsn, buffer(txLsn, binding), binding, row);
                    return true;
                }
                Buffer buf = buffer(txLsn, binding);
                Map<String, Object> fullBefore = trackBefore && before != null
                        && CdcBeforeImages.containsAllColumns(before, binding) ? before : null;
                appendUpsert(txLsn, buf, binding, row, fullBefore);
                if (keyChanged) {
                    appendDelete(txLsn, buf, binding, keyRow(binding, before));
                }
                return true;
            }
            case 1:
                appendDelete(txLsn, buffer(txLsn, binding), binding, row);
                return true;
            case 2:
                if (partial) {
                    return false;   // no full row to insert; never overwrite with NULLs
                }
                appendUpsert(txLsn, buffer(txLsn, binding), binding, row, null);
                return true;
            default:
                log.warn("Ignoring SQL Server CDC row with unknown __$operation {}"
                        + " on {}.{}", op, binding.getDatabase(), binding.getTable());
                return true;
        }
    }

    /** Transactions in txLsn ascending order; values are the per-binding buffers. */
    Map<String, Map<CdcTableBinding, Buffer>> ordered() {
        return byTx;
    }

    /** Releases one applied transaction's budget entry once its rows were flushed. */
    void forgetBudget(String txLsn) {
        budgets.remove(txLsn);
    }

    private Buffer buffer(String txLsn, CdcTableBinding binding) {
        return byTx.computeIfAbsent(txLsn, k -> new LinkedHashMap<>())
                .computeIfAbsent(binding, k -> new Buffer(trackBefore));
    }

    private void appendUpsert(String txLsn, Buffer buf, CdcTableBinding binding,
                              Map<String, Object> row, Map<String, Object> before) {
        List<Object> key = CdcPrimaryKey.of(row, binding);
        if (buf.rememberBefore(key, before)) {
            budget(txLsn).addAuxiliaryBytes(before);
        }
        // remove-then-put: the last image wins and moves to the end (source order), and
        // the fold stays linear regardless of how many keys a transaction touches.
        buf.deletes.remove(key);
        buf.upserts.remove(key);
        buf.partialKeys.remove(key);
        buf.upserts.put(key, row);
        budget(txLsn).add(row);
    }

    private void appendPartialUpsert(String txLsn, Buffer buf, CdcTableBinding binding,
                                     Map<String, Object> row) {
        List<Object> key = CdcPrimaryKey.of(row, binding);
        buf.rememberBefore(key, null);
        buf.deletes.remove(key);
        Map<String, Object> existing = buf.upserts.remove(key);
        if (existing == null) {
            buf.upserts.put(key, row);
            buf.partialKeys.add(key);
        } else {
            // Same merge semantics as CdcTransactionBuffer: a later partial image fills
            // columns into the existing entry; an existing full entry stays full.
            buf.upserts.put(key, mergeRow(existing, row));
        }
        budget(txLsn).add(row);
    }

    private static Map<String, Object> keyRow(CdcTableBinding binding,
                                              Map<String, Object> row) {
        Map<String, Object> key = new java.util.LinkedHashMap<>();
        for (String pk : binding.pkNames()) {
            key.put(pk, row.get(pk));
        }
        return key;
    }

    private static Map<String, Object> mergeRow(Map<String, Object> existing,
                                                Map<String, Object> row) {
        Map<String, Object> merged;
        if (existing instanceof CompactRow compact) {
            merged = compact.schema.newRow(existing);
        } else {
            merged = new LinkedHashMap<>(existing);
        }
        merged.putAll(row);
        return merged;
    }

    private void appendDelete(String txLsn, Buffer buf, CdcTableBinding binding,
                              Map<String, Object> row) {
        List<Object> key = CdcPrimaryKey.of(row, binding);
        Map<String, Object> previousBefore = buf.rememberDelete(key);
        if (previousBefore != null) {
            budget(txLsn).releaseAuxiliaryBytes(
                    CdcTransactionBudget.estimateBytes(previousBefore));
        }
        buf.upserts.remove(key);
        buf.partialKeys.remove(key);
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
