package com.qqmu.jync.service.cdc;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * One source transaction's buffered changes, shared by the Oracle and PostgreSQL engines.
 *
 * <p>Rows are folded by primary key as they arrive: a row's net effect inside the
 * transaction is its LAST image, and it is either an upsert or a delete, never both. The
 * buffers are keyed maps rather than scanned lists, so folding a transaction that touches
 * every key twice — a bulk {@code REPLACE}/{@code MERGE}, a data repair — stays linear; the
 * list version was O(n²) on exactly that shape.
 *
 * <p>Iteration order is the order of each key's last occurrence. Upserts are applied before
 * deletes (the applier's contract), which is what makes PK chains (1→2→3 in one
 * transaction) land on the source's final state.
 */
final class CdcTransactionBuffer {

    private final Map<CdcTableBinding, Map<List<Object>, Map<String, Object>>> upserts =
            new LinkedHashMap<>();
    private final Map<CdcTableBinding, Map<List<Object>, Map<String, Object>>> deletes =
            new LinkedHashMap<>();
    /**
     * Bindings the transaction truncated, mapped to whether the source asked for
     * {@code RESTART IDENTITY}. Rows buffered before the TRUNCATE are discarded: the
     * truncate already erased them on the source. Rows after it stay in the upsert/delete
     * maps and are applied after the truncate at flush time.
     */
    private final Map<CdcTableBinding, Boolean> truncates = new LinkedHashMap<>();
    /**
     * Keys of {@link #upserts} that are still incomplete — an UPDATE whose unchanged TOASTed
     * columns the stream could not carry. A later full image replaces the entry and clears
     * the mark; the applier runs a marked row as update-only.
     */
    private final Map<CdcTableBinding, Set<List<Object>>> partialUpsertKeys =
            new LinkedHashMap<>();
    /**
     * Lazily populated only when the target asked for before-images. Keeps the first
     * pre-update image per net upsert key (a reserved null means the key was first seen by an
     * insert/delete, so the net effect must not report a before-image). Untouched when off.
     */
    private boolean trackBefore;
    /** Optional byte budget charged when a new before image is retained. */
    private CdcTransactionBudget budget;
    /** False for a merged group buffer: source buffers already charged its before images. */
    private boolean chargeBefore = true;
    /** Lazily allocated on the first tracked change, so default-off buffers stay unchanged. */
    private Map<CdcTableBinding, Map<List<Object>, Map<String, Object>>> beforeImages;

    void trackBefore(boolean value) {
        this.trackBefore = value;
    }

    void trackBudget(CdcTransactionBudget budget) {
        this.budget = budget;
        this.chargeBefore = true;
    }

    /** For a group destination: release superseded images from the shared budget, never recharge. */
    void trackBudgetWithoutCharging(CdcTransactionBudget budget) {
        this.budget = budget;
        this.chargeBefore = false;
    }

    boolean tracksBefore() {
        return trackBefore;
    }

    /** Pre-update image attached to the net upsert row; null when absent/disabled. */
    Map<String, Object> beforeFor(CdcTableBinding binding, Map<String, Object> row) {
        if (!trackBefore || beforeImages == null || binding == null || row == null) {
            return null;
        }
        Map<List<Object>, Map<String, Object>> images = beforeImages.get(binding);
        return images == null ? null
                : images.get(CdcPrimaryKey.of(row, binding));
    }

    void upsert(CdcTableBinding binding, Map<String, Object> row) {
        upsert(binding, row, null);
    }

    void upsert(CdcTableBinding binding, Map<String, Object> row, Map<String, Object> before) {
        upsertByKey(binding, CdcPrimaryKey.of(row, binding), row, before);
    }

    void upsertByKey(CdcTableBinding binding, List<Object> key,
                     Map<String, Object> row) {
        upsertByKey(binding, key, row, null);
    }

    private void upsertByKey(CdcTableBinding binding, List<Object> key,
                             Map<String, Object> row, Map<String, Object> before) {
        rememberBefore(binding, key, before);
        drop(deletes, binding, key);
        dropPartial(binding, key);
        // remove-then-put: the last image wins and moves to the end (source order), and the
        // superseded copy is not kept.
        Map<List<Object>, Map<String, Object>> buffered =
                upserts.computeIfAbsent(binding, k -> new LinkedHashMap<>());
        buffered.remove(key);
        buffered.put(key, row);
    }

    private void rememberBefore(CdcTableBinding binding, List<Object> key,
                                Map<String, Object> before) {
        if (!trackBefore) {
            return;
        }
        if (beforeImages == null) {
            beforeImages = new LinkedHashMap<>();
        }
        Map<List<Object>, Map<String, Object>> images =
                beforeImages.computeIfAbsent(binding, k -> new LinkedHashMap<>());
        if (!images.containsKey(key)) {
            images.put(key, before);
            if (before != null && budget != null && chargeBefore) {
                budget.addAuxiliaryBytes(before);
            }
        }
    }

    /**
     * An UPDATE whose row omits unchanged TOASTed columns (the stream carries no value for
     * them). Folding keeps at most one entry per key:
     * <ul>
     *   <li>no entry yet → the row is buffered and marked partial (update-only);</li>
     *   <li>a partial entry → its columns merge with this one, still partial;</li>
     *   <li>a full image → the partial columns merge into it, and the full image stays
     *       authoritative for the columns it carries.</li>
     * </ul>
     * A delete settles the key first (last operation wins), as with full upserts.
     */
    void partialUpsert(CdcTableBinding binding, Map<String, Object> row) {
        partialUpsertByKey(binding, CdcPrimaryKey.of(row, binding), row);
    }

    void partialUpsertByKey(CdcTableBinding binding, List<Object> key,
                            Map<String, Object> row) {
        partialUpsertByKey(binding, key, row, null);
    }

    private void partialUpsertByKey(CdcTableBinding binding, List<Object> key,
                                    Map<String, Object> row, Map<String, Object> before) {
        rememberBefore(binding, key, before);
        drop(deletes, binding, key);
        Map<List<Object>, Map<String, Object>> buffered =
                upserts.computeIfAbsent(binding, k -> new LinkedHashMap<>());
        Map<String, Object> existing = buffered.remove(key);
        if (existing == null) {
            // First image for this key: keep the producer's compact row as-is instead of
            // copying it into a LinkedHashMap for the lifetime of the transaction.
            buffered.put(key, row);
            partialKeys(binding).add(key);
            return;
        }
        Map<String, Object> merged = binding.rowSchema().newRow(existing);
        merged.putAll(row);
        buffered.put(key, merged);
        // The key already had an entry: an entry that was already full stays unmarked; a
        // partial one stays marked through the merge.
    }

    void delete(CdcTableBinding binding, Map<String, Object> row) {
        deleteByKey(binding, CdcPrimaryKey.of(row, binding), row);
    }

    void deleteByKey(CdcTableBinding binding, List<Object> key,
                     Map<String, Object> row) {
        if (trackBefore) {
            if (beforeImages == null) {
                beforeImages = new LinkedHashMap<>();
            }
            Map<String, Object> previous =
                    beforeImages.computeIfAbsent(binding, k -> new LinkedHashMap<>())
                            .put(key, null);
            if (previous != null && budget != null) {
                budget.releaseAuxiliaryBytes(CdcTransactionBudget.estimateBytes(previous));
            }
        }
        drop(upserts, binding, key);
        dropPartial(binding, key);
        Map<List<Object>, Map<String, Object>> buffered =
                deletes.computeIfAbsent(binding, k -> new LinkedHashMap<>());
        buffered.remove(key);
        buffered.put(key, row);
    }

    /**
     * Records a TRUNCATE of {@code binding}. Everything buffered for that table before this
     * event is wiped on the source, so drop it here too; later operations of the same
     * transaction are buffered normally and applied after the truncate.
     */
    void truncate(CdcTableBinding binding, boolean restartIdentity) {
        if (binding == null) {
            return;
        }
        // A metadata refresh can rebind rows touched before a DDL to a new binding object;
        // clear every binding for the same qualified table, not only this identity, or
        // pre-ALTER rows would be applied after the TRUNCATE.
        String table = binding.qualifiedName();
        java.util.List<CdcTableBinding> sameTable = new java.util.ArrayList<>();
        for (CdcTableBinding candidate : upserts.keySet()) {
            if (candidate != binding && table.equalsIgnoreCase(candidate.qualifiedName())) {
                sameTable.add(candidate);
            }
        }
        for (CdcTableBinding candidate : deletes.keySet()) {
            if (candidate != binding && !sameTable.contains(candidate)
                    && table.equalsIgnoreCase(candidate.qualifiedName())) {
                sameTable.add(candidate);
            }
        }
        for (CdcTableBinding candidate : partialUpsertKeys.keySet()) {
            if (candidate != binding && !sameTable.contains(candidate)
                    && table.equalsIgnoreCase(candidate.qualifiedName())) {
                sameTable.add(candidate);
            }
        }
        if (beforeImages != null) {
            for (CdcTableBinding candidate : beforeImages.keySet()) {
                if (candidate != binding && !sameTable.contains(candidate)
                        && table.equalsIgnoreCase(candidate.qualifiedName())) {
                    sameTable.add(candidate);
                }
            }
        }
        for (CdcTableBinding candidate : truncates.keySet()) {
            if (candidate != binding && !sameTable.contains(candidate)
                    && table.equalsIgnoreCase(candidate.qualifiedName())) {
                sameTable.add(candidate);
            }
        }
        boolean restart = restartIdentity;
        for (CdcTableBinding candidate : sameTable) {
            upserts.remove(candidate);
            deletes.remove(candidate);
            partialUpsertKeys.remove(candidate);
            dropBeforeBinding(candidate);
            Boolean previous = truncates.remove(candidate);
            restart = restart || Boolean.TRUE.equals(previous);
        }
        upserts.remove(binding);
        deletes.remove(binding);
        partialUpsertKeys.remove(binding);
        dropBeforeBinding(binding);
        truncates.put(binding, restart || Boolean.TRUE.equals(truncates.get(binding)));
    }

    private void dropBeforeBinding(CdcTableBinding binding) {
        if (beforeImages == null) {
            return;
        }
        Map<List<Object>, Map<String, Object>> images = beforeImages.remove(binding);
        if (images == null || budget == null) {
            return;
        }
        for (Map<String, Object> before : images.values()) {
            if (before != null) {
                budget.releaseAuxiliaryBytes(CdcTransactionBudget.estimateBytes(before));
            }
        }
    }

    /** Truncated bindings -> RESTART IDENTITY flag; empty for the ordinary row path. */
    Map<CdcTableBinding, Boolean> truncates() {
        return truncates.isEmpty() ? Map.of() : new LinkedHashMap<>(truncates);
    }

    private Set<List<Object>> partialKeys(CdcTableBinding binding) {
        return partialUpsertKeys.computeIfAbsent(binding, k -> new LinkedHashSet<>());
    }

    private boolean isPartial(CdcTableBinding binding, List<Object> key) {
        Set<List<Object>> keys = partialUpsertKeys.get(binding);
        return keys != null && keys.contains(key);
    }

    private void dropPartial(CdcTableBinding binding, List<Object> key) {
        Set<List<Object>> keys = partialUpsertKeys.get(binding);
        if (keys != null) {
            keys.remove(key);
            if (keys.isEmpty()) {
                partialUpsertKeys.remove(binding);
            }
        }
    }

    /**
     * Moves everything buffered under a stale binding to its refreshed one.
     *
     * <p>Buffers key by binding identity, and a mid-transaction metadata refresh builds a
     * new object. Without this, one primary key can sit in two buckets: the fold misses the
     * pair and the apply order (full upserts, then partial upserts, then deletes) applies
     * the older image after the newer one — reverting columns, or deleting a row the source
     * still has. Only partial (update-only) images and deletes move; a full image keeps its
     * original column set. When the refreshed binding already holds the key, that newer
     * image wins and the stale one is discarded.
     */
    void rebind(CdcTableBinding from, CdcTableBinding to) {
        if (from == null || to == null || from == to) {
            return;
        }
        moveUpserts(from, to);
        moveDeletes(from, to);
        moveTruncates(from, to);
    }

    private void moveTruncates(CdcTableBinding from, CdcTableBinding to) {
        Boolean restart = truncates.remove(from);
        if (restart != null) {
            truncates.merge(to, restart, Boolean::logicalOr);
        }
    }

    private void moveUpserts(CdcTableBinding from, CdcTableBinding to) {
        Map<List<Object>, Map<String, Object>> stale = upserts.get(from);
        Set<List<Object>> stalePartials = partialUpsertKeys.get(from);
        if (stale == null || stale.isEmpty()
                || stalePartials == null || stalePartials.isEmpty()) {
            // Full images keep their original binding on purpose: one buffered before a
            // mid-transaction ADD COLUMN lacks the new column, and moving it would bind
            // that column as NULL. Only update-only (partial) images must move, because
            // they are applied after the full ones and would otherwise hit a stale binding.
            return;
        }
        Map<List<Object>, Map<String, Object>> destination =
                upserts.computeIfAbsent(to, k -> new LinkedHashMap<>());
        Set<List<Object>> destinationPartials = null;
        for (List<Object> key : new ArrayList<>(stalePartials)) {
            Map<String, Object> row = stale.get(key);
            stale.remove(key);
            stalePartials.remove(key);
            if (row == null || destination.containsKey(key)) {
                // A newer image under the refreshed binding wins; drop any stale before
                // reservation together with the discarded partial row.
                dropBefore(from, key);
                continue;
            }
            destination.put(key, row);
            moveBefore(from, to, key);
            if (destinationPartials == null) {
                destinationPartials = partialKeys(to);
            }
            destinationPartials.add(key);
        }
        if (stalePartials.isEmpty()) {
            partialUpsertKeys.remove(from);
        }
        if (stale.isEmpty()) {
            upserts.remove(from);
        }
    }

    private void moveDeletes(CdcTableBinding from, CdcTableBinding to) {
        Map<List<Object>, Map<String, Object>> moved = deletes.get(from);
        if (moved == null || moved.isEmpty()) {
            return;
        }
        deletes.remove(from);
        Map<List<Object>, Map<String, Object>> destination =
                deletes.computeIfAbsent(to, k -> new LinkedHashMap<>());
        Map<List<Object>, Map<String, Object>> destinationUpserts = upserts.get(to);
        for (Map.Entry<List<Object>, Map<String, Object>> entry : moved.entrySet()) {
            if (destination.containsKey(entry.getKey())
                    || (destinationUpserts != null
                            && destinationUpserts.containsKey(entry.getKey()))) {
                // A later image under the new binding already settled this key; discard
                // the old delete's before reservation too.
                dropBefore(from, entry.getKey());
                continue;
            }
            destination.put(entry.getKey(), entry.getValue());
            // A DELETE reserves a null before entry; move that reservation so a later
            // UPDATE under the refreshed binding still knows to omit before.
            moveBefore(from, to, entry.getKey());
        }
        if (destination.isEmpty()) {
            deletes.remove(to);
        }
    }

    private void moveBefore(CdcTableBinding from, CdcTableBinding to, List<Object> key) {
        if (beforeImages == null) {
            return;
        }
        Map<List<Object>, Map<String, Object>> stale = beforeImages.get(from);
        if (stale == null || !stale.containsKey(key)) {
            return;
        }
        Map<String, Object> value = stale.get(key);
        Map<List<Object>, Map<String, Object>> target =
                beforeImages.computeIfAbsent(to, k -> new LinkedHashMap<>());
        boolean moved = false;
        if (!target.containsKey(key)) {
            target.put(key, value);
            moved = true;
        }
        stale.remove(key);
        if (stale.isEmpty()) {
            beforeImages.remove(from);
        }
        if (!moved && value != null && budget != null) {
            budget.releaseAuxiliaryBytes(CdcTransactionBudget.estimateBytes(value));
        }
    }

    private void dropBefore(CdcTableBinding binding, List<Object> key) {
        if (beforeImages == null) {
            return;
        }
        Map<List<Object>, Map<String, Object>> images = beforeImages.get(binding);
        if (images == null) {
            return;
        }
        Map<String, Object> removed = images.remove(key);
        if (images.isEmpty()) {
            beforeImages.remove(binding);
        }
        if (removed != null && budget != null) {
            budget.releaseAuxiliaryBytes(CdcTransactionBudget.estimateBytes(removed));
        }
    }

    /** Removes one key, dropping the binding's map once it holds nothing — {@link #isEmpty}
     * and {@link #upserts()}/{@link #deletes()} must not report a table the transaction no
     * longer touches. */
    private static void drop(
            Map<CdcTableBinding, Map<List<Object>, Map<String, Object>>> direction,
            CdcTableBinding binding, List<Object> key) {
        Map<List<Object>, Map<String, Object>> buffered = direction.get(binding);
        if (buffered == null) {
            return;
        }
        buffered.remove(key);
        if (buffered.isEmpty()) {
            direction.remove(binding);
        }
    }

    boolean isEmpty() {
        return upserts.isEmpty() && deletes.isEmpty() && truncates.isEmpty();
    }

    /** Net buffered rows in both directions, for diagnostics. */
    int size() {
        int size = 0;
        for (Map<List<Object>, Map<String, Object>> rows : upserts.values()) {
            size += rows.size();
        }
        for (Map<List<Object>, Map<String, Object>> rows : deletes.values()) {
            size += rows.size();
        }
        return size;
    }

    void clear() {
        upserts.clear();
        deletes.clear();
        truncates.clear();
        partialUpsertKeys.clear();
        beforeImages = null;
    }

    /**
     * Net upserts that still lack unchanged TOASTed columns, per binding. The applier runs
     * these as update-only statements so the target keeps those columns' current values.
     */
    Map<CdcTableBinding, List<Map<String, Object>>> partialUpserts() {
        if (partialUpsertKeys.isEmpty()) {
            return Map.of();
        }
        Map<CdcTableBinding, List<Map<String, Object>>> copy = new LinkedHashMap<>();
        partialUpsertKeys.forEach((binding, keys) -> {
            Map<List<Object>, Map<String, Object>> buffered = upserts.get(binding);
            if (buffered == null) {
                return;
            }
            List<Map<String, Object>> rows = new ArrayList<>(keys.size());
            for (List<Object> key : keys) {
                Map<String, Object> row = buffered.get(key);
                if (row != null) {
                    rows.add(row);
                }
            }
            if (!rows.isEmpty()) {
                copy.put(binding, rows);
            }
        });
        return copy;
    }

    /**
     * Keyed full-upsert view for apply paths that also need before images: the map already
     * owns each row's canonical PK tuple, so callers avoid rebuilding it per row.
     */
    Map<CdcTableBinding, Map<List<Object>, Map<String, Object>>> fullUpsertEntries() {
        if (partialUpsertKeys.isEmpty()) {
            return upserts;
        }
        Map<CdcTableBinding, Map<List<Object>, Map<String, Object>>> out = new LinkedHashMap<>();
        upserts.forEach((binding, buffered) -> {
            Map<List<Object>, Map<String, Object>> rows = new LinkedHashMap<>();
            for (Map.Entry<List<Object>, Map<String, Object>> entry : buffered.entrySet()) {
                if (!isPartial(binding, entry.getKey())) {
                    rows.put(entry.getKey(), entry.getValue());
                }
            }
            if (!rows.isEmpty()) {
                out.put(binding, rows);
            }
        });
        return out;
    }

    /** Before image looked up by the canonical key the folded map already owns. */
    Map<String, Object> beforeForKey(CdcTableBinding binding, List<Object> key) {
        if (!trackBefore || beforeImages == null || binding == null || key == null) {
            return null;
        }
        Map<List<Object>, Map<String, Object>> images = beforeImages.get(binding);
        return images == null ? null : images.get(key);
    }

    /** Net upserts that carry every binding column (the ordinary full upsert path). */
    Map<CdcTableBinding, List<Map<String, Object>>> fullUpserts() {
        if (partialUpsertKeys.isEmpty()) {
            // The common path: no partial row was seen, so every upsert is a full image. The
            // key rebuild below would run 100k times per large transaction for nothing.
            return upserts();
        }
        Map<CdcTableBinding, List<Map<String, Object>>> full = new LinkedHashMap<>();
        upserts.forEach((binding, buffered) -> {
            List<Map<String, Object>> rows = new ArrayList<>(buffered.size());
            // The buffered map is keyed by the row's primary key, so the partial check reads
            // the entry key straight — rebuilding the PK from the row for every buffered row
            // (100k allocations per large transaction) bought nothing.
            for (Map.Entry<List<Object>, Map<String, Object>> entry : buffered.entrySet()) {
                if (!isPartial(binding, entry.getKey())) {
                    rows.add(entry.getValue());
                }
            }
            if (!rows.isEmpty()) {
                full.put(binding, rows);
            }
        });
        return full;
    }

    /**
     * An independent copy of this buffer — the YStream engine's SAVEPOINT snapshot.
     *
     * <p>Oracle and PostgreSQL never need one: their streams carry no savepoints. YStream
     * does, and a folded buffer cannot "unfold" the image it overwrote, so the only honest
     * {@code ROLLBACK TO SAVEPOINT} is restoring a copy taken at that savepoint. Row maps
     * are treated as immutable once buffered (every producer builds a fresh map per row),
     * so the copy duplicates the maps and lists, never the rows.
     */
    CdcTransactionBuffer copy() {
        CdcTransactionBuffer copy = new CdcTransactionBuffer();
        copy.trackBefore = trackBefore;
        copy.budget = budget;
        copy.chargeBefore = chargeBefore;
        copyInto(upserts, copy.upserts);
        copyInto(deletes, copy.deletes);
        copy.truncates.putAll(truncates);
        partialUpsertKeys.forEach((binding, keys) ->
                copy.partialUpsertKeys.put(binding, new LinkedHashSet<>(keys)));
        if (beforeImages != null) {
            copy.beforeImages = new LinkedHashMap<>();
            copyBeforeInto(beforeImages, copy.beforeImages);
        }
        return copy;
    }

    /**
     * Folds another transaction's buffer into this one, preserving "last operation per key
     * wins" across the transaction boundary. A later upsert drops an earlier delete and
     * vice versa; partial (update-only) images merge exactly as they do inside one
     * transaction. Used by LogMiner/YStream group commit, where several source
     * transactions share one target commit.
     */
    void mergeFrom(CdcTransactionBuffer other) {
        if (other == null || other == this) {
            return;
        }
        if (other.trackBefore) {
            this.trackBefore = true;
        }
        // A later transaction's TRUNCATE supersedes everything buffered before it; apply
        // the truncate markers first, then fold that transaction's subsequent rows.
        for (Map.Entry<CdcTableBinding, Boolean> entry : other.truncates.entrySet()) {
            truncate(entry.getKey(), Boolean.TRUE.equals(entry.getValue()));
        }
        for (Map.Entry<CdcTableBinding, Map<List<Object>, Map<String, Object>>> entry
                : other.upserts.entrySet()) {
            CdcTableBinding binding = entry.getKey();
            Set<List<Object>> partial = other.partialUpsertKeys.get(binding);
            Map<List<Object>, Map<String, Object>> otherBefore = other.beforeImages == null
                    ? null : other.beforeImages.get(binding);
            Map<List<Object>, Map<String, Object>> destinationBefore =
                    beforeImages == null ? null : beforeImages.get(binding);
            for (Map.Entry<List<Object>, Map<String, Object>> row : entry.getValue().entrySet()) {
                Map<String, Object> before = otherBefore == null
                        ? null : otherBefore.get(row.getKey());
                if (before != null && budget != null && destinationBefore != null
                        && destinationBefore.containsKey(row.getKey())) {
                    // The destination already holds a before reservation/image (first update
                    // wins, or an insert/delete marker), so rememberBefore will discard this
                    // transaction's image; release its charge from the shared group budget.
                    budget.releaseAuxiliaryBytes(CdcTransactionBudget.estimateBytes(before));
                }
                if (partial != null && partial.contains(row.getKey())) {
                    partialUpsertByKey(binding, row.getKey(), row.getValue(), before);
                } else {
                    upsertByKey(binding, row.getKey(), row.getValue(), before);
                }
            }
        }
        for (Map.Entry<CdcTableBinding, Map<List<Object>, Map<String, Object>>> entry
                : other.deletes.entrySet()) {
            for (Map.Entry<List<Object>, Map<String, Object>> row : entry.getValue().entrySet()) {
                deleteByKey(entry.getKey(), row.getKey(), row.getValue());
            }
        }
    }

    /**
     * Counts rows currently buffered that the target snapshot does not hold (by identity)
     * and estimates their heap bytes. ROLLBACK TO SAVEPOINT drops them from the buffer;
     * callers release their transaction-budget charge so a retry loop cannot trip the cap.
     */
    long[] discardedAgainst(CdcTransactionBuffer snapshot) {
        java.util.IdentityHashMap<Map<String, Object>, Boolean> kept =
                new java.util.IdentityHashMap<>();
        for (Map<List<Object>, Map<String, Object>> rows : snapshot.upserts.values()) {
            for (Map<String, Object> row : rows.values()) {
                kept.put(row, Boolean.TRUE);
            }
        }
        for (Map<List<Object>, Map<String, Object>> rows : snapshot.deletes.values()) {
            for (Map<String, Object> row : rows.values()) {
                kept.put(row, Boolean.TRUE);
            }
        }
        long removedRows = 0;
        long removedBytes = 0;
        for (Map<List<Object>, Map<String, Object>> rows : upserts.values()) {
            for (Map<String, Object> row : rows.values()) {
                if (!kept.containsKey(row)) {
                    removedRows++;
                    removedBytes += CdcTransactionBudget.estimateBytes(row);
                }
            }
        }
        for (Map<List<Object>, Map<String, Object>> rows : deletes.values()) {
            for (Map<String, Object> row : rows.values()) {
                if (!kept.containsKey(row)) {
                    removedRows++;
                    removedBytes += CdcTransactionBudget.estimateBytes(row);
                }
            }
        }
        // Before images are charged as auxiliary bytes, not rows; release those dropped by
        // the rollback too so a savepoint retry loop cannot falsely trip maxTransactionBytes.
        if (beforeImages != null) {
            java.util.IdentityHashMap<Map<String, Object>, Boolean> keptBefore =
                    new java.util.IdentityHashMap<>();
            if (snapshot.beforeImages != null) {
                for (Map<List<Object>, Map<String, Object>> images : snapshot.beforeImages.values()) {
                    for (Map<String, Object> before : images.values()) {
                        if (before != null) {
                            keptBefore.put(before, Boolean.TRUE);
                        }
                    }
                }
            }
            for (Map<List<Object>, Map<String, Object>> images : beforeImages.values()) {
                for (Map<String, Object> before : images.values()) {
                    if (before != null && !keptBefore.containsKey(before)) {
                        removedBytes += CdcTransactionBudget.estimateBytes(before);
                    }
                }
            }
        }
        return new long[]{removedRows, removedBytes};
    }

    /** Replaces this buffer's contents with {@code snapshot}'s, charging restored before-images. */
    void restoreFrom(CdcTransactionBuffer snapshot) {
        restoreFrom(snapshot, true);
    }

    /**
     * Replaces this buffer's contents with {@code snapshot}'s (which stays untouched).
     *
     * <p>{@code chargeBefore=false} is for savepoint rollbacks whose caller also restores the
     * exact budget counters captured at the savepoint. Charging here first could trip
     * {@code maxTransactionBytes} on rows added after the savepoint that are about to be
     * discarded, and would double count the restored before-images anyway.
     */
    void restoreFrom(CdcTransactionBuffer snapshot, boolean chargeBefore) {
        CdcTransactionBudget liveBudget = budget;
        boolean liveChargeBefore = this.chargeBefore;
        // A before image released by a delete inside the savepoint must be charged again
        // when the snapshot restores it; otherwise repeated delete/rollback cycles retain
        // images without counting them against maxTransactionBytes.
        if (chargeBefore) {
            chargeRestoredBeforeImages(snapshot);
        }
        clear();
        trackBefore = snapshot.trackBefore;
        // The live buffer may have been rebound to an escalated budget after a savepoint
        // snapshot was taken; restoring old rows must not downgrade that budget.
        budget = liveBudget;
        this.chargeBefore = liveChargeBefore;
        copyInto(snapshot.upserts, upserts);
        copyInto(snapshot.deletes, deletes);
        truncates.putAll(snapshot.truncates);
        snapshot.partialUpsertKeys.forEach((binding, keys) ->
                partialUpsertKeys.put(binding, new LinkedHashSet<>(keys)));
        if (snapshot.beforeImages != null) {
            beforeImages = new LinkedHashMap<>();
            copyBeforeInto(snapshot.beforeImages, beforeImages);
        }
    }

    private void chargeRestoredBeforeImages(CdcTransactionBuffer snapshot) {
        if (budget == null || snapshot.beforeImages == null) {
            return;
        }
        java.util.IdentityHashMap<Map<String, Object>, Boolean> current =
                new java.util.IdentityHashMap<>();
        if (beforeImages != null) {
            for (Map<List<Object>, Map<String, Object>> images : beforeImages.values()) {
                for (Map<String, Object> before : images.values()) {
                    if (before != null) {
                        current.put(before, Boolean.TRUE);
                    }
                }
            }
        }
        for (Map<List<Object>, Map<String, Object>> images : snapshot.beforeImages.values()) {
            for (Map<String, Object> before : images.values()) {
                if (before != null && !current.containsKey(before)) {
                    budget.addAuxiliaryBytes(before);
                }
            }
        }
    }

    private static void copyBeforeInto(
            Map<CdcTableBinding, Map<List<Object>, Map<String, Object>>> source,
            Map<CdcTableBinding, Map<List<Object>, Map<String, Object>>> destination) {
        source.forEach((binding, images) ->
                destination.put(binding, new LinkedHashMap<>(images)));
    }

    private static void copyInto(
            Map<CdcTableBinding, Map<List<Object>, Map<String, Object>>> source,
            Map<CdcTableBinding, Map<List<Object>, Map<String, Object>>> destination) {
        source.forEach((binding, rows) ->
                destination.put(binding, new LinkedHashMap<>(rows)));
    }

    /** Net upserts per binding, ready to apply; a fresh map with fresh lists per call. */
    /** Keyed upsert entries for callers that need the canonical PK tuple. */
    Map<CdcTableBinding, Map<List<Object>, Map<String, Object>>> upsertEntries() {
        return upserts;
    }

    Map<CdcTableBinding, List<Map<String, Object>>> upserts() {
        return materialize(upserts);
    }

    /** Net deletes per binding, ready to apply; a fresh map with fresh lists per call. */
    Map<CdcTableBinding, List<Map<String, Object>>> deletes() {
        return materialize(deletes);
    }

    private static Map<CdcTableBinding, List<Map<String, Object>>> materialize(
            Map<CdcTableBinding, Map<List<Object>, Map<String, Object>>> source) {
        Map<CdcTableBinding, List<Map<String, Object>>> copy = new LinkedHashMap<>();
        source.forEach((binding, rows) -> copy.put(binding, new ArrayList<>(rows.values())));
        return copy;
    }
}
