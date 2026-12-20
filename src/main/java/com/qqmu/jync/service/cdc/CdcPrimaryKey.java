package com.qqmu.jync.service.cdc;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Primary-key identity for row folding: which buffered change a row collides with, and
 * whether an UPDATE actually moved its key.
 *
 * <p>{@code byte[]} is the one mapped value type without value equality — MySQL
 * BINARY/VARBINARY/BLOB columns and SQL Server binary/varbinary arrive as a fresh array
 * per row image, so {@code Objects.equals} (and {@code List.equals} over a PK tuple)
 * compares identities and answers "different" for two images of the SAME key. That
 * misreads every ordinary UPDATE on a binary-PK table as a key move — the folded buffer
 * then holds an upsert of the after-image plus a delete of the old key, and the applier's
 * upsert-before-delete order deletes the row it just wrote — and it defeats same-key
 * folding for DELETE+INSERT (REPLACE). {@link ByteBuffer#wrap(byte[])} compares its
 * remaining bytes, giving the key the value semantics the rest of the maps already have.
 */
final class CdcPrimaryKey {

    private CdcPrimaryKey() {
    }

    /** The row's PK tuple, canonicalized so binary primary keys compare by content. */
    static List<Object> of(Map<String, Object> row, CdcTableBinding binding) {
        List<String> pkNames = binding.pkNames();
        if (row instanceof CompactRow compact) {
            CompactRow.RowSchema keySchema = binding.keyRowSchema();
            if (compact.schema == keySchema || compact.schema.sameColumns(keySchema)) {
                // Key-only rows are in pkNames order: read the slots directly.
                if (pkNames.size() == 1) {
                    return java.util.Collections.singletonList(
                            comparable(compact.valueAt(0)));
                }
                List<Object> key = new ArrayList<>(pkNames.size());
                for (int i = 0; i < pkNames.size(); i++) {
                    key.add(comparable(compact.valueAt(i)));
                }
                return key;
            }
            CompactRow.RowSchema rowSchema = binding.rowSchema();
            if (compact.schema == rowSchema || compact.schema.sameColumns(rowSchema)) {
                int[] indexes = binding.pkRowSchemaIndexes();
                if (pkNames.size() == 1 && indexes.length == 1 && indexes[0] >= 0) {
                    // Most tables have a single-column PK; a singleton list needs no
                    // ArrayList, and the direct slot read skips hashing the column name.
                    return java.util.Collections.singletonList(
                            comparable(compact.valueAt(indexes[0])));
                }
                if (indexes.length == pkNames.size()) {
                    boolean allMapped = true;
                    for (int index : indexes) {
                        if (index < 0) {
                            allMapped = false;
                            break;
                        }
                    }
                    if (allMapped) {
                        List<Object> key = new ArrayList<>(indexes.length);
                        for (int index : indexes) {
                            key.add(comparable(compact.valueAt(index)));
                        }
                        return key;
                    }
                }
            }
        }
        if (pkNames.size() == 1) {
            // Most tables have a single-column PK; a singleton list keeps the folding key
            // without allocating an ArrayList and its backing array for every buffered row.
            return java.util.Collections.singletonList(comparable(row.get(pkNames.get(0))));
        }
        List<Object> key = new ArrayList<>(pkNames.size());
        for (String pk : pkNames) {
            key.add(comparable(row.get(pk)));
        }
        return key;
    }

    /** True when any PK column's value differs between the before- and after-images. */
    static boolean changed(Map<String, Object> before, Map<String, Object> after,
                           CdcTableBinding binding) {
        for (String pk : binding.pkNames()) {
            if (!Objects.equals(comparable(before.get(pk)), comparable(after.get(pk)))) {
                return true;
            }
        }
        return false;
    }

    private static Object comparable(Object value) {
        return value instanceof byte[] ? ByteBuffer.wrap((byte[]) value) : value;
    }
}
