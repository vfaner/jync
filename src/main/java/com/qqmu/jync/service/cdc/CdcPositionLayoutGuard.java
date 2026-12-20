package com.qqmu.jync.service.cdc;

import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Guards positional row decoding against a source DDL that ran while the consumer was not
 * streaming. Shared by the single-target MySQL binding supplier and the fan-out capture's
 * binding supplier so both enforce the same rule: the column layout recorded with the resume
 * position must still match the live catalog, unless a DDL was seen on this connection.
 */
public final class CdcPositionLayoutGuard {

    /**
     * Layouts recorded with the resume position; empty until {@link #beginStream} runs.
     * Case-insensitive because the persisted spelling and the TABLE_MAP spelling may differ.
     */
    private Map<String, String> persistedLayouts = Collections.emptyMap();
    /**
     * Set by the first DDL this connection sees. A DDL Query event invalidates every cached
     * binding and the binlog does not say which table it touched, so after one the catalog
     * is known-newer than any earlier image — comparing it against the persisted layouts
     * would flag tables the DDL never touched. Checks resume at the next connection.
     */
    private final AtomicBoolean ddlSeen = new AtomicBoolean();

    public void beginStream(String persistedLayoutSignatures) {
        Map<String, String> decoded = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        decoded.putAll(CdcPositionStore.decodeLayoutSignatures(persistedLayoutSignatures));
        persistedLayouts = Collections.unmodifiableMap(decoded);
        ddlSeen.set(false);
    }

    /**
     * Refuses a binding whose ordered column list no longer matches the layout the position
     * was written with: the stream is about to replay row images that were encoded
     * positionally against the old layout, and the values would land in the wrong columns —
     * silently, since the count still matches for add/drop pairs.
     *
     * <p>Skipped when the table is unsupported (no PK: its rows are never decoded), when no
     * layout was recorded for it, and after a DDL on this connection. A null signature cannot
     * be compared and passes.
     */
    public void verify(CdcTableBinding binding) {
        if (binding == null || ddlSeen.get() || !binding.isApplicable()
                || binding.getLayoutSignature() == null) {
            return;
        }
        String expected = persistedLayouts.get(
                binding.getDatabase() + "." + binding.getTable());
        if (expected != null && !expected.equals(binding.getLayoutSignature())) {
            throw CdcSchemaDrift.failure(binding.getDatabase(), binding.getTable(),
                    "no longer matches the column layout recorded with the resume"
                            + " position (a DDL ran while the consumer was not"
                            + " streaming)");
        }
    }

    public void markDdl() {
        ddlSeen.set(true);
    }

    /**
     * True when a DDL has run since the last advance on this connection. The sink uses it to
     * REPLACE the persisted layouts instead of merging: the DDL's target is unknown, so
     * every untouched table's entry may now describe a layout that no longer exists.
     */
    public boolean consumeDdlSeen() {
        // getAndSet: the group-flush timer and the reader thread both consume it.
        return ddlSeen.getAndSet(false);
    }

    /** Non-consuming check, used to drop pre-DDL layout signatures before a flush. */
    public boolean peekDdlSeen() {
        return ddlSeen.get();
    }
}
