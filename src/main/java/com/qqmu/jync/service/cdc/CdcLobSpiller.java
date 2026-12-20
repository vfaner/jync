package com.qqmu.jync.service.cdc;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.io.StringReader;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.service.lob.LobBinder;
import com.qqmu.jync.service.lob.LobReadPolicy;
import com.qqmu.jync.service.lob.LobSpillSession;
import com.qqmu.jync.service.lob.LobSpillStore;
import com.qqmu.jync.service.lob.LobStreams;
import com.qqmu.jync.service.lob.LobValue;
import com.qqmu.jync.service.converter.VendorTypeMap;
import com.qqmu.jync.service.sync.ColumnCleanser;

import lombok.extern.slf4j.Slf4j;

/**
 * Replaces oversized cells in a buffered CDC row with a replayable on-disk handle.
 *
 * <p>CDC buffers a whole source transaction in memory until the commit boundary. One
 * {@code LONGTEXT} row is harmless; a bulk load of them is not. Values above
 * {@code sync.lob.cdc-spill-threshold-bytes} are written to the spill directory and the
 * buffer keeps only the handle. The write side binds handles like any other LOB value, and
 * because a spilled value is replayable it can be bound more than once (emulated upsert,
 * at-least-once replay).
 *
 * <p>Two kinds of column are deliberately left in memory: primary keys (the transaction
 * fold compares them and the delete path re-binds them) and columns a hand-written column
 * rule touches (the rules are String-only, so a streamed value would silently skip them).
 * Those are exactly the columns the polling engine force-inlines.
 *
 * <p>Ownership: one spiller spans one buffered transaction. Its owner closes it on every
 * path that clears the buffer; a failed flush keeps it open so the retained buffer stays
 * readable, and {@link #close()} releases everything at once.
 */
@Slf4j
public final class CdcLobSpiller implements AutoCloseable {

    private final LobSpillStore store;
    private final long thresholdBytes;
    private final SyncConfig config;
    /**
     * Where the table's compiled column rules come from. A spiller lives one transaction,
     * but the rules are a pure function of the configuration: the owning holder passes a
     * run-scoped cache so a stream that spills every commit compiles each rule once.
     */
    private final Function<String, ColumnCleanser> cleansers;
    /**
     * JSON columns stay in memory when the target rejects a streamed JSON parameter
     * (MySQL's driver sends it as a binary string). Spilling one would move the failure
     * from the buffer to the target write.
     */
    private final boolean keepJsonInline;
    private final LobReadPolicy streamPolicy;

    /** binding -> upper-cased names of columns that must stay in memory (PKs + ruled). */
    private final Map<CdcTableBinding, Set<String>> forceInline = new HashMap<>();

    private LobSpillSession session;
    private boolean closed;
    /** True when the most recent spill(row) call substituted at least one LobValue. */
    private boolean lastSpillReplaced;

    /** A shared no-op spiller: hot paths request it per row, so never allocate per call. */
    private static final CdcLobSpiller DISABLED =
            new CdcLobSpiller(null, 0L, null, null, false);

    /** A spiller that changes nothing; keeps every existing call site on the old path. */
    public static CdcLobSpiller disabled() {
        return DISABLED;
    }

    public CdcLobSpiller(LobSpillStore store, long thresholdBytes, SyncConfig config) {
        this(store, thresholdBytes, config, null, false);
    }

    /**
     * @param cleansers table name -> compiled column rules; {@code null} compiles the rules
     *                  for every spiller, which is what hand-built call sites keep doing
     */
    public CdcLobSpiller(LobSpillStore store, long thresholdBytes, SyncConfig config,
                         Function<String, ColumnCleanser> cleansers) {
        this(store, thresholdBytes, config, cleansers, false);
    }

    public CdcLobSpiller(LobSpillStore store, long thresholdBytes, SyncConfig config,
                         Function<String, ColumnCleanser> cleansers, boolean keepJsonInline) {
        this.store = store;
        this.thresholdBytes = Math.max(0L, thresholdBytes);
        this.config = config;
        this.cleansers = cleansers;
        this.keepJsonInline = keepJsonInline;
        this.streamPolicy = enabled()
                ? LobReadPolicy.forTable("cdc", LobReadPolicy.Mode.SPILL, thresholdBytes,
                        0L, java.util.List.of())
                : null;
    }

    public boolean enabled() {
        return store != null && thresholdBytes > 0;
    }

    /**
     * Rewrites oversized text/binary values in place and returns the same map. Ordinary
     * values and already-spilled handles are left untouched.
     */
    public Map<String, Object> spill(CdcTableBinding binding, Map<String, Object> row) {
        lastSpillReplaced = false;
        if (!enabled() || row == null) {
            return row;
        }
        Set<String> keepInline = forceInline(binding);
        if (row instanceof CompactRow compact) {
            String[] names = compact.schema.names;
            for (int i = 0; i < compact.values.length; i++) {
                Object value = compact.values[i];
                if (value == CompactRow.ABSENT) {
                    continue;
                }
                Object spilled = spilledValue(names[i], value, keepInline);
                if (spilled != value) {
                    compact.values[i] = spilled;
                    lastSpillReplaced = true;
                }
            }
            Map<String, Object> overflow = compact.overflowEntries();
            if (overflow != null) {
                for (Map.Entry<String, Object> entry : overflow.entrySet()) {
                    Object spilled = spilledValue(entry.getKey(), entry.getValue(), keepInline);
                    if (spilled != entry.getValue()) {
                        entry.setValue(spilled);
                        lastSpillReplaced = true;
                    }
                }
            }
            return row;
        }
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            Object spilled = spilledValue(entry.getKey(), entry.getValue(), keepInline);
            if (spilled != entry.getValue()) {
                entry.setValue(spilled);
                lastSpillReplaced = true;
            }
        }
        return row;
    }

    /** Whether the last {@link #spill} call substituted a LobValue handle. */
    public boolean lastSpillReplaced() {
        return lastSpillReplaced;
    }

    /**
     * Whether a source cell may be streamed straight into the spill path instead of being
     * materialized by a driver getter first. PK/ruled/JSON inline columns keep the old path.
     */
    public boolean canStreamColumn(CdcTableBinding binding, String column) {
        return enabled() && column != null && !forceInline(binding).contains(column);
    }

    /** Streams a text LOB, spilling above threshold; inline values return as String. */
    public Object readTextStream(CdcTableBinding binding, String column, Reader source)
            throws IOException {
        if (source == null) {
            return null;
        }
        try {
            return LobStreams.readText(source, streamPolicy, session());
        } catch (IOException | RuntimeException e) {
            throw e;
        }
    }

    /** Streams a binary LOB, spilling above threshold; inline values return as byte[]. */
    public Object readBinaryStream(CdcTableBinding binding, String column, InputStream source)
            throws IOException {
        if (source == null) {
            return null;
        }
        return LobStreams.readBinary(source, streamPolicy, session());
    }

    /** Returns the value to keep; a distinct instance means the caller must store it. */
    private Object spilledValue(String key, Object value, Set<String> keepInline) {
        // Check the cheap type/size bounds first: the inline set is case-insensitive, and
        // most cells are short strings, numbers or temporals that can never spill. Only a
        // value that actually crossed the threshold pays the set lookup.
        if (value instanceof String text) {
            // UTF-8 is at most 3 bytes per UTF-16 code unit, so this O(1) bound decides the
            // common short string without scanning it.
            if (text.length() * 3L <= thresholdBytes) {
                return value;
            }
            if (keepInline.contains(key)) {
                return value;
            }
            return LobBinder.utf8ByteLength(text) > thresholdBytes ? spillText(text) : value;
        }
        if (value instanceof byte[] bytes) {
            if (bytes.length <= thresholdBytes || keepInline.contains(key)) {
                return value;
            }
            return spillBinary(bytes);
        }
        // LobValue is already spilled; every other type is never spilled.
        return value;
    }

    private LobValue spillText(String text) {
        try {
            return session().spillText(new StringReader(text));
        } catch (IOException e) {
            throw new IllegalStateException("Cannot spill a CDC text value to "
                    + "sync.lob.spill-dir", e);
        }
    }

    private LobValue spillBinary(byte[] bytes) {
        try {
            return session().spillBinary(new ByteArrayInputStream(bytes));
        } catch (IOException e) {
            throw new IllegalStateException("Cannot spill a CDC binary value to "
                    + "sync.lob.spill-dir", e);
        }
    }

    /** Bytes this transaction (or folded group) has spilled so far; 0 when disabled. */
    long spilledBytes() {
        return session == null ? 0L : session.spilledBytes();
    }

    private LobSpillSession session() {
        if (closed) {
            throw new IllegalStateException("CDC LOB spiller is already closed");
        }
        if (session == null) {
            session = store.open();
        }
        return session;
    }

    private Set<String> forceInline(CdcTableBinding binding) {
        return forceInline.computeIfAbsent(binding, b -> {
            Set<String> names = new java.util.TreeSet<>(String.CASE_INSENSITIVE_ORDER);
            for (String pk : b.pkNames()) {
                addName(names, pk);
            }
            if (keepJsonInline && b.getMeta() != null) {
                for (com.qqmu.jync.dto.meta.ColumnMeta column : b.getMeta().getColumns()) {
                    if (column != null && VendorTypeMap.isJsonTypeName(column.getTypeName())) {
                        addName(names, column.getName());
                    }
                }
            }
            ColumnCleanser cleanser = cleansers == null
                    ? ColumnCleanser.forTable(config, b.getTable())
                    : cleansers.apply(b.getTable());
            for (String column : cleanser.columns()) {
                addName(names, column);
            }
            return names;
        });
    }

    private static void addName(Set<String> names, String column) {
        if (column != null) {
            names.add(column);
        }
    }

    /** Releases every value this transaction spilled; idempotent. */
    @Override
    public void close() {
        if (!enabled() || closed) {
            return;
        }
        closed = true;
        if (session != null) {
            session.close();
            session = null;
        }
    }
}
