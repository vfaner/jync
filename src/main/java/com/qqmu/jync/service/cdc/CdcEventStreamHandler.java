package com.qqmu.jync.service.cdc;

import java.io.IOException;
import java.io.Serializable;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

import com.github.luben.zstd.ZstdInputStream;
import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;
import com.github.shyiko.mysql.binlog.event.TransactionPayloadEventData;
import com.github.shyiko.mysql.binlog.event.XAPrepareEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.service.lob.LobSpillStore;
import com.qqmu.jync.service.sync.ColumnCleanser;

import lombok.extern.slf4j.Slf4j;

/**
 * Turns the raw binlog event stream into buffered, per-table row changes and flushes
 * them at transaction (XID) boundaries (task book B5).
 *
 * <p>Buffering is per-transaction: one XID = one target commit = one position persist.
 * A failing flush keeps the buffer and surfaces the failure through the choke path below
 * — the consumer backs off and reconnects, and the whole transaction replays. Idempotent
 * upserts make the replay safe; that is the at-least-once contract end to end.
 *
 * <p><b>Choke path (controller ruling R1).</b> mysql-binlog-connector-java 0.41.5's
 * {@code BinaryLogClient.notifyEventListeners} SWALLOWS listener exceptions: it logs
 * "choked on" and continues the event loop, so a rethrow alone never drops the connection
 * — the consumer would sit silently hung at {@code connected=true} over a frozen position
 * while the event buffer grows. Therefore {@link #onEvent} wraps the whole event handling
 * in a catch-all: the failure is stored in an {@link AtomicReference} the consumer reads
 * after the stream ends ({@link #takeFailure()}), the attached client is disconnected from
 * the listener thread to end the stream immediately, and the throwable is rethrown so
 * direct callers (unit tests) still observe it.
 */
@Slf4j
public final class CdcEventStreamHandler implements BinaryLogClient.EventListener {

    /** Receives one binlog transaction's changes plus the position to persist right after. */
    public interface TransactionSink {
        void apply(List<TableChange> changes, CdcPositionMark mark) throws SQLException;
    }

    /** One source table's buffered changes inside the current transaction. */
    public static final class TableChange {
        public final CdcTableBinding binding;
        /**
         * Folded net changes, keyed by PK. Keyed rather than scanned so a bulk REPLACE
         * (DELETE+INSERT of the same PKs) folds in linear time — the list version was
         * O(n²) on exactly that shape, which a million-row transaction made a hang.
         * Insertion order is the order of each key's LAST occurrence, matching the old
         * last-op-wins result.
         */
        private final Map<List<Object>, Map<String, Object>> upserts = new LinkedHashMap<>();
        private final Map<List<Object>, Map<String, Object>> deletes = new LinkedHashMap<>();
        /**
         * Keys of {@link #upserts} that came from a partial after-image
         * (binlog_row_image=MINIMAL/NOBLOB) and must be applied as update-only statements.
         * A later full image clears the mark; a later partial image merges into the row.
         */
        private final Set<List<Object>> partialKeys = new LinkedHashSet<>();
        /** Optional pre-update images keyed by the net upsert key; only used when enabled. */
        private final boolean trackBefore;
        private Map<List<Object>, Map<String, Object>> beforeImages;
        /** True when any mapped image in this transaction became a spilled LobValue. */
        private boolean hasLob;
        private boolean lobStateKnown;
        /** True for a synthetic MySQL TRUNCATE change (no row images). */
        private final boolean truncate;
        private final boolean restartIdentity;
        /** Materialized views for the apply/fold phase; invalidated whenever the maps grow. */
        private List<Map<String, Object>> upsertView;
        private List<Map<String, Object>> fullUpsertView;
        private List<Map<String, Object>> partialUpsertView;
        private List<Map<String, Object>> deleteView;

        TableChange(CdcTableBinding binding) {
            this(binding, false);
        }

        TableChange(CdcTableBinding binding, boolean trackBefore) {
            this(binding, trackBefore, false, false);
        }

        private TableChange(CdcTableBinding binding, boolean trackBefore, boolean truncate,
                            boolean restartIdentity) {
            this.binding = binding;
            this.trackBefore = trackBefore;
            this.truncate = truncate;
            this.restartIdentity = restartIdentity;
        }

        /** A change that only truncates its bound target table. */
        static TableChange truncation(CdcTableBinding binding, boolean restartIdentity) {
            return new TableChange(binding, false, true, restartIdentity);
        }

        boolean isTruncate() {
            return truncate;
        }

        boolean truncateRestartIdentity() {
            return restartIdentity;
        }

        boolean tracksBefore() {
            return trackBefore;
        }

        Map<String, Object> beforeFor(Map<String, Object> row) {
            if (!trackBefore || beforeImages == null || row == null) {
                return null;
            }
            return beforeImages.get(CdcPrimaryKey.of(row, binding));
        }

        /** Before image looked up by the canonical key the folded map already owns. */
        Map<String, Object> beforeForKey(List<Object> key) {
            if (!trackBefore || beforeImages == null || key == null) {
                return null;
            }
            return beforeImages.get(key);
        }

        void copyBeforeFrom(TableChange source) {
            if (source.trackBefore && source.beforeImages != null) {
                this.beforeImages = new HashMap<>(source.beforeImages);
            }
        }

        /** Retained before-image row maps (nullable values excluded) for budget release. */
        Iterable<Map<String, Object>> beforeImageValues() {
            if (beforeImages == null) {
                return List.of();
            }
            List<Map<String, Object>> values = new ArrayList<>(beforeImages.size());
            for (Map<String, Object> before : beforeImages.values()) {
                if (before != null) {
                    values.add(before);
                }
            }
            return values;
        }

        /** Net upserts (full and partial), ready to apply; cached per folded revision. */
        public List<Map<String, Object>> upserts() {
            if (upsertView == null) {
                upsertView = new ArrayList<>(upserts.values());
            }
            return upsertView;
        }

        /** Net upserts that carry every binding column and go through the normal upsert path. */
        public List<Map<String, Object>> fullUpserts() {
            if (partialKeys.isEmpty()) {
                return upserts();
            }
            if (fullUpsertView == null) {
                List<Map<String, Object>> rows = new ArrayList<>(upserts.size());
                for (Map.Entry<List<Object>, Map<String, Object>> entry : upserts.entrySet()) {
                    if (!partialKeys.contains(entry.getKey())) {
                        rows.add(entry.getValue());
                    }
                }
                fullUpsertView = rows;
            }
            return fullUpsertView;
        }

        /** Net upserts whose image omitted unchanged columns; applied update-only. */
        public List<Map<String, Object>> partialUpserts() {
            if (partialKeys.isEmpty()) {
                return List.of();
            }
            if (partialUpsertView == null) {
                List<Map<String, Object>> rows = new ArrayList<>(partialKeys.size());
                for (List<Object> key : partialKeys) {
                    Map<String, Object> row = upserts.get(key);
                    if (row != null) {
                        rows.add(row);
                    }
                }
                partialUpsertView = rows;
            }
            return partialUpsertView;
        }

        /**
         * Keyed views for the group-commit fold: the map already holds the canonical PK
         * tuple, so the consumer can fold without rebuilding/hashing the key per row.
         */
        Map<List<Object>, Map<String, Object>> fullUpsertEntries() {
            if (partialKeys.isEmpty()) {
                return upserts;
            }
            Map<List<Object>, Map<String, Object>> out = new LinkedHashMap<>();
            for (Map.Entry<List<Object>, Map<String, Object>> e : upserts.entrySet()) {
                if (!partialKeys.contains(e.getKey())) {
                    out.put(e.getKey(), e.getValue());
                }
            }
            return out;
        }

        Map<List<Object>, Map<String, Object>> partialUpsertEntries() {
            if (partialKeys.isEmpty()) {
                return Map.of();
            }
            Map<List<Object>, Map<String, Object>> out = new LinkedHashMap<>();
            for (List<Object> key : partialKeys) {
                Map<String, Object> row = upserts.get(key);
                if (row != null) {
                    out.put(key, row);
                }
            }
            return out;
        }

        Map<List<Object>, Map<String, Object>> deleteEntries() {
            return deletes;
        }

        /** Net deletes, ready to apply; cached because a folded transaction is read several times. */
        public List<Map<String, Object>> deletes() {
            if (deleteView == null) {
                deleteView = new ArrayList<>(deletes.values());
            }
            return deleteView;
        }

        int upsertCount() {
            return upserts.size();
        }

        int deleteCount() {
            return deletes.size();
        }

        /** Drops cached materialized views after a row was folded into either map. */
        void invalidateViews() {
            upsertView = null;
            fullUpsertView = null;
            partialUpsertView = null;
            deleteView = null;
        }

        boolean isEmpty() {
            return upserts.isEmpty() && deletes.isEmpty() && !truncate;
        }

        void noteLob(boolean spilled) {
            lobStateKnown = true;
            if (spilled) {
                hasLob = true;
            }
        }

        /** Lazily scans direct-built buffers (tests) when the mapper never reported state. */
        boolean hasLob() {
            if (!lobStateKnown) {
                lobStateKnown = true;
                for (Map<String, Object> row : upserts.values()) {
                    if (containsLobValue(row)) {
                        hasLob = true;
                        return true;
                    }
                }
                for (Map<String, Object> before : beforeImageValues()) {
                    if (containsLobValue(before)) {
                        hasLob = true;
                        return true;
                    }
                }
            }
            return hasLob;
        }

        private static boolean containsLobValue(Map<String, Object> row) {
            if (row instanceof CompactRow compact) {
                for (Object value : compact.values) {
                    if (value instanceof com.qqmu.jync.service.lob.LobValue) {
                        return true;
                    }
                }
                Map<String, Object> overflow = compact.overflowEntries();
                if (overflow != null) {
                    for (Object value : overflow.values()) {
                        if (value instanceof com.qqmu.jync.service.lob.LobValue) {
                            return true;
                        }
                    }
                }
                return false;
            }
            for (Object value : row.values()) {
                if (value instanceof com.qqmu.jync.service.lob.LobValue) {
                    return true;
                }
            }
            return false;
        }
    }

    /**
     * Message fragment of every fatal XA-ordering failure. {@link CdcFailureClassifier}
     * matches its lower-cased form so the project parks instead of hot-reconnecting: the
     * same stream determines the same violation, retrying can never succeed.
     */
    static final String XA_ORDERING_MARKER = "Unsupported XA transaction ordering";

    private final SyncConfig config;
    private final String sourceSchema;
    /** False for fan-out / Redis / MQ targets, which require complete row events. */
    private boolean partialUpdatesEnabled = true;
    /** True only when an MQ target asked for the optional UPDATE pre-image. */
    private boolean includeBefore;
    /** Per-value byte cap for retained before-images; 0 disables the early guard. */
    private int beforeImageMaxBytes;
    private final CdcTableMetaSupplier supplier;
    private final CdcRowMapper mapper;
    private final CdcRuntimeStats stats;
    private final Supplier<String> gtidSetSupplier;
    private final TransactionSink sink;

    /**
     * Spill store for the current transaction's oversized values; {@code null} disables
     * spilling entirely (streaming switched off, or a hand-built handler in a test).
     */
    private final LobSpillStore spillStore;
    private final long spillThresholdBytes;

    /**
     * Caps the rows one source transaction may buffer; see {@link CdcTransactionBudget}.
     * A hand-built handler in a test gets the unlimited budget unless it passes one.
     */
    private final CdcTransactionBudget budget;

    /**
     * Receives (database, complete SQL) for every DDL this stream skips, so the change log
     * can show the statement an operator has to replay on the target. Never null; a no-op
     * for hand-built handlers used by unit tests.
     */
    private final DdlSink ddlSink;
    private final NewTableSink newTableSink;

    /**
     * Where a skipped DDL is reported: the database, the full statement and the binlog
     * file/position it was seen at.
     *
     * <p>The position identifies the <em>event</em> — but only together with its file: the
     * same offset occurs in every binlog file. The file is the one current when the DDL
     * event was decoded, not the last committed transaction's.
     */
    @FunctionalInterface
    public interface DdlSink {
        void accept(String database, String sql, String file, long position);
    }

    /** Reports a CREATE TABLE for a table this project does not track yet. */
    public interface NewTableSink {
        /**
         * @param file the binlog file carrying the CREATE, so the consumer can move its
         *     stored position past an untracked DDL before reconnecting
         * @param position the event's next-position, or the last seen position when absent
         */
        void created(String database, String table, String sql, String file, long position);
    }

    /**
     * Owns the files of the transaction currently buffered. Created lazily on the first
     * oversized value, closed on every path that clears the buffer.
     */
    private volatile CdcLobSpiller spiller;
    /**
     * MySQL targets reject a streamed JSON value ("binary" charset), so JSON columns must be
     * materialized whole. The binlog handler owns its spiller; the other engines pass this
     * through {@link CdcSpillerHolder}.
     */
    private volatile boolean keepJsonInline;

    /** True when the target cannot bind a streamed JSON parameter (MySQL family). */
    void keepJsonInline(boolean value) {
        this.keepJsonInline = value;
    }

    /** Enables complete UPDATE before-images for targets that explicitly opt in. */
    public void setIncludeBefore(boolean value) {
        this.includeBefore = value;
    }

    /** Drops a single oversized old value before it is retained in the transaction buffer. */
    public void setBeforeImageMaxBytes(int maxBytes) {
        this.beforeImageMaxBytes = Math.max(0, maxBytes);
    }

    /**
     * Table name -> compiled column rules for the spiller, shared across this cycle's
     * transactions; {@code null} compiles them per spiller (hand-built callers).
     */
    private final Function<String, ColumnCleanser> spillCleansers;

    /**
     * Bound on tracked table ids. MySQL assigns a fresh table_id whenever a table is reopened,
     * so a weeks-long connection would otherwise accumulate them without limit. An LRU cap keeps
     * recently-used (active) ids and drops only the oldest. It must NOT evict by table name: one
     * statement can open the same table twice (FK cascade + trigger) under two live ids, and
     * dropping the first would silently skip its row events.
     */
    private static final int MAX_TRACKED_TABLE_IDS = 4096;

    /** tableId -> TABLE_MAP payload; kept only to name tables in ignored-row diagnostics. */
    private final Map<Long, TableMapEventData> tableMaps = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Long, TableMapEventData> eldest) {
            return size() > MAX_TRACKED_TABLE_IDS;
        }
    };
    /** tableId -> binding; filtered ids (wrong schema, unselected, no PK) are absent. */
    private final Map<Long, CdcTableBinding> bindings = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Long, CdcTableBinding> eldest) {
            if (size() > MAX_TRACKED_TABLE_IDS) {
                evictedTableIds.add(eldest.getKey());
                return true;
            }
            return false;
        }
    };
    /**
     * Table ids whose binding was evicted by the LRU cap. Seeing a row for one of these
     * would otherwise look like an ordinary filtered table and be dropped silently.
     */
    private final Set<Long> evictedTableIds = new HashSet<>();
    /** One-entry cache avoiding Long boxing and LRU lookup on consecutive same-table rows. */
    private long cachedBindingTableId = -1L;
    private CdcTableBinding cachedBinding;

    private CdcTableBinding bindingFor(long tableId) {
        if (tableId == cachedBindingTableId) {
            return cachedBinding;
        }
        CdcTableBinding binding = bindings.get(tableId);
        cachedBindingTableId = tableId;
        cachedBinding = binding;
        return binding;
    }

    private void invalidateBindingCache(long tableId) {
        // Only this table's cached entry is stale; row events of other tables keep their
        // one-entry cache hot across interleaved TABLE_MAP events.
        if (cachedBindingTableId == tableId) {
            cachedBindingTableId = -1L;
            cachedBinding = null;
        }
    }
    /** "database.table" -> current transaction's buffered changes. */
    private final Map<String, TableChange> buffered = new LinkedHashMap<>();
    /**
     * SAVEPOINT snapshots of {@link #buffered}, newest first. MySQL's ROW binlog still
     * logs SAVEPOINT / ROLLBACK TO SAVEPOINT / RELEASE SAVEPOINT as Query events so a
     * replica can undo rows it has already received; ignoring them committed rolled-back
     * images to the target and advanced the position past them.
     */
    private final Deque<BinlogSavepoint> savepoints = new ArrayDeque<>();

    private record BinlogSavepoint(String name, Map<String, TableChange> snapshot,
                                   int heldRows, long budgetRows, long budgetBytes) {
    }

    private String currentFile;
    private long lastNextPosition;
    /** The position before the current event, used to flush buffered rows before DDL. */
    private long previousNextPosition;
    /**
     * Per-table replay floors for targeted baselines: table -> {@code file:pos}. A TABLE_MAP
     * or DDL event at or before the table's floor belongs to the history the targeted
     * baseline snapshot already covers; skipping it prevents old row layouts, DDL tasks or
     * truncates from corrupting the newly loaded table during replay from the project-wide
     * position. Empty for tables covered by the project-wide baseline.
     */
    private Map<String, String> tableBaselineAnchors = Map.of();

    /** Reused across compressed transaction payloads on this client thread. */
    private CdcEventDeserializers.ReusableClientDeserializer compressedDeserializer;

    /**
     * Seeds the binlog file a DDL is filed under before the first ROTATE arrives. A consumer
     * that restarts mid-file gets no ROTATE for the current file, so without the seed every
     * skipped DDL carries {@code file=null}: the stored task cannot bound the window in which
     * the new column's values are not replicated, and a reconnect replays the same statement
     * without recognising it.
     */
    void seedCurrentFile(String file) {
        if (currentFile == null && file != null && !file.isBlank()) {
            currentFile = file;
        }
    }

    /** Wires the per-table targeted-baseline replay floors; null/empty disables filtering. */
    void useTableBaselineAnchors(Map<String, String> anchors) {
        if (anchors == null || anchors.isEmpty()) {
            tableBaselineAnchors = Map.of();
            return;
        }
        Map<String, String> copy = new java.util.TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        copy.putAll(anchors);
        tableBaselineAnchors = copy;
    }

    /** True when this event is for a targeted-baseline table at or before its floor. */
    private boolean beforeTableBaseline(String table, EventHeaderV4 header) {
        if (table == null || tableBaselineAnchors.isEmpty()) {
            return false;
        }
        String anchor = tableBaselineAnchors.get(table);
        if (anchor == null) {
            return false;
        }
        long position = header.getNextPosition() > 0
                ? header.getNextPosition() : lastNextPosition;
        return position > 0
                && CdcBinlogPositions.atOrBefore(currentFile, position, anchor);
    }

    /**
     * Serial-XA state. MySQL 8.0.30+ writes a prepared branch (XA START, its rows, XA END
     * and XA PREPARE) to the binlog at PREPARE time, and the branch may stay prepared for
     * a long while — other sessions' transactions commit meanwhile and their events land
     * AFTER the branch's rows. The single position-bounded buffer above cannot attribute
     * rows to a branch, and advancing the position past a still-prepared branch would lose
     * its rows on restart. So the supported contract is one branch at a time with nothing
     * tracked committing meanwhile; any other shape parks the project (see
     * {@link #xaOrderingFailure}) rather than writing rows the source never committed.
     */
    private boolean xaBranchOpen;
    private boolean xaPrepared;
    /** Branch identifier captured at XA PREPARE; {@code null} when the SQL carried none. */
    private String xaPreparedXid;
    /** Branch identity from an XA_PREPARE control event (raw gtrid/bqual bytes). */
    private XaPreparedControl xaPreparedControl;
    /** A tracked row was buffered after PREPARE: its branch can no longer be determined. */
    private boolean trackedRowsWhilePrepared;

    /** First failure of this connection's event handling; read by the consumer (ruling R1). */
    private final AtomicReference<Throwable> listenerFailure = new AtomicReference<>();
    /** The client this handler must disconnect when event handling fails; set at wire time. */
    private volatile BinaryLogClient attachedClient;
    /** Set by a NewTableSink callback to keep the CREATE position for a retry. */
    private boolean suppressPositionAdvance;

    /**
     * Reports a transaction boundary that buffered no tracked change. The data needs no
     * apply, but the position must still advance — otherwise an idle period leaves the
     * stored position behind the binlog, and a restart after a rotation/purge parks the
     * project as PURGED. Never wired by hand-built callers; a no-op then.
     */
    @FunctionalInterface
    public interface EmptyTransactionSink {
        void accept(CdcPositionMark mark);
    }

    private volatile EmptyTransactionSink emptyTransactionSink = mark -> { };

    public CdcEventStreamHandler(SyncConfig config, String sourceSchema, CdcTableMetaSupplier supplier,
                                 CdcRowMapper mapper, CdcRuntimeStats stats,
                                 Supplier<String> gtidSetSupplier, TransactionSink sink) {
        this(config, sourceSchema, supplier, mapper, stats, gtidSetSupplier, sink, null, 0L,
                CdcTransactionBudget.unlimited());
    }

    /**
     * The spilling overload: values above {@code spillThresholdBytes} in the buffered
     * transaction are written to {@code spillStore} and replaced by replayable handles.
     */
    public CdcEventStreamHandler(SyncConfig config, String sourceSchema, CdcTableMetaSupplier supplier,
                                 CdcRowMapper mapper, CdcRuntimeStats stats,
                                 Supplier<String> gtidSetSupplier, TransactionSink sink,
                                 LobSpillStore spillStore, long spillThresholdBytes) {
        this(config, sourceSchema, supplier, mapper, stats, gtidSetSupplier, sink, spillStore,
                spillThresholdBytes, CdcTransactionBudget.unlimited());
    }

    /**
     * @param budget caps the transaction's buffered rows; the production caller passes
     *               {@link CdcTransactionBudget#from}.
     */
    CdcEventStreamHandler(SyncConfig config, String sourceSchema, CdcTableMetaSupplier supplier,
                          CdcRowMapper mapper, CdcRuntimeStats stats,
                          Supplier<String> gtidSetSupplier, TransactionSink sink,
                          LobSpillStore spillStore, long spillThresholdBytes,
                          CdcTransactionBudget budget) {
        this(config, sourceSchema, supplier, mapper, stats, gtidSetSupplier, sink,
                spillStore, spillThresholdBytes, budget, (db, sql, file, position) -> { },
                null);
    }

    /**
     * Production overload: {@code ddlSink} is an observability side channel, so a failure
     * there must never stop the stream (the caller guards it).
     */
    CdcEventStreamHandler(SyncConfig config, String sourceSchema, CdcTableMetaSupplier supplier,
                          CdcRowMapper mapper, CdcRuntimeStats stats,
                          Supplier<String> gtidSetSupplier, TransactionSink sink,
                          LobSpillStore spillStore, long spillThresholdBytes,
                          CdcTransactionBudget budget, DdlSink ddlSink) {
        this(config, sourceSchema, supplier, mapper, stats, gtidSetSupplier, sink,
                spillStore, spillThresholdBytes, budget, ddlSink, null);
    }

    /**
     * @param spillCleansers the run-scoped column-rule cache the spiller consults; null
     *                       compiles the rules per spiller (hand-built callers)
     */
    CdcEventStreamHandler(SyncConfig config, String sourceSchema, CdcTableMetaSupplier supplier,
                          CdcRowMapper mapper, CdcRuntimeStats stats,
                          Supplier<String> gtidSetSupplier, TransactionSink sink,
                          LobSpillStore spillStore, long spillThresholdBytes,
                          CdcTransactionBudget budget, DdlSink ddlSink,
                          Function<String, ColumnCleanser> spillCleansers) {
        this(config, sourceSchema, supplier, mapper, stats, gtidSetSupplier, sink, spillStore,
                spillThresholdBytes, budget, ddlSink, spillCleansers, null);
    }

    CdcEventStreamHandler(SyncConfig config, String sourceSchema, CdcTableMetaSupplier supplier,
                          CdcRowMapper mapper, CdcRuntimeStats stats,
                          Supplier<String> gtidSetSupplier, TransactionSink sink,
                          LobSpillStore spillStore, long spillThresholdBytes,
                          CdcTransactionBudget budget, DdlSink ddlSink,
                          Function<String, ColumnCleanser> spillCleansers,
                          NewTableSink newTableSink) {
        this.config = config;
        this.sourceSchema = sourceSchema;
        this.supplier = supplier;
        this.mapper = mapper;
        this.stats = stats;
        this.gtidSetSupplier = gtidSetSupplier;
        this.sink = sink;
        this.spillStore = spillStore;
        this.spillThresholdBytes = Math.max(0L, spillThresholdBytes);
        this.budget = budget;
        this.ddlSink = ddlSink == null ? (db, sql, file, position) -> { } : ddlSink;
        this.spillCleansers = spillCleansers;
        this.newTableSink = newTableSink == null ? (db, table, sql, file, position) -> { } : newTableSink;
    }

    /**
     * Hands the handler the client it streams from, so a failed event can force the
     * disconnect itself (ruling R1 — the library swallows listener exceptions, so the
     * rethrow-to-drop-connection recovery cannot be relied on). Called once, at wire time,
     * before the handler is registered on that client.
     */
    public void attachClient(BinaryLogClient client) {
        this.attachedClient = client;
    }

    /**
     * Called by a new-table sink that could not decide yet: the CREATE TABLE fails to
     * advance the position this cycle so the reconnect/reconcile sees the same CREATE and
     * retries instead of silently filtering the new table's rows forever.
     */
    public void suppressNextPositionAdvance() {
        this.suppressPositionAdvance = true;
    }

    /**
     * Enables the update-only path for partial row images. Disable it for targets that only
     * accept complete rows (fan-out transport, Redis projection, Kafka/RocketMQ): partial
     * rows are then skipped and counted at decode time instead of being buffered.
     */
    public void setPartialUpdatesEnabled(boolean enabled) {
        this.partialUpdatesEnabled = enabled;
    }

    /** Wires the empty-transaction position hook; {@code null} restores the no-op. */
    public void onEmptyTransaction(EmptyTransactionSink sink) {
        this.emptyTransactionSink = sink == null ? mark -> { } : sink;
    }

    /**
     * Removes and returns the failure that ended this connection's stream, or {@code null}
     * when the handler never choked. Consulted by the consumer AFTER the stream ends and
     * BEFORE any communication-failure record: a handler-forced disconnect is voluntary,
     * so {@code onCommunicationFailure} never fires and this ref is the only carrier.
     */
    public Throwable takeFailure() {
        return listenerFailure.getAndSet(null);
    }

    @Override
    public void onEvent(Event event) {
        try {
            handleEvent(event);
        } catch (RuntimeException | Error t) {
            // R1 choke path: store, disconnect, rethrow. 0.41.5's notifyEventListeners logs
            // "choked on" and CONTINUES the loop on a listener exception — without our own
            // disconnect the consumer would hang silently at connected=true, position frozen.
            listenerFailure.compareAndSet(null, t);
            log.error("CDC event handling failed; dropping the binlog connection so the"
                    + " consumer can classify and replay from the last position", t);
            BinaryLogClient client = attachedClient;
            if (client != null) {
                try {
                    client.disconnect();
                } catch (IOException | RuntimeException e) {
                    // The original failure stays the one that counts; a broken disconnect
                    // only means the socket was already gone.
                    log.warn("Forced CDC disconnect failed: {}", e.getMessage());
                }
            }
            throw t;
        }
    }

    private void handleEvent(Event event) {
        EventHeaderV4 header = event.getHeader();
        EventData eventData = event.getData();
        boolean filteredRows = eventData instanceof CdcEventDeserializers.FilteredRowsMarker;
        if (!filteredRows && header.getTimestamp() > 0) {
            stats.touchEvent(header.getTimestamp());
        }
        if (header.getNextPosition() > 0) {
            if (lastNextPosition > 0) {
                previousNextPosition = lastNextPosition;
            }
            lastNextPosition = header.getNextPosition();
        }
        if (filteredRows) {
            // Row events of unselected tables are already discarded before decoding; they
            // must not count as tracked-row activity or pay handler lookup/boxing costs.
            return;
        }
        switch (header.getEventType()) {
            case TABLE_MAP:
                onTableMap(event.getData(), header);
                break;
            case WRITE_ROWS: case EXT_WRITE_ROWS:
                onWrite(event.getData());
                break;
            case UPDATE_ROWS: case EXT_UPDATE_ROWS:
                onUpdate(event.getData());
                break;
            case DELETE_ROWS: case EXT_DELETE_ROWS:
                onDelete(event.getData());
                break;
            case QUERY:
                onQuery(header, event.getData());
                break;
            case ROTATE:
                RotateEventData rotate = event.getData();
                currentFile = rotate.getBinlogFilename();
                break;
            case XID:
                onXid(header);
                break;
            case XA_PREPARE: {
                // MySQL 8.0.30+ writes this control event for PREPARE; the row events of
                // the branch precede it. Without marking the branch prepared here, another
                // session's commit (an ordinary XID) flushed those rows and advanced the
                // position, so a later XA ROLLBACK left phantom rows with no replay path.
                XAPrepareEventData prepare = event.getData();
                if (prepare != null && prepare.isOnePhase()) {
                    // XA COMMIT ... ONE PHASE: the one-phase prepare event IS the commit
                    // point (no XID/COMMIT query follows). Flush and clear the branch here.
                    commitOnePhaseXa(header);
                } else if (prepare != null) {
                    prepareXaBranch(prepare);
                }
                break;
            }
            case PARTIAL_UPDATE_ROWS_EVENT:
                // binlog_row_value_options=PARTIAL_JSON emits a partial JSON image this
                // decoder cannot merge. Silently ignoring it let the next XID advance the
                // position, losing the update permanently. Park with the remedy.
                throw new IllegalStateException("CDC partial JSON row event"
                        + " (binlog_row_value_options includes PARTIAL_JSON) cannot be"
                        + " decoded; set binlog_row_value_options='' on the source, or"
                        + " switch this project to polling capture");
            case TRANSACTION_PAYLOAD:
                onTransactionPayload(header, event.getData());
                break;
            default:
                break; // GTID/HEARTBEAT/…: touchEvent above is all they need; no buffer semantics
        }
    }

    /**
     * MySQL 8.0.20+ {@code binlog_transaction_compression}: the outer event is the only one
     * the connector's listener sees; the row/XID events live inside the zstd payload and are
     * never re-dispatched. Ignoring it silently dropped whole transactions and then advanced
     * the position past them on the next uncompressed commit.
     *
     * <p>The library already parses the inner events, but with its stock TIME2 decoder (the
     * sign of a negative TIME is lost). This unpacks the payload with the same signed
     * deserializer as the live stream. Inner events carry no useful end position of their
     * own, so every inner header is pointed at the outer payload's next position: the whole
     * compressed transaction is one commit boundary.
     */
    private void onTransactionPayload(EventHeaderV4 outer, TransactionPayloadEventData data) {
        long end = outer.getNextPosition() > 0 ? outer.getNextPosition() : lastNextPosition;
        if (end <= 0) {
            throw new IllegalStateException("compressed binlog transaction has no end"
                    + " position; refusing to apply it without a resumable position");
        }
        // 0 is ZSTD, the only compression MySQL writes today. Do not guess a decoder for
        // an unknown type: skipping it would lose the transaction, applying raw bytes would
        // corrupt it.
        if (data.getCompressionType() != 0) {
            throw new IllegalStateException("unsupported binlog transaction compression type "
                    + data.getCompressionType() + "; disable binlog_transaction_compression"
                    + " or upgrade Jync before streaming this source");
        }
        byte[] payload = data.getPayload();
        if (payload == null || payload.length == 0) {
            throw new IllegalStateException("compressed binlog transaction payload is empty;"
                    + " cannot safely replay it");
        }
        if (compressedDeserializer == null) {
            compressedDeserializer = CdcEventDeserializers.newReusableClientDeserializer(
                    CdcEventDeserializers.tableFilter(config, sourceSchema));
        }
        EventDeserializer deserializer = compressedDeserializer.nextTransaction();
        try (ZstdInputStream zstd = new ZstdInputStream(new java.io.ByteArrayInputStream(payload));
             ByteArrayInputStream in = new ByteArrayInputStream(zstd)) {
            while (true) {
                Event event;
                try {
                    event = deserializer.nextEvent(in);
                } catch (IOException e) {
                    throw e;
                } catch (RuntimeException e) {
                    // A malformed or unknown inner event throws from the decoder, not from
                    // our handler. Wrap it in the same parking verdict as an IOException;
                    // left unwrapped it would classify as TRANSIENT and reconnect into the
                    // identical poison payload forever.
                    throw new IllegalStateException("compressed binlog transaction payload"
                            + " could not be decoded; the stream cannot skip it without"
                            + " losing rows", e);
                }
                if (event == null) {
                    break;
                }
                // Dispatch one event at a time instead of materializing the whole decoded
                // transaction in a list: the transaction budget, LOB spiller and handler
                // buffer are then exercised while decompressing, so a large compressed
                // transaction cannot blow the heap before either guard sees a row.
                // Handler failures (schema drift, XA ordering, buffer limit) intentionally
                // propagate unwrapped so the classifier keeps their own verdicts.
                dispatchTransactionPayloadEvent(event, end);
            }
        } catch (IOException e) {
            throw new IllegalStateException("compressed binlog transaction payload could not"
                    + " be decoded; the stream cannot skip it without losing rows", e);
        }
    }

    /** Package-private seam: the payload decoder has already produced these events. */
    void dispatchTransactionPayloadEvents(List<Event> inner, long endPosition) {
        for (Event event : inner) {
            dispatchTransactionPayloadEvent(event, endPosition);
        }
    }

    private void dispatchTransactionPayloadEvent(Event event, long endPosition) {
        EventHeaderV4 header = event.getHeader();
        if (header == null) {
            return;
        }
        if (header.getEventType() == com.github.shyiko.mysql.binlog.event.EventType.TRANSACTION_PAYLOAD) {
            throw new IllegalStateException("nested compressed binlog transaction payload;"
                    + " this shape is not supported and cannot be applied safely");
        }
        // The payload is one transaction: COMMIT/DDL inside it end at the outer event.
        header.setNextPosition(endPosition);
        handleEvent(event);
    }

    private static boolean isFullImage(BitSet included, CdcTableBinding binding) {
        if (included == null) {
            return true;
        }
        int columns = binding.columnPlans().size();
        // A malformed bitmap with a bit outside the binding can still have the same
        // cardinality as a full image; treating it as full would shift every later cell.
        return included.length() <= columns && included.cardinality() == columns;
    }

    private static final long PARTIAL_IMAGE_WARN_INTERVAL_MS = 300_000L;

    /**
     * Records a change that arrived without enough columns to apply. An INSERT cannot be
     * turned into an update-only statement, and a partial UPDATE that moved the PK has no
     * target row under the new key: both are skipped and counted like PostgreSQL's
     * unchanged-TOAST skips, never silently discarded. The table needs a full sync when
     * the operator wants those rows caught up.
     */
    private void skipPartialChanges(CdcTableBinding binding, String operation, String reason,
                                    int count) {
        if (count <= 0) {
            return;
        }
        String tableKey = CdcTargetCapabilities.tableKey(binding);
        CdcRuntimeStats.MissingLobHit hit = stats == null
                ? null : stats.recordMissingLob(tableKey, count, PARTIAL_IMAGE_WARN_INTERVAL_MS);
        if (stats != null) {
            stats.addSkippedUnsupported(count);
        }
        if (hit == null || hit.warnDue()) {
            log.warn("{} {} change(s) on {} skipped: {}; run a full sync of the table to catch up",
                    count, operation, tableKey, reason);
        }
    }

    /** Contract 1: record the map, then filter — schema, selection, applicability (B4). */
    private void onTableMap(TableMapEventData data, EventHeaderV4 header) {
        long tableId = data.getTableId();
        invalidateBindingCache(tableId);
        String database = data.getDatabase();
        String table = data.getTable();
        if (database == null || !database.equalsIgnoreCase(sourceSchema)) {
            bindings.remove(tableId);
            evictedTableIds.remove(tableId);
            return;
        }
        if (!config.includesTable(table)) {
            bindings.remove(tableId);
            evictedTableIds.remove(tableId);
            return;
        }
        // Keep every selected table_id: MySQL emits TABLE_MAP per table INSTANCE, so one
        // statement can open the same table twice (FK cascade + trigger) under two ids.
        // Evicting by name would drop the first id's binding and silently skip its rows.
        tableMaps.put(tableId, data);
        evictedTableIds.remove(tableId);
        if (beforeTableBaseline(table, header)) {
            // History already included in the table's targeted baseline snapshot; do not
            // even build a binding (an older row layout would trip the drift guard).
            bindings.remove(tableId);
            evictedTableIds.remove(tableId);
            return;
        }
        CdcTableBinding binding = supplier.binding(database, table);
        if (binding == null || !binding.isApplicable()) {
            // No PK (or unreadable table): stays out of CDC on one-shot seeding (B4).
            // The stats set de-dupes, so repeat TABLE_MAPs report it only once.
            stats.addUnsupportedTable(database + "." + table);
            bindings.remove(tableId);
            evictedTableIds.remove(tableId);
            return;
        }
        verifyImageMatchesBinding(data, binding);
        bindings.put(tableId, binding);
    }

    /**
     * MySQL encodes row values by position. The binding comes from the live catalog, which is
     * only guaranteed to describe the rows of a TABLE_MAP dated after the last DDL — a
     * consumer resuming from an old position, or one that lags behind a DDL already executed
     * on the source, would otherwise put values into the wrong columns silently. The
     * TABLE_MAP carries the event-time column count always, and the event-time column names
     * when the source runs with {@code binlog_row_metadata=FULL}; either disagreement parks
     * the project instead of decoding it wrongly.
     */
    private static void verifyImageMatchesBinding(TableMapEventData data,
                                                   CdcTableBinding binding) {
        byte[] columnTypes = data.getColumnTypes();
        int boundColumns = binding.getMeta().getColumns().size();
        if (columnTypes != null && columnTypes.length != boundColumns) {
            throw CdcSchemaDrift.failure(binding.getDatabase(), binding.getTable(),
                    "has " + columnTypes.length + " columns in the binlog image but "
                            + boundColumns + " in the current schema");
        }
        TableMapEventMetadata metadata = data.getEventMetadata();
        List<String> imageNames = metadata == null ? null : metadata.getColumnNames();
        if (imageNames == null || imageNames.isEmpty()) {
            return;                       // binlog_row_metadata=MINIMAL: count is all we get
        }
        List<String> boundNames = binding.columnNames();
        if (imageNames.size() != boundNames.size()) {
            throw CdcSchemaDrift.failure(binding.getDatabase(), binding.getTable(),
                    "has " + imageNames.size() + " named columns in the binlog image but "
                            + boundNames.size() + " in the current schema");
        }
        for (int i = 0; i < imageNames.size(); i++) {
            if (!imageNames.get(i).equalsIgnoreCase(boundNames.get(i))) {
                throw CdcSchemaDrift.failure(binding.getDatabase(), binding.getTable(),
                        "names column " + (i + 1) + " as '" + imageNames.get(i)
                                + "' in the binlog image but '" + boundNames.get(i)
                                + "' in the current schema");
            }
        }
    }

    /** Contract 2: after-images buffer as upserts; one poison row never stalls the stream. */
    private void onWrite(WriteRowsEventData data) {
        CdcTableBinding binding = bindingFor(data.getTableId());
        if (binding == null) {
            rejectEvictedBinding(data.getTableId());
            logIgnoredRows(data.getTableId(), data.getRows().size());
            return;
        }
        BitSet included = data.getIncludedColumns();
        if (!isFullImage(included, binding)) {
            // MINIMAL/NOBLOB still carries every column for INSERT, but a non-native
            // producer may omit some; an INSERT cannot be expressed as an update-only
            // statement, so skip and count instead of binding missing columns as NULL.
            String reason = "INSERT image carries " + included.cardinality() + " of "
                    + binding.columnPlans().size()
                    + " columns (binlog_row_image=MINIMAL/NOBLOB)";
            skipPartialChanges(binding, "INSERT", reason, data.getRows().size());
            return;
        }
        TableChange change = changeFor(binding);
        CdcLobSpiller spill = spiller();
        for (Serializable[] row : data.getRows()) {
            try {
                Map<String, Object> mapped = mapper.mapRow(row, binding, stats, spill);
                change.noteLob(spill.lastSpillReplaced());
                appendUpsert(change, mapped);
                noteTrackedRowsBuffered();
            } catch (CdcUnmappableValueException e) {
                countAndLogUnmappable(binding, "INSERT", e);
            }
        }
    }

    /** Contract 3 / Review Focus #2: after-image upserts; a moved PK also deletes the old row. */
    private void onUpdate(UpdateRowsEventData data) {
        CdcTableBinding binding = bindingFor(data.getTableId());
        if (binding == null) {
            rejectEvictedBinding(data.getTableId());
            logIgnoredRows(data.getTableId(), data.getRows().size());
            return;
        }
        BitSet beforeImage = data.getIncludedColumnsBeforeUpdate();
        BitSet afterImage = data.getIncludedColumns();
        boolean afterFull = isFullImage(afterImage, binding);
        if (!afterFull && !partialUpdatesEnabled) {
            skipPartialChanges(binding, "UPDATE",
                    "row image is partial (binlog_row_image=MINIMAL/NOBLOB) and the target"
                            + " requires complete rows (fan-out/Redis/MQ); use"
                            + " binlog_row_image=FULL", data.getRows().size());
            return;
        }
        boolean beforeFull = isFullImage(beforeImage, binding);
        TableChange change = changeFor(binding);
        CdcLobSpiller spill = spiller();
        int skippedKeyMoves = 0;
        for (Map.Entry<Serializable[], Serializable[]> entry : data.getRows()) {
            try {
                // The before-image only feeds the PK comparison and a possible delete;
                // spilling its payload would write a file nobody ever reads.
                Map<String, Object> before = beforeFull
                        ? mapper.mapKeyRow(entry.getKey(), binding, stats)
                        : mapper.mapKeyRow(entry.getKey(), beforeImage, binding, stats);
                if (afterFull) {
                    Map<String, Object> after = mapper.mapRow(entry.getValue(), binding,
                            stats, spill);
                    boolean spilled = spill.lastSpillReplaced();
                    Map<String, Object> fullBefore = null;
                    if (includeBefore && beforeFull) {
                        try {
                            // Map without spilling first: an oversized before image is
                            // omitted below, and spilling it here would write a replay file
                            // that is immediately discarded.
                            fullBefore = mapper.mapRow(entry.getKey(), binding, stats);
                        } catch (CdcUnmappableValueException e) {
                            // before is optional: an unmappable old value must not drop the
                            // valid after-image; omit before and report it via the counters.
                            log.debug("MySQL before image for {}.{} could not be mapped ({});"
                                    + " omitting before", binding.getDatabase(),
                                    binding.getTable(), e.getMessage());
                        }
                    }
                    if (includeBefore) {
                        if (fullBefore != null && beforeImageMaxBytes > 0
                                && CdcBeforeImages.anyValueExceeds(fullBefore,
                                        beforeImageMaxBytes)) {
                            fullBefore = null;
                            CdcBeforeImages.recordOversize(stats,
                                    "MySQL UPDATE on " + binding.qualifiedName());
                        } else {
                            if (fullBefore != null) {
                                spill.spill(binding, fullBefore);
                                spilled |= spill.lastSpillReplaced();
                            }
                            CdcBeforeImages.record(stats, true, fullBefore,
                                    "MySQL UPDATE", binding);
                        }
                    }
                    change.noteLob(spilled);
                    appendUpsert(change, after, fullBefore);
                    if (CdcPrimaryKey.changed(before, after, binding)) {
                        appendDelete(change, before);
                    }
                } else {
                    if (includeBefore) {
                        CdcBeforeImages.record(stats, true, null, "MySQL UPDATE", binding);
                    }
                    Map<String, Object> after = mapper.mapPartialRow(entry.getValue(),
                            afterImage, binding, stats, spill);
                    change.noteLob(spill.lastSpillReplaced());
                    // binlog_row_image=MINIMAL marks only the SET columns in the after
                    // image; the PK is carried by the before image. Copy the missing PK
                    // values so key folding/update-only SQL has the row identity (a
                    // changed PK present in the after image is left untouched and still
                    // detected as a key move below).
                    for (String pk : binding.pkNames()) {
                        if (!after.containsKey(pk) && before.containsKey(pk)) {
                            after.put(pk, before.get(pk));
                        }
                    }
                    requireKeyColumns(after, binding);
                    if (CdcPrimaryKey.changed(before, after, binding)) {
                        // The new key has no target row yet; update-only cannot create it
                        // without the omitted columns. Skip the pair like PostgreSQL does.
                        skippedKeyMoves++;
                        continue;
                    }
                    appendPartialUpsert(change, after);
                }
                noteTrackedRowsBuffered();
            } catch (CdcUnmappableValueException e) {
                // Either image unmappable: skip the whole pair — upserting the after-image
                // without deleting the old key would orphan a row on a PK change.
                countAndLogUnmappable(binding, "UPDATE", e);
            }
        }
        if (skippedKeyMoves > 0) {
            skipPartialChanges(binding, "UPDATE",
                    "partial UPDATE image moved the primary key, so the change cannot be"
                            + " applied update-only", skippedKeyMoves);
        }
    }

    private static void requireKeyColumns(Map<String, Object> row, CdcTableBinding binding)
            throws CdcUnmappableValueException {
        for (String pk : binding.pkNames()) {
            if (!row.containsKey(pk)) {
                throw new CdcUnmappableValueException(binding.getTable(), "row-image",
                        "partial row image omits primary key column '" + pk + "'");
            }
        }
    }

    /** Contract 4: PK-only maps (a delete binds primary keys only); decoding every column
     *  would waste the decoder on values that are never applied. */
    private void onDelete(DeleteRowsEventData data) {
        CdcTableBinding binding = bindingFor(data.getTableId());
        if (binding == null) {
            rejectEvictedBinding(data.getTableId());
            logIgnoredRows(data.getTableId(), data.getRows().size());
            return;
        }
        BitSet included = data.getIncludedColumns();
        boolean full = isFullImage(included, binding);
        TableChange change = changeFor(binding);
        for (Serializable[] row : data.getRows()) {
            try {
                // A delete binds primary keys only: keep its row image out of the spiller.
                Map<String, Object> key = full
                        ? mapper.mapKeyRow(row, binding, stats)
                        : mapper.mapKeyRow(row, included, binding, stats);
                appendDelete(change, key);
                noteTrackedRowsBuffered();
            } catch (CdcUnmappableValueException e) {
                countAndLogUnmappable(binding, "DELETE", e);
            }
        }
    }

    /**
     * Contract 5: BEGIN/COMMIT are no-ops; SAVEPOINT / ROLLBACK TO SAVEPOINT / RELEASE
     * SAVEPOINT snapshot and restore the folded buffer; XA / SET / CREATE TEMPORARY TABLE
     * are treated as no-ops as well (they are NOT DDL against tracked tables); anything
     * else is DDL — invalidate caches and discard the buffer.
     *
     * <p>XA transactions: verified against real MySQL 8.0.46 ROW binlog, the sequence is
     * Query(XA START) → rows → Query(XA END) → XA_prepare → Query(XA COMMIT), with NO
     * XID event afterwards — XA PREPARE already persisted the transaction, so XA COMMIT
     * is itself the commit point and must flush here. XA PREPARE alone must not (the
     * branch can still end in XA ROLLBACK). A later XID after the flush is an empty
     * no-op, which also covers binlog shapes that emit one (one-phase XA commit).
     *
     * <p>Only SERIAL XA is supported. The branch is written to the binlog at PREPARE, so a
     * long-prepared branch coexists with other sessions' commits in stream order; one
     * buffer cannot attribute those rows, and no safe position watermark exists without
     * per-branch buffering. A second branch, a tracked transaction or a DDL while a branch
     * is prepared therefore fails fatally ({@code XA_ORDERING}) instead of corrupting.
     */
    private static final String[] ROLLBACK_SAVEPOINT_PREFIXES = {
            "ROLLBACK TO SAVEPOINT ", "ROLLBACK WORK TO SAVEPOINT ",
            "ROLLBACK TO ", "ROLLBACK WORK TO "};

    private void onQuery(EventHeaderV4 header, QueryEventData data) {
        String sql = data.getSql();
        String normalized = sql == null ? "" : sql.trim();
        while (normalized.endsWith(";")) {
            normalized = normalized.substring(0, normalized.length() - 1).trim();
        }
        if (normalized.isEmpty()) {
            return;
        }
        // The binlog keeps comments the client sent; a commented SET/SAVEPOINT/XA must not
        // fall through to the DDL path (which would clear the open transaction's buffer and
        // file a false DDL task). Classify the control prefix after stripping leading noise.
        String control = CdcDdlStatements.collapseWhitespace(
                CdcDdlStatements.stripLeadingNoise(normalized)).trim();
        if (control.isEmpty()) {
            advancePastAutonomousDdl(header);
            return;
        }
        // Cheap first-character guard: the overwhelming majority of Query events are
        // BEGIN/COMMIT/SET/XA/savepoint and never start with TRUNCATE, so avoid the parser
        // (and its regex table-name scan) on the per-transaction hot path.
        if (control.length() > 8 && (control.charAt(0) == 'T' || control.charAt(0) == 't')
                && Character.isWhitespace(control.charAt(8))
                && startsWithIgnoreCase(control, "TRUNCATE")
                && CdcDdlStatements.isTruncateTable(control)) {
            handleTruncateStatement(header, data, control);
            return;
        }
        if (equalsIgnoreCase(control, "BEGIN") || startsWithIgnoreCase(control, "BEGIN WORK")
                || startsWithIgnoreCase(control, "START TRANSACTION")) {
            return; // transaction control, not DDL: the buffer stays
        }
        if (equalsIgnoreCase(control, "COMMIT") || startsWithIgnoreCase(control, "COMMIT WORK")
                || startsWithIgnoreCase(control, "COMMIT AND")
                || startsWithIgnoreCase(control, "COMMIT NO")) {
            // Non-transactional tables (MyISAM/MEMORY) write row events and close the
            // transaction with a Query("COMMIT"), not an XID (measured on MySQL 8.0.46:
            // GTID, BEGIN, TABLE_MAP, WRITE_ROWS, COMMIT). Ignoring it left those rows
            // buffered until an unrelated InnoDB XID, or discarded them at the next DDL;
            // an idle stream never applied them at all. COMMIT WORK / AND CHAIN are the
            // same boundary spelled with optional modifiers.
            onCommitQuery(header);
            return;
        }
        if (equalsIgnoreCase(control, "ROLLBACK")) {
            handleRollbackQuery(header);
            return;
        }
        if (startsWithIgnoreCase(control, "XA ROLLBACK")) {
            // 事务已被源端回滚:它的行事件在 XA PREPARE 时刻已写入 binlog 并进了
            // buffer,而回滚后永远不会再来该事务的提交事件。不清空的话,这些已回滚的
            // 行会搭上「下一个正常事务」的提交边界泄漏到目标端(源端没有的行凭空出现)。
            rollbackXaBranch(control, header);
            return;
        }
        if (startsWithIgnoreCase(control, "XA COMMIT")) {
            // 实测 MySQL 8 ROW binlog:两阶段 XA 在 XA COMMIT Query 事件处提交,
            // 其后没有 XID 事件。这就是提交边界,立刻 flush;PREPARE 已落 buffer
            // 的行此刻才在源库可见,此刻才允许进入目标库。
            commitXaBranch(header, control);
            return;
        }
        if (startsWithIgnoreCase(control, "XA PREPARE")) {
            prepareXaBranch(control);
            return;
        }
        if (startsWithIgnoreCase(control, "XA START")) {
            startXaBranch();
            return;
        }
        if (startsWithIgnoreCase(control, "XA ") || startsWithIgnoreCase(control, "XASTART")
                || equalsIgnoreCase(control, "XASTATE")) {
            // XA END / SUSPEND / RECOVER — branch control, not DDL; rows stay buffered.
            return;
        }
        if (startsWithIgnoreCase(control, "SAVEPOINT ")) {
            saveSqlSavepoint(savepointName(control.substring("SAVEPOINT ".length())));
            return;
        }
        if (startsWithIgnoreCase(control, "RELEASE SAVEPOINT ")) {
            // Slice from the comment-stripped control text: slicing `normalized` by the
            // keyword length shifts into the original text when a leading comment was
            // stripped, leaving a different savepoint name (the snapshot then never
            // releases and keeps charging the transaction budget).
            releaseSqlSavepoint(savepointName(
                    control.substring("RELEASE SAVEPOINT ".length())));
            return;
        }
        String rollbackToName = null;
        for (String prefix : ROLLBACK_SAVEPOINT_PREFIXES) {
            if (startsWithIgnoreCase(control, prefix)) {
                rollbackToName = savepointName(control.substring(prefix.length()));
                break;
            }
        }
        if (rollbackToName != null) {
            rollbackToSqlSavepoint(rollbackToName);
            return;
        }
        if (startsWithIgnoreCase(control, "ROLLBACK WORK")
                || startsWithIgnoreCase(control, "ROLLBACK AND")
                || startsWithIgnoreCase(control, "ROLLBACK NO")) {
            handleRollbackQuery(header);
            return;
        }
        if (startsWithIgnoreCase(control, "SET") && (control.length() == 3
                || Character.isWhitespace(control.charAt(3)) || control.charAt(3) == '@')) {
            return; // session variable change: no DDL, no buffer impact
        }
        if (CdcDdlStatements.isTemporaryTableDdl(control)) {
            return; // TEMPORARY tables are not tracked by CDC
        }
        if (!CdcDdlStatements.changesTableStructure(normalized)) {
            // GRANT / REVOKE / ANALYZE / FLUSH / account management: written to the binlog
            // as statements, but no tracked table's structure changed — no task, and the
            // open transaction's buffered rows stay. They are autocommit statements with no
            // following XID, so advance past them when nothing is buffered; otherwise an
            // idle stream that only saw administrative statements stays on an old binlog
            // file the source may purge.
            log.debug("Ignoring non-structural statement in CDC stream (database {}): {}",
                    data.getDatabase(), normalized);
            advancePastAutonomousDdl(header);
            return;
        }
        // The binlog is server-wide: another schema's DDL arrives on this stream too. It
        // cannot leave a gap in this project, and filing it would open a task nobody here
        // can resolve — the column projection would stay on across restarts, and executing
        // it would rewrite the foreign schema onto this project's target.
        //
        // This filter sits above the XA guard on purpose: the statement touches neither a
        // tracked table nor the buffer, so there is nothing to invalidate and no reason to
        // park the project fatal. The buffered rows keep their own transaction boundary.
        String statementSchema = CdcDdlTaskService.qualifiedSchema(normalized);
        String owningSchema = statementSchema == null ? data.getDatabase() : statementSchema;
        if (owningSchema != null && !owningSchema.equalsIgnoreCase(sourceSchema)) {
            // A multi-table DROP/RENAME can name tables in several schemas; the first one
            // must not make the whole statement look foreign when another is our table.
            if (!CdcDdlTaskService.touchesSchema(normalized, data.getDatabase(),
                    sourceSchema)) {
                log.debug("Ignoring DDL of schema {} in the CDC stream of {}: {}",
                        owningSchema, sourceSchema, normalized);
                advancePastAutonomousDdl(header);
                return;
            }
            // Mixed-schema multi-table DDL cannot be filed as an executable task safely:
            // targetize/retarget would rewrite foreign-schema qualifiers to the target
            // schema and could drop/rename an unrelated target table. Surface it loudly
            // for manual handling instead of filing a dangerous task.
            // clearBuffer() below would drop an in-flight branch's rows: its XA COMMIT
            // would then flush nothing and the source's committed rows would never reach
            // the target.
            rejectXaBranchDuringDdl("DDL", "clearing the buffer would discard its rows");
            log.error("Skipping mixed-schema DDL in the CDC stream of {} (touches {} and"
                    + " another schema); apply the statement for {} manually on the target:"
                    + " {}", sourceSchema, owningSchema, sourceSchema, normalized);
            stats.addSkippedDdl(1);
            flushBufferedBeforeAutonomousDdl();
            supplier.invalidate(null, null);
            clearBuffer();
            advancePastAutonomousDdl(header);
            return;
        }
        // Same for a table this project does not sync. Only a shape that names exactly one
        // table is judged this way: a multi-table DROP or a RENAME may still touch one.
        List<String> namedTables = CdcDdlTaskService.namedTables(normalized);
        boolean anySelectedNamedTable = false;
        boolean allSelectedNamedTablesPreBaseline = !namedTables.isEmpty();
        for (String named : namedTables) {
            if (!config.includesTable(named)) {
                continue;
            }
            anySelectedNamedTable = true;
            if (!beforeTableBaseline(named, header)) {
                allSelectedNamedTablesPreBaseline = false;
                break;
            }
        }
        if (anySelectedNamedTable && allSelectedNamedTablesPreBaseline) {
            // DDL from before the selected tables' targeted baseline snapshots is already
            // reflected in the snapshots: filing a task or invalidating bindings for it
            // would be wrong. A multi-table statement is skipped only when every selected
            // table it names is covered by its baseline floor; one unanchored selected table
            // keeps the statement in the normal path.
            log.debug("Ignoring pre-baseline DDL for {}: {}", namedTables, normalized);
            advancePastAutonomousDdl(header);
            return;
        }
        String singleTable = CdcDdlTaskService.exclusivelyNamedTable(normalized);
        if (namedTables.isEmpty()) {
            // Views, triggers and other shapes that do not name a trackable table cannot be
            // safely rewritten onto the target; filing them only opens an unresolvable task
            // and invalidates every binding for nothing.
            log.debug("Ignoring unsupported DDL shape in CDC stream (database {}): {}",
                    data.getDatabase(), normalized);
            advancePastAutonomousDdl(header);
            return;
        }
        if (!anySelectedNamedTable) {
            // A newly created table is the one DDL an auto-sync project must not ignore.
            // The consumer disconnects and reconciles; a failure in this side channel must
            // never stop the stream. DROP/RENAME of unsynced tables stay ignored.
            if (singleTable != null && CdcDdlStatements.isCreateTable(normalized)) {
                try {
                    long createdPosition = header.getNextPosition() > 0
                            ? header.getNextPosition() : lastNextPosition;
                    // The statement's own schema wins: CREATE TABLE src.t executed from a
                    // session whose default database is other must probe src, not other.
                    suppressPositionAdvance = false;
                    newTableSink.created(owningSchema, singleTable, normalized,
                            currentFile, createdPosition);
                } catch (RuntimeException e) {
                    log.warn("New-table sink failed for {}.{}: {}", owningSchema,
                            singleTable, e.toString());
                }
            }
            if (suppressPositionAdvance) {
                suppressPositionAdvance = false;
                // The sink asked to retry this CREATE after reconnecting (metadata probe
                // failed); do not move the position past it.
                return;
            }
            advancePastAutonomousDdl(header);
            log.debug("Ignoring DDL for unsynced tables {}: {}", namedTables, normalized);
            return;
        }
        // clearBuffer() below would drop an in-flight branch's rows: its XA COMMIT would
        // then flush nothing and the source's committed rows would never reach the
        // target. DDL cannot be attributed to a table from the Query event, so this is
        // fatal rather than a guess.
        rejectXaBranchDuringDdl("DDL", "clearing the buffer would discard its rows");
        flushBufferedBeforeAutonomousDdl();
        stats.addSkippedDdl(1);
        // ERROR, not WARN: the target is now one or more columns behind and the next row
        // carrying a new column will fail the whole stream. Log the whole statement — a
        // truncated ALTER drops the last ADD COLUMN clauses the operator has to replay.
        log.error("Skipping DDL in CDC stream (database {}): {}", data.getDatabase(), normalized);
        try {
            long position = header.getNextPosition() > 0 ? header.getNextPosition() : lastNextPosition;
            ddlSink.accept(owningSchema, normalized, currentFile, position);
        } catch (RuntimeException e) {
            // An audit write is never allowed to choke the binlog listener.
            log.debug("Could not file the skipped DDL in the change log: {}", e.toString());
        }
        supplier.invalidate(null, null);
        clearBuffer();
        advancePastAutonomousDdl(header);
    }

    /**
     * MySQL logs TRUNCATE TABLE as an autonomous Query event (no row events, no XID).
     * Unlike other DDL it is replayed to the target (empty table) instead of only filed as
     * a manual task; the target truncate runs in its own committed step at this position.
     */
    private void handleTruncateStatement(EventHeaderV4 header, QueryEventData data,
                                         String statement) {
        String table = CdcDdlTaskService.exclusivelyNamedTable(statement);
        if (table == null) {
            advancePastAutonomousDdl(header);
            return;
        }
        String statementSchema = CdcDdlTaskService.qualifiedSchema(statement);
        String owningSchema = statementSchema == null ? data.getDatabase() : statementSchema;
        if (owningSchema != null && !owningSchema.equalsIgnoreCase(sourceSchema)) {
            log.debug("Ignoring TRUNCATE of schema {} in the CDC stream of {}: {}",
                    owningSchema, sourceSchema, statement);
            advancePastAutonomousDdl(header);
            return;
        }
        if (!config.includesTable(table)) {
            advancePastAutonomousDdl(header);
            return;
        }
        if (beforeTableBaseline(table, header)) {
            log.debug("Ignoring pre-baseline TRUNCATE for {}: {}", table, statement);
            advancePastAutonomousDdl(header);
            return;
        }
        rejectXaBranchDuringDdl("TRUNCATE",
                "clearing the buffer would discard its rows");
        String bindingDatabase = sourceSchema != null && !sourceSchema.isBlank()
                ? sourceSchema
                : (owningSchema != null ? owningSchema : data.getDatabase());
        CdcTableBinding binding = supplier.binding(bindingDatabase, table);
        if (binding == null || !binding.isApplicable()) {
            log.debug("Ignoring TRUNCATE of unmappable source table {}.{}",
                    bindingDatabase, table);
            advancePastAutonomousDdl(header);
            return;
        }
        long position = header.getNextPosition() > 0
                ? header.getNextPosition() : lastNextPosition;
        if (position <= 0) {
            log.warn("Ignoring TRUNCATE of {}.{} without a resumable binlog position",
                    bindingDatabase, table);
            return;
        }
        // TRUNCATE commits any preceding transaction on the source; apply rows still
        // buffered from that transaction before clearing, then replay the truncate.
        flushBufferedBeforeAutonomousDdl();
        clearBuffer();
        CdcPositionMark mark = new CdcPositionMark(currentFile, position, gtidSetSupplier.get());
        TableChange change = TableChange.truncation(binding, true);
        try {
            sink.apply(List.of(change), mark);
        } catch (SQLException e) {
            log.error("CDC truncate flush failed at {}:{}", mark.getFile(), mark.getPos(), e);
            throw new RuntimeException("CDC truncate flush failed at " + mark.getFile()
                    + ":" + mark.getPos(), e);
        }
        log.info("Replayed source TRUNCATE on {}.{} to the target", bindingDatabase, table);
    }

    /**
     * MySQL logs an autonomous DDL statement (CREATE TABLE, ALTER TABLE, DROP TABLE, ...)
     * as a GTID + Query pair with NO XID event after it. The persisted position otherwise
     * stays at the previous transaction until some later DML commits, leaving an idle
     * project on an old binlog file that the source can purge; the next restart would then
     * report PURGED although no row was lost. Advancing past the DDL here is loss-free: the
     * statement itself is handled above (or is ignored as out of scope), and a structural
     * DDL always commits any open MySQL transaction first. Only advance when nothing is
     * buffered and no XA branch is pending — a guard against unusual binlog shapes where
     * a query appears inside a still-open transaction.
     */
    /**
     * Commits tracked rows still buffered when an autonomous DDL/TRUNCATE arrives. They
     * belong to a transaction that committed before the DDL; advancing past the DDL without
     * applying them would lose them. The flush mark is the previous event position, never
     * the DDL's own end position, so a crash before the DDL still replays it.
     */
    private void flushBufferedBeforeAutonomousDdl() {
        if (!hasBufferedChanges()) {
            return;
        }
        long flushPosition = previousNextPosition > 0 ? previousNextPosition : lastNextPosition;
        if (flushPosition <= 0) {
            throw new IllegalStateException("CDC autonomous DDL with buffered rows has no"
                    + " previous binlog position to flush at");
        }
        flushTransaction(flushPosition);
    }

    private void advancePastAutonomousDdl(EventHeaderV4 header) {
        // Empty TableChange shells can linger in the map after an unmappable row or a
        // skipped partial key move; they hold nothing to apply, so they must not pin the
        // position behind an idle stream forever.
        if (hasPendingTransactionForAutonomousDdl()) {
            return;
        }
        long position = header.getNextPosition() > 0 ? header.getNextPosition() : lastNextPosition;
        if (position <= 0) {
            return;
        }
        emptyTransactionSink.accept(new CdcPositionMark(currentFile, position,
                gtidSetSupplier.get()));
    }

    /** Whether any table actually has a net change buffered (non-empty shells ignored). */
    private boolean hasBufferedChanges() {
        for (TableChange change : buffered.values()) {
            if (!change.isEmpty()) {
                return true;
            }
        }
        return false;
    }

    /** A standalone rollback query: drop the transaction buffer, keep XA safety. */
    private void handleRollbackQuery(EventHeaderV4 header) {
        // MySQL does not log rolled-back InnoDB transactions; if a standalone ROLLBACK
        // query does appear, its rows are not committed and must not leak into the next
        // transaction's buffer. Never clear a prepared XA branch's rows.
        if (xaPrepared) {
            if (trackedRowsWhilePrepared) {
                throw xaOrderingFailure("a transaction rolled back on tracked tables while"
                        + " branch " + describeBranch() + " was prepared; the buffer can no"
                        + " longer tell its rows from the branch's");
            }
            return;
        }
        clearBuffer();
        if (xaBranchOpen) {
            xaBranchOpen = false;
            trackedRowsWhilePrepared = false;
        }
        // Nothing from the rolled-back transaction can ever be applied; advance past the
        // rollback event so an otherwise idle stream does not pin an old binlog position.
        advancePastAutonomousDdl(header);
    }

    /**
     * Transaction boundary delivered as a Query("COMMIT") event instead of an XID — the
     * shape MySQL writes for non-transactional tables. Same XA safety rule as {@link #onXid}.
     */
    private void onCommitQuery(EventHeaderV4 header) {
        long pos = header.getNextPosition() > 0 ? header.getNextPosition() : lastNextPosition;
        if (xaPrepared) {
            if (trackedRowsWhilePrepared) {
                throw xaOrderingFailure("a transaction committed on tracked tables while"
                        + " branch " + describeBranch() + " was prepared; the buffer can no"
                        + " longer tell its rows from the branch's");
            }
            return;
        }
        flushTransaction(pos);
        if (xaBranchOpen) {
            xaBranchOpen = false;
            trackedRowsWhilePrepared = false;
        }
    }

    /** Contract 7: one XID = one sink call = one position mark; empty buffers never flush. */
    private void onXid(EventHeaderV4 header) {
        long pos = header.getNextPosition() > 0 ? header.getNextPosition() : lastNextPosition;
        if (xaPrepared) {
            if (trackedRowsWhilePrepared) {
                throw xaOrderingFailure("a transaction committed on tracked tables while"
                        + " branch " + describeBranch() + " was prepared; the buffer can no"
                        + " longer tell its rows from the branch's");
            }
            // A transaction that touched nothing we track: nothing to apply, and the
            // position must NOT advance past the prepared branch's rows — a restart has to
            // replay them, or the branch's commit would find an empty stream.
            return;
        }
        flushTransaction(pos);
        if (xaBranchOpen) {
            // Some servers/tests still emit an XID after a one-phase XA; close the
            // branch state so the next XA START is not mistaken for interleaving.
            xaBranchOpen = false;
            trackedRowsWhilePrepared = false;
        }
    }

    /**
     * XA START: a branch may only start when nothing else is in flight. MySQL writes each
     * branch's XA START when that branch prepares, so a second START while one is open or
     * prepared proves the source interleaves branches.
     */
    private void startXaBranch() {
        if (xaPrepared || xaBranchOpen) {
            throw xaOrderingFailure("a new XA branch starts while "
                    + (xaPrepared ? "branch " + describeBranch() + " is prepared"
                            : "another branch is still open")
                    + "; the buffered rows cannot be attributed to one branch");
        }
        xaBranchOpen = true;
    }

    /**
     * One-phase XA commit (MySQL 8.0.30+): the XA_prepare_log_event with one_phase=true
     * is the last event of the transaction and there is no later XID/COMMIT query.
     */
    private void commitOnePhaseXa(EventHeaderV4 header) {
        if (xaPrepared) {
            throw xaOrderingFailure("a one-phase XA commit arrived while branch "
                    + describeBranch() + " was still prepared");
        }
        long pos = header.getNextPosition() > 0 ? header.getNextPosition() : lastNextPosition;
        // A failing flush retains the buffer and pending branch state so the reconnect
        // replays the transaction instead of silently dropping it.
        flushTransaction(pos);
        clearXaState();
    }

    /** XA PREPARE: the branch is now durably in the binlog but not yet committed. */
    private void prepareXaBranch(String sql) {
        if (xaPrepared) {
            throw xaOrderingFailure("a second XA branch is prepared while branch "
                    + describeBranch() + " is still prepared");
        }
        xaPrepared = true;
        xaPreparedXid = xaBranchId(sql);
        xaPreparedControl = null;
        xaBranchOpen = false;
        trackedRowsWhilePrepared = false;
    }

    /** XA PREPARE control event (MySQL 8.0.30+); the COMMIT may arrive as a Query. */
    private void prepareXaBranch(XAPrepareEventData prepare) {
        if (xaPrepared) {
            throw xaOrderingFailure("a second XA branch is prepared while branch "
                    + describeBranch() + " is still prepared");
        }
        xaPrepared = true;
        // The later COMMIT is a Query spelling the same XID; record the control event's
        // raw gtrid/bqual so a COMMIT/ROLLBACK for a different branch is rejected instead
        // of being applied to the buffered rows. Empty/hand-built events skip the compare.
        xaPreparedXid = null;
        xaPreparedControl = XaPreparedControl.from(prepare);
        xaBranchOpen = false;
        trackedRowsWhilePrepared = false;
    }

    /** XA COMMIT: the branch's rows become visible now — this is the flush boundary. */
    private void commitXaBranch(EventHeaderV4 header, String sql) {
        if (!xaPrepared && !xaBranchOpen) {
            // Two-phase XA logs its rows at PREPARE. A COMMIT whose PREPARE is before this
            // stream's resume position (e.g. a baseline taken while the branch was
            // prepared) has no buffered rows to flush; advancing past it would silently
            // drop the branch's committed rows. Park instead of guessing.
            throw xaOrderingFailure("XA COMMIT arrived without an observed XA START/PREPARE;"
                    + " the branch was prepared before the resume position and its rows were"
                    + " not captured. Rebaseline while no branch is prepared, or switch this"
                    + " project to polling capture.");
        }
        requirePreparedBranch("XA COMMIT", sql);
        long pos = header.getNextPosition() > 0 ? header.getNextPosition() : lastNextPosition;
        // A failing flush throws with the buffer (and the pending state) retained: the
        // reconnect replays the branch instead of silently dropping it.
        flushTransaction(pos);
        clearXaState();
    }

    /** XA ROLLBACK: discard exactly what this branch buffered; it will never commit. */
    private void rollbackXaBranch(String sql, EventHeaderV4 header) {
        if (!xaPrepared && !xaBranchOpen) {
            // A rollback for a branch prepared before this stream started has no buffered
            // rows of ours. Do not clear a buffer that may belong to another transaction;
            // only advance when nothing is pending.
            log.debug("Ignoring XA ROLLBACK for an unobserved branch: {}", sql);
            advancePastAutonomousDdl(header);
            return;
        }
        requirePreparedBranch("XA ROLLBACK", sql);
        clearBuffer();
        clearXaState();
        advancePastAutonomousDdl(header);
    }

    /**
     * The commit/rollback must name the branch that is prepared, when both identifiers are
     * parseable. A mismatch means the statement belongs to a different branch — one
     * prepared before this stream began, say — and treating it as this branch's boundary
     * would publish (or discard) the wrong rows.
     */
    private void requirePreparedBranch(String verb, String sql) {
        if (!xaPrepared) {
            return;                       // nothing of ours is pending: no boundary to claim
        }
        XaSqlBranch branch = parseXaBranch(sql);
        if (branch == null) {
            return;
        }
        if (xaPreparedXid != null) {
            if (!branch.canonical.equals(xaPreparedXid)) {
                throw xaOrderingFailure(verb + " names branch " + branch.canonical
                        + " while branch " + xaPreparedXid + " is the one prepared");
            }
            return;
        }
        if (xaPreparedControl != null && branch.gtrid != null
                && !xaPreparedControl.matches(branch.gtrid, branch.bqual)) {
            throw xaOrderingFailure(verb + " names branch " + branch.canonical
                    + " while branch " + xaPreparedControl.describe() + " is the one prepared");
        }
    }

    private void clearXaState() {
        xaPrepared = false;
        xaPreparedXid = null;
        xaPreparedControl = null;
        xaBranchOpen = false;
        trackedRowsWhilePrepared = false;
    }

    /**
     * True while this connection holds a transaction whose rows are not yet committed to
     * the target (an open/prepared XA branch, or buffered row events). An autonomous DDL
     * or new-table auto-sync path must not advance the stored position past them: a crash
     * or disconnect would skip rows the source committed before the DDL.
     */
    boolean hasPendingTransactionForAutonomousDdl() {
        return xaPrepared || xaBranchOpen || hasBufferedChanges();
    }

    /** Fatal XA-ordering verdict when a DDL/TRUNCATE arrives with a branch in flight. */
    private void rejectXaBranchDuringDdl(String verb, String consequence) {
        if (!xaPrepared && !xaBranchOpen) {
            return;
        }
        throw xaOrderingFailure(verb + " was executed while branch " + describeBranch()
                + (xaPrepared ? " was prepared; " : " was open; ") + consequence);
    }

    private String describeBranch() {
        if (xaPreparedXid != null) {
            return xaPreparedXid;
        }
        return xaPreparedControl == null ? "(unnamed)" : xaPreparedControl.describe();
    }

    /**
     * The branch identifier of an XA statement — the literals after the verb
     * ({@code gtrid[, bqual[, formatID]]}), reassembled so {@code XA START 'g'} and
     * {@code XA COMMIT 'g'} compare equal whichever quote character the client used.
     * Trailing options ({@code ONE PHASE} on COMMIT, {@code JOIN} on START) are ignored.
     * Returns {@code null} when the statement carries no identifier ({@code XA RECOVER});
     * callers then skip the identity check instead of guessing.
     */
    static String xaBranchId(String sql) {
        XaSqlBranch parsed = parseXaBranch(sql);
        return parsed == null ? null : parsed.canonical;
    }

    private record XaSqlBranch(String canonical, String gtrid, String bqual) {
    }

    /**
     * Parses the XID literals after an XA verb: {@code 'gtrid'[, 'bqual'[, formatID]]}.
     * The canonical text keeps existing quoting/case normalization; gtrid/bqual carry the
     * unescaped values for comparison with an XA_PREPARE control event's raw bytes.
     */
    private static XaSqlBranch parseXaBranch(String sql) {
        if (sql == null) {
            return null;
        }
        int n = sql.length();
        int i = 2;                                              // past "XA"
        while (i < n && Character.isWhitespace(sql.charAt(i))) {
            i++;
        }
        while (i < n && !Character.isWhitespace(sql.charAt(i))) {
            i++;                                                // past the verb
        }
        StringBuilder id = new StringBuilder();
        String gtrid = null;
        String bqual = null;
        int quotedParts = 0;
        boolean empty = true;
        while (true) {
            while (i < n && (Character.isWhitespace(sql.charAt(i)) || sql.charAt(i) == ',')) {
                i++;
            }
            if (i >= n) {
                break;
            }
            char c = sql.charAt(i);
            if (c == '\'' || c == '"') {
                char quote = c;
                StringBuilder part = new StringBuilder();
                i++;
                while (i < n) {
                    char ch = sql.charAt(i);
                    if (ch == quote) {
                        if (i + 1 < n && sql.charAt(i + 1) == quote) {
                            part.append(quote);                 // doubled quote = literal
                            i += 2;
                            continue;
                        }
                        i++;
                        break;
                    }
                    part.append(ch);
                    i++;
                }
                if (!empty) {
                    id.append(',');
                }
                // Canonical single quotes: MySQL treats 'g' and "g" as the same branch id,
                // so leaving the client's quote character in would make a PREPARE in one
                // spelling and a COMMIT in the other compare unequal — and that verdict
                // parks the project as XA_ORDERING. Doubling an embedded quote keeps the
                // joined form unambiguous: a gtrid containing ',' must not collide with a
                // multi-part xid.
                String value = part.toString();
                id.append('\'').append(value.replace("'", "''")).append('\'');
                if (quotedParts == 0) {
                    gtrid = value;
                } else if (quotedParts == 1) {
                    bqual = value;
                }
                quotedParts++;
                empty = false;
            } else if (Character.isDigit(c)
                    || (c == '-' && i + 1 < n && Character.isDigit(sql.charAt(i + 1)))) {
                int start = i++;
                while (i < n && Character.isDigit(sql.charAt(i))) {
                    i++;
                }
                if (!empty) {
                    id.append(',');
                }
                id.append(sql, start, i);
                empty = false;
            } else {
                break;                                          // ONE PHASE / JOIN / RESUME
            }
        }
        return empty ? null : new XaSqlBranch(id.toString(), gtrid, bqual);
    }

    /** Branch identity captured from MySQL's XA_PREPARE control event. */
    private record XaPreparedControl(byte[] gtrid, byte[] bqual, String describe) {

        static XaPreparedControl from(XAPrepareEventData prepare) {
            if (prepare == null) {
                return null;
            }
            byte[] data = prepare.getData();
            int gtridLength = prepare.getGtridLength();
            int bqualLength = prepare.getBqualLength();
            if (data == null || gtridLength <= 0 || bqualLength < 0
                    || gtridLength > data.length - bqualLength) {
                return null;
            }
            byte[] gtrid = java.util.Arrays.copyOfRange(data, 0, gtridLength);
            byte[] bqual = java.util.Arrays.copyOfRange(data, gtridLength,
                    gtridLength + bqualLength);
            String text = new String(gtrid, java.nio.charset.StandardCharsets.UTF_8)
                    + (bqual.length == 0 ? "" : ","
                    + new String(bqual, java.nio.charset.StandardCharsets.UTF_8));
            return new XaPreparedControl(gtrid, bqual, "XA_PREPARE branch " + text);
        }

        boolean matches(String sqlGtrid, String sqlBqual) {
            if (sqlGtrid == null) {
                return true;
            }
            if (!java.util.Arrays.equals(gtrid,
                    sqlGtrid.getBytes(java.nio.charset.StandardCharsets.UTF_8))) {
                return false;
            }
            String bqualText = sqlBqual == null ? "" : sqlBqual;
            return java.util.Arrays.equals(bqual,
                    bqualText.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        }
    }

    /** Fatal, classified {@code XA_ORDERING}: parks the project instead of retrying. */
    private static IllegalStateException xaOrderingFailure(String detail) {
        return new IllegalStateException(XA_ORDERING_MARKER + ": " + detail
                + ". Jync supports serial two-phase XA branches only: one branch in flight,"
                + " and no other tracked transaction or DDL between XA PREPARE and XA COMMIT."
                + " Switch this project to polling capture, or commit XA branches serially.");
    }

    /**
     * Applies everything buffered since the last transaction boundary as one sink call at
     * {@code pos}. Shared by the XID event (ordinary transactions) and the XA COMMIT query
     * event (XA transactions, which ship no XID in two-phase form).
     */
    private void flushTransaction(long pos) {
        List<TableChange> changes = new ArrayList<>();
        for (TableChange change : buffered.values()) {
            if (!change.isEmpty()) {
                changes.add(change);
            }
        }
        if (changes.isEmpty()) {
            // The transaction touched nothing we track (other schemas, unselected or
            // unsupported tables, only unmappable rows): never call the data sink — an
            // empty apply would be a write with no data behind it. The position itself
            // must still advance: the consumer's hook persists it, so an idle project
            // does not resume from a position the source has since purged.
            clearBuffer();
            emptyTransactionSink.accept(
                    new CdcPositionMark(currentFile, pos, gtidSetSupplier.get()));
            return;
        }
        CdcPositionMark mark = new CdcPositionMark(currentFile, pos, gtidSetSupplier.get());
        try {
            sink.apply(changes, mark);
        } catch (SQLException e) {
            log.error("CDC flush failed at {}:{}", mark.getFile(), mark.getPos(), e);
            // Keep the buffer, do not advance the position, rethrow: the onEvent choke path
            // (ruling R1) stores this failure and forces the disconnect — the consumer
            // classifies, backs off, reconnects, and the whole transaction replays —
            // idempotent upserts absorb it (at-least-once).
            throw new RuntimeException("CDC transaction flush failed at "
                    + mark.getFile() + ":" + mark.getPos(), e);
        }
        clearBuffer();
    }

    /** Lazily builds this transaction's spiller; a handler without a store pays nothing. */
    private CdcLobSpiller spiller() {
        CdcLobSpiller current = spiller;
        if (current != null) {
            return current;
        }
        if (spillStore == null || spillThresholdBytes <= 0) {
            return CdcLobSpiller.disabled();
        }
        current = new CdcLobSpiller(spillStore, spillThresholdBytes, config, spillCleansers,
                keepJsonInline);
        spiller = current;
        return current;
    }

    /**
     * Marks that a tracked row entered the buffer after an XA branch was prepared: from
     * then on the buffer holds two transactions' rows with no way to attribute them.
     */
    private void noteTrackedRowsBuffered() {
        if (xaPrepared) {
            trackedRowsWhilePrepared = true;
        }
    }

    /** Drops the buffered transaction together with the files it spilled. */
    private void clearBuffer() {
        buffered.clear();
        savepoints.clear();
        // The eviction marker only matters until this transaction ends; a later
        // transaction re-announces every table id in its TABLE_MAP events.
        evictedTableIds.clear();
        budget.reset();
        releaseSpill();
    }

    private static boolean startsWithIgnoreCase(String text, String prefix) {
        return text.length() >= prefix.length()
                && text.regionMatches(true, 0, prefix, 0, prefix.length());
    }

    private static boolean equalsIgnoreCase(String text, String literal) {
        return text.length() == literal.length()
                && text.regionMatches(true, 0, literal, 0, literal.length());
    }

    /** Normalises a savepoint identifier from a binlog Query event. */
    private static String savepointName(String raw) {
        String name = raw == null ? "" : raw.trim();
        if (name.length() >= 2) {
            char quote = name.charAt(0);
            if ((quote == '`' || quote == '"' || quote == '\'')
                    && name.charAt(name.length() - 1) == quote) {
                name = name.substring(1, name.length() - 1)
                        .replace(String.valueOf(quote) + quote, String.valueOf(quote));
            }
        }
        return name.toLowerCase(Locale.ROOT);
    }

    private int bufferedRowCount() {
        int rows = 0;
        for (TableChange change : buffered.values()) {
            rows += change.upsertCount() + change.deleteCount();
        }
        return rows;
    }

    /** Copies the folded buffer maps; row objects are treated as immutable once buffered. */
    private Map<String, TableChange> snapshotBuffer() {
        Map<String, TableChange> copy = new LinkedHashMap<>();
        for (Map.Entry<String, TableChange> entry : buffered.entrySet()) {
            TableChange source = entry.getValue();
            TableChange clone = new TableChange(source.binding, source.trackBefore,
                    source.truncate, source.restartIdentity);
            clone.upserts.putAll(source.upserts);
            clone.deletes.putAll(source.deletes);
            clone.partialKeys.addAll(source.partialKeys);
            clone.copyBeforeFrom(source);
            copy.put(entry.getKey(), clone);
        }
        return copy;
    }

    /** Replaces the buffer with a savepoint snapshot; the budget is restored separately. */
    private void restoreBuffer(Map<String, TableChange> snapshot) {
        buffered.clear();
        for (Map.Entry<String, TableChange> entry : snapshot.entrySet()) {
            TableChange source = entry.getValue();
            TableChange restored = new TableChange(source.binding, source.trackBefore,
                    source.truncate, source.restartIdentity);
            restored.upserts.putAll(source.upserts);
            restored.deletes.putAll(source.deletes);
            restored.partialKeys.addAll(source.partialKeys);
            restored.copyBeforeFrom(source);
            buffered.put(entry.getKey(), restored);
        }
    }

    private void saveSqlSavepoint(String name) {
        if (name.isEmpty()) {
            return;
        }
        int heldRows = bufferedRowCount();
        Map<String, TableChange> snapshot = snapshotBuffer();
        // Saving the same name replaces the earlier savepoint; release its duplicate-entry
        // charge before charging the replacement so repeated SAVE/RELEASE cycles do not
        // accumulate phantom rows against the transaction budget. The copies still count
        // while held, so a savepoint-per-row source cannot OOM.
        List<BinlogSavepoint> replaced = new ArrayList<>();
        savepoints.removeIf(savepoint -> {
            if (savepoint.name().equals(name)) {
                replaced.add(savepoint);
                return true;
            }
            return false;
        });
        for (BinlogSavepoint old : replaced) {
            budget.releaseSavepointSnapshot(old.heldRows());
        }
        budget.addSavepointSnapshot(heldRows);
        savepoints.push(new BinlogSavepoint(name, snapshot, heldRows,
                budget.usedRows(), budget.usedBytes()));
    }

    private void releaseSqlSavepoint(String name) {
        if (name.isEmpty()) {
            return;
        }
        // RELEASE drops the named savepoint and every savepoint created after it. An
        // unknown name (malformed/out-of-order binlog) is a no-op: popping the whole stack
        // would silently discard valid earlier rollback snapshots and their budget.
        boolean found = false;
        for (BinlogSavepoint savepoint : savepoints) {
            if (savepoint.name().equals(name)) {
                found = true;
                break;
            }
        }
        if (!found) {
            return;
        }
        while (!savepoints.isEmpty()) {
            BinlogSavepoint removed = savepoints.pop();
            budget.releaseSavepointSnapshot(removed.heldRows());
            if (removed.name().equals(name)) {
                return;
            }
        }
    }

    private void rollbackToSqlSavepoint(String name) {
        if (name.isEmpty()) {
            return;
        }
        while (!savepoints.isEmpty() && !savepoints.peek().name().equals(name)) {
            budget.releaseSavepointSnapshot(savepoints.pop().heldRows());
        }
        BinlogSavepoint target = savepoints.peek();
        if (target == null) {
            throw new IllegalStateException("CDC binlog ROLLBACK TO SAVEPOINT '" + name
                    + "' has no buffered snapshot; refusing to commit rows that may have"
                    + " been rolled back on the source");
        }
        // SQL semantics keep the savepoint itself usable for another rollback; restoring
        // copies keeps the stored snapshot intact. Restoring the saved counters (including
        // this savepoint's own snapshot charge) drops every row/before-image/merge charge
        // added after the savepoint without guessing sizes from merged row objects.
        restoreBuffer(target.snapshot());
        budget.restore(target.budgetRows(), target.budgetBytes());
    }

    /**
     * Releases the current transaction's spilled files. Called by the consumer after the
     * stream ends (a failed flush deliberately keeps them open while the buffer is still
     * retained, but that buffer dies with this handler). Idempotent.
     */
    /**
     * Discards partial transaction state after the library's keep-alive thread reconnects
     * the SAME client in place: it rewinds to the transaction start and replays the
     * interrupted transaction into this handler. Keeping the old partial rows would charge
     * the transaction budget twice (and can leave savepoint/XA state from before the drop).
     * Bindings/table maps are kept: fresh TABLE_MAP events precede the replayed rows.
     */
    public synchronized void resetForReconnect() {
        clearBuffer();
        xaPrepared = false;
        xaPreparedXid = null;
        xaPreparedControl = null;
        xaBranchOpen = false;
        trackedRowsWhilePrepared = false;
    }

    public synchronized void releaseSpill() {
        CdcLobSpiller current = spiller;
        spiller = null;
        if (current != null) {
            current.close();
        }
    }

    private TableChange changeFor(CdcTableBinding binding) {
        return buffered.computeIfAbsent(binding.qualifiedName(),
                k -> new TableChange(binding, includeBefore));
    }

    /**
     * Same-PK last-op-wins folding within one transaction (FIX C). The sink applies
     * upserts BEFORE deletes — that order is what makes PK chains (A→B, B→C) safe — so an
     * unfilled buffer holding both an upsert and a delete for the SAME primary key (a
     * row-based {@code REPLACE INTO} emits Delete_rows + Write_rows in one XID) would
     * upsert the row and then delete it: silent row loss. Folding rule: appending an
     * upsert drops any buffered delete of the same PK; appending a delete drops any
     * buffered upsert of the same PK.
     *
     * <p>Cost: O(1) per append on top of the PK tuple — the buffers are keyed maps, so a
     * bulk {@code REPLACE ... SELECT} that touches every key twice stays linear.
     *
     * <p>Key identity (including {@code byte[]} PK columns) is {@link CdcPrimaryKey}'s:
     * binary keys compare by content, never by array identity.
     */
    private void appendUpsert(TableChange change, Map<String, Object> row) {
        appendUpsert(change, row, null);
    }

    private void appendUpsert(TableChange change, Map<String, Object> row,
                              Map<String, Object> before) {
        List<Object> key = CdcPrimaryKey.of(row, change.binding);
        if (change.trackBefore) {
            if (change.beforeImages == null) {
                change.beforeImages = new HashMap<>();
            }
            if (!change.beforeImages.containsKey(key)) {
                change.beforeImages.put(key, before);
                if (before != null) {
                    budget.addAuxiliaryBytes(before);
                }
            }
        }
        // remove-then-put: the last image wins and moves to the end, so the batch stays
        // in source order without keeping the superseded copies.
        change.deletes.remove(key);
        change.upserts.remove(key);
        change.partialKeys.remove(key);
        change.upserts.put(key, row);
        change.invalidateViews();
        budget.add(row);
    }

    /**
     * Folds a partial after-image into the transaction buffer. With an existing entry the
     * columns merge (a full entry stays full, a partial entry stays partial); a full image
     * arriving later replaces the partial one and clears its update-only mark.
     */
    private void appendPartialUpsert(TableChange change, Map<String, Object> row) {
        List<Object> key = CdcPrimaryKey.of(row, change.binding);
        if (change.trackBefore) {
            if (change.beforeImages == null) {
                change.beforeImages = new HashMap<>();
            }
            if (!change.beforeImages.containsKey(key)) {
                change.beforeImages.put(key, null);
            }
        }
        change.deletes.remove(key);
        Map<String, Object> existing = change.upserts.remove(key);
        if (existing == null) {
            change.upserts.put(key, row);
            change.partialKeys.add(key);
        } else {
            Map<String, Object> merged = change.binding.rowSchema().newRow(existing);
            merged.putAll(row);
            change.upserts.put(key, merged);
            // The mark is unchanged: an existing full image stays full, a partial stays partial.
        }
        change.invalidateViews();
        budget.add(row);
    }

    private void appendDelete(TableChange change, Map<String, Object> row) {
        List<Object> key = CdcPrimaryKey.of(row, change.binding);
        if (change.trackBefore) {
            if (change.beforeImages == null) {
                change.beforeImages = new HashMap<>();
            }
            Map<String, Object> previous = change.beforeImages.put(key, null);
            if (previous != null) {
                budget.releaseAuxiliaryBytes(
                        CdcTransactionBudget.estimateBytes(previous));
            }
        }
        change.upserts.remove(key);
        change.partialKeys.remove(key);
        change.deletes.remove(key);
        change.deletes.put(key, row);
        change.invalidateViews();
        budget.add(row);
    }

    /** One log line per table/operation/column per five minutes; the counter carries volume. */
    private static final long UNMAPPABLE_LOG_INTERVAL_MS = 300_000L;
    private final Map<String, Long> unmappableLoggedAt = new java.util.concurrent.ConcurrentHashMap<>();

    private void countAndLogUnmappable(CdcTableBinding binding, String operation,
                                       CdcUnmappableValueException e) {
        stats.addUnmappable(1);
        String key = binding.getDatabase() + '\u0000' + binding.getTable() + '\u0000'
                + operation + '\u0000' + e.getColumn();
        long now = System.currentTimeMillis();
        Long last = unmappableLoggedAt.get(key);
        if (last != null && now - last < UNMAPPABLE_LOG_INTERVAL_MS) {
            // A consistently unmappable column would otherwise write one ERROR+stacktrace
            // per row at stream rate and bury the rest of the cycle's output.
            log.debug("Skipping another {} row on {}.{}: unmappable column '{}'",
                    operation, binding.getDatabase(), binding.getTable(), e.getColumn());
            return;
        }
        unmappableLoggedAt.put(key, now);
        log.error("Skipping {} row on {}.{}: unmappable column '{}' (type {})",
                operation, binding.getDatabase(), binding.getTable(), e.getColumn(), e.getTypeName(), e);
    }

    /**
     * A row for a table id whose binding was evicted cannot be decoded. Failing is safer
     * than the old silent skip + watermark advance: the transaction is re-read from the
     * same position and the operator gets a named limit instead of permanently missing rows.
     */
    private void rejectEvictedBinding(long tableId) {
        if (evictedTableIds.contains(tableId)) {
            throw new IllegalStateException("CDC table-id binding cache evicted table id "
                    + tableId + " while its rows were still in the transaction; the "
                    + "transaction has too many table instances to apply safely");
        }
    }

    private void logIgnoredRows(long tableId, int rowCount) {
        if (log.isDebugEnabled()) {
            TableMapEventData map = tableMaps.get(tableId);
            log.debug("Ignoring {} row(s) for tableId {} ({}): filtered or unsupported",
                    rowCount, tableId,
                    map == null ? "unknown table" : map.getDatabase() + "." + map.getTable());
        }
    }
}
