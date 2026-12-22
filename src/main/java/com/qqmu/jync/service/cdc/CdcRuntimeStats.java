package com.qqmu.jync.service.cdc;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import com.qqmu.jync.util.DurationFormat;

/**
 * Counters and status for one project's CDC pipeline, shared by the row mapper,
 * applier, stream handler and consumer (they run on different threads, so every
 * counter is atomic and every status field volatile). {@link #snapshot()} renders
 * the whole thing as a plain map the C3 status panel consumes directly.
 */
public final class CdcRuntimeStats {

    /** One table's aggregated change counts since its log window opened. */
    public static final class TableChange {
        private final String table;
        private final long upserts;
        private final long deletes;

        TableChange(String table, long upserts, long deletes) {
            this.table = table;
            this.upserts = upserts;
            this.deletes = deletes;
        }

        public String table() {
            return table;
        }

        public long upserts() {
            return upserts;
        }

        public long deletes() {
            return deletes;
        }
    }

    /** Per-table aggregation window: counts accumulate until the logger drains it. */
    private static final class Window {
        private final long openedAtMillis;
        private long upserts;
        private long deletes;

        Window(long openedAtMillis) {
            this.openedAtMillis = openedAtMillis;
        }
    }

    private final AtomicLong upserts = new AtomicLong();
    /** Fan-out: each source transaction may be applied by every target; count it once. */
    private final Set<String> fanoutMetricClaims = ConcurrentHashMap.newKeySet();
    private final java.util.concurrent.ConcurrentLinkedQueue<String> fanoutClaimOrder =
            new java.util.concurrent.ConcurrentLinkedQueue<>();
    private static final int MAX_FANOUT_CLAIMS = 8192;
    private final AtomicLong deletes = new AtomicLong();
    private final AtomicLong skippedDdl = new AtomicLong();
    private final AtomicLong skippedUnsupported = new AtomicLong();
    private final AtomicLong unmappable = new AtomicLong();
    private final AtomicLong zeroDateCoerced = new AtomicLong();
    /** UPDATE events that emitted / omitted the optional before image (target requested it). */
    private final AtomicLong beforeEmitted = new AtomicLong();
    private final AtomicLong beforeOmitted = new AtomicLong();
    /** Before images omitted because the target's before size/request guard rejected them. */
    private final AtomicLong beforeOversize = new AtomicLong();
    private final AtomicLong lastBeforeWarnAt = new AtomicLong();
    private static final long BEFORE_WARN_INTERVAL_MS = 60_000L;
    /**
     * Rows refused because the redo text carried no value for one of their columns — in
     * practice an out-of-line LOB. Kept apart from {@code skippedUnsupported} so the user
     * can tell "LogMiner structurally cannot reproduce this table" from "we don't parse
     * this statement".
     */
    private final AtomicLong skippedMissingLob = new AtomicLong();
    /**
     * Times a capture instance's {@code start_lsn} sat ABOVE the stored watermark: the
     * clamp keeps the stream moving, but the interval in between was never captured (the
     * instance was enabled — or re-created after a baseline — above the watermark).
     * Counted rather than only logged so the operator can see it on the panel long after
     * the warning line scrolled away, and verify or re-baseline the affected table.
     */
    private final AtomicLong uncapturedGaps = new AtomicLong();
    /**
     * Source columns deliberately left out of CDC writes because a skipped DDL means the
     * target does not have them yet. Counted so the panel exposes data that is NOT being
     * replicated — a silent projection would be silent data loss.
     */
    private final AtomicLong prunedColumns = new AtomicLong();
    /** Throttles the projection warning to one line per minute on a busy stream. */
    private final AtomicLong lastPrunedWarnAt = new AtomicLong();
    private static final long PRUNED_WARN_INTERVAL_MS = 60_000L;
    /** Per-table tallies of the same, plus each table's last warning time (throttling). */
    private final ConcurrentMap<String, MissingLobTable> missingLobTables =
            new ConcurrentSkipListMap<>(String.CASE_INSENSITIVE_ORDER);

    /** Tables CDC cannot handle here (no PK, unsupported engine); ordered for stable UI display. */
    private final Set<String> unsupportedTables =
            new ConcurrentSkipListSet<>(String.CASE_INSENSITIVE_ORDER);

    /**
     * Open per-table log windows, keyed case-insensitively (MySQL/PG fold name case;
     * Oracle's data dictionary spells upper-case). Insertion/removal and accumulation use
     * {@link ConcurrentMap#compute} on the same key, so a drain never loses concurrent rows —
     * rows arriving after a window is handed off simply open the next window.
     */
    private final ConcurrentMap<String, Window> tableWindows =
            new ConcurrentSkipListMap<>(String.CASE_INSENSITIVE_ORDER);

    /** Clock for window-age decisions; injectable in tests, wall time in production. */
    private final LongSupplier clockMillis;

    public CdcRuntimeStats() {
        this(System::currentTimeMillis);
    }

    CdcRuntimeStats(LongSupplier clockMillis) {
        this.clockMillis = clockMillis;
    }

    private volatile boolean connected;
    private volatile String lastError;
    /** Effective decoding plugin and transport reported by the PG consumer (auto resolution). */
    private volatile String pgPlugin;
    private volatile String pgTransport;
    /** True when streaming was requested but this run had to fall back to pull polling. */
    private volatile boolean pgTransportFallback;

    private volatile String positionFile;
    private volatile long positionPos;
    private volatile String gtidSet;

    /** LogMiner watermark — populated only for LOGMINER_CDC projects; null otherwise. */
    private volatile Long positionScn;
    /** Oldest SCN from which the source still has continuous redo; null when not sampled. */
    private volatile Long archiveFloorScn;
    /** True when the resume position is near or beyond that archive floor. */
    private volatile boolean archiveFloorWarning;
    /** True when the resume position (or open-transaction floor) is already below it. */
    private volatile boolean archiveFloorCritical;
    /** SQL Server CDC cleanup retention in minutes, sampled once per consumer run. */
    private volatile Long cdcCleanupRetentionMinutes;

    /** LSN watermark — populated only for PG_LOGICAL_CDC / SQLSERVER_CDC; null otherwise. */
    private volatile String positionLsn;

    /**
     * WAL a PostgreSQL logical slot is holding back ({@code pg_current_wal_lsn() -
     * restart_lsn}) — populated only for PG_LOGICAL_CDC when the server can compute it.
     * Null means "not measured" (another engine, openGauss without {@code pg_lsn}, the
     * measurement failed), and the panel hides the row rather than showing a fake zero.
     */
    private volatile Long retainedWalBytes;
    /** Whether {@link #retainedWalBytes} crossed the configured warning threshold. */
    private volatile boolean retainedWalHigh;
    /**
     * How far the slot's {@code confirmed_flush_lsn} lags behind the source's current WAL
     * ({@code pg_current_wal_lsn() - confirmed_flush_lsn}). Null when not measured; -1 is
     * never stored (the row is cleared instead).
     */
    private volatile Long slotLagBytes;
    /** Whether {@link #slotLagBytes} crossed the configured warning threshold. */
    private volatile boolean slotLagHigh;
    /**
     * Operator-facing Chinese diagnosis collected when the slot lags or retains WAL:
     * source long transaction, target slow SQL/lock/pool state, and where to look next.
     * Null when healthy or not measured.
     */
    private volatile String lagDiagnosis;

    /**
     * Source-wide picture of Jync's PG logical slots ({@code jync_*}). Each project sees
     * only its own slot; a source carrying a dozen projects decodes the same WAL a dozen
     * times and the total pinned WAL is what fills its disk. Null when not measured
     * (non-PG engine, openGauss without pg_lsn, or the statement failed).
     */
    private volatile Integer sourceSlotCount;
    /** Configured target worker connections when JDBC per-table parallel apply is active. */
    private volatile Integer parallelApplyWorkers;
    private final AtomicLong parallelApplyBatches = new AtomicLong();
    private final AtomicLong parallelApplyFallbacks = new AtomicLong();
    private volatile String parallelApplyLastFallbackReason;
    /** Per-table target write time/rows for the status panel's slowest-tables list. */
    private final ConcurrentMap<String, TableApplyStat> tableApplyStats =
            new ConcurrentHashMap<>();
    private static final int TOP_TABLE_APPLY_LIMIT = 5;
    private static final int MAX_FALLBACK_REASON_CHARS = 240;

    private static final class TableApplyStat {
        private final AtomicLong rows = new AtomicLong();
        private final AtomicLong batches = new AtomicLong();
        private final AtomicLong nanos = new AtomicLong();
        private final AtomicLong maxNanos = new AtomicLong();
    }
    private volatile Integer sourceInactiveSlotCount;
    private volatile Long sourceSlotsRetainedBytes;
    private volatile boolean sourceSlotsHigh;
    /** Names of the inactive {@code jync_*} slots on the source, so an operator can drop them. */
    private volatile List<String> sourceInactiveSlotNames = List.of();

    /**
     * How late the newest processed event was, in ms; -1 before any connection, 0 from
     * connect until a post-connection event arrives. Measured once, when the event is
     * applied — not recomputed from "now", or an idle source would look more and more
     * behind while the consumer is perfectly caught up.
     */
    private volatile long lastEventLatenessMillis = -1L;
    /**
     * Wall-clock time the newest event was processed; -1 before the first event. Unlike
     * {@link #lastEventLatenessMillis} this is an absolute time, so the panel can show
     * 「上次事件」 without implying how far behind anything is.
     */
    private volatile long lastEventAtMillis = -1L;
    /**
     * When the current connection was established; -1 before the first one. Events whose
     * source timestamp predates it are replay from the stored position — catch-up work,
     * not current lag (see {@link #touchEvent(long)}).
     */
    private volatile long connectedAtMillis = -1L;
    private volatile long startedAtMillis;
    /** Last completed table batch apply duration; -1 before the first batch. */
    private volatile long lastBatchNanos = -1L;
    private volatile int lastBatchRows;
    private final AtomicLong batchCount = new AtomicLong();
    private final AtomicLong batchRows = new AtomicLong();
    private final AtomicLong batchNanos = new AtomicLong();
    private final AtomicLong maxBatchNanos = new AtomicLong();
    private volatile long lastBatchAtMillis = -1L;
    /** Last time the applied position moved; -1 before the first recorded position. */
    private volatile long positionAtMillis = -1L;

    /**
     * Per target table, the source columns the projection had to leave out because the
     * target did not have them yet. This is exactly the data that is NOT replicated
     * between a skipped DDL and the target being aligned; the change-log task row carries
     * it so the gap can be replayed afterwards.
     */
    private final ConcurrentMap<String, Set<String>> prunedGaps = new ConcurrentSkipListMap<>();

    /**
     * Set when the target turned out to lack a column the source has — the write failed
     * with "Unknown column" while the projection was still switched off. The flag turns the
     * projection on for the rest of this consumer run, so the replayed transaction gets the
     * missing column projected away instead of failing again.
     */
    private final AtomicBoolean projectionForced = new AtomicBoolean();

    /** How often the target rejected a write for a column the source has. */
    private final AtomicLong schemaMismatches = new AtomicLong();

    /**
     * Target column names, cached for a short while. Reading them is the price of the
     * projection, and a target whose shape did not change keeps the same answer, so the
     * dictionary is queried once per table instead of once per transaction.
     */
    private final ConcurrentMap<String, CachedColumns> targetColumns = new ConcurrentHashMap<>();
    private static final long TARGET_COLUMNS_TTL_MILLIS = 30_000L;

    /** One cached column set and the moment it was read. */
    private static final class CachedColumns {
        private final Map<String, String> columns;
        private final long readAt;

        CachedColumns(Map<String, String> columns, long readAt) {
            this.columns = columns;
            this.readAt = readAt;
        }
    }

    // —— counters ——

    public void addUpserts(long n) {
        upserts.addAndGet(n);
    }

    public void addSkippedDdl(long n) {
        skippedDdl.addAndGet(n);
    }

    /** Cumulative DDL statements skipped by this consumer run; resets with the consumer. */
    public long getSkippedDdl() {
        return skippedDdl.get();
    }

    public void addSkippedUnsupported(long n) {
        skippedUnsupported.addAndGet(n);
    }

    public void addUnmappable(long n) {
        unmappable.addAndGet(n);
    }

    public void addZeroDateCoerced(long n) {
        zeroDateCoerced.addAndGet(n);
    }

    public void addBeforeEmitted(long n) {
        beforeEmitted.addAndGet(n);
    }

    /** Records a source-side before omission and returns whether a throttled WARN is due. */
    public boolean recordBeforeOmitted() {
        beforeOmitted.incrementAndGet();
        return beforeWarnDue();
    }

    /** Records a target size/request-guard omission and returns whether a WARN is due. */
    public boolean recordBeforeOversize() {
        beforeOversize.incrementAndGet();
        return beforeWarnDue();
    }

    private boolean beforeWarnDue() {
        long now = clockMillis.getAsLong();
        long last = lastBeforeWarnAt.get();
        return now - last >= BEFORE_WARN_INTERVAL_MS
                && lastBeforeWarnAt.compareAndSet(last, now);
    }

    /**
     * Records omitted columns and answers whether a warning is due (at most one per minute),
     * so a busy stream replaying the same missing-column list cannot flood the log.
     */
    public boolean recordPrunedColumns(long n) {
        prunedColumns.addAndGet(n);
        long now = System.currentTimeMillis();
        long last = lastPrunedWarnAt.get();
        return now - last >= PRUNED_WARN_INTERVAL_MS
                && lastPrunedWarnAt.compareAndSet(last, now);
    }

    /** Cumulative source columns omitted from writes because the target lacks them. */
    public long getPrunedColumns() {
        return prunedColumns.get();
    }

    /** Records that the given source columns had to be omitted for this target table. */
    public void recordPrunedGap(String targetTable, List<String> columns) {
        if (targetTable == null || columns == null || columns.isEmpty()) {
            return;
        }
        prunedGaps.computeIfAbsent(targetTable, key -> new ConcurrentSkipListSet<>())
                .addAll(columns);
    }

    /** The omitted columns per target table — the data a replay has to bring over. */
    public Map<String, Set<String>> prunedGaps() {
        Map<String, Set<String>> copy = new LinkedHashMap<>();
        prunedGaps.forEach((table, columns) -> copy.put(table, new LinkedHashSet<>(columns)));
        return copy;
    }

    /**
     * Drops the recorded gaps of the given tables once a DDL task has taken them over.
     *
     * <p>The gap then lives on the task row, which is what a replay reads. This map keeps
     * the consumer's whole lifetime; leaving an entry populated makes every later task
     * inherit an earlier table's columns and replay data that was already brought over.
     * Entries of other tables stay: they belong to their own task.
     */
    public void clearPrunedGaps(Collection<String> tables) {
        if (tables == null || tables.isEmpty()) {
            return;
        }
        for (String table : tables) {
            if (table != null) {
                prunedGaps.keySet().removeIf(key -> key.equalsIgnoreCase(table));
            }
        }
    }

    /**
     * Turns the column projection on for the rest of this run.
     *
     * <p>The projection normally stays off: without a DDL in the stream the target layout
     * equals the source one, and reading the target dictionary on every transaction would
     * be pure overhead. A write rejected for a missing column proves the two have drifted,
     * so the projection is switched on and the replayed transaction gets the missing column
     * projected away.
     */
    public void forceProjection() {
        projectionForced.set(true);
    }

    /** Whether the projection has to run for this transaction. */
    public boolean projectionRequired() {
        return projectionForced.get() || skippedDdl.get() > 0;
    }

    public void addSchemaMismatch() {
        schemaMismatches.incrementAndGet();
    }

    public long getSchemaMismatches() {
        return schemaMismatches.get();
    }

    /** The cached column names of a target table, or null when the entry is cold or stale. */
    public Map<String, String> cachedTargetColumns(String key) {
        CachedColumns cached = targetColumns.get(key);
        if (cached == null
                || System.currentTimeMillis() - cached.readAt > TARGET_COLUMNS_TTL_MILLIS) {
            return null;
        }
        return cached.columns;
    }

    public void cacheTargetColumns(String key, Map<String, String> columns) {
        if (key == null || columns == null || columns.isEmpty()) {
            return;
        }
        targetColumns.put(key, new CachedColumns(columns, System.currentTimeMillis()));
    }

    /**
     * Drops the cached column sets: the target's shape may have changed under us — a
     * write rejected for a missing column is exactly that moment.
     */
    public void invalidateTargetColumns() {
        targetColumns.clear();
    }

    // —— uncaptured windows ——

    public void addUncapturedGap() {
        uncapturedGaps.incrementAndGet();
    }

    public long getUncapturedGaps() {
        return uncapturedGaps.get();
    }

    // —— missing columns (out-of-line LOBs) ——

    /** One table's running tally and whether a warning is due now. */
    public record MissingLobHit(long count, boolean warnDue) { }

    private static final class MissingLobTable {
        private long count;
        private long lastWarnMillis;
    }

    /**
     * Counts one skipped change against the table and decides whether it is time to warn.
     * The decision lives here, not in the caller, so the throttle is testable without
     * capturing logs.
     */
    public MissingLobHit recordMissingLob(String table, long warnIntervalMs) {
        return recordMissingLob(table, 1L, warnIntervalMs);
    }

    /**
     * Bulk variant for a batch of skipped rows: one concurrent-map update instead of one
     * per row on a large partial transaction.
     */
    public MissingLobHit recordMissingLob(String table, long increment, long warnIntervalMs) {
        if (increment <= 0) {
            return new MissingLobHit(0L, false);
        }
        String key = table == null || table.isEmpty() ? "(unknown table)" : table;
        long now = clockMillis.getAsLong();
        long interval = Math.max(0L, warnIntervalMs);
        long[] count = {0L};
        boolean[] due = {false};
        missingLobTables.compute(key, (k, existing) -> {
            MissingLobTable tally = existing != null ? existing : new MissingLobTable();
            tally.count += increment;
            if (now - tally.lastWarnMillis >= interval) {
                tally.lastWarnMillis = now;
                due[0] = true;
            }
            count[0] = tally.count;
            return tally;
        });
        skippedMissingLob.addAndGet(increment);
        return new MissingLobHit(count[0], due[0]);
    }

    public long getSkippedMissingLob() {
        return skippedMissingLob.get();
    }

    /** Per-table skipped counts, ordered for stable UI display. */
    public Map<String, Long> missingLobByTable() {
        Map<String, Long> copy = new LinkedHashMap<>();
        missingLobTables.forEach((table, tally) -> copy.put(table, tally.count));
        return Collections.unmodifiableMap(copy);
    }

    /** Rows actually written downstream: upserts plus deletes. */
    public long getRowsApplied() {
        return upserts.get() + deletes.get();
    }

    // —— per-table aggregation windows for the change log ——

    public void addTableUpserts(String table, long n) {
        addToWindow(table, n, true);
    }

    /**
     * Fan-out targets apply the same source transaction. Only the first successful target
     * may add its table counters, otherwise a three-target project reports three times the
     * source rows. The claim is bounded; an old retry that fell out of the window may count
     * again, which is better than an unbounded set growing for the process lifetime.
     */
    public boolean claimFanoutTableMetric(String transactionId, String table, boolean upsert) {
        if (transactionId == null || table == null) {
            return true;
        }
        String key = transactionId + "|" + table.toUpperCase(Locale.ROOT)
                + (upsert ? "|u" : "|d");
        if (!fanoutMetricClaims.add(key)) {
            return false;
        }
        fanoutClaimOrder.add(key);
        while (fanoutMetricClaims.size() > MAX_FANOUT_CLAIMS) {
            String oldest = fanoutClaimOrder.poll();
            if (oldest == null) {
                break;
            }
            fanoutMetricClaims.remove(oldest);
        }
        return true;
    }

    public void addTableDeletes(String table, long n) {
        addToWindow(table, n, false);
    }

    private void addToWindow(String table, long n, boolean isUpsert) {
        if (table == null || n <= 0) {
            return;
        }
        // compute() is exclusive per key with the drain paths (which also use compute): a
        // concurrent drain either hands off the old window first (these rows open a fresh
        // one) or waits, so rows can never land in a window that was already removed.
        tableWindows.compute(table, (key, existing) -> {
            Window window = existing != null ? existing : new Window(clockMillis.getAsLong());
            if (isUpsert) {
                window.upserts += n;
            } else {
                window.deletes += n;
            }
            return window;
        });
        // The status-panel total is the sum of every per-table window (plus rows for
        // keyless/unsupported streams that the applier still counts globally).
        if (isUpsert) {
            upserts.addAndGet(n);
        } else {
            deletes.addAndGet(n);
        }
    }

    /**
     * Atomically removes and returns windows that have been open at least {@code maxAgeMs}
     * by {@code nowMillis}; map order is case-insensitive, so the result is stable.
     */
    List<TableChange> drainDueWindows(long maxAgeMs, long nowMillis) {
        List<TableChange> due = new ArrayList<>();
        // compute() shares the per-key update with addToWindow(): entrySet().removeIf() runs
        // its predicate outside that update, so a row counted between the age check and the
        // removal could ride the removed window out of the map (lost), and the scheduler's
        // drain and shutdown's drainAllWindows() could both collect the same window (duplicate
        // log row / duplicate markCdcDataApplied).
        for (String table : tableWindows.keySet()) {
            tableWindows.compute(table, (key, window) -> {
                if (window == null) {
                    return null;
                }
                if (nowMillis - window.openedAtMillis < maxAgeMs) {
                    return window;
                }
                if (window.upserts > 0 || window.deletes > 0) {
                    due.add(new TableChange(key, window.upserts, window.deletes));
                }
                return null;
            });
        }
        return due;
    }

    /** Removes and returns every open window (consumer shutdown: nothing stays unlogged). */
    public List<TableChange> drainAllWindows() {
        List<TableChange> all = new ArrayList<>();
        for (String table : tableWindows.keySet()) {
            tableWindows.compute(table, (key, window) -> {
                if (window == null) {
                    return null;
                }
                if (window.upserts > 0 || window.deletes > 0) {
                    all.add(new TableChange(key, window.upserts, window.deletes));
                }
                return null;
            });
        }
        return all;
    }

    /**
     * Human-readable current watermark for log detail text, in source-engine order:
     * binlog file:pos, then LogMiner SCN, then PG/SQLServer LSN; null before any position.
     */
    public String positionLabel() {
        if (positionFile != null) {
            return positionFile + ":" + positionPos;
        }
        if (positionScn != null) {
            return "SCN " + positionScn;
        }
        if (positionLsn != null) {
            return "LSN " + positionLsn;
        }
        return null;
    }

    // —— connection state ——

    /** Effective decoding plugin chosen for this run (e.g. test_decoding / pgoutput). */
    public void setPgPlugin(String pgPlugin) {
        this.pgPlugin = pgPlugin;
    }

    /** Effective transport chosen for this run: {@code streaming} or {@code polling}. */
    public void setPgTransport(String pgTransport) {
        this.pgTransport = pgTransport;
    }

    /** Whether this run degraded from streaming to polling because streaming was unavailable. */
    public void setPgTransportFallback(boolean pgTransportFallback) {
        this.pgTransportFallback = pgTransportFallback;
    }

    public void setConnected(boolean connected) {
        if (connected && !this.connected) {
            long now = clockMillis.getAsLong();
            this.connectedAtMillis = now;
            // A (re)connect resumes from the stored position: whatever is already sitting in
            // the log is replayed catch-up, not a delay this connection has fallen into. A
            // fresh connection starts at zero lag; touchEvent() keeps pre-connection events
            // from raising it again, so an idle source does not freeze at a huge number
            // (measured: 1,135 s after a restart, with no new event ever replacing it).
            this.lastEventLatenessMillis = 0L;
        }
        this.connected = connected;
    }

    public boolean isConnected() {
        return connected;
    }

    public void setLastError(String lastError) {
        this.lastError = lastError;
    }

    public String getLastError() {
        return lastError;
    }

    // —— position / lag ——

    public void recordPosition(String file, long pos, String gtidSet) {
        this.positionFile = file;
        this.positionPos = pos;
        this.gtidSet = gtidSet;
        this.positionAtMillis = clockMillis.getAsLong();
    }

    /**
     * Records the wall time of one table's apply pass (upserts or deletes) inside a source
     * transaction. The value is deliberately per-table rather than per-row: it exposes how
     * long the target takes for a batch, which is the signal for adjusting
     * {@code sync.batch-size} or investigating a slow target.
     */
    public void recordApplyBatch(long nanos, int rows) {
        if (nanos < 0L) {
            return;
        }
        long bounded = Math.max(0L, nanos);
        this.lastBatchNanos = bounded;
        this.lastBatchRows = Math.max(0, rows);
        this.lastBatchAtMillis = clockMillis.getAsLong();
        this.batchRows.addAndGet(Math.max(0, rows));
        this.batchNanos.addAndGet(bounded);
        maxBatchNanos.accumulateAndGet(bounded, Math::max);
        // Publish the count last: a reader that sees batchCount > 0 must also see this
        // batch's values, otherwise the panel shows last=120ms next to peak=0ms for one poll.
        this.batchCount.incrementAndGet();
    }

    /** Rows per second over the batch window, or 0 before any batch. */
    public double batchRowsPerSecond() {
        long nanos = batchNanos.get();
        return nanos <= 0L ? 0.0 : batchRows.get() * 1_000_000_000.0 / nanos;
    }

    public long lastBatchMillis() {
        return lastBatchNanos < 0L ? -1L : lastBatchNanos / 1_000_000L;
    }

    public long averageBatchMillis() {
        long count = batchCount.get();
        return count == 0L ? -1L : batchNanos.get() / count / 1_000_000L;
    }

    public long maxBatchMillis() {
        // The sentinel is "no batch recorded", not "the maximum measured zero": a batch
        // that completed inside the clock resolution is still a real 0ms sample.
        return batchCount.get() == 0L ? -1L : maxBatchNanos.get() / 1_000_000L;
    }

    /** Display labels, so the template does not hard-code a millisecond suffix. */
    public String lastBatchLabel() {
        return DurationFormat.formatAdaptive(lastBatchMillis());
    }

    public String averageBatchLabel() {
        return DurationFormat.formatAdaptive(averageBatchMillis());
    }

    public String maxBatchLabel() {
        return DurationFormat.formatAdaptive(maxBatchMillis());
    }

    public int lastBatchRows() {
        return lastBatchRows;
    }

    public long batchCount() {
        return batchCount.get();
    }

    public long positionAgeSeconds() {
        long at = positionAtMillis;
        if (!connected || at <= 0L) {
            return -1L;
        }
        return Math.max(0L, (clockMillis.getAsLong() - at) / 1000L);
    }

    public Instant lastBatchAt() {
        long at = lastBatchAtMillis;
        return at > 0L ? Instant.ofEpochMilli(at) : null;
    }

    public String getPositionFile() {
        return positionFile;
    }

    public long getPositionPos() {
        return positionPos;
    }

    public String getGtidSet() {
        return gtidSet;
    }

    /** LogMiner: record the current SCN watermark shown on the status panel. */
    public void recordPositionScn(long scn) {
        this.positionScn = scn;
        this.positionAtMillis = clockMillis.getAsLong();
    }

    public Long getPositionScn() {
        return positionScn;
    }

    /**
     * Records the source's oldest continuous archive SCN for the status panel and decides
     * whether it is close enough to the resume position to warn before the next RMAN
     * cleanup removes the required log.
     *
     * @param warnGapScns warn when {@code positionScn - floorScn} is at most this many
     *                    SCNs; {@code <= 0} disables the proximity warning
     */
    public void recordArchiveFloor(Long floorScn, long positionScn, Long resumeFloorScn,
                                   long warnGapScns) {
        this.archiveFloorScn = floorScn;
        if (floorScn == null) {
            this.archiveFloorWarning = false;
            this.archiveFloorCritical = false;
            return;
        }
        boolean critical = floorScn > positionScn
                || (resumeFloorScn != null && resumeFloorScn > 0
                        && floorScn > resumeFloorScn);
        boolean near = warnGapScns > 0 && positionScn >= floorScn
                && positionScn - floorScn <= warnGapScns;
        this.archiveFloorCritical = critical;
        this.archiveFloorWarning = critical || near;
    }

    public Long getArchiveFloorScn() {
        return archiveFloorScn;
    }

    public boolean isArchiveFloorWarning() {
        return archiveFloorWarning;
    }

    public boolean isArchiveFloorCritical() {
        return archiveFloorCritical;
    }

    public Long getCdcCleanupRetentionMinutes() {
        return cdcCleanupRetentionMinutes;
    }

    /** Records the source's SQL Server CDC cleanup retention for the retention-risk alert. */
    public void recordCdcCleanupRetentionMinutes(long minutes) {
        this.cdcCleanupRetentionMinutes = minutes > 0 ? minutes : null;
    }

    /**
     * Record how much WAL the slot holds back.
     *
     * @param warnBytes threshold above which the panel flags the value; {@code <= 0}
     *                  disables the flag
     * @return whether <em>this</em> sample is the one that crossed the threshold — the
     *         decision lives here rather than in the caller so the once-per-crossing
     *         throttle is testable without capturing logs (same reason as
     *         {@link #recordMissingLob}). A panel nobody is watching does not save a
     *         source disk, so the crossing must also reach the log.
     */
    public void recordSourceSlots(int count, int inactive, long totalBytes, boolean high) {
        recordSourceSlots(count, inactive, totalBytes, high, List.of());
    }

    /** Publishes the parallel apply layout once a JDBC consumer opens its first transaction. */
    public void recordParallelApplyWorkers(int workers) {
        if (workers > 1) {
            this.parallelApplyWorkers = workers;
        }
    }

    /** One target transaction committed through the parallel apply path. */
    public void recordParallelApplyBatch() {
        parallelApplyBatches.incrementAndGet();
    }

    /** One parallel attempt rolled back and retried sequentially (pool/constraint/lock). */
    public void recordParallelApplyFallback() {
        recordParallelApplyFallback(null);
    }

    /** As above, keeping the latest reason (flattened and bounded) for the status card. */
    public void recordParallelApplyFallback(String reason) {
        parallelApplyFallbacks.incrementAndGet();
        if (reason == null) {
            return;
        }
        String flattened = reason.replaceAll("\\s+", " ").trim();
        if (flattened.isEmpty()) {
            return;
        }
        if (flattened.length() > MAX_FALLBACK_REASON_CHARS) {
            flattened = flattened.substring(0, MAX_FALLBACK_REASON_CHARS) + "…";
        }
        parallelApplyLastFallbackReason = flattened;
    }

    public String getParallelApplyLastFallbackReason() {
        return parallelApplyLastFallbackReason;
    }

    /**
     * Records one target table write pass; rows/nanos accumulate for this consumer run.
     * The table key is the source table name, matching the change-log table labels.
     */
    public void recordTableApply(String table, long nanos, int rows) {
        if (table == null || table.isBlank() || nanos < 0L) {
            return;
        }
        TableApplyStat stat = tableApplyStats.computeIfAbsent(table, k -> new TableApplyStat());
        long bounded = Math.max(0L, nanos);
        stat.rows.addAndGet(Math.max(0, rows));
        stat.nanos.addAndGet(bounded);
        stat.maxNanos.accumulateAndGet(bounded, Math::max);
        stat.batches.incrementAndGet();
    }

    /** Top tables by accumulated target write time, ready for the status template. */
    private List<Map<String, Object>> topTableApply() {
        List<Map.Entry<String, TableApplyStat>> entries = new ArrayList<>(tableApplyStats.entrySet());
        entries.sort((a, b) -> {
            int cmp = Long.compare(b.getValue().nanos.get(), a.getValue().nanos.get());
            return cmp != 0 ? cmp : a.getKey().compareToIgnoreCase(b.getKey());
        });
        List<Map<String, Object>> out = new ArrayList<>();
        for (int i = 0; i < entries.size() && i < TOP_TABLE_APPLY_LIMIT; i++) {
            Map.Entry<String, TableApplyStat> entry = entries.get(i);
            TableApplyStat stat = entry.getValue();
            long batches = stat.batches.get();
            long totalNanos = stat.nanos.get();
            long avgMillis = batches > 0 ? totalNanos / batches / 1_000_000L : 0L;
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("table", entry.getKey());
            row.put("rows", stat.rows.get());
            row.put("batches", batches);
            row.put("totalLabel", DurationFormat.formatAdaptive(totalNanos / 1_000_000L));
            row.put("avgLabel", DurationFormat.formatAdaptive(avgMillis));
            row.put("maxLabel", DurationFormat.formatAdaptive(stat.maxNanos.get() / 1_000_000L));
            out.add(row);
        }
        return out;
    }

    public Integer getParallelApplyWorkers() {
        return parallelApplyWorkers;
    }

    public long getParallelApplyBatches() {
        return parallelApplyBatches.get();
    }

    public long getParallelApplyFallbacks() {
        return parallelApplyFallbacks.get();
    }

    /** As above, also keeping the inactive slot names for the panel's drop hint. */
    public void recordSourceSlots(int count, int inactive, long totalBytes, boolean high,
                                  List<String> inactiveNames) {
        this.sourceSlotCount = count;
        this.sourceInactiveSlotCount = inactive;
        this.sourceSlotsRetainedBytes = totalBytes;
        this.sourceSlotsHigh = high;
        this.sourceInactiveSlotNames = inactiveNames == null ? List.of()
                : List.copyOf(inactiveNames);
    }

    /**
     * Record the slot's decode lag ({@code confirmed_flush_lsn} behind current WAL).
     *
     * @return whether this sample crossed the threshold, for a once-per-crossing WARN log
     */
    public boolean recordSlotLag(long bytes, long warnBytes) {
        boolean wasHigh = this.slotLagHigh;
        this.slotLagBytes = bytes;
        this.slotLagHigh = warnBytes > 0 && bytes > warnBytes;
        return !wasHigh && this.slotLagHigh;
    }

    public Long getSlotLagBytes() {
        return slotLagBytes;
    }

    /** Clear a stale lag gauge after the slot was invalidated or disappeared. */
    public void clearSlotLag() {
        slotLagBytes = null;
        slotLagHigh = false;
    }

    public boolean isSlotLagHigh() {
        return slotLagHigh;
    }

    public String getSlotLagLabel() {
        Long bytes = slotLagBytes;
        return bytes == null ? null : formatBytes(bytes);
    }

    public void recordLagDiagnosis(String diagnosis) {
        this.lagDiagnosis = diagnosis;
    }

    public void clearLagDiagnosis() {
        this.lagDiagnosis = null;
    }

    public String getLagDiagnosis() {
        return lagDiagnosis;
    }

    public boolean recordRetainedWal(long bytes, long warnBytes) {
        boolean wasHigh = this.retainedWalHigh;
        this.retainedWalBytes = bytes;
        this.retainedWalHigh = warnBytes > 0 && bytes > warnBytes;
        return !wasHigh && this.retainedWalHigh;
    }

    public Long getRetainedWalBytes() {
        return retainedWalBytes;
    }

    /** Clear a stale gauge after the slot was invalidated or disappeared. */
    public void clearRetainedWal() {
        retainedWalBytes = null;
        retainedWalHigh = false;
        clearSlotLag();
    }

    public boolean isRetainedWalHigh() {
        return retainedWalHigh;
    }

    /** Human-readable size for the panel, or null when nothing was measured. */
    public String getRetainedWalLabel() {
        Long bytes = retainedWalBytes;
        return bytes == null ? null : formatBytes(bytes);
    }

    /** {@link #getRetainedWalLabel} for a bare count — also used for the warning threshold. */
    static String formatBytes(long bytes) {
        if (bytes >= 1L << 30) {
            return String.format(Locale.ROOT, "%.1f GiB", bytes / (double) (1L << 30));
        }
        if (bytes >= 1L << 20) {
            return String.format(Locale.ROOT, "%.1f MiB", bytes / (double) (1L << 20));
        }
        return bytes + " B";
    }

    /** PG/SQLServer: record the current LSN watermark shown on the status panel. */
    public void recordPositionLsn(String lsn) {
        this.positionLsn = lsn;
        this.positionAtMillis = clockMillis.getAsLong();
    }

    public String getPositionLsn() {
        return positionLsn;
    }

    /**
     * Record that an event with source timestamp {@code epochMillis} has just been applied.
     *
     * <p>The engine keeps this event's own lateness, not the clock it is called at: the lag
     * card answers "how far behind was the stream when we handled the newest change", and a
     * source that simply has nothing to replicate is caught up, not falling behind. Engines
     * that poll and pass their own current time therefore stay at zero between changes.
     *
     * <p>An event produced <em>before</em> this connection was established is replay from
     * the stored position. It still counts as activity (「上次事件」 moves), but not as
     * current lag — otherwise a restart against an idle source pins the panel at the age of
     * the last old event until the source happens to change again.
     */
    public void touchEvent(long epochMillis) {
        long now = clockMillis.getAsLong();
        this.lastEventAtMillis = now;
        if (epochMillis <= 0 || epochMillis > now) {
            this.lastEventLatenessMillis = 0L;
            return;
        }
        if (epochMillis < connectedAtMillis) {
            return;
        }
        this.lastEventLatenessMillis = now - epochMillis;
    }

    /**
     * Record activity whose source time is unknown (a transaction boundary, a DDL, an empty
     * commit). 「上次事件」 moves, but any lag already measured from a row's own timestamp is
     * kept: the commit that ends a transaction says nothing about how far behind the source
     * was, and overwriting the measurement with the arrival clock would report 0 forever.
     */
    public void touchActivity() {
        this.lastEventAtMillis = clockMillis.getAsLong();
    }

    /** Wall-clock time the newest event was processed, or null before the first event. */
    public Instant getLastEventAt() {
        long at = lastEventAtMillis;
        return at > 0 ? Instant.ofEpochMilli(at) : null;
    }

    /**
     * How late the newest processed event was, in seconds; -1 while disconnected or before
     * the first connection. Zero on an idle stream that is caught up — it does not grow with
     * wall-clock time, and replay from the stored position does not raise it.
     */
    public long lagSeconds() {
        long lateness = lastEventLatenessMillis;
        if (!connected || lateness < 0) {
            return -1L;
        }
        return lateness / 1000L;
    }

    // —— throughput ——

    public void markStarted() {
        this.startedAtMillis = System.currentTimeMillis();
    }

    /** Rows applied per second since {@link #markStarted()}; 0.0 during the first second. */
    public double eventsPerSecond() {
        long started = startedAtMillis;
        if (started <= 0) {
            return 0.0;
        }
        long elapsedMillis = System.currentTimeMillis() - started;
        if (elapsedMillis < 1000L) {
            return 0.0;
        }
        double rate = getRowsApplied() * 1000.0 / elapsedMillis;
        return Math.round(rate * 10) / 10.0;
    }

    // —— unsupported tables ——

    public void addUnsupportedTable(String table) {
        unsupportedTables.add(table);
    }

    public Set<String> unsupportedTables() {
        return Collections.unmodifiableSet(unsupportedTables);
    }

    // —— snapshot ——

    /** Everything the status panel shows, in display order. */
    public Map<String, Object> snapshot() {
        Map<String, Object> snapshot = new LinkedHashMap<>();
        snapshot.put("connected", connected);
        snapshot.put("lastError", lastError);
        snapshot.put("pgPlugin", pgPlugin);
        snapshot.put("pgTransport", pgTransport);
        snapshot.put("pgTransportFallback", pgTransportFallback);
        snapshot.put("positionFile", positionFile);
        snapshot.put("positionPos", positionPos);
        snapshot.put("gtidSet", gtidSet);
        snapshot.put("positionScn", positionScn);
        snapshot.put("positionLsn", positionLsn);
        snapshot.put("archiveFloorScn", archiveFloorScn);
        snapshot.put("archiveFloorWarning", archiveFloorWarning);
        snapshot.put("archiveFloorCritical", archiveFloorCritical);
        snapshot.put("retainedWalBytes", retainedWalBytes);
        snapshot.put("retainedWalLabel", getRetainedWalLabel());
        snapshot.put("retainedWalHigh", retainedWalHigh);
        snapshot.put("slotLagBytes", slotLagBytes);
        snapshot.put("slotLagLabel", getSlotLagLabel());
        snapshot.put("slotLagHigh", slotLagHigh);
        snapshot.put("lagDiagnosis", lagDiagnosis);
        snapshot.put("sourceSlotCount", sourceSlotCount);
        snapshot.put("sourceInactiveSlotCount", sourceInactiveSlotCount);
        snapshot.put("sourceSlotsRetainedBytes", sourceSlotsRetainedBytes);
        snapshot.put("sourceSlotsRetainedLabel", sourceSlotsRetainedBytes == null ? null
                : formatBytes(sourceSlotsRetainedBytes));
        snapshot.put("sourceSlotsHigh", sourceSlotsHigh);
        snapshot.put("sourceInactiveSlotNames", new ArrayList<>(sourceInactiveSlotNames));
        snapshot.put("lagSeconds", lagSeconds());
        snapshot.put("positionAgeSeconds", positionAgeSeconds());
        snapshot.put("lastEventAt", getLastEventAt());
        snapshot.put("eventsPerSecond", eventsPerSecond());
        snapshot.put("batchCount", batchCount());
        snapshot.put("parallelApplyWorkers", parallelApplyWorkers);
        snapshot.put("parallelApplyBatches", parallelApplyBatches.get());
        snapshot.put("parallelApplyFallbacks", parallelApplyFallbacks.get());
        snapshot.put("parallelApplyLastFallbackReason", parallelApplyLastFallbackReason);
        snapshot.put("topTableApply", topTableApply());
        // One read per value: a consumer compares the number with its label, and the
        // writer thread may record a batch between two reads of the same field.
        long lastBatch = lastBatchMillis();
        long averageBatch = averageBatchMillis();
        long maxBatch = maxBatchMillis();
        snapshot.put("lastBatchMillis", lastBatch);
        snapshot.put("averageBatchMillis", averageBatch);
        snapshot.put("maxBatchMillis", maxBatch);
        // The template consumes this map, so the adaptive labels have to travel with it:
        // a map lookup for a key that is not here renders null, not a number.
        snapshot.put("lastBatchLabel", DurationFormat.formatAdaptive(lastBatch));
        snapshot.put("averageBatchLabel", DurationFormat.formatAdaptive(averageBatch));
        snapshot.put("maxBatchLabel", DurationFormat.formatAdaptive(maxBatch));
        snapshot.put("lastBatchRows", lastBatchRows());
        snapshot.put("batchRowsPerSecond", batchRowsPerSecond());
        snapshot.put("lastBatchAt", lastBatchAt());
        snapshot.put("rowsApplied", getRowsApplied());
        snapshot.put("upserts", upserts.get());
        snapshot.put("deletes", deletes.get());
        snapshot.put("skippedDdl", skippedDdl.get());
        snapshot.put("prunedColumns", prunedColumns.get());
        snapshot.put("schemaMismatches", schemaMismatches.get());
        snapshot.put("projectionForced", projectionForced.get());
        snapshot.put("prunedGapTables", prunedGaps.size());
        snapshot.put("skippedUnsupported", skippedUnsupported.get());
        snapshot.put("unmappable", unmappable.get());
        snapshot.put("zeroDateCoerced", zeroDateCoerced.get());
        snapshot.put("beforeEmitted", beforeEmitted.get());
        snapshot.put("beforeOmitted", beforeOmitted.get());
        snapshot.put("beforeOversize", beforeOversize.get());
        snapshot.put("skippedMissingLob", skippedMissingLob.get());
        snapshot.put("uncapturedGaps", uncapturedGaps.get());
        snapshot.put("missingLobByTable", missingLobByTable());
        snapshot.put("unsupportedTables", new LinkedHashSet<>(unsupportedTables));
        return snapshot;
    }
}
