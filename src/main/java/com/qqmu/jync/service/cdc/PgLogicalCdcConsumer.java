package com.qqmu.jync.service.cdc;

import static com.qqmu.jync.util.CollectionUtil.containsIgnoreCase;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.lob.LobSpillStore;
import com.qqmu.jync.service.sync.LockLostException;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

import lombok.extern.slf4j.Slf4j;

/**
 * v1.7.0 PostgreSQL logical-slot CDC consumer. Lifecycle mirrors
 * {@link LogMinerCdcConsumer}: baseline gate → endless drain/apply loop with lease
 * renewal at the top, requestStop as the quiet exit, fatal-stop on AUTH/PARSE_STRIKE_OUT,
 * catch-all quiet-vs-park distinction, finally-block lease release.
 *
 * <p>Position discipline (data-first): one peeked transaction = one target commit →
 * lease re-check → {@code positionStore.advanceLsn(commitLsn)}; the source-side
 * {@code pg_replication_slot_advance} is then issued once per peek batch, to that batch's
 * last committed LSN (one source round trip instead of one per transaction). A crash
 * anywhere after a target commit replays the affected transactions against idempotent
 * upserts; a crash before the batched slot advance re-peeks them verbatim (F-11).
 *
 * <p>Slot ownership: on start, the consumer ensures the per-project slot
 * ({@code jync_<projectId>}) exists. Stopping does NOT drop it — re-enabling would then
 * need a fresh baseline, and the slot is the resume watermark. The paths that leave it
 * with no consumer at all (project deleted, strategy switched away, source changed)
 * release it best-effort through {@link #dropSlotQuietly}: an orphaned slot retains WAL
 * forever and fills the source disk.
 */
@Slf4j
public final class PgLogicalCdcConsumer implements ManagedCdcConsumer {

    /** Parse strike-out: same threshold as the LogMiner / binlog consumers. */
    static final int MAX_PARSE_FAILURES = 5;

    /** Apply strike-out; kept separate from the parse limit so tuning one does not move both. */
    static final int MAX_APPLY_FAILURES = 5;

    static final String PLUGIN_TEST_DECODING = "test_decoding";
    static final String PLUGIN_PGOUTPUT = "pgoutput";
    static final String PLUGIN_SYSLOGICAL_OUTPUT = "syslogical_output";
    /** Deployment default meaning "probe the best plugin for a fresh slot, fall back safely". */
    static final String PLUGIN_AUTO = "auto";

    /**
     * Re-validate a healthy slot at most every 30s instead of on every 500ms idle poll.
     * A dropped or invalidated slot still surfaces on the next peek/stream error, and any
     * failed cycle resets the gate so the very next cycle rechecks immediately.
     */
    static final long SLOT_VALIDATE_INTERVAL_NS = 30_000_000_000L;

    /**
     * KingbaseES syslogical_output registers a relcache callback on every invocation of
     * pg_logical_slot_peek_binary_changes without releasing it; the backend fails with
     * "out of relcacheCallbackList slots" at the ninth call. Recycle the dedicated source
     * backend before reaching that limit.
     */
    static final int SYSLOGICAL_MAX_PEEKS_PER_BACKEND = 6;

    /**
     * How many times one drain cycle re-peeks a transaction truncated by the row budget. Each
     * peek restarts at confirmed_flush, so a server that always truncates at max_changes would
     * keep returning the same rows; a small bound turns an endless spin into one retryable
     * cycle.
     */
    static final int MAX_HALF_TRANSACTION_PEEKS = 3;

    /**
     * How long a "this table cannot be applied" verdict is trusted. Nothing in the slot
     * stream announces DDL (logical decoding of test_decoding emits row changes only), so a
     * table that gains a primary key while the consumer runs would otherwise stay
     * unsyncable until the process restarts or the baseline is rebuilt. Costs at most one
     * metadata read per table per interval, and only for tables that keep emitting events.
     */
    private static final long BINDING_UNMAPPABLE_RECHECK_MS = 10 * 60_000L;

    private final Project project;
    private final SyncLockService.LockHandle lock;
    private final SyncContext ctx;
    private final CdcPositionStore positionStore;
    private final CdcBaselineService baselineService;
    private final SyncTaskStore taskStore;
    private final SyncStateWriter stateWriter;
    private final DataSourceManager dataSourceManager;
    private final CdcRuntimeStats stats;
    private final SyncProperties properties;

    private final CdcTargetTransactionFactory targetTransactions;
    /**
     * Targeted repair for a deleted target table; null when the engine was built without
     * it (tests, hand-built consumers) — then a missing table parks instead of looping.
     */
    private final CdcTargetRepairService targetRepair;
    private final PgTestDecodingParser parser = new PgTestDecodingParser();
    /**
     * Throttle for "unsupported PG row" warnings: keyed by the reason/table prefix, stores
     * {lastLoggedAtMillis, suppressedSinceLastLog}. A stream full of sequence/system-object
     * lines must not bury the real diagnostics (or the log disk) under one WARN per line.
     */
    private final java.util.Map<String, long[]> unsupportedWarnState =
            new java.util.concurrent.ConcurrentHashMap<>();
    private static final long UNSUPPORTED_WARN_INTERVAL_MS = 60_000L;

    /**
     * pgoutput reads binary protocol messages through the same peek/advance function. The
     * relation cache lives for the whole consumer run; a relation message can arrive at any
     * point in the stream.
     */
    private final PgOutputParser pgOutputParser = new PgOutputParser();
    /** PostGIS type OIDs resolved from the catalog once per consumer run (pgoutput Type msgs
     * are not guaranteed at protocol v1 text output). */
    private volatile boolean pgGeometryTypesLoaded;
    private volatile long lastPgGeometryTypeAttemptMs;
    private volatile boolean pgEncodingResolved;
    /**
     * Whether the effective plugin emits the binary protocol (pgoutput on native PostgreSQL
     * or syslogical_output on KingbaseES). Both use the same publication + binary peek path
     * and {@link PgOutputParser}; only the plugin name and the streaming capability differ.
     */
    private volatile boolean binaryOutput;
    /**
     * Whether this project reads through START_REPLICATION instead of polling. Native
     * PostgreSQL pgoutput and KingbaseES syslogical_output (kingbase-streaming) can stream;
     * test_decoding and unsupported drivers/kernels stay on polling.
     */
    private volatile boolean streaming;
    private final boolean wantedStreaming;
    /** The resolved plugin name (test_decoding / pgoutput / syslogical_output). */
    private volatile String decodingPlugin;
    /** KingbaseES inherits "auto": existing slot plugin wins, otherwise probe syslogical_output. */
    private final boolean kingbaseSource;
    private volatile boolean pluginResolved;
    /** True only when an MQ target explicitly requested UPDATE before-images. */
    private boolean includeBefore;
    /** Cached per-run before-image byte limit; -1 means not computed yet. */
    private volatile int beforeImageMaxBytes = -1;
    private volatile String publicationName;
    /** Table-selection signature the publication currently reflects; null = not ensured. */
    private volatile String publishedSignature;
    /** Cached signature inputs: the per-cycle check must not sort/join hundreds of tables. */
    private java.util.Set<String> signatureTables;
    /** Config's live Set reference + size for the O(1) unchanged-poll fast path. */
    private java.util.Set<String> signatureSource;
    private int signatureSourceSize = -1;
    private long lastSignatureVerifyNs;
    private boolean signatureExplicit;
    private String cachedPublicationSignature;

    /**
     * pgoutput produces binary output, so it must be read through PostgreSQL's
     * binary-changes function; the textual {@code pg_logical_slot_peek_changes} rejects it.
     */
    static final String BINARY_PEEK_SQL =
            // The casts are not optional: the driver binds max_changes as bigint, and
            // PostgreSQL has no implicit bigint→integer cast for function resolution, so
            // the cast-less form fails against a real server ("function ... does not
            // exist"). test_decoding's SQL already carried ?::integer for the same reason.
            // KingbaseES syslogical_output speaks the same binary protocol v1 through
            // pg_logical_slot_peek_binary_changes, so both plugins share this statement.
            "SELECT lsn::text, data FROM pg_logical_slot_peek_binary_changes("
                    + "?::name, NULL::pg_lsn, ?::integer,"
                    + " 'proto_version', '1', 'publication_names', ?)";
    private final BindingSupplier supplier = new BindingSupplier();

    private volatile boolean running = true;
    private volatile Connection currentSource;
    /** Dedicated unpooled source backend for KingbaseES syslogical polling. */
    private volatile Connection syslogicalConn;
    private volatile int syslogicalPeeks;
    private volatile boolean syslogicalConnBroken;
    /**
     * Pooled source connection reused across idle polling cycles. Borrowing and returning
     * a connection every 500 ms also triggers Hikari's liveness check once the connection
     * has been idle past the bypass window; keeping it until an error avoids that round
     * trip while still discarding a broken connection immediately.
     */
    private volatile Connection pollingConn;
    /** Last time ensureSlot validated the slot on a healthy polling cycle. */
    private volatile long lastSlotValidationNs;
    /**
     * The source statement currently blocked in the driver. {@code requestStop()} cancels it
     * so a hung poll (a huge transaction being decoded, a network black hole) cannot keep a
     * stop — and the re-baseline waiting behind it — waiting for the driver's own timeout.
     */
    private volatile Statement activeStatement;
    /**
     * Reused polling peek statement, valid only for the connection it was prepared on. Keeping
     * it across cycles lets pgjdbc reach its prepareThreshold and reuse a server-side prepared
     * statement instead of parsing every idle/active poll from scratch.
     */
    private PreparedStatement cachedPeekStatement;
    private Connection cachedPeekConnection;
    private String cachedPeekSql;
    private String cachedPeekSlot;
    private String cachedPeekPublication;
    private int cachedPeekBatchSize;
    private boolean cachedPeekBinary;
    /**
     * The open logical replication stream when the streaming transport is enabled.
     * {@code requestStop()} closes it: a blocking stream read would otherwise keep a stop
     * (and a re-baseline waiting behind it) parked until the socket or driver timed out.
     */
    private volatile PgReplicationBridge.Stream activeStream;
    /**
     * Server dialect, decided per connection from what the server's catalog can do (the
     * product name is only the fallback — see {@link PgLogicalDialect#detectLive}).
     * Defaults to vanilla PostgreSQL so a failed capability read can only reproduce the
     * pre-v1.9.0 behavior.
     */
    private volatile PgLogicalDialect dialect = PgLogicalDialect.POSTGRES;
    /** The capability/version probes behind {@link #dialect} are run once per consumer run. */
    private volatile boolean dialectDetected;

    private final AtomicReference<Throwable> lastFailure = new AtomicReference<>();
    /**
     * Newest LSN whose transaction is committed to the target. Non-null means the source
     * slot must already exist: a missing slot at that point (see {@code ensureSlot}) means
     * the log between this position and now is unrecoverable.
     */
    private volatile String committedLsn;
    /** Best-effort source instance/database identity, read once per consumer run. */
    private volatile String sourceIdentity;
    /** Identity/slot name recorded in CdcPosition when this run started (may be null on legacy rows). */
    private volatile String recordedPgSourceIdentity;
    private volatile String recordedPgSlotName;
    private volatile String recordedPgPublicationName;
    /** Set after a successful metadata write (or when stored values already match). */
    private volatile boolean pgIdentityRecorded;
    /**
     * Wall-clock-independent gate for the retained-WAL gauge (one query per 30 s). Volatile
     * because the baseline-time sampler thread shares it with the drain loop: the two never
     * overlap by design, but a sampler that overruns its stop join must not corrupt a read.
     */
    private volatile long lastWalSampleNs;
    /** Throttle for the automatic source-long-tx / target-slow-SQL diagnosis. */
    private volatile long lastLagDiagNs;
    private static final long LAG_DIAG_INTERVAL_NS = 5 * 60_000_000_000L;
    /** No-progress watchdog state (updated only by the drain-loop sampler). */
    private long lastProgressRows = -1L;
    private long lastProgressAtNs;
    private boolean noProgressWarned;
    private boolean lagHighActive;
    private static final long NO_PROGRESS_WARN_NS = 5 * 60_000_000_000L;
    /** Gate for the idle slot flush; one capture+advance per configured interval at most. */
    private volatile long lastIdleFlushNs;

    /**
     * Last source-catalog scan for tables created after auto-sync was enabled. The slot
     * stream carries row changes only, so a new table is invisible until the catalog is
     * asked; one scan a minute keeps that cost negligible.
     */
    private volatile long lastAutoSyncCheckMs;
    private static final long WAL_SAMPLE_INTERVAL_NS = 30_000_000_000L;
    /**
     * Cadence of the baseline-time sampler. `sampleRetainedWal` applies the same 30 s gate
     * itself, so this only decides how quickly the thread notices an interrupt.
     */
    private static final long BASELINE_WAL_SAMPLE_INTERVAL_MS = 30_000L;
    private final AtomicInteger parseFailures = new AtomicInteger();
    /** Last decode-failure reason/sample, included in PARSE_STRIKE_OUT's parked detail. */
    private volatile String lastParseFailureReason;
    private volatile String lastParseFailureSample;
    // F-10:连续失败周期计数(drain 抛异常的周期 +1,成功 flush 一个事务清零)。
    // 只覆盖解析失败的 parseFailures 拦不住「每周期必然失败的目标端写入」——典型是
    // 源库停机期 ADD COLUMN 而目标表没有该列:openGauss 42703 分类为 TRANSIENT,
    // 旧代码空转无限重试,既不落数据也不 park。
    private final AtomicInteger applyFailures = new AtomicInteger();
    /**
     * Whether THIS cycle failed while applying to the target. Set only around a target
     * flush (see {@link #drain}), so a source-side read/stream failure mid-drain retries
     * with backoff instead of accumulating towards APPLY_STRIKE_OUT.
     */
    private boolean applyFailedThisCycle;
    private final AtomicLong connectedAtNs = new AtomicLong();

    private CdcReconnectBackoff backoff;

    /** Per-table aggregated change-log flusher (10s windows, final flush on stop). */
    private final CdcChangeWindowLogger windowLogger;

    /** LOB spill store for buffered rows, built on first use; null when switched off. */
    private final LazyLobSpillStore lobSpillStore = new LazyLobSpillStore();
    /** Project/config are immutable during a consumer run; resolve spill safety once. */
    private LobSpillStore cachedSpillStore;
    private boolean spillStoreResolved;
    /** Owns the current transaction's spilled values; reset on every boundary. */
    private final CdcSpillerHolder spillers = new CdcSpillerHolder();
    /**
     * table → the missing-column set last warned about. A table whose every row is narrower
     * than its binding would otherwise WARN per row; keyed per table so two unhealthy tables
     * cannot flap one another's single throttle slot (same shape as SqlServerCdcConsumer).
     */
    private final Map<String, String> absentColumnWarnings = new ConcurrentHashMap<>();
    /**
     * Whether an UPDATE whose stream omitted unchanged TOASTed columns is applied as an
     * update-only statement (direct JDBC target and the switch on) instead of being skipped.
     * A fan-out or cache target receives complete row events, so it keeps the skip.
     */
    private final boolean partialLobUpdates;

    public PgLogicalCdcConsumer(Project project, SyncLockService.LockHandle lock,
                                SyncContext ctx, CdcPositionStore positionStore,
                                CdcBaselineService baselineService, SyncTaskStore taskStore,
                                SyncStateWriter stateWriter, DataSourceManager dataSourceManager,
                                CdcRuntimeStats stats, SyncProperties properties) {
        this(project, lock, ctx, positionStore, baselineService, taskStore, stateWriter,
                dataSourceManager, stats, properties,
                new CdcTargetTransactionFactory(stats, properties.getQueryTimeoutSeconds(), properties::cdcApplyBatchSize));
    }

    public PgLogicalCdcConsumer(Project project, SyncLockService.LockHandle lock,
                                SyncContext ctx, CdcPositionStore positionStore,
                                CdcBaselineService baselineService, SyncTaskStore taskStore,
                                SyncStateWriter stateWriter, DataSourceManager dataSourceManager,
                                CdcRuntimeStats stats, SyncProperties properties,
                                CdcTargetTransactionFactory targetTransactions) {
        this(project, lock, ctx, positionStore, baselineService, taskStore, stateWriter,
                dataSourceManager, stats, properties, targetTransactions, null);
    }

    public PgLogicalCdcConsumer(Project project, SyncLockService.LockHandle lock,
                                SyncContext ctx, CdcPositionStore positionStore,
                                CdcBaselineService baselineService, SyncTaskStore taskStore,
                                SyncStateWriter stateWriter, DataSourceManager dataSourceManager,
                                CdcRuntimeStats stats, SyncProperties properties,
                                CdcTargetTransactionFactory targetTransactions,
                                CdcTargetRepairService targetRepair) {
        this.project = project;
        this.lock = lock;
        this.ctx = ctx;
        this.positionStore = positionStore;
        this.baselineService = baselineService;
        this.taskStore = taskStore;
        this.stateWriter = stateWriter;
        this.dataSourceManager = dataSourceManager;
        this.stats = stats;
        this.properties = properties;
        DatabaseType sourceType = ctx == null || ctx.getSourceConfig() == null
                ? null : ctx.getSourceConfig().getType();
        this.kingbaseSource = sourceType == DatabaseType.KINGBASE;
        String projectPlugin = normalizePlugin(ctx == null || ctx.getConfig() == null
                ? null : ctx.getConfig().getPgPlugin());
        String globalPlugin = normalizePlugin(properties.getCdc().getPg().getPlugin());
        boolean auto = false;
        String initialPlugin;
        if (kingbaseSource) {
            if (projectPlugin == null) {
                // Inherit: prefer KingbaseES's own binary plugin, but the first live
                // connection decides (existing slot plugin wins for upgrades, and a server
                // without syslogical_output falls back to test_decoding).
                auto = true;
                initialPlugin = PLUGIN_SYSLOGICAL_OUTPUT;
            } else if (PLUGIN_TEST_DECODING.equals(projectPlugin)
                    || PLUGIN_SYSLOGICAL_OUTPUT.equals(projectPlugin)) {
                initialPlugin = projectPlugin;
            } else {
                log.info("Source type {} does not provide the {} plugin; project {} uses"
                                + " test_decoding", sourceType, projectPlugin, project.getId());
                initialPlugin = PLUGIN_TEST_DECODING;
            }
        } else {
            String plugin = projectPlugin != null ? projectPlugin : globalPlugin;
            boolean pgOutputCapable = sourceType == null
                    || sourceType == DatabaseType.POSTGRESQL
                    || sourceType == DatabaseType.CUSTOM
                    || sourceType == DatabaseType.GAUSSDB;
            boolean autoRequested = projectPlugin == null
                    && (plugin == null || PLUGIN_AUTO.equals(plugin));
            if (autoRequested) {
                if (pgOutputCapable) {
                    // Native/unknown-style PG gets the same upgrade-friendly auto policy as
                    // KingbaseES: an existing slot's plugin wins; a fresh baseline probes
                    // pgoutput (publication + table ownership) and falls back to
                    // test_decoding when unavailable.
                    auto = true;
                    initialPlugin = PLUGIN_TEST_DECODING;
                } else {
                    // Expected for openGauss/GaussDB and other PG-family presets: keep
                    // test_decoding pull without mentioning pgoutput on every normal start.
                    log.debug("Source type {} uses test_decoding (pgoutput/streaming are native"
                            + " PostgreSQL only); project {}", sourceType, project.getId());
                    initialPlugin = PLUGIN_TEST_DECODING;
                }
            } else {
                if (PLUGIN_PGOUTPUT.equals(plugin) && !pgOutputCapable) {
                    log.info("Source type {} does not provide the pgoutput plugin; project {}"
                            + " uses test_decoding", sourceType, project.getId());
                    plugin = PLUGIN_TEST_DECODING;
                }
                if (PLUGIN_SYSLOGICAL_OUTPUT.equals(plugin)) {
                    log.info("Source type {} uses PostgreSQL's output plugins; project {} uses"
                            + " test_decoding", sourceType, project.getId());
                    plugin = PLUGIN_TEST_DECODING;
                }
                initialPlugin = PLUGIN_PGOUTPUT.equals(plugin)
                        ? PLUGIN_PGOUTPUT : PLUGIN_TEST_DECODING;
            }
        }
        this.pluginResolved = !auto;
        this.decodingPlugin = initialPlugin;
        this.binaryOutput = isBinaryPlugin(initialPlugin);
        this.publicationName = publicationPrefix(properties) + project.getId();
        this.targetTransactions = targetTransactions;
        this.targetRepair = targetRepair;
        this.windowLogger = new CdcChangeWindowLogger(project.getId(), stats, stateWriter,
                taskStore, properties.getCdc().getChangeWindowMs());
        this.partialLobUpdates = properties.getCdc().getPg().isPartialLobUpdate()
                && CdcTargetCapabilities.supportsPartialUpdates(project,
                        ctx == null ? null : ctx.getConfig());
        Boolean projectStreaming = ctx == null || ctx.getConfig() == null
                ? null : ctx.getConfig().getPgStreaming();
        this.wantedStreaming = projectStreaming != null
                ? projectStreaming : properties.getCdc().getPg().isStreaming();
        if (auto) {
            this.streaming = false;
        } else {
            applyResolvedPlugin(initialPlugin);
        }
    }

    /** Whether this run must recycle its source backend around syslogical_output peeks. */
    private boolean recyclesSyslogicalBackend() {
        return kingbaseSource && PLUGIN_SYSLOGICAL_OUTPUT.equals(decodingPlugin);
    }

    Connection syslogicalSourceConnection() throws SQLException {
        Connection existing = syslogicalConn;
        if (existing != null && (syslogicalConnBroken || syslogicalPeeks
                >= SYSLOGICAL_MAX_PEEKS_PER_BACKEND || isClosed(existing))) {
            closeSyslogicalSource();
            existing = null;
        }
        if (existing == null) {
            existing = dataSourceManager.openFreshConnection(ctx.getSourceConfig());
            syslogicalConn = existing;
            syslogicalPeeks = 0;
            syslogicalConnBroken = false;
        }
        return existing;
    }

    void closeSyslogicalSource() {
        Connection current = syslogicalConn;
        syslogicalConn = null;
        syslogicalPeeks = 0;
        syslogicalConnBroken = false;
        closeCachedPeekStatement();
        if (current != null && current != currentSource) {
            closeQuietly(current);
        } else if (current != null) {
            closeQuietly(current);
            currentSource = null;
        }
    }

    /**
     * Returns the source connection reused across polling cycles, borrowing a new pooled
     * connection only on the first cycle or after the previous one was discarded.
     */
    Connection pollingSourceConnection() throws SQLException {
        Connection existing = pollingConn;
        if (existing != null && isClosed(existing)) {
            closePollingSource();
            existing = null;
        }
        if (existing == null) {
            existing = dataSourceManager.getConnection(ctx.getSourceConfig());
            pollingConn = existing;
        }
        return existing;
    }

    /** Discards the reused polling connection so the next cycle borrows a fresh one. */
    void closePollingSource() {
        Connection current = pollingConn;
        pollingConn = null;
        closeCachedPeekStatement();
        if (current != null) {
            if (current == currentSource) {
                currentSource = null;
            }
            closeQuietly(current);
        }
    }

    /** Drops the cached peek statement (connection close/replacement or statement failure). */
    private void closeCachedPeekStatement() {
        PreparedStatement ps = cachedPeekStatement;
        cachedPeekStatement = null;
        cachedPeekConnection = null;
        cachedPeekSql = null;
        cachedPeekSlot = null;
        cachedPeekPublication = null;
        cachedPeekBatchSize = 0;
        cachedPeekBinary = false;
        if (ps != null) {
            try {
                ps.close();
            } catch (SQLException | RuntimeException ignored) {
                // Connection teardown follows; closing the statement is best effort.
            }
        }
    }

    /**
     * Returns the cached polling peek statement, preparing and binding it once per
     * connection/SQL/batch/slot combination. bindings never change for the lifetime of one
     * consumer run, so repeated cycles skip Parse/Bind setup and can reach pgjdbc's
     * server-prepared threshold.
     */
    private PreparedStatement peekStatement(Connection conn, String sql, String slotName,
                                            int batchSize, boolean binary,
                                            String publication) throws SQLException {
        if (cachedPeekStatement != null) {
            boolean reusable;
            try {
                reusable = cachedPeekConnection == conn
                        && !cachedPeekStatement.isClosed()
                        && cachedPeekBatchSize == batchSize
                        && cachedPeekBinary == binary
                        && java.util.Objects.equals(cachedPeekSql, sql)
                        && java.util.Objects.equals(cachedPeekSlot, slotName)
                        && java.util.Objects.equals(cachedPeekPublication, publication);
            } catch (SQLException | RuntimeException e) {
                reusable = false;
            }
            if (reusable) {
                return cachedPeekStatement;
            }
            closeCachedPeekStatement();
        }
        PreparedStatement ps = conn.prepareStatement(sql);
        try {
            ps.setString(1, slotName);
            ps.setLong(2, batchSize);
            if (binary) {
                ps.setString(3, publicationOptionName(publication));
            }
            ps.setFetchSize(batchSize);
        } catch (SQLException | RuntimeException e) {
            try {
                ps.close();
            } catch (SQLException | RuntimeException ignored) {
                // Original preparation/binding error is the actionable one.
            }
            throw e;
        }
        cachedPeekStatement = ps;
        cachedPeekConnection = conn;
        cachedPeekSql = sql;
        cachedPeekSlot = slotName;
        cachedPeekPublication = publication;
        cachedPeekBatchSize = batchSize;
        cachedPeekBinary = binary;
        return ps;
    }

    private static boolean isClosed(Connection connection) {
        try {
            return connection.isClosed();
        } catch (SQLException e) {
            return true;
        }
    }

    @Override
    public void run() {
        long projectId = project.getId();
        // Pair the stop line with a start line so restarts do not read as a crash loop.
        try {
            stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                    ChangeType.INFO, "PG consumer started", true, 0L);
        } catch (RuntimeException e) {
            log.warn("Could not record the PG start log for project {}: {}",
                    projectId, e.getMessage());
        }
        try {
            // Everything that can fail lives INSIDE this try. Its finally holds the only
            // lock.close() of the whole run — the call that releases the per-project JVM
            // semaphore and disarms the lease watchdog's unbounded renewal. A prelude
            // statement left outside escaped run() into the thread's uncaught handler with
            // the handle still open: no later run could acquire the semaphore on this node
            // (supervise's dead-thread prune included) and no other node could take the
            // lease, so the project stayed wedged until a process restart.
            taskStore.markCdcRunning(projectId);
            this.includeBefore = targetTransactions != null
                    && targetTransactions.wantsBefore(project);
            this.beforeImageMaxBytes = targetTransactions == null
                    ? 0 : targetTransactions.beforeImageMaxBytes(project);
            if (targetRepair != null) {
                targetRepair.clearAttempts(projectId);
            }
            // Validates sync.cdc.pg.slot-prefix (P2-10) and throws for anything PG would
            // reject; a bad prefix must park the project with a visible failure, not leak
            // the lease out through the thread's uncaught-exception handler.
            String slotName = slotName(projectId, properties);
            CdcPosition position = positionStore.find(projectId).orElse(null);
            if (position != null) {
                String recordedSlot = blankToNull(position.getPgSlotName());
                if (recordedSlot != null && isSafeSlotName(recordedSlot)
                        && !recordedSlot.equals(slotName)) {
                    log.warn("PG project {} keeps baseline slot '{}' instead of configured '{}'"
                            + " (slot-prefix changed after the baseline; update the config or"
                            + " rebuild the baseline to rename it)",
                            projectId, recordedSlot, slotName);
                    slotName = recordedSlot;
                }
                recordedPgSlotName = recordedSlot;
                recordedPgSourceIdentity = blankToNull(position.getPgSourceIdentity());
                String recordedPublication = blankToNull(position.getPgPublicationName());
                if (recordedPublication != null
                        && !recordedPublication.equals(publicationName)) {
                    log.warn("PG project {} keeps baseline publication '{}' instead of"
                            + " configured '{}' (publication-prefix changed after the"
                            + " baseline; update the config or rebuild the baseline to"
                            + " rename it)", projectId, recordedPublication,
                            publicationName);
                    publicationName = recordedPublication;
                }
                recordedPgPublicationName = recordedPublication;
            }
            if (position == null || !Boolean.TRUE.equals(position.isBaselineDone())) {
                // F-8(docker 实测):slot 必须在基线之前建好。pg_create_logical_replication_slot
                // 只保留创建点之后的 WAL;旧代码首轮 drain 才懒建 slot,基线完成后、建槽前
                // 提交的事务落在 slot 起始位点之前,永久丢失。先开一个短连接建槽,再跑
                // 基线:基线与 slot 的重叠由幂等 upsert 吸收,基线快照之后的提交只在 slot 里,
                // 一条不丢。
                try (Connection slotConn =
                             dataSourceManager.getConnection(ctx.getSourceConfig())) {
                    dialect = detectDialect(slotConn);
                    dialectDetected = true;
                    resolvePluginIfNeeded(slotConn, slotName);
                    if (binaryOutput) {
                        validateBinaryPlugin();
                        ensurePublication(slotConn, publicationName, ctx);
                        // The first drain cycle calls refreshPublicationIfNeeded; without
                        // this it would run the same ALTER PUBLICATION once more.
                        publishedSignature = currentPublicationSignature();
                    }
                    // A null position is a truly fresh baseline (first run, or rebaseline
                    // deleted the row): a missing or invalid slot can be recreated/dropped.
                    // A not-done position keeps the original anchor and chunk checkpoints
                    // for a resume; recreating a missing/invalid slot at "now" would skip
                    // every change between that anchor and now, so forbid the silent
                    // recreate and park with the purge verdict instead.
                    String currentIdentity = ensureSourceIdentity(slotConn);
                    checkSourceIdentity(slotName, currentIdentity);
                    ensureSlot(slotConn, slotName,
                            position == null ? null : position.getLsn(),
                            position == null, decodingPlugin);
                    rememberPgSlotIdentity(slotName, currentIdentity);
                }
                // The drain loop samples the slot's retained WAL once per cycle, but the
                // chunked full load below can run for hours without reaching that loop. A
                // slot that stops advancing during the load pins WAL on the source — the
                // one failure this gauge exists to surface — so the baseline gets its own
                // sampler. Always stopped here: after the load the main loop samples again.
                Thread walSampler = startBaselineWalSampler(slotName,
                        BASELINE_WAL_SAMPLE_INTERVAL_MS, dialect);
                try {
                    baselineService.runBaseline(ctx, lock::renew, stats);
                } finally {
                    stopBaselineWalSampler(walSampler);
                }
                position = positionStore.find(projectId).orElse(null);
                // The fresh baseline row now exists; record the slot identity on it.
                rememberPgSlotIdentity(slotName, sourceIdentity);
            }
            if (position == null || position.getLsn() == null) {
                throw new IllegalStateException("PG logical baseline completed without a"
                        + " recorded LSN anchor; refusing to read from an unknown position");
            }
            baselineService.reconcileNewSelectedTablesStrict(ctx);
            committedLsn = position.getLsn();
            backoff = new CdcReconnectBackoff(
                    properties.getCdc().getReconnectBackoffMs(),
                    properties.getCdc().getReconnectBackoffMaxMs());
            long idlePollMs = CdcReconnectBackoff.effectiveIdlePollMs(
                    ctx.getConfig().getCdcIdlePollMs(),
                    properties.getCdc().getPg().getIdlePollMs());
            CdcIdleLadder idleLadder = properties.getCdc().getIdleBackoffMaxMs() > 0
                    ? new CdcIdleLadder(idlePollMs,
                            Math.max(idlePollMs, properties.getCdc().getIdleBackoffMaxMs()))
                    : null;
            windowLogger.start();
            // The throughput window covers the whole run, not one poll cycle: the panel divides
            // the cumulative rows applied by the elapsed window. Stamping it inside the loop
            // reported 0.0 right after every poll and an ever-growing rate once a cycle took
            // longer than a second (see CdcRuntimeStats.eventsPerSecond's one-second floor).
            stats.markStarted();
            // One-shot startup alignment: if the source slot survived a baseline rebuild at
            // an older position than the recorded target/baseline anchor, replaying the old
            // WAL would waste I/O and flood the monotonic-position guard. Advancing the slot
            // to the recorded anchor skips exactly the changes the baseline snapshot or a
            // committed target transaction already covers.
            boolean slotAligned = false;
            while (running && !Thread.currentThread().isInterrupted()) {
                if (!lock.renew()) {
                    log.warn("PG consumer for project {} stopping: lease lost (another"
                            + " node may have taken over)", projectId);
                    stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                            ChangeType.INFO, "PG consumer stopped: lease lost", true, 0L);
                    break;
                }
                lastFailure.set(null);
                connectedAtNs.set(0L);
                // Polling runs maintenance between drains; the streaming loop runs the
                // same check at safe transaction boundaries while keeping its stream open.
                // The targeted load opens its own source connection and writes the target,
                // so it must not overlap an in-flight target apply transaction.
                reconcileAutoSync(projectId);
                // F-10 counts APPLY failures only. drain marks this when a target flush
                // fails; a source read/stream failure mid-drain leaves it false, so it
                // retries with backoff (the same rule as "source unreachable"). Counting
                // every drain exception parked the project after ~30 s of network trouble.
                applyFailedThisCycle = false;
                int rowsDrained;
                Connection conn = null;
                boolean dedicatedSource = false;
                boolean reusedPollingSource = false;
                try {
                    // Streaming needs the setup connection only for probes/publication and
                    // then opens its own replication connection; use the pooled connection
                    // there instead of paying an extra unpooled open/close every cycle.
                    if (recyclesSyslogicalBackend() && !streaming) {
                        conn = syslogicalSourceConnection();
                        dedicatedSource = true;
                    } else {
                        conn = pollingSourceConnection();
                        reusedPollingSource = true;
                    }
                    currentSource = conn;
                    if (!dialectDetected) {
                        // Capability + version probes are two extra source round trips;
                        // re-running them every 500 ms idle poll was pure waste. The source
                        // product cannot change under a running consumer (a connection edit
                        // restarts it).
                        dialect = detectDialect(conn);
                        dialectDetected = true;
                    }
                    refreshPartitionMapIfDue(conn);
                    resolvePluginIfNeeded(conn, slotName);
                    validateBinaryPlugin();
                    long slotNowNs = System.nanoTime();
                    if (lastSlotValidationNs == 0L
                            || slotNowNs - lastSlotValidationNs >= SLOT_VALIDATE_INTERVAL_NS) {
                        String currentIdentity = ensureSourceIdentity(conn);
                        checkSourceIdentity(slotName, currentIdentity);
                        ensureSlot(conn, slotName, committedLsn, false, decodingPlugin);
                        rememberPgSlotIdentity(slotName, currentIdentity);
                        lastSlotValidationNs = System.nanoTime();
                    }
                    if (!slotAligned) {
                        try {
                            alignSlotToRecordedPosition(conn, slotName, committedLsn);
                            slotAligned = true;
                        } catch (SQLException | RuntimeException e) {
                            log.warn("PG 复制槽自动对齐到已记录位点失败（项目 {}，槽 {}）：{}；"
                                    + "下个周期会重试，若长期落后请手动释放复制槽后重建基线",
                                    projectId, slotName, e.getMessage());
                        }
                    }
                    sampleRetainedWal(conn, slotName, dialect, true);
                    stats.setConnected(true);
                    stats.setLastError(null);
                    connectedAtNs.set(System.nanoTime());
                    if (binaryOutput) {
                        ensurePgEncoding(conn);
                        loadPgGeometryTypeOids(conn);
                    }
                    if (streaming) {
                        // The polling drain performs this check itself; the streaming path
                        // needs it here, before START_REPLICATION captures the publication.
                        refreshPublicationIfNeeded(conn);
                    }
                    if (streaming) {
                        if (reusedPollingSource) {
                            // The stream uses its own replication connection and only
                            // borrowed this pooled connection for setup/probes. Holding it
                            // for the whole stream starves a small source pool (and makes
                            // streaming maintenance borrow another connection).
                            closePollingSource();
                            conn = null;
                            reusedPollingSource = false;
                        } else if (dedicatedSource) {
                            // Same for the dedicated KingbaseES setup connection: the
                            // stream opens its own replication-mode connection.
                            closeSyslogicalSource();
                            conn = null;
                            dedicatedSource = false;
                        }
                        rowsDrained = drainStreaming(slotName);
                        if (running && rowsDrained == 0 && lastFailure.get() == null) {
                            idleFlushAfterStream(projectId, slotName);
                        }
                    } else {
                        rowsDrained = drain(conn, slotName);
                    }
                } catch (Exception e) {
                    // JDK Errors (OOM, StackOverflow) must kill this thread, not re-enter the
                    // reconnect loop for the same state: the cycle's catch used to swallow
                    // them, so a heap exhausted while decoding one huge transaction retried
                    // forever and never reached any strike-out.
                    if (e instanceof LockLostException) {
                        // 租约被其他节点接管：对方拥有位点，本次提交的数据会在对面重放。
                        // 这是正常换主，不是目标写失败，不能计入 strike-out。
                        stats.setConnected(false);
                        break;
                    }
                    if (binaryOutput && isMissingPublicationError(e)) {
                        if (kingbaseSource && PLUGIN_SYSLOGICAL_OUTPUT.equals(decodingPlugin)) {
                            // KingbaseES syslogical_output cannot resolve a publication that
                            // did not exist when its slot was created even after the publication
                            // is later created; recreating the publication cannot repair that
                            // slot, so surface the actionable recovery instead of looping
                            // silently forever.
                            String hint = "PG cdc purge: KingbaseES syslogical_output slot '"
                                    + slotName + "' cannot resolve publication '"
                                    + publicationName + "' (the slot was likely created before"
                                    + " the publication; KingbaseES requires the publication to"
                                    + " exist first). Release the replication slot and rebuild"
                                    + " the baseline.";
                            log.warn("PG project {}: {}", projectId, hint);
                            e = new SQLException(
                                    CdcFailureClassifier.describe(e) + " — " + hint, e);
                        }
                        // The publication may have been dropped externally while the cached
                        // signature still matched; clear it so the next cycle re-creates it.
                        publishedSignature = null;
                        log.info("PG publication '{}' of project {} is missing on the source;"
                                + " it will be recreated on the next cycle", publicationName,
                                projectId);
                    }
                    if (e instanceof PartitionHierarchyBarrierException) {
                        log.info("PG streaming of project {} paused to refresh publication"
                                + " after partition hierarchy change; will replay from"
                                + " confirmed_flush", projectId);
                        rowsDrained = 1;
                        lastSlotValidationNs = 0L;
                        stats.setConnected(false);
                    } else if (streaming && !applyFailedThisCycle
                            && isStreamingTransportUnsupported(e)) {
                        // A driver/source/proxy that cannot carry the replication protocol
                        // still supports pgoutput through the polling path. Degrade once for
                        // this run instead of failing every cycle forever; keep the failure
                        // out of the F-10 apply strike-out and out of the error panel.
                        streaming = false;
                        stats.setPgTransport("polling");
                        stats.setPgTransportFallback(true);
                        log.warn("PG streaming transport is unavailable for project {} ({});"
                                        + " falling back to polling for this run",
                                projectId, CdcFailureClassifier.describe(e));
                        try {
                            stateWriter.recordLog(projectId, ObjectType.PROJECT,
                                    project.getName(), ChangeType.INFO,
                                    "PG 流式传输不可用，已自动降级为拉取：" + truncate(
                                            CdcFailureClassifier.describe(e), 160),
                                    true, 0L);
                        } catch (RuntimeException logFailure) {
                            log.debug("Could not record the streaming fallback log for"
                                    + " project {}: {}", projectId, logFailure.getMessage());
                        }
                        lastSlotValidationNs = 0L;
                        rowsDrained = 0;
                        stats.setConnected(false);
                    } else {
                        lastFailure.compareAndSet(null, e);
                        // A failed cycle may mean the connection or slot is gone; recheck
                        // both immediately on the next cycle instead of trusting the TTL.
                        lastSlotValidationNs = 0L;
                        rowsDrained = 0;
                        if (applyFailedThisCycle
                                && !CdcFailureClassifier.isTargetConnectivity(e)) {
                            applyFailures.incrementAndGet();
                        }
                        // The polling path keeps its connection across idle cycles, but
                        // the panel must not depend on a connection's lifetime: a healthy
                        // cycle leaves it green, only a failed cycle drops it.
                        stats.setConnected(false);
                    }
                } finally {
                    if (dedicatedSource) {
                        if (!recyclesSyslogicalBackend()) {
                            // Auto resolution picked test_decoding for this Kingbase source:
                            // the dedicated syslogical backend is no longer needed; release
                            // it now and let later cycles use the pooled polling path.
                            closeSyslogicalSource();
                        } else if (lastFailure.get() != null) {
                            // A failed cycle discards the dedicated backend immediately
                            // instead of holding a possibly half-open session through the
                            // reconnect backoff sleep.
                            syslogicalConnBroken = true;
                            closeSyslogicalSource();
                        } else if (currentSource != conn) {
                            closeCachedPeekStatement();
                            closeQuietly(conn);
                        }
                    } else if (reusedPollingSource) {
                        if (lastFailure.get() != null) {
                            // Do not reuse a connection that just failed (a half-open
                            // socket, aborted transaction or dropped backend).
                            closePollingSource();
                        } else if (currentSource != conn) {
                            closeCachedPeekStatement();
                            closeQuietly(conn);
                        }
                    } else {
                        closeCachedPeekStatement();
                        closeQuietly(currentSource);
                    }
                    activeStatement = null;
                    currentSource = null;
                    // Cycle boundary: the position throttle may still hold the newest
                    // committed LSN; write it before the connection goes away.
                    flushPosition(projectId);
                }
                if (!running) {
                    break;
                }
                if (lastFailure.get() == null && targetRepair != null) {
                    CdcTargetTableMissingException missingTarget =
                            targetRepair.detectMissingTargetIfDue(ctx);
                    if (missingTarget != null) {
                        lastFailure.set(missingTarget);
                    }
                }
                Throwable failure = lastFailure.get();
                if (failure == null) {
                    // F-10 counts CONSECUTIVE failed cycles. A cycle that completed
                    // without an exception — even one that drained zero rows and flushed
                    // no transaction — proves the connect/read path is healthy, so the
                    // old tally must go. Clearing it only in flushTransaction meant an
                    // idle tracked table never cleared it: transient blips accumulated
                    // forever and eventually parked a perfectly healthy project.
                    applyFailures.set(0);
                }
                CdcFailureClassifier.Kind kind = failure == null
                        ? CdcFailureClassifier.Kind.TRANSIENT
                        : CdcFailureClassifier.classify(failure);
                // 目标表被删:重建并重灌这一张(或这几张)表,位点不动。修复成功就立刻
                // 重放同一笔事务;修复没成功才停机,并把修复给出的原因带进 ERROR。
                CdcTargetRepairService.Outcome repair = CdcTargetRepairGate.attempt(
                        targetRepair, ctx, failure, stats);
                boolean repairDeferred = false;
                if (repair != null) {
                    if (repair.repaired()) {
                        parseFailures.set(0);
                        lastParseFailureReason = null;
                        lastParseFailureSample = null;
                        applyFailures.set(0);
                        stats.setLastError(null);
                        log.warn("PG consumer for project {}: {}; replaying from the same"
                                + " LSN", projectId, repair.detail());
                        continue;
                    }
                    if (repair.status() == CdcTargetRepairService.Status.DEFERRED) {
                        repairDeferred = true;
                    } else {
                        if (!lock.renew()) {
                            log.warn("PG consumer for project {} stopping: lease lost (a"
                                    + " takeover owns the position); not parking the shared task",
                                    projectId);
                            stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                                    ChangeType.INFO, "PG consumer stopped: lease lost", true, 0L);
                            break;
                        }
                        fatalStop(projectId, new SQLException("targeted repair "
                                + repair.status() + ": " + repair.detail()),
                                CdcFailureClassifier.Kind.TARGET_TABLE_MISSING);
                        break;
                    }
                }
                // A transaction the buffer limit refused is retried once the limit is
                // raised, provided the heap can afford it; the slot never confirmed the
                // transaction, so the loop re-reads it from the same point.
                String escalationNote = CdcBudgetEscalation.escalateIfTooLarge(projectId, failure, properties);
                if (escalationNote != null) {
                    stats.setLastError(null);
                    stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                            ChangeType.INFO, escalationNote, true, 0L);
                    continue;
                }
                if (!repairDeferred && (kind != CdcFailureClassifier.Kind.TRANSIENT
                        || parseStrikeOut() || applyStrikeOut())) {
                    if (!lock.renew()) {
                        log.warn("PG consumer for project {} stopping: lease lost (a"
                                + " takeover owns the position); not parking the shared task",
                                projectId);
                        stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                                ChangeType.INFO, "PG consumer stopped: lease lost", true, 0L);
                        break;
                    }
                    fatalStop(projectId, failure, kind);
                    break;
                }
                long connectedAt = connectedAtNs.get();
                long dwellMs = connectedAt == 0L
                        ? 0L : (System.nanoTime() - connectedAt) / 1_000_000L;
                if (dwellMs >= CdcConsumer.MIN_BACKOFF_RESET_DWELL_MS) {
                    backoff.reset();
                }
                // 繁忙轮(捞到数据)立即开下一轮;只有真正空闲才休眠 idlePollMs,失败走指数退避。
                long delay = CdcReconnectBackoff.nextCycleDelayMs(
                        failure, rowsDrained > 0, backoff, idlePollMs, idleLadder);
                // lastError feeds the project panel's "last error" row, which the template
                // renders only when non-null. A healthy cycle must leave it null, and its
                // completion line belongs at DEBUG: idle polling runs every 500 ms by
                // default, so logging it at WARN flooded the log of every healthy project.
                if (failure == null) {
                    stats.setLastError(null);
                    log.debug("PG cycle for project {} drained; next cycle in {} ms",
                            projectId, delay);
                } else {
                    String detail = CdcFailureClassifier.describe(failure);
                    stats.setLastError(detail);
                    log.warn("PG cycle for project {} failed ({}); next cycle in {} ms",
                            projectId, detail, delay);
                }
                if (!CdcWaits.sleepWhileRunning(() -> running, delay)) {
                    break;
                }
            }
        } catch (RuntimeException | Error | SQLException e) {
            // SQLException 只可能来自基线前的 ensureSlot 短连接(F-8):建槽失败=无法安全
            // 基线,与 runBaseline 读位点失败同等待遇 —— park ERROR,交监督/人工重启。
            if (e instanceof LockLostException) {
                // R1: the baseline lost the lease to another node; that node owns the
                // position row and will redo the baseline. Quiet exit, never ERROR.
                log.info("PG consumer for project {} stopped: lease lost during the"
                        + " baseline ({}); not parking it in ERROR", projectId, e.toString());
            } else if (!running || Thread.currentThread().isInterrupted()) {
                log.info("PG consumer for project {} stopped by request while unwinding"
                        + " ({}); not parking it in ERROR", projectId, e.toString());
            } else if (CdcFailureClassifier.isTransient(e)) {
                String detail = CdcFailureClassifier.describe(e);
                stats.setLastError(detail);
                log.warn("PG consumer for project {} hit a transient failure;"
                        + " supervision will retry: {}", projectId, detail);
            } else {
                String detail = CdcFailureClassifier.describe(e);
                stats.setLastError(detail);
                taskStore.recordCdcFailure(projectId, detail);
                stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                        ChangeType.ERROR, "PG consumer failed: " + detail, false, 0L);
                log.error("PG consumer for project {} failed", projectId, e);
            }
        } finally {
            closeSyslogicalSource();
            closePollingSource();
            closePartitionCheckSource();
            closeCachedPeekStatement();
            closeQuietly(currentSource);
            activeStatement = null;
            currentSource = null;
            windowLogger.close();
            lock.close();
            stats.setConnected(false);
            try {
                stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                        ChangeType.INFO, "PG consumer stopped", true, 0L);
            } catch (RuntimeException e) {
                log.warn("Could not record the PG stop log for project {}: {}",
                        projectId, e.getMessage());
            }
        }
    }

    /**
     * Resolves the server dialect from the live connection. Any catalog/metadata failure
     * keeps the vanilla-PostgreSQL behavior, which is exactly the pre-v1.9.0 code path.
     *
     * <p>Delegates to {@link PgLogicalDialect#detectLive(Connection)}: the server's
     * capabilities decide (openGauss lacks the {@code pg_lsn} type), with the product name
     * and the {@code SELECT version()} banner only as the fallback — openGauss's official
     * driver reports the product name "PostgreSQL".
     */
    static PgLogicalDialect dialectOf(Connection conn) {
        return PgLogicalDialect.detectLive(conn);
    }

    static boolean isBinaryPlugin(String plugin) {
        return PLUGIN_PGOUTPUT.equals(plugin) || PLUGIN_SYSLOGICAL_OUTPUT.equals(plugin);
    }

    /**
     * Whether a streaming failure means this endpoint/driver/proxy cannot use the
     * PostgreSQL logical replication transport at all (as opposed to a transient network,
     * slot, target or apply error that should be retried on the same transport). Such a
     * source can still be read through the polling peek path, so the consumer degrades to
     * polling for this run instead of retrying streaming forever.
     */
    static boolean isStreamingTransportUnsupported(Throwable failure) {
        Throwable current = failure;
        int depth = 0;
        while (current != null && depth++ < 8) {
            String message = current.getMessage();
            if (message != null) {
                String lower = message.toLowerCase(Locale.ROOT);
                if (lower.contains("logical replication streaming needs the postgresql"
                        + " jdbc driver")
                        || lower.contains("logical replication streaming needs the kingbasees"
                                + " jdbc driver")
                        || lower.contains("logical replication streaming needs the postgresql"
                                + " or kingbasees jdbc driver")
                        || lower.contains("unsupported startup parameter")
                        || lower.contains("no pg_hba.conf entry")
                        || lower.contains("start walsender")
                        || lower.contains("replication privilege")
                        || lower.contains("replication role")
                        || lower.contains("must be superuser")
                        || lower.contains("does not have replication")
                        || (lower.contains("replication")
                                && (lower.contains("not supported")
                                        || lower.contains("unsupported")
                                        || lower.contains("not allowed")
                                        || lower.contains("not permitted")
                                        || lower.contains("does not support")))) {
                    return true;
                }
            }
            Throwable next = current.getCause();
            current = next == current ? null : next;
        }
        return false;
    }

    /**
     * A pgoutput/syslogical publication removed externally (or left missing after a failed
     * refresh) fails every peek/stream with "publication ... does not exist". The cached
     * signature would otherwise skip ensurePublication forever; clear it so the next cycle
     * recreates the publication before reading.
     */
    static boolean isMissingPublicationError(Throwable failure) {
        Throwable current = failure;
        int depth = 0;
        while (current != null && depth++ < 8) {
            String message = current.getMessage();
            if (message != null) {
                String lower = message.toLowerCase(Locale.ROOT);
                if (lower.contains("publication")
                        && (lower.contains("does not exist")
                                || lower.contains("not found")
                                || lower.contains("invalid publication"))) {
                    return true;
                }
            }
            Throwable next = current.getCause();
            current = next == current ? null : next;
        }
        return false;
    }

    private static String normalizePlugin(String plugin) {
        if (plugin == null || plugin.isBlank()) {
            return null;
        }
        return plugin.trim().toLowerCase(Locale.ROOT);
    }

    private void applyResolvedPlugin(String plugin) {
        String resolved = isBinaryPlugin(plugin) ? plugin : PLUGIN_TEST_DECODING;
        this.decodingPlugin = resolved;
        this.binaryOutput = isBinaryPlugin(resolved);
        boolean streamingCapable = (PLUGIN_PGOUTPUT.equals(resolved)
                    && !gaussDbSource())
                || (kingbaseSource && PLUGIN_SYSLOGICAL_OUTPUT.equals(resolved)
                        && properties.getCdc().getPg().isKingbaseStreaming());
        this.streaming = wantedStreaming && streamingCapable;
        if (wantedStreaming && !streamingCapable) {
            log.debug("Project {} uses {}; keeping the pull transport (streaming applies to"
                    + " native PostgreSQL pgoutput, or KingbaseES syslogical_output with"
                    + " sync.cdc.pg.kingbase-streaming=true)",
                    project.getId(), resolved);
        }
        if (stats != null) {
            stats.setPgPlugin(resolved);
            stats.setPgTransport(this.streaming ? "streaming" : "polling");
            stats.setPgTransportFallback(false);
        }
    }

    /**
     * Resolves an inherited plugin once per consumer run. An existing slot's plugin always
     * wins so upgrading an existing test_decoding project does not park it on a plugin
     * mismatch; a fresh baseline probes the preferred binary plugin (syslogical_output on
     * KingbaseES, pgoutput on native PostgreSQL) and falls back to test_decoding when it is
     * unavailable or the replication user lacks publication permissions.
     */
    void resolvePluginIfNeeded(Connection conn, String slotName) throws SQLException {
        if (pluginResolved) {
            return;
        }
        String plugin;
        try {
            String existing = existingSlotPlugin(conn, slotName);
            boolean supportedExisting = existing != null
                    && (kingbaseSource
                            ? PLUGIN_TEST_DECODING.equalsIgnoreCase(existing)
                                    || PLUGIN_SYSLOGICAL_OUTPUT.equalsIgnoreCase(existing)
                            : PLUGIN_TEST_DECODING.equalsIgnoreCase(existing)
                                    || PLUGIN_PGOUTPUT.equalsIgnoreCase(existing));
            if (supportedExisting) {
                plugin = existing.toLowerCase(Locale.ROOT);
                log.info("{} project {} keeps existing slot '{}' plugin '{}'",
                        kingbaseSource ? "Kingbase" : "PostgreSQL",
                        project.getId(), slotName, plugin);
            } else if (kingbaseSource) {
                if (dialect != PgLogicalDialect.POSTGRES) {
                    // syslogical_output's binary peek uses the pg_lsn surface; a kernel
                    // without it must stay on the text path.
                    plugin = PLUGIN_TEST_DECODING;
                } else if (probeSyslogicalOutput(conn)) {
                    plugin = PLUGIN_SYSLOGICAL_OUTPUT;
                    log.info("Kingbase project {} selects decoding plugin '{}'",
                            project.getId(), plugin);
                } else {
                    plugin = PLUGIN_TEST_DECODING;
                    log.info("Kingbase project {} has no syslogical_output plugin; using {}",
                            project.getId(), plugin);
                }
            } else if ((dialect != PgLogicalDialect.POSTGRES
                    && dialect != PgLogicalDialect.GAUSSDB)
                    || !pgOutputSourceAllowed()
                    || PgLogicalDialect.isKingbase(conn)) {
                plugin = PLUGIN_TEST_DECODING;
                log.info("PostgreSQL project {} uses test_decoding (pgoutput requires"
                        + " native PostgreSQL or GaussDB; a KingbaseES server needs the"
                        + " source type KingbaseES to use syslogical_output)", project.getId());
            } else if (probePgOutput(conn)) {
                plugin = PLUGIN_PGOUTPUT;
                log.info("PostgreSQL project {} selects decoding plugin 'pgoutput'"
                        + " (publication + probe slot + binary peek succeeded)", project.getId());
            } else {
                plugin = PLUGIN_TEST_DECODING;
                log.info("PostgreSQL project {} falls back to test_decoding (pgoutput"
                        + " unavailable or publication permission denied)", project.getId());
            }
        } catch (SQLException | RuntimeException e) {
            // Do not cache a fallback plugin on a transient resolution failure: a later
            // cycle may connect fine, and a cached test_decoding choice would then hit a
            // plugin mismatch against an existing pgoutput/syslogical_output slot and park.
            log.warn("Could not resolve the PG decoding plugin for project {} ({});"
                    + " will retry next cycle", project.getId(), e.getMessage());
            if (e instanceof SQLException sql) {
                throw sql;
            }
            throw new SQLException("Could not resolve the PG decoding plugin: "
                    + e.getMessage(), e);
        }
        applyResolvedPlugin(plugin);
        pluginResolved = true;
    }

    /** Whether the configured source type can host PostgreSQL's pgoutput plugin. */
    private boolean pgOutputSourceAllowed() {
        if (ctx == null || ctx.getSourceConfig() == null) {
            return true;
        }
        DatabaseType type = ctx.getSourceConfig().getType();
        return type == null || type == DatabaseType.POSTGRESQL
                || type == DatabaseType.CUSTOM
                || type == DatabaseType.GAUSSDB;
    }

    private boolean gaussDbSource() {
        return ctx != null && ctx.getSourceConfig() != null
                && ctx.getSourceConfig().getType() == DatabaseType.GAUSSDB;
    }

    /**
     * Checks that pgoutput + publication will actually work for this project before
     * choosing it for a fresh baseline: creates and immediately drops a uniquely named
     * probe publication with the project's real table selection, so both CREATE-on-database
     * and table-ownership grants are exercised. Any failure falls back to test_decoding.
     */
    private boolean probePgOutput(Connection conn) throws SQLException {
        return probeBinaryPlugin(conn, PLUGIN_PGOUTPUT, "jync_probe_pgslot_",
                "jync_probe_pgpub_", false);
    }

    /**
     * Shared probe for pgoutput/syslogical_output: publication FOR the project's selected
     * tables, a throwaway slot, and one binary peek through the exact SQL the consumer
     * runs. {@code keepOnSlotFailure} is true for KingbaseES syslogical_output: a slot
     * quota/permission failure is not evidence that the plugin is missing, so the real
     * slot creation should report the actionable error instead of silently falling back.
     */
    private boolean probeBinaryPlugin(Connection conn, String plugin, String slotPrefix,
                                      String pubPrefix, boolean keepOnSlotFailure)
            throws SQLException {
        String suffix = Long.toHexString(System.nanoTime());
        String slotName = slotPrefix + suffix;
        if (!isSafeSlotName(slotName)) {
            slotName = slotPrefix + System.currentTimeMillis();
        }
        String pubName = pubPrefix + suffix;
        boolean restoreAutoCommit = false;
        boolean pubCreated = false;
        boolean slotCreated = false;
        try {
            try {
                boolean originalAutoCommit = conn.getAutoCommit();
                if (!originalAutoCommit) {
                    // Publication/slot DDL must not run inside an open transaction; probe in
                    // autocommit mode and restore the caller's state below.
                    conn.setAutoCommit(true);
                    restoreAutoCommit = true;
                }
            } catch (SQLException | RuntimeException e) {
                if (isTransientProbeFailure(e)) {
                    throw new SQLException("PG decoding plugin probe for project "
                            + project.getId() + " failed transiently: " + e.getMessage(), e);
                }
                log.debug("{} probe for project {} could not prepare autocommit: {}",
                        plugin, project.getId(), e.getMessage());
                return false;
            }
            try (Statement st = conn.createStatement()) {
                String target = publicationTarget(conn, ctx, plugin);
                st.execute("CREATE PUBLICATION " + quotePgIdentifier(pubName)
                        + " FOR " + target);
                pubCreated = true;
            } catch (SQLException | RuntimeException e) {
                if (isTransientProbeFailure(e)) {
                    throw new SQLException("PG decoding plugin probe publication for project "
                            + project.getId() + " failed transiently: " + e.getMessage(), e);
                }
                log.debug("{} probe publication for project {} failed ({}); will fall back"
                        + " to test_decoding", plugin, project.getId(), e.getMessage());
                return false;
            }
            try (Statement st = conn.createStatement()) {
                st.execute("SELECT pg_create_logical_replication_slot('" + slotName
                        + "', '" + plugin + "')");
                slotCreated = true;
            } catch (SQLException | RuntimeException e) {
                if (isTransientProbeFailure(e)) {
                    throw new SQLException("PG decoding plugin probe slot for project "
                            + project.getId() + " failed transiently: " + e.getMessage(), e);
                }
                log.debug("{} probe slot for project {} failed: {}",
                        plugin, project.getId(), e.getMessage());
                return keepOnSlotFailure ? !isMissingPluginError(e) : false;
            }
            try (PreparedStatement ps = conn.prepareStatement(dialect.binaryPeekSql())) {
                ps.setString(1, slotName);
                ps.setLong(2, 1);
                ps.setString(3, pubName);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        rs.getBytes(2);
                    }
                }
            } catch (SQLException | RuntimeException e) {
                if (isTransientProbeFailure(e)) {
                    throw new SQLException("PG decoding plugin probe peek for project "
                            + project.getId() + " failed transiently: " + e.getMessage(), e);
                }
                log.debug("{} probe binary peek for project {} failed: {}",
                        plugin, project.getId(), e.getMessage());
                return false;
            }
            return true;
        } finally {
            if (slotCreated || pubCreated) {
                try (Statement st = conn.createStatement()) {
                    if (slotCreated) {
                        try {
                            dropProbeSlot(st, slotName);
                        } catch (SQLException | RuntimeException e) {
                            // dropProbeSlot already logged the leak warning with the name.
                        }
                    }
                    if (pubCreated) {
                        try {
                            st.execute("DROP PUBLICATION IF EXISTS "
                                    + quotePgIdentifier(pubName));
                        } catch (SQLException | RuntimeException e) {
                            log.warn("Could not drop {} probe publication '{}' for project"
                                    + " {}: {}", plugin, pubName, project.getId(),
                                    e.getMessage());
                        }
                    }
                } catch (SQLException | RuntimeException e) {
                    log.warn("Could not clean up {} probe objects for project {}: {}",
                            plugin, project.getId(), e.getMessage());
                }
            }
            if (restoreAutoCommit) {
                try {
                    conn.setAutoCommit(false);
                } catch (SQLException | RuntimeException ignored) {
                    // The caller discards/replaces the connection after a failed probe.
                }
            }
        }
    }

    /**
     * Connectivity/outage failures during plug-in probing must propagate instead of caching
     * test_decoding for the whole run; only a definite configuration/permission verdict
     * falls back. Checks SQLState class 08/57/53, lock/serialization retries and socket wording.
     */
    private static boolean isTransientProbeFailure(Throwable failure) {
        if (CdcFailureClassifier.isTargetConnectivity(failure)) {
            return true;
        }
        for (Throwable c = failure; c != null; c = c.getCause() == c ? null : c.getCause()) {
            if (c instanceof SQLException sql) {
                String state = sql.getSQLState();
                if (state != null && (state.startsWith("08") || state.startsWith("57")
                        || state.equals("53300") || state.equals("55P03")
                        || state.equals("40001") || state.equals("40P01"))) {
                    return true;
                }
            }
            String message = c.getMessage();
            if (message != null) {
                String lower = message.toLowerCase(Locale.ROOT);
                if (lower.contains("timeout") || lower.contains("timed out")
                        || lower.contains("canceling statement")
                        || lower.contains("terminating connection")
                        || lower.contains("server closed")
                        || lower.contains("connection reset")
                        || lower.contains("connection refused")
                        || lower.contains("could not connect")
                        || lower.contains("too many connections")) {
                    return true;
                }
            }
        }
        return false;
    }

    String decodingPlugin() {
        return decodingPlugin;
    }

    boolean binaryOutput() {
        return binaryOutput;
    }

    private void validateBinaryPlugin() throws SQLException {
        if (!binaryOutput) {
            return;
        }
        if (PLUGIN_PGOUTPUT.equals(decodingPlugin)) {
            if (dialect != PgLogicalDialect.POSTGRES
                    && dialect != PgLogicalDialect.GAUSSDB) {
                throw new SQLException("pgoutput CDC is only supported on a native"
                        + " PostgreSQL or GaussDB source; this connection is openGauss or"
                        + " another PostgreSQL-compatible product");
            }
            if (ctx.getSourceConfig() != null) {
                DatabaseType sourceType = ctx.getSourceConfig().getType();
                if (sourceType != DatabaseType.POSTGRESQL
                        && sourceType != DatabaseType.CUSTOM
                        && sourceType != DatabaseType.GAUSSDB) {
                    throw new SQLException("pgoutput is only available on native PostgreSQL"
                            + " or GaussDB; source type " + sourceType
                            + " does not provide the plugin — use test_decoding or"
                            + " syslogical_output");
                }
            }
            return;
        }
        if (!kingbaseSource) {
            throw new SQLException("syslogical_output is only available on KingbaseES sources");
        }
        if (dialect != PgLogicalDialect.POSTGRES) {
            throw new SQLException("syslogical_output requires the pg_lsn functions; this"
                    + " KingbaseES version does not provide them — use test_decoding");
        }
    }

    private static String existingSlotPlugin(Connection conn, String slotName)
            throws SQLException {
        String quotedSlot = slotName.replace("'", "''");
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT plugin FROM pg_replication_slots WHERE slot_name = '"
                             + quotedSlot + "' AND database = current_database()")) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    /**
     * Runs the KingbaseES syslogical_output probe on a fresh unpooled connection when one
     * can be opened: every binary peek on this kernel leaks a relcache callback, so probing
     * a pooled backend would accumulate callbacks across connection tests/restarts until
     * the backend fails with "out of relcacheCallbackList slots". Falls back to the caller's
     * connection when no source config/opener is available (hand-built tests).
     */
    private boolean probeSyslogicalOutput(Connection fallback) throws SQLException {
        Connection fresh = null;
        SQLException freshFailure = null;
        boolean sourceConfigured = dataSourceManager != null && ctx != null
                && ctx.getSourceConfig() != null;
        if (sourceConfigured) {
            try {
                fresh = dataSourceManager.openFreshConnection(ctx.getSourceConfig());
            } catch (SQLException e) {
                freshFailure = e;
            } catch (RuntimeException e) {
                freshFailure = new SQLException(e.getMessage(), e);
            }
            if (freshFailure != null) {
                // Do not run the leaking binary probe on the caller's pooled backend and
                // do NOT cache test_decoding: this is a transient "cannot tell" outcome.
                log.debug("Skipping syslogical_output probe for project {}: could not open a"
                        + " fresh source connection", ctx.getProject() == null ? null
                        : ctx.getProject().getId());
                throw new SQLException("Could not open a fresh Kingbase probe connection: "
                        + freshFailure.getMessage(), freshFailure);
            }
        }
        try {
            return probeSyslogicalOutputOn(fresh != null ? fresh : fallback);
        } finally {
            closeQuietly(fresh);
        }
    }

    private boolean probeSyslogicalOutputOn(Connection conn) throws SQLException {
        return probeBinaryPlugin(conn, PLUGIN_SYSLOGICAL_OUTPUT, "jync_probe_sys_",
                "jync_probe_syspub_", true);
    }

    private static void dropProbeSlot(Statement st, String slotName) throws SQLException {
        try {
            st.execute("SELECT pg_drop_replication_slot('" + slotName + "')");
        } catch (SQLException dropFailure) {
            log.warn("probe slot {} LEAKED (drop failed: {}) — drop it manually with:"
                    + " SELECT pg_drop_replication_slot('{}')",
                    slotName, dropFailure.getMessage(), slotName);
            throw dropFailure;
        }
    }

    private static boolean isMissingPluginError(Throwable failure) {
        Throwable current = failure;
        int depth = 0;
        while (current != null && depth++ < 8) {
            String message = current.getMessage();
            if (message != null) {
                String lower = message.toLowerCase(Locale.ROOT);
                if (lower.contains("could not access file")
                        || lower.contains("no such file")
                        || (lower.contains("plugin")
                            && (lower.contains("does not exist")
                                || lower.contains("not found")
                                || lower.contains("not supported")))
                        || lower.contains("unknown output plugin")) {
                    return true;
                }
            }
            if (current instanceof SQLException sql
                    && sql.getNextException() != null
                    && sql.getNextException() != current) {
                current = sql.getNextException();
            } else {
                current = current.getCause();
            }
        }
        return false;
    }

    /** Instance-side wrapper: resolves the server's logical-decoding SQL dialect. */
    private PgLogicalDialect detectDialect(Connection conn) {
        return dialectOf(conn);
    }

    /** Throttled Chinese diagnostic for a row the decoder understands but Jync does not apply. */
    private void warnUnsupportedRow(String reason, String sample) {
        String key = truncate(reason == null ? "" : reason, 120);
        long now = System.currentTimeMillis();
        long[] state = unsupportedWarnState.computeIfAbsent(key, k -> new long[]{0L, 0L});
        long suppressed = 0;
        boolean logNow;
        synchronized (state) {
            if (state[0] == 0L || now - state[0] >= UNSUPPORTED_WARN_INTERVAL_MS) {
                suppressed = state[1];
                state[0] = now;
                state[1] = 0L;
                logNow = true;
            } else {
                state[1]++;
                logNow = false;
            }
        }
        if (!logNow) {
            return;
        }
        if (unsupportedWarnState.size() > 512) {
            unsupportedWarnState.clear();
        }
        String reasonText = truncate(reason, 160);
        // The text parser already embeds the raw line in its reason; printing it again as
        // "样本" made every warning read the same line twice.
        String detail = (sample == null || sample.isBlank()
                || (reason != null && reason.contains(sample)))
                ? reasonText
                : reasonText + "。样本：" + truncate(sample, 120);
        log.warn("跳过不支持的 PG 逻辑解码行（项目 {}）：{}。"
                        + "该行不是目标表的 INSERT/UPDATE/DELETE/TRUNCATE 数据变更，"
                        + "不会写入目标库，也不计入解析失败。{}",
                project.getId(), detail,
                suppressed > 0
                        ? "此前 " + (UNSUPPORTED_WARN_INTERVAL_MS / 1000) + " 秒内同类日志已合并 "
                                + suppressed + " 条。"
                        : "同类日志每 " + (UNSUPPORTED_WARN_INTERVAL_MS / 1000) + " 秒最多输出一次。");
    }

    /** Throttled, actionable warning for a DELETE whose old tuple test_decoding did not log. */
    private void warnNoTupleDataRow(String qualifiedTable, String reason) {
        String table = qualifiedTable == null ? "(unknown table)" : qualifiedTable;
        String key = "no-tuple-data:" + table;
        long now = System.currentTimeMillis();
        long[] state = unsupportedWarnState.computeIfAbsent(key, k -> new long[]{0L, 0L});
        long suppressed = 0;
        boolean logNow;
        synchronized (state) {
            if (state[0] == 0L || now - state[0] >= UNSUPPORTED_WARN_INTERVAL_MS) {
                suppressed = state[1];
                state[0] = now;
                state[1] = 0L;
                logNow = true;
            } else {
                state[1]++;
                logNow = false;
            }
        }
        if (!logNow) {
            return;
        }
        if (unsupportedWarnState.size() > 512) {
            unsupportedWarnState.clear();
        }
        log.warn("跳过 PG 逻辑解码的 no-tuple-data 变更（项目 {}，表 {}）：{}。"
                        + "DELETE 通常因源表没有主键或 REPLICA IDENTITY 为 NOTHING；"
                        + "请在源库为表设置主键或执行 ALTER TABLE ... REPLICA IDENTITY DEFAULT/FULL，"
                        + "修改后重建 CDC 基线。该事件不会触发 PARSE_STRIKE_OUT，也不计入解析失败。{}",
                project.getId(), table, truncate(reason, 160),
                suppressed > 0
                        ? "此前 " + (UNSUPPORTED_WARN_INTERVAL_MS / 1000) + " 秒内同类日志已合并 "
                                + suppressed + " 条。"
                        : "同类日志每 " + (UNSUPPORTED_WARN_INTERVAL_MS / 1000) + " 秒最多输出一次。");
    }

    private int beforeImageMaxBytes() {
        int cached = beforeImageMaxBytes;
        if (cached >= 0) {
            return cached;
        }
        int computed = targetTransactions == null ? 0
                : targetTransactions.beforeImageMaxBytes(project);
        beforeImageMaxBytes = computed;
        return computed;
    }

    /**
     * Handles one decoded change row. Shared by the polling and streaming transports, so the
     * skip rules, binding refresh, partial TOAST update and key-move delete cannot diverge
     * between them.
     */
    private void handleChange(PgTestDecodingParser.ParsedChange change, String sample,
                              CdcTransactionBuffer tx, CdcTransactionBudget budget) {
        if (change == null || change.isSkipped()) {
            PgTestDecodingParser.Skip skipKind =
                    change == null ? null : change.skip;
            String reason = change == null
                    ? "null" : change.unsupportedReason;
            if (skipKind == PgTestDecodingParser.Skip.IGNORABLE) {
                // Not a change line at all: logical messages (any
                // client on the source DB can emit them — the slot
                // decodes the whole database), two-phase bookkeeping,
                // noise. Counting them as parse failures used to park
                // a perfectly healthy project after 6 heartbeats while
                // the synced tables were idle (the counter only clears
                // on a successful flush). Ignore them silently.
                log.debug("Ignoring PG slot line: {} (sample: {})",
                        reason, truncate(sample, 120));
                return;
            }
            if (skipKind == PgTestDecodingParser.Skip.VALUE_UNAVAILABLE) {
                // test_decoding cannot reproduce an unmodified TOASTed
                // column, so the value is genuinely absent from the
                // stream — the same class as LogMiner's out-of-line LOBs
                // and reported the same way: per-table tally on the CDC
                // panel, one throttled warning instead of one per row
                // (a hot table would otherwise flood the log and drown
                // the rest). Rows of tables this project does not mirror
                // are not this project's loss and are not counted at all.
                if (change.qualifiedTable != null
                        && !matchesProjectTable(change.qualifiedTable)) {
                    return;
                }
                recordMissingLobSkip(change.qualifiedTable, reason);
                // Deliberately NOT a parse failure: nothing failed to
                // decode. Counting it here parked healthy projects — the
                // tally only clears on a successful flush, so six such
                // rows (one hot table's worth) ended the run with
                // PARSE_STRIKE_OUT and stopped every table in the project.
                // A structural, understood skip belongs on the panel as a
                // per-table tally, not on the strike-out path.
                return;
            }
            if (skipKind == PgTestDecodingParser.Skip.NO_TUPLE_DATA) {
                // test_decoding printed no row image at all (typically DELETE on a
                // table without a primary key or with REPLICA IDENTITY NOTHING).
                // Slots decode the whole database, so an unrelated table's deletes
                // used to be counted as decode failures and parked the project
                // with PARSE_STRIKE_OUT. It is a known source-side configuration
                // gap, not a parser defect: skip with a throttled hint and never
                // increment parseFailures.
                if (change.qualifiedTable != null
                        && !matchesProjectTable(change.qualifiedTable)) {
                    return;
                }
                stats.addSkippedUnsupported(1);
                warnNoTupleDataRow(change.qualifiedTable, reason);
                return;
            }
            stats.addSkippedUnsupported(1);
            if (skipKind == PgTestDecodingParser.Skip.UNSUPPORTED_EVENT) {
                // A real change of a kind we do not mirror (TRUNCATE, …) or a non-row line
                // from the server (sequence/system-object output): surface and count it,
                // but the stream is being decoded — not a strike-out case. Throttle the
                // WARN per reason/table so a busy sequence cannot flood the log.
                warnUnsupportedRow(reason, sample);
                return;
            }
            String failureTable = change.qualifiedTable != null
                    ? change.qualifiedTable
                    : (sample == null ? null
                            : PgTestDecodingParser.quickQualifiedTable(sample));
            if (failureTable != null && !matchesProjectTable(failureTable)) {
                // A malformed line from a table this project does not mirror is not this
                // project's data; skipping it must not park the project.
                log.debug("Ignoring malformed PG logical decoding row from unrelated table {}: {}",
                        failureTable, truncate(reason, 160));
                return;
            }
            lastParseFailureReason = reason == null ? "unknown decode failure" : reason;
            lastParseFailureSample = truncate(sample, 200);
            parseFailures.incrementAndGet();
            if (reason != null && (reason.contains("TRUNCATE for unknown relation")
                    || reason.contains("TRUNCATE carries no table name"))) {
                // A TRUNCATE that cannot be resolved to a table must not be skipped while
                // the slot advances: that would leave every old row on the target forever.
                throw new IllegalStateException("PG TRUNCATE could not be mapped to its"
                        + " table; refusing to advance past it: " + reason);
            }
            // A malformed selected-table row must not be dropped: advancing the slot past it
            // would lose the change permanently. Abort the drain instead; the same line
            // replays, and repeated failures hit PARSE_STRIKE_OUT with the reason/sample.
            String tableLabel = failureTable == null ? "(unknown table)" : failureTable;
            log.warn("无法解析 PG 逻辑解码行（项目 {}，表 {}）：{}（样本：{}）；中止本轮回放，"
                            + "不推进位点", project.getId(), tableLabel,
                    truncate(reason, 200), truncate(sample, 120));
            throw new IllegalStateException("PG logical decoding could not parse a row for "
                    + tableLabel + ": " + (reason == null ? "unknown decode failure" : reason));
        }
        if (change.op == PgTestDecodingParser.Op.TRUNCATE) {
            handleTruncate(change, tx);
            return;
        }
        if (!matchesProjectTable(change.qualifiedTable)) {
            // A decoded row from an unrelated table proves nothing about the selected
            // tables' decoder health; it must not clear a persistent parse defect's run.
            return;
        }
        // H3 analog (LogMinerCdcConsumer): a selected-table row that decoded proves the
        // stream shape is understood, so it breaks the run of consecutive poison rows even
        // before the transaction flushes. Read-before-write skips the volatile store on the
        // common healthy path.
        if (parseFailures.get() != 0) {
            parseFailures.set(0);
        }
        if (lastParseFailureReason != null || lastParseFailureSample != null) {
            lastParseFailureReason = null;
            lastParseFailureSample = null;
        }
        String tableKey = canonicalTable(change.qualifiedTable);
        Resolution resolved =
                supplier.resolve(tableKey);
        boolean fullImageMatchesBinding = resolved.binding != null
                && resolved.describes(change);
        if (resolved.binding != null && !fullImageMatchesBinding) {
            // The slot stream carries no DDL (test_decoding emits row
            // changes only), so the row shape is the only signal that the
            // cached metadata went stale — typically a source ADD COLUMN
            // after the binding was read. Without this, the upsert is
            // built from the old column list and the new column's value
            // is dropped silently and permanently.
            log.info("PG binding for {} no longer matches the change row"
                    + " shape (source DDL?); re-reading metadata",
                    tableKey);
            CdcTableBinding stale = resolved.binding;
            resolved = supplier.refresh(tableKey);
            if (resolved.binding != null && !resolved.coversChangeValues(change)) {
                // Fresh source metadata no longer carries these row columns: the row was
                // committed before a DROP COLUMN, or a stale row is being replayed. Project
                // them away and keep applying the remaining columns; throwing here would
                // retry the same row forever because the source catalog will never regain
                // the dropped column. (Rows narrower than the metadata are still guarded
                // below by absentColumns.)
                List<String> dropped = new ArrayList<>();
                for (String column : new ArrayList<>(change.row.keySet())) {
                    if (column != null
                            && !resolved.binding.columnNames().contains(column)) {
                        dropped.add(column);
                        change.row.remove(column);
                    }
                }
                if (change.oldImage != null) {
                    for (String column : new ArrayList<>(change.oldImage.keySet())) {
                        if (column != null
                                && !resolved.binding.columnNames().contains(column)) {
                            change.oldImage.remove(column);
                        }
                    }
                }
                if (!dropped.isEmpty()) {
                    warnDroppedColumns(tableKey, dropped);
                } else {
                    throw new IllegalStateException("PG change row for " + tableKey
                            + " does not match the refreshed source metadata; refusing"
                            + " to skip it — the cycle will retry from the same position");
                }
            }
            // The refreshed binding is a NEW object, and the buffer keys
            // by binding identity: a DELETE of this key buffered earlier
            // in the same transaction would sit in its own bucket, the
            // fold would miss the pair, and — upserts applied before
            // deletes — that stale delete would run after the upsert and
            // remove a row the source still has. Re-key it first.
            tx.rebind(stale, resolved.binding);
            // After a refresh only "every row column is known" was verified; the
            // binding may still carry columns this older row omits.
            fullImageMatchesBinding = false;
        }
        CdcTableBinding binding = resolved.binding;
        if (binding == null || !binding.isApplicable()) {
            stats.addUnsupportedTable(tableKey);
            return;
        }
        // A full INSERT/UPDATE image that exactly matched the binding carries every
        // binding column by definition: skip the per-column containsKey scan on the hot
        // path. DELETE (key subset) and unchanged-TOAST updates still verify explicitly.
        List<String> absent = fullImageMatchesBinding
                && change.op != PgTestDecodingParser.Op.DELETE
                && change.unchangedColumns.isEmpty()
                ? List.of()
                : resolved.absentColumns(change);
        if (!absent.isEmpty()) {
            // The row is narrower than the binding the metadata still
            // describes — a tuple committed BEFORE a source ADD COLUMN
            // replayed after the baseline cached the new shape (the slot
            // predates the baseline, F-8), or any other metadata/stream
            // disagreement. Applying it binds NULL for the missing
            // columns and silently wipes the target's values, one row at
            // a time. Skip the change and count it, exactly like the SQL
            // Server consumer does for a capture instance that does not
            // carry a binding column.
            stats.addSkippedUnsupported(1);
            warnAbsentColumns(tableKey, absent);
            return;
        }
        Map<String, Object> beforeImage = null;
        if (includeBefore && change.op == PgTestDecodingParser.Op.UPDATE) {
            if (change.oldImageFull
                    && CdcBeforeImages.containsAllColumns(change.oldImage, binding)) {
                beforeImage = change.oldImage;
            }
        }
        if (change.op == PgTestDecodingParser.Op.UPDATE
                && !change.unchangedColumns.isEmpty()) {
            // The target keeps its value for these columns; apply the
            // rest of the row with an update-only statement. A moved key
            // cannot be applied that way (the new key has no target row),
            // and fan-out/cache targets need complete rows — both keep
            // the old skip-and-count behaviour.
            boolean keyMoved = change.oldImage != null
                    && containsAllKeys(change.oldImage, binding.pkNames())
                    && CdcPrimaryKey.changed(change.oldImage, change.row,
                            binding);
            if (!partialLobUpdates || keyMoved) {
                recordMissingLobSkip(tableKey,
                        keyMoved
                                ? "unchanged-toast-datum: the UPDATE moved"
                                        + " the primary key, so the change"
                                        + " cannot be applied partially"
                                : "unchanged-toast-datum: partial updates are"
                                        + " disabled or the target cannot"
                                        + " apply them");
                return;
            }
            if (includeBefore) {
                CdcBeforeImages.record(stats, true, null, "PostgreSQL UPDATE", binding);
            }
            tx.partialUpsert(binding, spiller().spill(binding, change.row));
            budget.add(change.row);
            return;
        }
        if (change.op == PgTestDecodingParser.Op.DELETE) {
            tx.delete(binding, change.row);
            budget.add(change.row);
        } else {
            if (includeBefore && change.op == PgTestDecodingParser.Op.UPDATE) {
                int beforeLimit = beforeImageMaxBytes();
                if (beforeImage != null && beforeLimit > 0
                        && CdcBeforeImages.anyValueExceeds(beforeImage, beforeLimit)) {
                    beforeImage = null;
                    CdcBeforeImages.recordOversize(stats,
                            "PostgreSQL UPDATE on " + tableKey);
                } else {
                    CdcBeforeImages.record(stats, true, beforeImage,
                            "PostgreSQL UPDATE", binding);
                }
            }
            // Only upserts can carry large payloads to the target; a
            // delete binds primary keys alone and stays in memory.
            tx.upsert(binding, spiller().spill(binding, change.row), beforeImage);
            budget.add(change.row);
            if (change.oldImage != null
                    && containsAllKeys(change.oldImage, binding.pkNames())
                    && CdcPrimaryKey.changed(change.oldImage, change.row, binding)) {
                // The key moved: the new image cannot locate the old row,
                // so delete it explicitly or it stays on the target forever.
                Map<String, Object> oldKey = keyRow(binding, change.oldImage);
                tx.delete(binding, oldKey);
                budget.add(oldKey);
            }
        }
    }

    /**
     * Handles a TRUNCATE event: resolves each listed table to its target binding and
     * records it in the transaction buffer, where it clears rows buffered earlier in the
     * same transaction. Tables outside the project selection are ignored.
     */
    private void handleTruncate(PgTestDecodingParser.ParsedChange change,
                                CdcTransactionBuffer tx) {
        if (change.truncatedTables == null || change.truncatedTables.isEmpty()) {
            return;
        }
        for (String qualified : change.truncatedTables) {
            if (qualified == null || !matchesProjectTable(qualified)) {
                continue;
            }
            String tableKey = canonicalTable(qualified);
            if (!tableKey.equals(qualified)) {
                // A source TRUNCATE of one leaf partition cannot be represented by
                // truncating the selected parent's target table: that would delete rows
                // belonging to its sibling partitions, which still exist on the source.
                throw new IllegalStateException("cdc truncate not supported: source"
                        + " TRUNCATE names leaf partition " + qualified + " of selected"
                        + " parent " + tableKey + "; selecting the parent maps rows through"
                        + " the parent target, so truncating it would also erase sibling"
                        + " partitions. Truncate the parent explicitly on the source/target"
                        + " or select leaf tables individually.");
            }
            Resolution resolved = supplier.resolve(tableKey);
            CdcTableBinding binding = resolved.binding != null
                    ? resolved.binding : resolved.targetBinding;
            if (binding == null) {
                stats.addSkippedUnsupported(1);
                warnUnsupportedRow("TRUNCATE " + tableKey
                        + " skipped: source table is missing or has no usable metadata",
                        "(pgoutput/test_decoding TRUNCATE)");
                continue;
            }
            tx.truncate(binding, change.truncateRestartIdentity);
            log.debug("Buffered source TRUNCATE on {} for project {} (restartIdentity={})",
                    tableKey, project.getId(), change.truncateRestartIdentity);
        }
    }

    private static Map<String, Object> keyRow(CdcTableBinding binding,
                                              Map<String, Object> row) {
        Map<String, Object> key = new java.util.LinkedHashMap<>();
        for (String pk : binding.pkNames()) {
            key.put(pk, row.get(pk));
        }
        return key;
    }

    /** Whether {@code row} carries every named key; avoids a KeySet allocation per row. */
    private static boolean containsAllKeys(Map<String, Object> row, List<String> names) {
        if (row instanceof CompactRow compact) {
            for (String name : names) {
                if (!compact.containsKey(name)) {
                    return false;
                }
            }
            return true;
        }
        return row.keySet().containsAll(names);
    }

    /**
     * Drain one cycle: PEEK the slot inside ONE explicit source transaction, buffer per
     * transaction, and as each COMMIT line arrives flush the COMPLETE transaction to the
     * target, then — and only then — move the slot forward explicitly with
     * pg_replication_slot_advance. Returns the total row count processed (for backoff
     * decisions).
     *
     * <p><b>F-11 — why peek + explicit advance:</b> docker 实证(postgres:16) the slot
     * advance performed by pg_logical_slot_get_changes is NOT tied to the enclosing
     * transaction — confirmed_flush_lsn moves the instant the function runs and is not
     * rewound by ROLLBACK. pg_replication_slot_advance behaves the same way. Relying on
     * rollback to re-read a poisoned transaction (a target missing the new column,
     * SQLSTATE 42703) therefore lost the transaction after its single failed attempt:
     * every later cycle peeked an empty slot forever and the row was silently dropped.
     * With non-consuming PEEK plus advance-after-commit, an unflushed transaction is
     * re-peeked verbatim next cycle; idempotent upserts absorb replays (at-least-once,
     * data before position), and the F-10 strike-out correctly parks a persistently
     * poisonous stream instead of spinning on it.
     *
     * <p>We never pass a start_lsn — peek always reads from the slot's confirmed position.
     * The slot is created in {@link #run()} BEFORE the baseline full load (F-8): it retains
     * every WAL change from that point on. Transactions committed while the baseline runs
     * may arrive twice (baseline row + slot event); the overlap is absorbed by idempotent
     * upserts, and transactions committed after the baseline snapshot exist only in the
     * slot — lazily creating the slot after the baseline would lose them permanently.
     *
     * <p>setAutoCommit(false) is kept because PG JDBC cursor streaming requires it; the
     * source commit/rollback no longer has any effect on slot position (F-11). An empty
     * transaction (BEGIN immediately followed by COMMIT) is still advanced — otherwise it
     * would be re-peeked forever and the slot would never move.
     */
    int drain(Connection conn, String slotName) throws Exception {
        long projectId = project.getId();
        int batchSize = (int) Math.max(1L, Math.min(Integer.MAX_VALUE,
                properties.getCdc().getPg().getBatchSize()));
        // One cycle = one connection + dialect probe + slot checks + WAL sample. Ending the
        // cycle after a single peek batch paid that overhead every 1 000 changes; a busy
        // backlog now stays on this connection until the cycle budget (or an empty slot).
        long configuredBudget = properties.getCdc().getPg().getMaxRowsPerCycle();
        int cycleBudget = configuredBudget <= 0
                ? batchSize
                : (int) Math.min(Integer.MAX_VALUE, configuredBudget);
        int total = 0;
        int consecutiveHalfPeeks = 0;
        // Opt-in: fold every source transaction decoded in one peek batch into one target
        // commit and one local position write (the slot already advances once per batch).
        // Bounded by the batch size, so the target transaction is no larger than the rows a
        // single peek can return; a failed commit rolls the whole batch back and the next
        // peek replays it from the same confirmed_flush (idempotent upserts).
        boolean groupCommit = groupCommitEnabled();
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.trackBefore(includeBefore);
        CdcTransactionBudget budget = CdcBudgetEscalation.budgetFor(projectId, properties);
        tx.trackBudget(budget);
        String lastPositionLsn = null;
        boolean originalAutoCommit = conn.getAutoCommit();
        conn.setAutoCommit(false);
        long idleFlushIntervalMs = properties.getCdc().getPg().getIdleFlushMs();
        long idleFlushIntervalNanos = idleFlushIntervalMs * 1_000_000L;
        try {
            // Inside the try: a failing publication refresh must still take the rollback /
            // restore-autoCommit path below instead of leaking an open source transaction.
            refreshPublicationIfNeeded(conn);
            String peekSql = binaryOutput ? dialect.binaryPeekSql()
                    : dialect.peekChangesSql();
            // One PreparedStatement per connection/SQL, executed once per peek batch. A busy
            // cycle peeks up to max-rows-per-cycle / batch-size batches on the same SQL and
            // binding; reusing it avoids re-parsing/re-planning each batch and lets pgjdbc
            // switch to a server-side prepared statement after prepareThreshold executions.
            PreparedStatement peekPs = peekStatement(conn, peekSql, slotName, batchSize,
                    binaryOutput, publicationName);
            try {
                activeStatement = peekPs;
                while (running && !Thread.currentThread().isInterrupted()) {
                    if (recyclesSyslogicalBackend()
                            && syslogicalPeeks >= SYSLOGICAL_MAX_PEEKS_PER_BACKEND) {
                        break; // recycle the Kingbase backend before plugin callbacks overflow
                    }
                    String idleFlushLsn = null;
                    long idleNow = System.nanoTime();
                    if (idleFlushIntervalNanos > 0 && dialect.canIdleFlush()
                            && (lastIdleFlushNs == 0
                                    || idleNow - lastIdleFlushNs >= idleFlushIntervalNanos)) {
                        lastIdleFlushNs = idleNow;
                        try {
                            idleFlushLsn = dialect.currentFlushLsn(conn);
                        } catch (SQLException e) {
                            log.debug("Could not capture the PG flush LSN for idle slot '{}' of"
                                    + " project {}: {}", slotName, projectId, e.getMessage());
                            // The probe runs inside the source transaction activated above. A
                            // failed STATEMENT leaves PostgreSQL in aborted state (25P02), so
                            // the peek right after it would fail forever. Roll back the empty
                            // transaction and let the peek start a fresh one; no source state
                            // is lost (the slot is the position authority). A RuntimeException
                            // here is a local/programming error, not a server-aborted transaction.
                            rollbackProbe(conn, projectId);
                        } catch (RuntimeException e) {
                            log.debug("Could not capture the PG flush LSN for idle slot '{}' of"
                                    + " project {}: {}", slotName, projectId, e.getMessage());
                        }
                    }
                    int rowsThisCall = 0;
                    // KingbaseES syslogical_output leaks a relcache callback per binary-peek
                    // invocation, forcing a backend recycle every 6 peeks. When the slot's
                    // confirmed_flush has already reached current WAL there is provably
                    // nothing to decode: skip the plugin call (and its leak) entirely on
                    // idle/low-WAL sources instead of burning a backend every few seconds.
                    boolean skipSyslogicalPeek = recyclesSyslogicalBackend()
                            && syslogicalSlotHasNoPendingWal(conn, slotName);
                    // Commits in this peek batch are acknowledged in one slot advance after the
                    // batch, not one advance per transaction. By default the target commit and
                    // the local position write still happen per transaction (only the
                    // source-side round trip is amortized); with group commit they move to the
                    // batch end as well (a batch is up to sync.cdc.pg.batch-size changes).
                    String pendingSlotLsn = null;
                    // Group commit state for THIS peek batch. A batch that ends inside a source
                    // transaction cannot be flushed: its buffer holds complete transactions plus
                    // rows the source never committed, so the whole batch is discarded and
                    // re-peeked from the same confirmed_flush.
                    String groupCommitLsn = null;
                    boolean insideTransaction = false;
                    if (!skipSyslogicalPeek) {
                    try (ResultSet rs = peekPs.executeQuery()) {
                        while (running && !Thread.currentThread().isInterrupted() && rs.next()) {
                            String data;
                            PgTestDecodingParser.SlotLine line;
                            if (binaryOutput) {
                                // pgjdbc/KBResultSet getBinaryStream(bytea) delegates to
                                // getBytes and wraps it in a ByteArrayInputStream; calling
                                // getBytes directly avoids the wrapper and the extra copy
                                // through a reusable buffer on every protocol message.
                                line = pgOutputParser.parse(rs.getBytes(2));
                                data = "(pgoutput message)";
                            } else {
                                data = rs.getString(2);
                                String quickTable = PgTestDecodingParser.quickQualifiedTable(data);
                                if (quickTable != null && !matchesProjectTable(quickTable)) {
                                    // A row for an unknown table can be a leaf partition
                                    // attached after the last 60s hierarchy refresh; refresh
                                    // on demand before deciding to skip it, or the slot
                                    // would advance past a row we never applied.
                                    boolean changed =
                                            refreshPartitionMapForUnknownTable(quickTable);
                                    if (!changed || !matchesProjectTable(quickTable)) {
                                        rememberUnknownTable(quickTable);
                                        rowsThisCall++;
                                        total++;
                                        continue;
                                    }
                                }
                                line = quickTable == null ? parser.parse(data)
                                        : parser.parse(data, quickTable);
                            }
                            rowsThisCall++;
                            total++;
                            if (line == null) {
                                // Relation / Type / Origin / logical-message rows: stream
                                // metadata, not an application change.
                                continue;
                            }
                            if (line.txStart) {
                                // F-11:BEGIN means the whole transaction starts here. Peek
                                // never returns a half transaction, but discarding any
                                // stale buffer makes a defensive re-peek (or any server
                                // quirk) idempotent — buffered rows must never be flushed
                                // as part of the wrong transaction.
                                insideTransaction = true;
                                if (!groupCommit || tx.isEmpty()) {
                                    budget.reset();
                                }
                                if (!groupCommit) {
                                    // Grouping deliberately keeps the rows of earlier
                                    // transactions in this batch; their spilled LOB files
                                    // must stay readable until the group flushes.
                                    tx.clear();
                                    resetSpiller();
                                }
                                continue;
                            }
                            if (line.txEnd) {
                                // Commit boundary — confirm the slot exactly to the COMMIT
                                // record's LSN (this row), not the last data row:
                                // confirmed_flush must cover the commit record, otherwise
                                // the transaction is re-decoded next peek. Empty
                                // transactions are confirmed too. Read the LSN only on
                                // COMMIT rows: the driver would materialize one String per
                                // change row that the loop never uses.
                                insideTransaction = false;
                                String commitLsn = rs.getString(1);
                                if (groupCommit) {
                                    // Defer the target commit to the end of the peek batch;
                                    // the local position moves with the same flush.
                                    groupCommitLsn = commitLsn;
                                } else {
                                    boolean appliedRows = !tx.isEmpty();
                                    if (appliedRows) {
                                        try {
                                            flushTransaction(projectId, commitLsn, tx);
                                        } catch (Exception e) {
                                            // 租约被接管不是目标写失败：不计入熔断，由 LockLost
                                            // 分支安静退出，避免换主时误熔断停车。
                                            if (!(e instanceof LockLostException)) {
                                                applyFailedThisCycle = true; // 写目标端失败才计入熔断
                                            }
                                            throw e;
                                        }
                                        tx.clear();
                                        budget.reset();
                                    }
                                    resetSpiller();
                                    // The slot is the resume authority; persist the same LSN
                                    // even when this transaction carried no tracked rows.
                                    // Leaving it behind keeps cdc_position.lsn (and the
                                    // panel) stuck at the last committed transaction, and
                                    // after a slot recreation the gap check reads that
                                    // ancient LSN and reports a purge that never happened.
                                    // flushTransaction already advanced the position for a
                                    // transaction that carried rows; advancing again is a
                                    // string compare under the project monitor per commit.
                                    if (!appliedRows) {
                                        // Empty transactions move the local position too;
                                        // gate that move on ownership just like the
                                        // non-empty flushTransaction path.
                                        noteEmptyCommit(projectId, commitLsn);
                                    }
                                    lastPositionLsn = commitLsn;
                                    if (CdcBudgetEscalation.installed() != null) {
                                        // A transaction landed: the retry allowance refills;
                                        // the raised limit itself stays.
                                        CdcBudgetEscalation.installed().committed(projectId);
                                    }
                                }
                                // Acknowledge the slot after the whole peek batch. The
                                // target is already committed (or will be, at the batch
                                // end under group commit) and the local position is written
                                // with it, so a crash before the batched advance just
                                // replays this batch through idempotent upserts.
                                pendingSlotLsn = commitLsn;
                                // 延迟只认 COMMIT 行里的提交时刻(include-timestamp /
                                // openGauss 自带);没有时间戳的服务器至少刷新「上次事件」,
                                // 且不覆盖行事件已经测到的延迟。
                                if (line.commitMillis != null) {
                                    stats.touchEvent(line.commitMillis);
                                } else {
                                    stats.touchActivity();
                                }
                                if (groupCommit && groupSpillPressure()) {
                                    // Flush the completed group before the shared spiller
                                    // trips its cap on the next transaction's LOB.
                                    break;
                                }
                                continue;
                            }
                            handleChange(line.change, data, tx, budget);
                        }
                    }
                    if (recyclesSyslogicalBackend()) {
                        syslogicalPeeks++;
                    }
                    }
                if (!running || Thread.currentThread().isInterrupted()) {
                    break; // shutdown mid-drain; the slot was not advanced
                }
                if (groupCommit) {
                    if (insideTransaction) {
                        // The peek cut inside a source transaction. The buffer holds rows of
                        // complete transactions followed by rows the source never committed;
                        // applying it would publish half a source transaction. Discard the
                        // whole batch, acknowledge nothing, and re-peek from the same
                        // confirmed_flush — the complete transactions replay idempotently.
                        int buffered = tx.size();
                        tx.clear();
                        budget.reset();
                        resetSpiller();
                        pendingSlotLsn = null;
                        groupCommitLsn = null;
                        if (rowsThisCall < batchSize) {
                            // Defensive only (peek cannot emit a half transaction, F-11):
                            // the stream ended mid-transaction; nothing was flushed or
                            // advanced, and the next cycle re-peeks the whole transaction.
                            log.warn("PG slot for project {} returned a half transaction ({}"
                                    + " buffered rows discarded, slot not advanced);"
                                    + " re-peeking next cycle",
                                    projectId, buffered);
                            break;
                        }
                        if (++consecutiveHalfPeeks >= MAX_HALF_TRANSACTION_PEEKS) {
                            log.warn("PG slot for project {} kept returning a truncated transaction"
                                    + " ({} buffered rows after {} peeks, slot not advanced);"
                                    + " giving up this cycle and retrying from the same position",
                                    projectId, buffered, consecutiveHalfPeeks);
                            break;
                        }
                        continue;
                    }
                    if (groupCommitLsn != null) {
                        boolean hadRows = !tx.isEmpty();
                        if (hadRows) {
                            try {
                                flushTransaction(projectId, groupCommitLsn, tx);
                            } catch (Exception e) {
                                if (!(e instanceof LockLostException)) {
                                    applyFailedThisCycle = true; // 写目标端失败才计入熔断
                                }
                                throw e;
                            }
                        } else {
                            // Empty transactions must still move the local position (parity
                            // with the per-transaction path): the slot confirmation alone
                            // would leave cdc_position stuck behind it.
                            noteEmptyCommit(projectId, groupCommitLsn);
                        }
                        lastPositionLsn = groupCommitLsn;
                        if (CdcBudgetEscalation.installed() != null) {
                            // The batch landed: the retry allowance refills; the raised
                            // limit itself stays.
                            CdcBudgetEscalation.installed().committed(projectId);
                        }
                        tx.clear();
                        budget.reset();
                        resetSpiller();
                    }
                }
                // The peek batch has been consumed. Move the slot once to its last COMMIT
                // before any re-peek (half transaction, budget cut) would restart from
                // confirmed_flush and re-read the whole batch. A failed apply threw before
                // this line, so nothing is acknowledged and the retry replays the batch.
                if (pendingSlotLsn != null) {
                    ctx.requireLease();
                    if (!positionStore.flushDurably(projectId)) {
                        // Never acknowledge a source position ahead of the durable resume
                        // point: a crash or metadata-store conflict would leave the slot
                        // confirmed past what cdc_position records. Surface it as a failed
                        // cycle so run() backs off instead of hot-looping the same batch at
                        // zero delay; the source slot is untouched and will replay it.
                        log.warn("PG slot '{}' of project {} not advanced to {}: the local"
                                + " position could not be persisted; will replay from the"
                                + " slot's confirmed position",
                                slotName, projectId, pendingSlotLsn);
                        throw new SQLException("the local CDC position could not be persisted"
                                + " before advancing replication slot '" + slotName
                                + "' to " + pendingSlotLsn);
                    }
                    advanceSlot(conn, slotName, pendingSlotLsn);
                    pendingSlotLsn = null;
                }
                boolean holdsHalfTransaction = !tx.isEmpty();
                if (holdsHalfTransaction) {
                    if (rowsThisCall < batchSize) {
                        // Defensive only: peek cannot emit a half transaction (F-11).
                        // If this ever fires, nothing was flushed or advanced for the
                        // partial buffer; next cycle re-peeks the whole transaction.
                        log.warn("PG slot for project {} returned a half transaction ({}"
                                + " buffered rows discarded, slot not advanced);"
                                + " re-peeking next cycle",
                                projectId, tx.size());
                        break;
                    }
                    // Budget cut mid-stream: peek again (complete txns only). Bounded because
                    // every peek restarts at confirmed_flush — a server that keeps truncating
                    // the same transaction at max_changes would otherwise re-read the same
                    // rows forever without ever reaching COMMIT.
                    if (++consecutiveHalfPeeks >= MAX_HALF_TRANSACTION_PEEKS) {
                        log.warn("PG slot for project {} kept returning a truncated transaction"
                                + " ({} buffered rows after {} peeks, slot not advanced);"
                                + " giving up this cycle and retrying from the same position",
                                projectId, tx.size(), consecutiveHalfPeeks);
                        break;
                    }
                    continue;
                }
                consecutiveHalfPeeks = 0;
                if (rowsThisCall == 0 && idleFlushLsn != null) {
                    // No committed change was in the slot. Advance to the flush LSN captured
                    // before the peek; changes that arrive after it are decoded next cycle.
                    // PostgreSQL keeps the restart position of in-progress transactions, so
                    // advancing here does not discard a transaction that commits later.
                    // Prepared transactions are the exception: their changes are not in the
                    // normal logical stream until COMMIT PREPARED, and an advance could skip
                    // them. Skip the idle flush while any exist.
                    if (hasPreparedTransactions(conn, projectId)) {
                        idleFlushLsn = null;
                    }
                }
                if (rowsThisCall == 0 && idleFlushLsn != null && committedLsn != null
                        && CdcPositionStore.compareLsn(idleFlushLsn, committedLsn) < 0) {
                    // The local position/baseline anchor is already ahead of the captured
                    // flush LSN: advanceLsn would reject the rewind. Do not regress the
                    // consumer's in-memory position or the panel either.
                    log.debug("Idle PG slot '{}' of project {} left at {}: captured flush LSN"
                            + " {} is behind the committed position", slotName, projectId,
                            committedLsn, idleFlushLsn);
                    idleFlushLsn = null;
                }
                if (rowsThisCall == 0 && idleFlushLsn != null) {
                    // Same invariant as the commit path: a node that lost the lease mid-
                    // drain must not move the shared slot (or the stored position) — the
                    // takeover node may still need the WAL this would release. A metadata
                    // store failure here must fail the cycle (and keep the source slot
                    // unadvanced), not be swallowed as a best-effort slot-refresh miss:
                    // otherwise the next reconnect can acknowledge past a non-durable LSN.
                    ctx.requireLease();
                    positionStore.advanceLsn(projectId, idleFlushLsn);
                    if (!positionStore.flushDurably(projectId)) {
                        log.warn("PG slot '{}' of project {} not advanced to {}: the local"
                                + " position could not be persisted; will replay from the"
                                + " slot's confirmed position",
                                slotName, projectId, idleFlushLsn);
                        throw new SQLException("the local CDC position could not be persisted"
                                + " before idle advancing replication slot '" + slotName
                                + "' to " + idleFlushLsn);
                    }
                    try {
                        advanceSlot(conn, slotName, idleFlushLsn);
                        committedLsn = idleFlushLsn;
                        lastPositionLsn = idleFlushLsn;
                        stats.recordPositionLsn(idleFlushLsn);
                        log.debug("Idle PG slot '{}' of project {} advanced to {} with no"
                                + " changes", slotName, projectId, idleFlushLsn);
                    } catch (SQLException e) {
                        log.debug("Idle PG slot '{}' of project {} could not advance to {}: {}",
                                slotName, projectId, idleFlushLsn, e.getMessage());
                    }
                }
                if (total >= cycleBudget || rowsThisCall < batchSize) {
                    break; // cycle budget spent at a tx boundary, or slot empty
                }
            }
            } finally {
                activeStatement = null;
            }
            boolean clean = running && !Thread.currentThread().isInterrupted()
                    && tx.isEmpty();
            // Source commit/rollback only closes the streaming transaction — slot
            // position is unaffected either way (F-11). Rollback on a non-clean exit
            // releases the cursor transaction without having advanced anything.
            if (clean) {
                conn.commit();
            } else {
                conn.rollback();
            }
        } catch (Exception e) {
            try {
                // The failed transaction was never advanced (F-11); rollback only
                // releases the cursor transaction. Next cycle re-peeks the same rows.
                conn.rollback();
            } catch (SQLException | RuntimeException rollbackFailure) {
                log.warn("Rollback of the PG cursor transaction failed for project {}"
                        + " (connection teardown follows anyway): {}",
                        projectId, rollbackFailure.getMessage());
            }
            throw e;
        } finally {
            // A half transaction is re-peeked from the slot: its spilled files have no
            // reader left in this process.
            resetSpiller();
            try {
                conn.setAutoCommit(originalAutoCommit);
            } catch (SQLException | RuntimeException ignored) {
                // connection is being closed by the caller anyway
            }
        }
        if (lastPositionLsn != null) {
            stats.recordPositionLsn(lastPositionLsn);
            return total;
        }
        // No transaction was committed, so nothing moved. Returning the peeked row count
        // would tell run() this was a busy cycle and skip the idle sleep; a transaction the
        // server keeps truncating at max_changes would then be re-peeked at full speed
        // forever. Report 0 so the idle poll paces the retry.
        return 0;
    }

    /** This transaction's spiller; one per buffered transaction, disposed on its boundary. */
    private CdcLobSpiller spiller() {
        return spillers.get(ctx, properties, spillStore());
    }

    private void resetSpiller() {
        spillers.reset();
    }

    /** Flush a group before its shared LOB spiller gets close to the configured cap. */
    private boolean groupSpillPressure() {
        long cap = properties.getLob() == null ? 0L : properties.getLob().getSpillMaxBytes();
        if (cap <= 0) {
            return false;
        }
        return spiller().spilledBytes() >= cap - cap / 4L;
    }

    /** The LOB spill store, or {@code null} when streaming is switched off. */
    private LobSpillStore spillStore() {
        if (!spillStoreResolved) {
            cachedSpillStore = lobSpillStore.get(properties,
                    LazyLobSpillStore.spillSafe(project, ctx));
            spillStoreResolved = true;
        }
        return cachedSpillStore;
    }

    /** Conservative guard for the idle flush: prepared transactions may be skipped. */
    private static boolean hasPreparedTransactions(Connection conn, long projectId) {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT 1 FROM pg_prepared_xacts LIMIT 1")) {
            return rs.next();
        } catch (SQLException e) {
            // Cannot tell: do not advance an idle slot, which is the safe side. A failed
            // statement also aborts the source transaction; clear it before the cycle ends.
            rollbackProbe(conn, projectId);
            return true;
        } catch (RuntimeException e) {
            return true;
        }
    }

    /** Clears an aborted best-effort probe transaction without masking the original error. */
    private static void rollbackProbe(Connection conn, long projectId) {
        try {
            conn.rollback();
        } catch (SQLException | RuntimeException rollbackFailure) {
            log.debug("Could not roll back the PG source transaction after a failed idle"
                    + " probe for project {}: {}", projectId, rollbackFailure.getMessage());
        }
    }

    /**
     * If the source slot's {@code confirmed_flush_lsn} is behind the position Jync has
     * already recorded for this project (the baseline anchor or last committed target
     * position), advance the slot to it. This normally happens after a baseline rebuild
     * kept an old slot: without alignment the consumer replays every old WAL segment,
     * which is already covered by the fresh snapshot/target commit, and the monotonic
     * position guard rejects each one. Unknown/unsupported slot views (older kernels
     * without confirmed_flush_lsn): readConfirmedFlushLsn returns null and leaves the slot
     * alone — openGauss can still align when its slot view exposes the column as text.
     */
    private void alignSlotToRecordedPosition(Connection conn, String slotName,
                                             String recordedLsn) throws SQLException {
        if (recordedLsn == null || recordedLsn.isBlank() || dialect == null) {
            return;
        }
        String slotLsn = readConfirmedFlushLsn(conn, slotName);
        if (slotLsn == null || slotLsn.isBlank() || slotLsn.equals(recordedLsn)) {
            return;
        }
        int cmp = CdcPositionStore.compareLsn(slotLsn, recordedLsn);
        if (cmp >= 0) {
            // cmp == 0 with different text is an unparseable/foreign format: leave alone.
            return;
        }
        String distance = CdcPositionStore.lsnDistanceLabel(slotLsn, recordedLsn);
        advanceSlot(conn, slotName, recordedLsn);
        log.warn("PG 复制槽位点落后于已记录位点（项目 {}，槽 {}）：源库槽 confirmed_flush 位点 {}"
                        + "落后于目标已记录位点 {}{}，已自动把槽推进到记录位点，跳过已由基线/目标覆盖的"
                        + "旧 WAL（常见原因：重建基线时保留了旧复制槽）。",
                project.getId(), slotName, slotLsn, recordedLsn,
                distance == null ? "" : "（相差约 " + distance + "）");
    }

    /** Read the slot's {@code confirmed_flush_lsn}, or null when absent/unsupported. */
    static String readConfirmedFlushLsn(Connection conn, String slotName) {
        String quotedSlot = slotName.replace("'", "''");
        String sql = "SELECT %s::text FROM pg_replication_slots"
                + " WHERE slot_name = '" + quotedSlot + "'"
                + " AND database = current_database()";
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(String.format(sql, "confirmed_flush_lsn"))) {
            return rs.next() ? rs.getString(1) : null;
        } catch (SQLException first) {
            // GaussDB / pre-10 slot views name the column confirmed_flush.
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(String.format(sql, "confirmed_flush"))) {
                return rs.next() ? rs.getString(1) : null;
            } catch (SQLException | RuntimeException second) {
                log.debug("Could not read confirmed flush position of slot '{}' ({}); leaving"
                        + " the slot as is", slotName, first.getMessage());
                return null;
            }
        } catch (RuntimeException e) {
            log.debug("Could not read confirmed flush position of slot '{}' ({}); leaving the"
                    + " slot as is", slotName, e.getMessage());
            return null;
        }
    }

    /**
     * F-11: confirm one applied transaction on the source slot. Called ONLY after the
     * target commit and the local position advance succeeded — pg_replication_slot_advance
     * takes effect immediately and is not rolled back with the enclosing transaction
     * (docker 实证), so calling it earlier would silently drop events.
     *
     * <p>Runs on the same connection that is streaming the peek: it uses its own
     * PreparedStatement/ResultSet, which PG JDBC supports alongside the open cursor.
     */
    private void advanceSlot(Connection conn, String slotName, String commitLsn)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(dialect.advanceSlotSql())) {
            ps.setString(1, slotName);
            ps.setString(2, commitLsn);
            try (ResultSet rs = ps.executeQuery()) {
                // The result row reports the end LSN the slot actually reached. No row means
                // the slot did NOT move: continuing would re-peek the same transaction every
                // cycle while the local position advanced, with nothing on the panel to show
                // it. Fail the cycle so it retries (at-least-once, idempotent upserts) and
                // the error becomes visible — probe ⑤ refuses such a server up front, so
                // this is the runtime backstop.
                if (!rs.next()) {
                    throw new SQLException("pg_replication_slot_advance returned no row for"
                            + " slot '" + slotName + "' at " + commitLsn
                            + " — the slot did not advance");
                }
                String actual = rs.getString(1);
                if (actual == null || actual.isBlank()
                        || CdcPositionStore.compareLsn(actual, commitLsn) < 0) {
                    // The API may cap advancement below the requested LSN. Continuing after
                    // recording commitLsn locally would put the durable position ahead of
                    // confirmed_flush_lsn; fail the cycle and replay from the real position.
                    throw new SQLException("pg_replication_slot_advance for slot '" + slotName
                            + "' only reached " + actual + " instead of " + commitLsn
                            + " — refusing to advance the local position past the slot");
                }
            }
        }
    }

    /**
     * Adds source tables created after auto-sync was enabled: the config gains them and each
     * one gets a per-table baseline at the current LSN, without touching the stream's
     * position. PG test_decoding already emits rows for every table in the database, so no
     * engine-side enablement step is needed; pgoutput/syslogical_output refresh their
     * publication on the next cycle. Called between polling cycles and at safe transaction
     * boundaries inside the streaming loop; a failure leaves existing tables streaming and
     * is retried on the next scan.
     */
    private boolean reconcileAutoSync(long projectId) {
        // Runs on the same tick but is throttled inside the service and gated on the
        // auto-add switch, so it costs nothing when the feature is off.
        try {
            baselineService.recheckMissingColumns(ctx);
        } catch (RuntimeException e) {
            log.debug("Project {}: idle column re-check failed: {}", projectId, e.toString());
        }

        if (!ctx.getConfig().isAutoSyncNewTables()) {
            return false;
        }
        long now = System.currentTimeMillis();
        if (now - lastAutoSyncCheckMs < 60_000L) {
            return false;
        }
        lastAutoSyncCheckMs = now;
        try {
            boolean added = baselineService.reconcileAutoSync(ctx);
            if (added) {
                // A newly selected partitioned table may have existing leaf partitions.
                partitionMapLoaded = false;
            }
            return added;
        } catch (Exception e) {
            log.warn("Project {}: auto-sync reconciliation failed; existing tables keep"
                    + " streaming and the new ones are retried on a later scan: {}",
                    projectId, e.toString());
            stats.setLastError("auto-sync: " + CdcFailureClassifier.describe(e));
            return false;
        }
    }

    /** Cheap candidate check; the full auto-sync baseline runs between stream cycles. */
    private boolean hasAutoSyncCandidate(long projectId) {
        if (!ctx.getConfig().isAutoSyncNewTables()) {
            return false;
        }
        try {
            return baselineService.hasNewAutoSyncTables(ctx);
        } catch (RuntimeException e) {
            log.debug("Project {}: auto-sync candidate check failed: {}",
                    projectId, e.toString());
            return false;
        }
    }

    /** Standby feedback cadence while streaming; the slot follows the applied/flushed LSN. */
    private static final int STREAM_STATUS_INTERVAL_SECONDS = 10;

    /** Project override when set, otherwise the deployment default. */
    private boolean groupCommitEnabled() {
        Boolean project = ctx == null || ctx.getConfig() == null
                ? null : ctx.getConfig().getPgGroupCommit();
        return project != null ? project : properties.getCdc().getPg().isGroupCommit();
    }

    /**
     * pgoutput protocol v1 text output does not reliably emit Type ('Y') messages for
     * extension types, so resolve PostGIS geometry/geography OIDs from the catalog once and
     * let the tuple parser decode their hex EWKB values to bytes as test_decoding does.
     */
    private void loadPgGeometryTypeOids(Connection conn) {
        if (pgGeometryTypesLoaded || conn == null) {
            return;
        }
        long now = System.currentTimeMillis();
        if (now - lastPgGeometryTypeAttemptMs < 60_000L) {
            return;
        }
        lastPgGeometryTypeAttemptMs = now;
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT oid, typname FROM pg_catalog.pg_type"
                        + " WHERE typname IN ('geometry','geography')");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                pgOutputParser.registerUserTypeName(rs.getInt(1), rs.getString(2));
            }
            pgGeometryTypesLoaded = true;
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not resolve PostGIS type OIDs for pgoutput: {}", e.toString());
        }
    }

    /**
     * Resolves the SOURCE database encoding once. pgoutput carries data fields in the
     * database encoding (logical decoding does not convert them); decoding those bytes as
     * UTF-8 corrupts every non-ASCII value on an EUC_CN/GBK/LATIN1 database. The text
     * transport is unaffected because pgjdbc converts it to client_encoding.
     */
    private void ensurePgEncoding(Connection conn) {
        if (pgEncodingResolved) {
            return;
        }
        try (java.sql.Statement st = conn.createStatement();
             java.sql.ResultSet rs = st.executeQuery(
                     "SELECT pg_encoding_to_char(encoding) FROM pg_database"
                             + " WHERE datname = current_database()")) {
            if (rs.next()) {
                pgOutputParser.setCharset(pgCharset(rs.getString(1)));
            }
            // Only a completed query resolves the encoding; a transient failure retries on
            // the next connection instead of freezing a non-UTF8 database on UTF-8 forever.
            pgEncodingResolved = true;
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not read the PostgreSQL server encoding ({}); will retry on the"
                    + " next connection", e.toString());
        }
    }

    static java.nio.charset.Charset pgCharset(String encoding) {
        if (encoding == null || encoding.isBlank()) {
            return java.nio.charset.StandardCharsets.UTF_8;
        }
        String name = encoding.trim().toUpperCase(java.util.Locale.ROOT);
        switch (name) {
            case "UTF8":
            case "UNICODE":
                return java.nio.charset.StandardCharsets.UTF_8;
            case "SQL_ASCII":
                return java.nio.charset.StandardCharsets.ISO_8859_1;
            case "SHIFT_JIS":
            case "SJIS":
                return java.nio.charset.Charset.forName("Shift_JIS");
            case "EUC_JP":
                return java.nio.charset.Charset.forName("EUC-JP");
            case "EUC_KR":
                return java.nio.charset.Charset.forName("EUC-KR");
            case "EUC_CN":
                return java.nio.charset.Charset.forName("GB2312");
            case "EUC_TW":
                return java.nio.charset.Charset.forName("x-EUC-TW");
            case "GBK":
                return java.nio.charset.Charset.forName("GBK");
            case "GB18030":
                return java.nio.charset.Charset.forName("GB18030");
            case "BIG5":
                return java.nio.charset.Charset.forName("Big5");
            case "UHC":
                return java.nio.charset.Charset.forName("x-windows-949");
            case "JOHAB":
                return java.nio.charset.Charset.forName("x-Johab");
            case "WIN866":
                return java.nio.charset.Charset.forName("IBM866");
            case "WIN874":
                return java.nio.charset.Charset.forName("x-windows-874");
            case "WIN1250":
                return java.nio.charset.Charset.forName("windows-1250");
            case "WIN1251":
                return java.nio.charset.Charset.forName("windows-1251");
            case "WIN1252":
                return java.nio.charset.Charset.forName("windows-1252");
            case "WIN1253":
                return java.nio.charset.Charset.forName("windows-1253");
            case "WIN1254":
                return java.nio.charset.Charset.forName("windows-1254");
            case "WIN1255":
                return java.nio.charset.Charset.forName("windows-1255");
            case "WIN1256":
                return java.nio.charset.Charset.forName("windows-1256");
            case "WIN1257":
                return java.nio.charset.Charset.forName("windows-1257");
            case "WIN1258":
                return java.nio.charset.Charset.forName("windows-1258");
            case "KOI8R":
                return java.nio.charset.Charset.forName("KOI8-R");
            case "KOI8U":
                return java.nio.charset.Charset.forName("KOI8-U");
            case "ISO_8859_5":
                return java.nio.charset.Charset.forName("ISO-8859-5");
            case "ISO_8859_6":
                return java.nio.charset.Charset.forName("ISO-8859-6");
            case "ISO_8859_7":
                return java.nio.charset.Charset.forName("ISO-8859-7");
            case "ISO_8859_8":
                return java.nio.charset.Charset.forName("ISO-8859-8");
            case "LATIN1":
                return java.nio.charset.Charset.forName("ISO-8859-1");
            case "LATIN2":
                return java.nio.charset.Charset.forName("ISO-8859-2");
            case "LATIN3":
                return java.nio.charset.Charset.forName("ISO-8859-3");
            case "LATIN4":
                return java.nio.charset.Charset.forName("ISO-8859-4");
            case "LATIN5":
                return java.nio.charset.Charset.forName("ISO-8859-9");
            case "LATIN6":
                return java.nio.charset.Charset.forName("ISO-8859-10");
            case "LATIN7":
                return java.nio.charset.Charset.forName("ISO-8859-13");
            case "LATIN8":
                return java.nio.charset.Charset.forName("ISO-8859-14");
            case "LATIN9":
                return java.nio.charset.Charset.forName("ISO-8859-15");
            case "LATIN10":
                return java.nio.charset.Charset.forName("ISO-8859-16");
            default:
                try {
                    return java.nio.charset.Charset.forName(name.replace('_', '-'));
                } catch (RuntimeException e) {
                    log.warn("Unknown PostgreSQL server encoding '{}'; pgoutput text is"
                            + " decoded as UTF-8", encoding);
                    return java.nio.charset.StandardCharsets.UTF_8;
                }
        }
    }

    /**
     * Streaming counterpart of the polling idle flush. With pgjdbc automatic flush disabled
     * the stream only acknowledges commit messages, so an idle source would never advance
     * confirmed_flush_lsn and the slot would pin WAL across reconnects. After an idle
     * streaming cycle the stream is closed (slot inactive); capture the durable flush LSN,
     * prove a peek returns no changes, refuse when prepared transactions exist, then
     * persist the position and advance the slot exactly like the polling path.
     */
    private long lastIdleFlushAfterStreamNs;

    private void idleFlushAfterStream(long projectId, String slotName) {
        long idleMs = properties.getCdc().getPg().getIdleFlushMs();
        long now = System.nanoTime();
        if (idleMs <= 0 || dialect == null || !dialect.canIdleFlush() || !running
                || publishedSignature == null
                || (lastIdleFlushAfterStreamNs != 0L
                    && now - lastIdleFlushAfterStreamNs < idleMs * 1_000_000L)) {
            // A null publication signature means the hierarchy changed (or the publication
            // is not yet rebuilt). Advancing the slot before refreshPublicationIfNeeded can
            // acknowledge past changes to a partition the old publication did not publish.
            return;
        }
        lastIdleFlushAfterStreamNs = now;
        try (Connection conn = openIdleFlushConnection()) {
            String flushLsn = dialect.currentFlushLsn(conn);
            if (flushLsn == null) {
                return;
            }
            if (committedLsn != null
                    && CdcPositionStore.compareLsn(flushLsn, committedLsn) < 0) {
                log.debug("Idle PG stream slot '{}' of project {} left at {}: captured flush"
                        + " LSN {} is behind the committed position", slotName, projectId,
                        committedLsn, flushLsn);
                return;
            }
            if (!slotPeekEmpty(conn, slotName)) {
                return;
            }
            if (hasPreparedTransactions(conn, projectId)) {
                return;
            }
            ctx.requireLease();
            positionStore.advanceLsn(projectId, flushLsn);
            if (!positionStore.flushDurably(projectId)) {
                throw new SQLException("the local CDC position could not be persisted for"
                        + " streaming idle slot advance");
            }
            advanceSlot(conn, slotName, flushLsn);
            committedLsn = flushLsn;
            stats.recordPositionLsn(flushLsn);
            log.debug("Idle PG stream slot '{}' of project {} advanced to {} with no changes",
                    slotName, projectId, flushLsn);
        } catch (LockLostException e) {
            throw e;
        } catch (Exception e) {
            log.debug("Idle PG stream slot '{}' of project {} could not advance: {}",
                    slotName, projectId, e.getMessage());
        }
    }

    /** True when a one-row non-consuming peek of the slot returns no changes. */
    private boolean slotPeekEmpty(Connection conn, String slotName) throws SQLException {
        String inner = binaryOutput ? dialect.binaryPeekSql() : dialect.peekChangesSql();
        String sql = "SELECT 1 FROM (" + inner + ") _jync_peek LIMIT 1";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, slotName);
            ps.setLong(2, 1L);
            if (binaryOutput) {
                ps.setString(3, publicationOptionName(publicationName));
            }
            try (ResultSet rs = ps.executeQuery()) {
                return !rs.next();
            }
        }
    }

    /**
     * One streaming cycle: PostgreSQL pushes decoded WAL through START_REPLICATION instead of
     * the poll loop asking the slot for it. The cycle is bounded (idle timeout, message
     * budget, wall clock) so the outer lease/backoff/repair loop keeps its structure. The
     * slot is acknowledged with standby feedback only after the target commit; a buffer cut
     * inside a source transaction is discarded and replays from confirmed_flush.
     */
    int drainStreaming(String slotName) throws Exception {
        long projectId = project.getId();
        boolean groupCommit = groupCommitEnabled();
        int batchSize = (int) Math.max(1L, Math.min(Integer.MAX_VALUE,
                properties.getCdc().getPg().getBatchSize()));
        // max-rows-per-cycle bounds one polling peek cycle. A streaming cycle stays on its
        // long-lived replication connection until the wall-clock/idle backstop below:
        // cutting it after a fixed message count reconnects a busy stream every few
        // seconds (new connection + START_REPLICATION), which is pure overhead.
        // Idle bound for a stream is its own setting, not the polling idle-flush cadence:
        // a large transaction is decoded by the server before its first protocol message
        // arrives, so closing after 30s of silence would reconnect in a loop and never
        // deliver it. 0 falls back to 30s as a safe lower bound.
        long streamingIdleMs = properties.getCdc().getPg().getStreamingIdleMs();
        if (streamingIdleMs <= 0) {
            streamingIdleMs = 30_000L;
        }
        long idleNanos = Math.max(10, streamingIdleMs) * 1_000_000L;
        // Never let a source transaction stall a connection forever: a half-open socket or
        // a server that stops sending after BEGIN otherwise renews the lease and spins at
        // 50 ms forever, never reconnecting or running maintenance.
        long transactionStallNanos = Math.max(300_000_000_000L, idleNanos * 10L);
        // Periodic maintenance (auto-add columns / auto-sync new tables) now runs inside
        // the streaming loop, so a busy stream no longer needs a one-minute reconnect;
        // keep a generous cap only as a backstop.
        long cycleNanos = Math.max(60_000_000_000L, idleNanos * 2);
        long renewEveryNanos = 5_000_000_000L;
        long maintenanceEveryNanos = 15_000_000_000L;
        int total = 0;
        long protocolMessages = 0;
        long messagesSinceFlush = 0;
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.trackBefore(includeBefore);
        CdcTransactionBudget budget = CdcBudgetEscalation.budgetFor(projectId, properties);
        tx.trackBudget(budget);
        boolean insideTransaction = false;
        String pendingLsn = null;
        int rowsSinceFlush = 0;
        long started = System.nanoTime();
        long lastMaintenanceNs = started;
        long lastData = started;
        long lastRenew = started;
        // Adaptive poll wait for readPending(): 5 ms right after activity so a quiet burst
        // is picked up promptly, doubling to the idle 50 ms to keep wakeups low.
        long idleWaitMs = 5L;
        Connection replication = null;
        PgReplicationBridge.Stream stream = null;
        try {
            replication = dataSourceManager.openReplicationConnection(ctx.getSourceConfig());
            stream = PgReplicationBridge.open(replication, slotName, publicationName,
                    STREAM_STATUS_INTERVAL_SECONDS);
            activeStream = stream;
            while (running && !Thread.currentThread().isInterrupted()) {
                long now = System.nanoTime();
                if (now - lastRenew >= renewEveryNanos) {
                    lastRenew = now;
                    if (!lock.renew()) {
                        throw new LockLostException("PG consumer for project " + projectId
                                + " lost its lease during streaming");
                    }
                }
                // Column auto-add and auto-sync new-table discovery must not wait for the
                // stream to go idle/close: run them on the consumer thread at a safe
                // transaction boundary while the stream stays open. A newly loaded table
                // changes the publication, so leave this cycle to refresh it and reconnect.
                if (!insideTransaction && now - lastMaintenanceNs >= maintenanceEveryNanos) {
                    lastMaintenanceNs = now;
                    // A partition attached while the stream is open otherwise arrives under
                    // an unknown leaf name and is dropped until restart; refresh on the same
                    // maintenance tick (internally throttled). When the hierarchy changed,
                    // close the stream at this transaction boundary so the outer cycle
                    // refreshes an expanded publication with the new leaf partitions.
                    int partitionVersionBefore = partitionMapVersion;
                    refreshPartitionMapIfDue(null);
                    if (partitionMapVersion != partitionVersionBefore) {
                        // Do not flush/acknowledge here: the old publication may have
                        // filtered changes of a newly attached leaf. Discard the pending
                        // group and reconnect after the outer cycle refreshes the publication.
                        pendingLsn = null;
                        rowsSinceFlush = 0;
                        messagesSinceFlush = 0;
                        break;
                    }
                    if (targetRepair != null) {
                        CdcTargetTableMissingException missingTarget =
                                targetRepair.detectMissingTargetIfDue(ctx);
                        if (missingTarget != null) {
                            throw missingTarget;
                        }
                    }
                    // Streaming uses its own replication connection; do not block the stream
                    // waiting for a seat in a saturated source pool from maintenance probes.
                    DatabaseConfig sourceCfg = ctx.getSourceConfig();
                    boolean sourcePoolBusy = sourceCfg != null && dataSourceManager != null
                            && dataSourceManager.isPoolSaturated(sourceCfg);
                    if (!sourcePoolBusy) {
                        try {
                            baselineService.recheckMissingColumns(ctx);
                        } catch (RuntimeException e) {
                            log.debug("Project {}: idle column re-check failed: {}",
                                    projectId, e.toString());
                        }
                        try {
                            // The outer cycle samples WAL once before opening the stream;
                            // a long-lived busy stream keeps that gauge fresh on the same
                            // maintenance cadence. Check the 30s gate before borrowing a
                            // connection so the 15s maintenance tick borrows only when due.
                            if (dialect != null && dialect.canMeasureRetainedWal()
                                    && System.nanoTime() - lastWalSampleNs
                                            >= WAL_SAMPLE_INTERVAL_NS) {
                                Connection meta = openMetadataConnection();
                                if (meta != null) {
                                    try {
                                        sampleRetainedWal(meta, slotName, dialect, true);
                                    } finally {
                                        closeQuietly(meta);
                                    }
                                }
                            }
                        } catch (SQLException | RuntimeException e) {
                            log.debug("Project {}: streaming WAL sample failed: {}",
                                    projectId, e.toString());
                        }
                    }
                    long nowMs = System.currentTimeMillis();
                    if (!sourcePoolBusy && nowMs - lastAutoSyncCandidateCheckMs >= 60_000L) {
                        lastAutoSyncCandidateCheckMs = nowMs;
                        if (hasAutoSyncCandidate(projectId)) {
                            // A new table was detected. Close the stream at this transaction
                            // boundary and let the outer cycle run the heavy baseline between
                            // connections: loading while the walsender waits can exceed
                            // wal_sender_timeout and kill the replication connection. The
                            // outer cycle also refreshes the publication for the new table.
                            lastAutoSyncCheckMs = 0L;   // outer reconcile must not skip its turn
                            if (pendingLsn != null) {
                                flushStreamingBatch(stream, projectId, pendingLsn, tx, budget);
                                pendingLsn = null;
                                rowsSinceFlush = 0;
                                messagesSinceFlush = 0;
                            }
                            break;
                        }
                    }
                }
                // Never stop mid-transaction: the stream has no resume point inside a
                // transaction, so cutting at the time cap would discard it and replay the
                // same prefix forever. Finish the transaction; the buffer budget still
                // guards memory and lease renewal keeps running inside the loop.
                // protocolMessages > 0 gate: a stream that has not received any message yet
                // may be waiting for the server to finish decoding a huge transaction at
                // commit; only the (much longer, configurable) idle timeout may end it.
                if (!insideTransaction && protocolMessages > 0
                        && now - started >= cycleNanos) {
                    break;
                }
                java.nio.ByteBuffer message;
                try {
                    message = stream.readPendingBuffer();
                } catch (SQLException e) {
                    if (!running) {
                        break;             // requestStop closed the stream under us
                    }
                    throw e;
                }
                now = System.nanoTime();
                if (message == null && pendingLsn != null && !insideTransaction && groupCommit) {
                    long lingerMs = properties.getCdc().getPg()
                            .getStreamingGroupCommitLingerMs();
                    if (lingerMs > 0) {
                        // Opt-in: wait a bounded window for another transaction instead of
                        // flushing the whole pending group immediately.
                        message = readDuringLinger(stream, Math.min(lingerMs, 60_000L));
                    }
                }
                if (message == null) {
                    if (running && pendingLsn != null && !insideTransaction) {
                        flushStreamingBatch(stream, projectId, pendingLsn, tx, budget);
                        pendingLsn = null;
                        rowsSinceFlush = 0;
                        messagesSinceFlush = 0;
                    }
                    now = System.nanoTime();
                    if (insideTransaction && now - lastData >= transactionStallNanos) {
                        throw new SQLException("PG replication stream stalled inside a source"
                                + " transaction for " + (now - lastData) / 1_000_000_000L
                                + "s; reconnecting from the last confirmed LSN");
                    }
                    // Never cut a transaction that is already buffered: there is no resume
                    // point inside it, so breaking here discards and replays the same prefix
                    // forever on a slowly-delivered large transaction.
                    if (!insideTransaction && now - lastData >= idleNanos) {
                        break;
                    }
                    try {
                        // Idle wait ramps 5 → 10 → 20 → 40 → 50 ms: active streams stay
                        // responsive while a long idle window settles at 50 ms (a fifth of
                        // the old 10 ms wakeup rate) without paying 50 ms on every burst.
                        Thread.sleep(idleWaitMs);
                        idleWaitMs = Math.min(50L, idleWaitMs * 2L);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                    continue;
                }
                now = System.nanoTime();
                idleWaitMs = 5L;
                lastData = now;
                protocolMessages++;
                messagesSinceFlush++;
                PgTestDecodingParser.SlotLine line = pgOutputParser.parse(message);
                if (line == null) {
                    continue;
                }
                if (line.txStart) {
                    insideTransaction = true;
                    if (!groupCommit || tx.isEmpty()) {
                        budget.reset();
                    }
                    if (!groupCommit) {
                        tx.clear();
                        resetSpiller();
                    }
                    continue;
                }
                if (line.txEnd) {
                    insideTransaction = false;
                    String commitLsn = stream.lastReceiveLsn();
                    if (commitLsn == null) {
                        throw new SQLException("Logical replication stream reported no receive"
                                + " LSN at a COMMIT; refusing to advance the position");
                    }
                    pendingLsn = commitLsn;
                    if (line.commitMillis != null) {
                        stats.touchEvent(line.commitMillis);
                    } else {
                        stats.touchActivity();
                    }
                    long rowBound = Math.max(1L, batchSize);
                    if (!groupCommit || rowsSinceFlush >= rowBound
                            // A continuous stream of empty/untracked transactions never
                            // reaches the row bound; cap its frames too so the pending LSN
                            // and slot acknowledgement still flush within a bounded time.
                            // 4 frames per row leaves normal B/I.../C traffic on the row bound.
                            || messagesSinceFlush >= rowBound * 4L
                            || groupSpillPressure()) {
                        flushStreamingBatch(stream, projectId, pendingLsn, tx, budget);
                        pendingLsn = null;
                        rowsSinceFlush = 0;
                        messagesSinceFlush = 0;
                    }
                    continue;
                }
                // Batch size is a row bound: BEGIN/COMMIT/RELATION frames must not consume
                // it, or a stream of one-row transactions flushes its target every ~1/3
                // of batch-size rows (one commit + durable position write per group).
                if (line.change != null) {
                    total++;
                    rowsSinceFlush++;
                }
                handleChange(line.change, "(pgoutput stream)", tx, budget);
            }
            // A clean exit at a transaction boundary commits what is buffered; a stop or an
            // exception leaves it uncommitted (the slot was not acknowledged, so it replays).
            if (running && !Thread.currentThread().isInterrupted()
                    && pendingLsn != null && !insideTransaction) {
                flushStreamingBatch(stream, projectId, pendingLsn, tx, budget);
            }
        } finally {
            activeStream = null;
            if (stream != null) {
                stream.close();
            }
            closeQuietly(replication);
            resetSpiller();
        }
        return total;
    }

    /**
     * Bounded poll used by the opt-in streaming group-commit linger window. Checks the
     * driver once before sleeping so an already-buffered message is returned without delay,
     * then polls at ~1 ms granularity; running/interrupt checks keep stop responsive.
     */
    private java.nio.ByteBuffer readDuringLinger(PgReplicationBridge.Stream stream,
                                                 long lingerMs) throws SQLException {
        long deadline = System.nanoTime() + lingerMs * 1_000_000L;
        while (running && !Thread.currentThread().isInterrupted()) {
            java.nio.ByteBuffer next;
            try {
                next = stream.readPendingBuffer();
            } catch (SQLException e) {
                if (!running) {
                    return null;
                }
                throw e;
            }
            if (next != null) {
                return next;
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0L) {
                return null;
            }
            try {
                Thread.sleep(1L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            }
        }
        return null;
    }

    /**
     * Flushes one streaming group: target commit first, then local position, then the standby
     * feedback that lets the slot's confirmed_flush advance. An empty group still moves the
     * local position, matching the polling transport.
     */
    private void flushStreamingBatch(PgReplicationBridge.Stream stream, long projectId,
                                     String lsn, CdcTransactionBuffer tx,
                                     CdcTransactionBudget budget) throws Exception {
        if (!tx.isEmpty()) {
            try {
                flushTransaction(projectId, lsn, tx);
            } catch (Exception e) {
                if (!(e instanceof LockLostException)) {
                    applyFailedThisCycle = true; // 写目标端失败才计入熔断
                }
                throw e;
            }
        } else {
            // An empty streaming batch still advances the local position and feeds the slot
            // acknowledgement; both must be gated by ownership so a stale node cannot move
            // confirmed_flush past changes a takeover node has not applied.
            noteEmptyCommit(projectId, lsn);
        }
        if (running) {
            if (positionStore.flushDurably(projectId)) {
                // A stop may have closed the stream under us; the target commit and the
                // local position above are already durable, and the missing feedback only
                // means the next start replays from the older confirmed_flush (idempotent).
                stream.applied(lsn);
                // pgjdbc sends standby feedback on its status interval and does NOT send one
                // on close. Each streaming cycle closes its connection, so without forcing a
                // status update here a short cycle leaves confirmed_flush at the old LSN and
                // the next connection replays the same batch forever.
                stream.forceStatus();
            } else {
                // Keep confirmed_flush behind the durable local position; surface a failed
                // cycle so the consumer backs off and replays once the store recovers instead
                // of clearing the buffer and claiming a healthy zero-delay cycle.
                log.warn("PG streaming batch of project {} at {} not acknowledged: the local"
                        + " position could not be persisted", projectId, lsn);
                throw new SQLException("the local CDC position could not be persisted for"
                        + " streaming batch at " + lsn);
            }
        }
        if (CdcBudgetEscalation.installed() != null) {
            // A batch landed: the retry allowance refills; the raised limit itself stays.
            CdcBudgetEscalation.installed().committed(projectId);
        }
        tx.clear();
        budget.reset();
        resetSpiller();
    }

    /**
     * Moves the local position for a committed transaction that carried no tracked rows.
     * Mirrors flushTransaction's anchor bookkeeping so committedLsn and the status panel
     * do not stay stuck at an older transaction when the source only emits empty/untracked
     * transactions.
     */
    private void noteEmptyCommit(long projectId, String commitLsn) {
        verifyPartitionHierarchyBeforeAck();
        ctx.requireLease();
        positionStore.advanceLsn(projectId, commitLsn);
        committedLsn = commitLsn;
        stats.recordPositionLsn(commitLsn);
    }

    private void flushTransaction(long projectId, String commitLsn, CdcTransactionBuffer tx)
            throws Exception {
        verifyPartitionHierarchyBeforeAck();
        try (CdcTargetTransaction target = targetTransactions.open(project, ctx)) {
            for (Map.Entry<CdcTableBinding, Boolean> e : tx.truncates().entrySet()) {
                target.applyTruncate(e.getKey(), Boolean.TRUE.equals(e.getValue()));
            }
            for (Map.Entry<CdcTableBinding, List<Map<String, Object>>> e
                    : tx.fullUpserts().entrySet()) {
                CdcBeforeImages.apply(target, tx, e.getKey(), e.getValue());
            }
            for (Map.Entry<CdcTableBinding, List<Map<String, Object>>> e
                    : tx.partialUpserts().entrySet()) {
                int missed = target.applyPartialUpdates(e.getKey(), e.getValue());
                if (missed > 0) {
                    recordMissedPartialUpdates(e.getKey(), missed);
                }
            }
            for (Map.Entry<CdcTableBinding, List<Map<String, Object>>> e
                    : tx.deletes().entrySet()) {
                target.applyDeletes(e.getKey(), e.getValue());
            }
            // Fan-out only: the LSN every target worker must record on its own commit.
            target.notePosition(com.qqmu.jync.service.fanout.FanoutRuntime.TOKEN_LSN
                    + commitLsn);
            target.commit();
        }
        ctx.requireLease();
        positionStore.advanceLsn(projectId, commitLsn);
        // Record the anchor only AFTER the target commit and the lease re-check: from this
        // point the slot must keep existing, so the next cycle's ensureSlot treats a missing
        // slot as an unrecoverable gap instead of quietly creating one at "now".
        committedLsn = commitLsn;
        stats.recordPositionLsn(commitLsn);
        parseFailures.set(0);
        lastParseFailureReason = null;
        lastParseFailureSample = null;
        // F-10:一个事务完整落库即证明毒事务已消失(DBA 补了列/目标恢复),连续失败
        // 计数必须清零 —— 否则偶发几次抖动后长期健康运行也会被老账 park。
        applyFailures.set(0);
        if (targetRepair != null) {
            // A committed transaction proves the target is healthy again, so a later
            // deletion gets the full repair budget instead of the exhausted one.
            targetRepair.resetAttempts(projectId);
        }
    }

    /**
     * Small bounded membership/ canonical-name caches. Transactions interleave rows of
     * several tables, so the old one-entry cache missed on every row and re-split the
     * qualified name plus re-scanned includesTable. Cleared whenever the selection shape or
     * partition map changes.
     */
    private static final int TABLE_MATCH_CACHE_MAX = 512;
    private final Map<String, Boolean> matchCache =
            new LinkedHashMap<>(64, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                    return size() > TABLE_MATCH_CACHE_MAX;
                }
            };
    private final Map<String, String> canonicalCache =
            new LinkedHashMap<>(64, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, String> eldest) {
                    return size() > TABLE_MATCH_CACHE_MAX;
                }
            };
    private int cachedMatchSelectionSize = -1;
    private boolean cachedMatchExplicit;
    private int cachedMatchPartitionVersion = -1;

    /**
     * Child/leaf partition display name (schema.table) -> top-level partitioned parent display
     * name. Loaded from pg_inherits and refreshed periodically so partitions attached while
     * the consumer runs are picked up without a restart; lets test_decoding/syslogical_output
     * rows arriving under a leaf partition name be matched and applied through the selected
     * parent.
     */
    private Map<String, String> partitionParents = Map.of();
    /** Unknown-table names already checked against the current partition-map version. */
    private final Map<String, Integer> unknownTableCheckedVersion = new ConcurrentHashMap<>();
    private volatile boolean partitionPreAckCheck;
    private volatile int partitionMapVersion;
    private volatile boolean partitionMapLoaded;
    private volatile long lastPartitionRefreshNs;
    /**
     * Dedicated source connection + cached prepared statement for the per-ack partition
     * barrier. Opened only when partitionPreAckCheck is true (Kingbase/PG<13 expanded
     * publications); reusing it avoids a pool borrow and statement parse on every commit.
     * Opened unpooled first so it never holds a Hikari seat away from the data path.
     */
    private Connection partitionCheckConn;
    private PreparedStatement partitionCheckPs;
    private Connection partitionCheckPsConn;
    private static final long PARTITION_REFRESH_INTERVAL_NS = 60_000_000_000L;
    /** Streaming-side throttle for the auto-sync catalog scan (reconcile itself is 60s). */
    private long lastAutoSyncCandidateCheckMs;

    private void syncTableMatchCaches(com.qqmu.jync.dto.SyncConfig config) {
        int size = config == null || config.getTables() == null ? 0 : config.getTables().size();
        boolean explicit = config != null && config.isObjectSelectionExplicit();
        if (size != cachedMatchSelectionSize || explicit != cachedMatchExplicit
                || partitionMapVersion != cachedMatchPartitionVersion) {
            matchCache.clear();
            canonicalCache.clear();
            cachedMatchSelectionSize = size;
            cachedMatchExplicit = explicit;
            cachedMatchPartitionVersion = partitionMapVersion;
        }
    }

    private boolean matchesProjectTable(String qualified) {
        if (qualified == null) {
            return false;
        }
        com.qqmu.jync.dto.SyncConfig config = ctx.getConfig();
        syncTableMatchCaches(config);
        Boolean cached = matchCache.get(qualified);
        if (cached != null) {
            return cached;
        }
        String[] parts = PgTestDecodingParser.splitQualifiedTable(qualified);
        String schema = parts[0];
        String table = parts[1];
        String expected = ctx.getSourceSchema();
        boolean match = schemaAllowed(schema, expected) && config.includesTable(table);
        if (!match && !partitionParents.isEmpty()) {
            String parent = partitionParents.get(qualified);
            if (parent != null) {
                String[] parentParts = PgTestDecodingParser.splitQualifiedTable(parent);
                match = schemaAllowed(parentParts[0], expected)
                        && config.includesTable(parentParts[1]);
            }
        }
        matchCache.put(qualified, match);
        return match;
    }

    private static boolean schemaAllowed(String schema, String expectedSchema) {
        return !(expectedSchema != null && !expectedSchema.isBlank()
                && schema != null && !schema.equalsIgnoreCase(expectedSchema));
    }

    /** Real connections expose metadata; hand-built test mocks often do not. */
    private static boolean hasCatalogMetadata(Connection conn) {
        try {
            return conn != null && conn.getMetaData() != null;
        } catch (SQLException | RuntimeException e) {
            return false;
        }
    }

    /**
     * Loads the partition hierarchy because a text-decoding row named a table outside the
     * current selection. Returns true when the map changed; a catalog failure propagates so
     * the cycle retries from the same slot instead of skipping the row. Results are cached
     * per partition-map version so unrelated tables do not query the catalog on every row.
     */
    private boolean refreshPartitionMapForUnknownTable(String qualified) throws SQLException {
        Integer checked = unknownTableCheckedVersion.get(qualified);
        if (checked != null && checked == partitionMapVersion) {
            return false;
        }
        Connection meta = partitionCheckConnection();
        if (meta == null || !hasCatalogMetadata(meta)) {
            return false;
        }
        Map<String, String> loaded;
        try {
            loaded = loadPartitionHierarchy(partitionHierarchyStatement(meta));
        } catch (SQLException e) {
            closePartitionCheckSource();
            throw e;
        }
        boolean changed = !loaded.equals(partitionParents);
        if (changed) {
            partitionParents = loaded;
            partitionMapVersion++;
            publishedSignature = null;
            unknownTableCheckedVersion.clear();
        }
        partitionPreAckCheck = computePartitionPreAckCheck(meta, loaded);
        partitionMapLoaded = true;
        lastPartitionRefreshNs = System.nanoTime();
        return changed;
    }

    private void rememberUnknownTable(String qualified) {
        if (unknownTableCheckedVersion.size() >= 4096) {
            unknownTableCheckedVersion.clear();
        }
        unknownTableCheckedVersion.put(qualified, partitionMapVersion);
    }

    /**
     * Maps a leaf partition display name to its selected parent, or returns the input when
     * it is not a partition. Binding lookup then reads the parent's columns and uses the
     * parent's target table mapping (partitions share their parent's column layout).
     */
    private String canonicalTable(String qualified) {
        if (ctx != null && ctx.getConfig() != null) {
            syncTableMatchCaches(ctx.getConfig());
        }
        String cached = canonicalCache.get(qualified);
        if (cached != null) {
            return cached;
        }
        String parent = partitionParents.get(qualified);
        String result = qualified;
        if (parent != null) {
            // A leaf explicitly selected by the operator stays its own table; only rows that
            // match solely through the parent are applied to the parent's binding/target.
            String[] leaf = PgTestDecodingParser.splitQualifiedTable(qualified);
            String expected = ctx == null ? null : ctx.getSourceSchema();
            if (!(schemaAllowed(leaf[0], expected) && ctx != null
                    && ctx.getConfig().includesTable(leaf[1]))) {
                result = parent;
            }
        }
        canonicalCache.put(qualified, result);
        return result;
    }

    /**
     * Loads the partition hierarchy once per run. Supports native PG, KingbaseES and
     * openGauss catalogs (all ship pg_inherits/pg_class/pg_namespace). Failure is diagnostic
     * only: a kernel without those catalogs keeps the previous direct-table behavior.
     */
    void refreshPartitionMap(Connection conn) {
        Map<String, String> loaded;
        try {
            loaded = loadPartitionHierarchy(conn);
        } catch (SQLException | RuntimeException e) {
            // Keep the last known-good hierarchy: a transient catalog failure must not
            // wipe it and silently drop rows arriving under leaf partition names. Retry
            // after the normal interval.
            log.debug("Could not read PG partition hierarchy on source of project {}: {}",
                    project.getId(), e.getMessage());
            partitionMapLoaded = true;
            lastPartitionRefreshNs = System.nanoTime();
            return;
        }
        if (!loaded.equals(partitionParents)) {
            partitionParents = loaded;
            partitionMapVersion++;
            // The publication may have been expanded to leaf partitions on a server that
            // cannot publish a partitioned parent; a newly attached/detached leaf needs the
            // next ensurePublication pass to rebuild the table list.
            publishedSignature = null;
        }
        partitionPreAckCheck = computePartitionPreAckCheck(conn, loaded);
        partitionMapLoaded = true;
        lastPartitionRefreshNs = System.nanoTime();
        if (!partitionPreAckCheck && partitionCheckConn != null) {
            closePartitionCheckSource();
        }
    }

    private Map<String, String> loadPartitionHierarchy(Connection conn) throws SQLException {
        String sourceSchema = ctx == null ? null : ctx.getSourceSchema();
        boolean restrictSchema = sourceSchema != null && !sourceSchema.isBlank();
        try (PreparedStatement ps = conn.prepareStatement(
                partitionHierarchySql(restrictSchema))) {
            if (restrictSchema) {
                ps.setString(1, sourceSchema);
                ps.setString(2, sourceSchema);
            }
            return loadPartitionHierarchy(ps);
        }
    }

    private static String partitionHierarchySql(boolean restrictSchema) {
        String sql = "SELECT cn.nspname, c.relname, pn.nspname, p.relname"
                + " FROM pg_inherits i"
                + " JOIN pg_class c ON c.oid = i.inhrelid"
                + " JOIN pg_namespace cn ON cn.oid = c.relnamespace"
                + " JOIN pg_class p ON p.oid = i.inhparent"
                + " JOIN pg_namespace pn ON pn.oid = p.relnamespace"
                + " WHERE p.relkind = 'p' AND c.relkind IN ('r', 'p')";
        if (restrictSchema) {
            sql += " AND (cn.nspname = ? OR pn.nspname = ?)";
        }
        return sql;
    }

    private static Map<String, String> loadPartitionHierarchy(PreparedStatement ps)
            throws SQLException {
        Map<String, String> direct = new HashMap<>();
        try (ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                String child = PgTestDecodingParser.formatQualified(
                        rs.getString(1), rs.getString(2));
                String parent = PgTestDecodingParser.formatQualified(
                        rs.getString(3), rs.getString(4));
                if (!child.equals(parent)) {
                    direct.put(child, parent);
                }
            }
        }
        Map<String, String> resolved = new HashMap<>();
        for (String child : direct.keySet()) {
            String current = child;
            int depth = 0;
            while (depth++ < 64) {
                String parent = direct.get(current);
                if (parent == null || parent.equals(current)) {
                    break;
                }
                current = parent;
            }
            if (!current.equals(child)) {
                resolved.put(child, current);
            }
        }
        return Map.copyOf(resolved);
    }

    /**
     * Whether a selected partitioned parent is published through an expanded leaf list on
     * this server (KingbaseES / PG < 13). In that case a new leaf attached at runtime is not
     * visible to the current publication until refresh, so acknowledgements must verify the
     * hierarchy first or committed changes to the new leaf could be skipped permanently.
     */
    private boolean computePartitionPreAckCheck(Connection conn, Map<String, String> loaded) {
        if (!binaryOutput || loaded == null || loaded.isEmpty() || ctx == null
                || ctx.getConfig() == null || supportsPublishViaPartitionRoot(conn)
                || (!ctx.getConfig().isObjectSelectionExplicit()
                        && (ctx.getConfig().getTables() == null
                                || ctx.getConfig().getTables().isEmpty()))) {
            // Legacy all-tables publications already cover new leaves dynamically.
            return false;
        }
        String expected = ctx.getSourceSchema();
        for (String parent : new LinkedHashSet<>(loaded.values())) {
            String[] parts = PgTestDecodingParser.splitQualifiedTable(parent);
            if (schemaAllowed(parts[0], expected)
                    && ctx.getConfig().includesTable(parts[1])) {
                return true;
            }
        }
        return false;
    }

    /**
     * Refuses to acknowledge a batch when the source partition hierarchy changed since the
     * publication was built. The caller aborts the cycle without committing/advancing; the
     * next outer cycle refreshes the publication and replays from confirmed_flush, so the
     * new leaf's changes are decoded under the updated publication.
     */
    private void verifyPartitionHierarchyBeforeAck() {
        if (!partitionPreAckCheck) {
            return;
        }
        Connection meta = null;
        try {
            meta = partitionCheckConnection();
            if (meta == null || !hasCatalogMetadata(meta)) {
                closePartitionCheckSource();
                return;
            }
            Map<String, String> loaded = loadPartitionHierarchy(
                    partitionHierarchyStatement(meta));
            if (!loaded.equals(partitionParents)) {
                partitionParents = loaded;
                partitionMapVersion++;
                publishedSignature = null;
                partitionPreAckCheck = computePartitionPreAckCheck(meta, loaded);
                lastPartitionRefreshNs = System.nanoTime();
                if (!partitionPreAckCheck) {
                    closePartitionCheckSource();
                }
                throw new PartitionHierarchyBarrierException(
                        "PG partition hierarchy changed while streaming; refreshing publication");
            }
        } catch (PartitionHierarchyBarrierException e) {
            throw e;
        } catch (SQLException | RuntimeException e) {
            // Metadata verification unavailable: do not stall the stream; the periodic
            // refresh remains the safety net. Drop the dedicated connection so the next
            // attempt reconnects instead of reusing a broken session.
            closePartitionCheckSource();
            log.debug("Could not verify PG partition hierarchy before ack for project {}: {}",
                    project.getId(), e.getMessage());
        }
    }

    private Connection partitionCheckConnection() throws SQLException {
        Connection current = partitionCheckConn;
        if (current != null && !isClosed(current)) {
            return current;
        }
        closePartitionCheckSource();
        Connection opened = null;
        DatabaseConfig source = ctx == null ? null : ctx.getSourceConfig();
        if (source != null && dataSourceManager != null) {
            try {
                opened = dataSourceManager.openFreshConnection(source);
            } catch (SQLException | RuntimeException e) {
                log.debug("Could not open an unpooled partition-check connection for project"
                        + " {}: {}", project.getId(), e.getMessage());
            }
        }
        if (opened == null) {
            opened = openMetadataConnection();
        }
        partitionCheckConn = opened;
        return opened;
    }

    private PreparedStatement partitionHierarchyStatement(Connection conn) throws SQLException {
        if (partitionCheckPs != null && partitionCheckPsConn == conn) {
            try {
                if (!partitionCheckPs.isClosed()) {
                    return partitionCheckPs;
                }
            } catch (SQLException ignored) {
                // Unreadable statement: discard and prepare a fresh one below.
            }
        }
        closePartitionCheckStatement();
        String sourceSchema = ctx == null ? null : ctx.getSourceSchema();
        boolean restrictSchema = sourceSchema != null && !sourceSchema.isBlank();
        PreparedStatement ps = conn.prepareStatement(partitionHierarchySql(restrictSchema));
        try {
            if (restrictSchema) {
                ps.setString(1, sourceSchema);
                ps.setString(2, sourceSchema);
            }
        } catch (SQLException | RuntimeException e) {
            closeQuietly(ps);
            throw e;
        }
        partitionCheckPs = ps;
        partitionCheckPsConn = conn;
        return ps;
    }

    private void closePartitionCheckStatement() {
        PreparedStatement ps = partitionCheckPs;
        partitionCheckPs = null;
        partitionCheckPsConn = null;
        if (ps != null) {
            try {
                ps.close();
            } catch (SQLException | RuntimeException ignored) {
                // Connection teardown follows; closing the statement is best effort.
            }
        }
    }

    private void closePartitionCheckSource() {
        closePartitionCheckStatement();
        Connection current = partitionCheckConn;
        partitionCheckConn = null;
        closeQuietly(current);
    }

    private static final class PartitionHierarchyBarrierException extends RuntimeException {
        PartitionHierarchyBarrierException(String message) {
            super(message);
        }
    }

    /** Periodically reloads the partition hierarchy so live ATTACH PARTITION is noticed. */
    private void refreshPartitionMapIfDue(Connection available) {
        long now = System.nanoTime();
        if (partitionMapLoaded
                && now - lastPartitionRefreshNs < PARTITION_REFRESH_INTERVAL_NS) {
            return;
        }
        if (available != null) {
            if (hasCatalogMetadata(available)) {
                refreshPartitionMap(available);
            } else {
                lastPartitionRefreshNs = now;
            }
            return;
        }
        try (Connection meta = openMetadataConnection()) {
            if (hasCatalogMetadata(meta)) {
                refreshPartitionMap(meta);
            } else {
                lastPartitionRefreshNs = now;
            }
        } catch (SQLException | RuntimeException e) {
            lastPartitionRefreshNs = now;
            log.debug("Could not refresh PG partition hierarchy of project {}: {}",
                    project.getId(), e.getMessage());
        }
    }

    /**
     * Reads a best-effort source instance identity: PostgreSQL's system identifier plus
     * the current database. Older/forked kernels without {@code pg_control_system()} simply
     * return the database part (or null) — identity checks degrade to slot-name checks.
     */
    static String readPgSourceIdentity(Connection conn) {
        if (conn == null) {
            return null;
        }
        String sys = null;
        for (String sql : new String[] {
                "SELECT system_identifier::text FROM pg_control_system()",
                "SELECT system_identifier::text FROM sys_control_system()"}) {
            try (Statement st = conn.createStatement();
                 ResultSet rs = st == null ? null : st.executeQuery(sql)) {
                if (rs != null && rs.next()) {
                    String value = rs.getString(1);
                    if (value != null && !value.isBlank()) {
                        sys = value.trim();
                        break;
                    }
                }
            } catch (SQLException | RuntimeException ignored) {
                // Function absent on this kernel / mocked connection: try the next form.
            }
        }
        String db = null;
        try (Statement st = conn.createStatement();
             ResultSet rs = st == null ? null : st.executeQuery("SELECT current_database()")) {
            if (rs != null && rs.next()) {
                String value = rs.getString(1);
                if (value != null && !value.isBlank()) {
                    db = value.trim();
                }
            }
        } catch (SQLException | RuntimeException ignored) {
            // Best effort only.
        }
        if (sys == null && db == null) {
            return null;
        }
        return "sys=" + (sys == null ? "?" : sys) + ";db=" + (db == null ? "?" : db);
    }

    /** Reads and caches the current source identity once per consumer run. */
    private String ensureSourceIdentity(Connection conn) {
        String cached = sourceIdentity;
        if (cached != null) {
            return cached;
        }
        String identity = readPgSourceIdentity(conn);
        if (identity != null) {
            sourceIdentity = identity;
        }
        return identity;
    }

    /**
     * A different source instance/database while the local baseline still claims commits on
     * the old one: report that plainly instead of a misleading "slot no longer exists".
     */
    private void checkSourceIdentity(String slotName, String currentIdentity) throws SQLException {
        if (sourceIdentityDiffers(recordedPgSourceIdentity, currentIdentity)) {
            throw new SQLException("PG cdc purge: source instance changed since the baseline"
                    + " was built (slot '" + slotName + "' was recorded on "
                    + recordedPgSourceIdentity + ", current source is " + currentIdentity
                    + "). The old slot and WAL are not on this source — rebuild the CDC"
                    + " baseline from a fresh snapshot.");
        }
    }

    /**
     * Compares two best-effort identities without turning an unavailable component into a
     * false mismatch: the database must match when both sides know it, and the system
     * identifier must match only when both sides obtained one (not {@code ?}).
     */
    static boolean sourceIdentityDiffers(String recorded, String current) {
        if (recorded == null || current == null || recorded.equals(current)) {
            return false;
        }
        String recordedDb = identityPart(recorded, "db=");
        String currentDb = identityPart(current, "db=");
        if (recordedDb != null && currentDb != null
                && !"?".equals(recordedDb) && !"?".equals(currentDb)
                && !recordedDb.equals(currentDb)) {
            return true;
        }
        String recordedSys = identityPart(recorded, "sys=");
        String currentSys = identityPart(current, "sys=");
        return recordedSys != null && currentSys != null
                && !"?".equals(recordedSys) && !"?".equals(currentSys)
                && !recordedSys.equals(currentSys);
    }

    private static String identityPart(String identity, String prefix) {
        for (String part : identity.split(";")) {
            if (part.startsWith(prefix)) {
                String value = part.substring(prefix.length()).trim();
                return value.isEmpty() ? null : value;
            }
        }
        return null;
    }

    /**
     * Persists the slot name and source identity once per run (and retries after a failed
     * metadata write). Legacy rows with no identity are backfilled here on the first
     * healthy validation, so a later source switch can be diagnosed as such.
     */
    private void rememberPgSlotIdentity(String slotName, String currentIdentity) {
        if (pgIdentityRecorded) {
            return;
        }
        boolean needsSlot = slotName != null && !slotName.equals(recordedPgSlotName);
        boolean needsIdentity = currentIdentity != null
                && !currentIdentity.equals(recordedPgSourceIdentity);
        boolean needsPublication = binaryOutput && publicationName != null
                && !publicationName.equals(recordedPgPublicationName);
        if (!needsSlot && !needsIdentity && !needsPublication) {
            pgIdentityRecorded = true;
            return;
        }
        try {
            boolean persisted = positionStore.recordPgSlotIdentity(
                    project.getId(), slotName, currentIdentity,
                    binaryOutput ? publicationName : null);
            if (!persisted) {
                // The row does not exist yet (fresh baseline): retry after the baseline
                // writes its anchor instead of marking the identity as recorded.
                return;
            }
            recordedPgSlotName = slotName;
            if (currentIdentity != null) {
                recordedPgSourceIdentity = currentIdentity;
            }
            if (binaryOutput && publicationName != null) {
                recordedPgPublicationName = publicationName;
            }
            pgIdentityRecorded = true;
        } catch (RuntimeException e) {
            // Metadata write is diagnostic only; never fail a healthy stream over it.
            log.debug("Could not record PG slot identity for project {}: {}",
                    project.getId(), e.getMessage());
        }
    }

    /**
     * @param committedLsn the position already committed to the target, or null/blank
     *                     before the first commit; see the purge guard below
     */
    static void ensureSlot(Connection conn, String slotName, String committedLsn)
            throws SQLException {
        ensureSlot(conn, slotName, committedLsn,
                committedLsn == null || committedLsn.isBlank());
    }

    static void ensureSlot(Connection conn, String slotName, String committedLsn,
                           boolean freshBaseline) throws SQLException {
        ensureSlot(conn, slotName, committedLsn, freshBaseline, "test_decoding");
    }

    /**
     * P2-9: the SELECT-then-CREATE below is a TOCTOU race — two nodes of the same
     * project starting together both see "no slot", one CREATE wins, the other eats
     * 42710 duplicate_object. That exception used to abort the drain and burn a whole
     * backoff cycle before the retry noticed the slot now exists. 42710 means the
     * slot exists, which is exactly the state we wanted: swallow at DEBUG and move on.
     * Any other SQLState (42501 permission, 55000 config, …) is a real error and
     * must propagate — swallowing it would spin the consumer on a slot that can
     * never appear.
     */
    /**
     * @param committedLsn the recorded source position, or null/blank when none is known
     * @param freshBaseline true only when no baseline row exists at all (first run, or a
     *                      rebaseline just deleted it). When false, a missing or invalid
     *                      slot must never be recreated: an unfinished baseline keeps its
     *                      original anchor and chunk checkpoints, and a slot created now
     *                      starts at "now" — every change between the anchor and now would
     *                      be silently skipped while the baseline "resumes".
     */
    static void ensureSlot(Connection conn, String slotName, String committedLsn,
                           boolean freshBaseline, String plugin) throws SQLException {
        String quotedSlot = slotName.replace("'", "''");
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT restart_lsn, plugin FROM pg_replication_slots WHERE slot_name = '"
                             + quotedSlot + "' AND database = current_database()")) {
            if (rs.next()) {
                String restartLsn = rs.getString(1);
                String existingPlugin = rs.getString(2);
                if (existingPlugin != null && !existingPlugin.equalsIgnoreCase(plugin)) {
                    if (!freshBaseline) {
                        throw slotPluginMismatch(slotName, existingPlugin, plugin);
                    }
                    // A fresh baseline may replace the slot; below recreates it with the
                    // configured plugin at the new anchor.
                    dropSlotQuietlyNoLog(st, slotName);
                    log.info("Dropped PG slot '{}' created with plugin '{}' before recreating"
                            + " it with '{}'", slotName, existingPlugin, plugin);
                } else if (restartLsn != null && !restartLsn.isBlank()) {
                    return;
                } else {
                    // The row survives but the slot has no restart_lsn: PostgreSQL marked it
                    // lost (max_slot_wal_keep_size, disk pressure, restore/failover) or it was
                    // created but never reserved WAL. It cannot deliver anything.
                    if (!freshBaseline) {
                        throw invalidSlotPurge(slotName, committedLsn);
                    }
                    // A truly fresh baseline has applied nothing yet, so dropping the invalid
                    // slot is safe. Recreate it below so a re-baseline does not keep hitting
                    // the same invalid slot.
                    dropSlotQuietlyNoLog(st, slotName);
                }
            }
        }
        // A slot that vanished while a committed position exists means the WAL between that
        // position and now is already applied to the source but will never be read: the
        // replacement slot starts at "now" and the stored LSN gets advanced from the new
        // stream, so the gap is invisible and permanent. Creating the slot here (the old
        // behaviour) turned that into a silently lossy project, so it parks instead.
        // Triggers: operator cleanup, openGauss restart without enable_slot_log, a restored
        // standby, or a WAL reset. The remedy is the same as every other PURGED case —
        // rebuild the baseline from a fresh snapshot.
        if (!freshBaseline) {
            throw missingSlotPurge(slotName, committedLsn);
        }
        log.info("Creating PG logical replication slot '{}' with plugin '{}'", slotName, plugin);
        try (Statement st = conn.createStatement()) {
            st.execute("SELECT pg_create_logical_replication_slot('"
                    + slotName.replace("'", "''") + "', '"
                    + plugin.replace("'", "''") + "')");
        } catch (SQLException e) {
            if ("42710".equals(e.getSQLState())) {
                verifyDuplicateSlot(conn, slotName, plugin, e);
                log.debug("slot '{}' created concurrently (42710 duplicate_object)"
                        + " — treating as already present", slotName);
                return;
            }
            throw e;
        }
    }

    private static SQLException slotPluginMismatch(String slotName, String existingPlugin,
                                                   String wantedPlugin) {
        return new SQLException("PG cdc: replication slot '" + slotName
                + "' was created with plugin '" + existingPlugin
                + "', but this project now configures '" + wantedPlugin
                + "'. Rebuild the baseline to switch the slot plugin.");
    }

    /**
     * A 42710 duplicate_object from CREATE is only the harmless concurrent-create race when
     * the slot now exists in THIS database with the configured plugin. Slot names are
     * cluster-wide, so another database's slot (or a physical slot) with the same name also
     * produces 42710; swallowing that would run a baseline and then fail every peek on a
     * slot this database can never read. A same-database slot with a different plugin is a
     * configuration wall the caller must see instead of silently proceeding.
     */
    private static void verifyDuplicateSlot(Connection conn, String slotName, String plugin,
                                            SQLException duplicate) throws SQLException {
        String quotedSlot = slotName.replace("'", "''");
        try (Statement check = conn.createStatement();
             ResultSet rs = check.executeQuery(
                     "SELECT database = current_database(), plugin FROM pg_replication_slots"
                             + " WHERE slot_name = '" + quotedSlot + "'")) {
            if (!rs.next()) {
                throw new SQLException("PG cdc: replication slot '" + slotName
                        + "' already exists on this server but does not belong to the"
                        + " current database (slot names are cluster-wide); change"
                        + " sync.cdc.pg.slot-prefix or drop the other slot", duplicate);
            }
            boolean ownedByCurrentDatabase = rs.getBoolean(1);
            String existingPlugin = rs.getString(2);
            if (!ownedByCurrentDatabase) {
                throw new SQLException("PG cdc: replication slot '" + slotName
                        + "' already exists on this server but does not belong to the"
                        + " current database (slot names are cluster-wide); change"
                        + " sync.cdc.pg.slot-prefix or drop the other slot", duplicate);
            }
            if (existingPlugin != null && !existingPlugin.equalsIgnoreCase(plugin)) {
                throw slotPluginMismatch(slotName, existingPlugin, plugin);
            }
        }
    }

    /** Drops a slot during slot setup; the caller logs the reason. Missing is tolerated. */
    private static void dropSlotQuietlyNoLog(Statement st, String slotName)
            throws SQLException {
        try {
            st.execute("SELECT pg_drop_replication_slot('"
                    + slotName.replace("'", "''") + "')");
        } catch (SQLException e) {
            if (!"42704".equals(e.getSQLState())) {
                throw e;   // active slot (55006) or a real permission/config error
            }
        }
    }

    private static SQLException invalidSlotPurge(String slotName, String committedLsn) {
        String position = blankToNull(committedLsn);
        return new SQLException("PG cdc purge: replication slot '" + slotName
                + "' exists but is invalid (restart_lsn is NULL), and the project has "
                + (position == null
                        ? "a recorded baseline anchor (LSN unknown)"
                        : "already committed changes up to LSN " + position)
                + ". The WAL after that position is gone — rebuild the CDC baseline from a"
                + " fresh snapshot.");
    }

    private static SQLException missingSlotPurge(String slotName, String committedLsn) {
        String position = blankToNull(committedLsn);
        return new SQLException("PG cdc purge: replication slot '" + slotName
                + "' no longer exists on the source, but the project has "
                + (position == null
                        ? "a recorded baseline anchor (LSN unknown)"
                        : "already committed changes up to LSN " + position)
                + ". Every change committed after that position is missing and cannot be"
                + " recovered from the log — rebuild the CDC baseline from a fresh snapshot"
                + " before capturing again.");
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

    /**
     * Sample the slot's retained WAL at most once per interval from a small daemon thread
     * that lives only as long as the baseline, or null when nothing can be measured.
     *
     * <p>The baseline is a chunked full load that can take hours, during which the consumer
     * never reaches {@link #sampleRetainedWal}'s drain-loop call site. A slot created before
     * the load (F-8) keeps every WAL segment from that moment: if nothing consumes it — the
     * load is aborted, the target is down, writes outpace the copy — the source disk fills,
     * which takes the whole database down rather than just this project. Without this
     * thread the panel and the crossing warning stay silent for exactly that window.
     *
     * <p>Samples start after one full interval: at baseline start the gauge is near zero,
     * and sleeping first keeps the sampler's first connection off a source that is still
     * establishing the load's own connections.
     *
     * <p>openGauss (PG 9.2 lineage) has no {@code pg_lsn}, so the gauge's statement can
     * never succeed there — no thread is started at all, matching
     * {@link PgLogicalDialect#canMeasureRetainedWal()}.
     */
    Thread startBaselineWalSampler(String slotName, long intervalMs,
                                   PgLogicalDialect serverDialect) {
        if (!serverDialect.canMeasureRetainedWal()) {
            return null;
        }
        Thread sampler = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(intervalMs);
                } catch (InterruptedException e) {
                    return;                          // baseline finished: the loop takes over
                }
                sampleRetainedWalDuringBaseline(slotName, serverDialect);
            }
        }, "jync-pg-wal-" + project.getId());
        // Daemon: a stuck sample must never hold up JVM exit.
        sampler.setDaemon(true);
        sampler.start();
        return sampler;
    }

    /** Stops the baseline-time sampler and waits a short, bounded time for it to die. */
    private void stopBaselineWalSampler(Thread sampler) {
        if (sampler == null) {
            return;
        }
        sampler.interrupt();
        try {
            sampler.join(5_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (sampler.isAlive()) {
            // Its connection may be blocked in getConnection (pool busy with the load);
            // the thread is a daemon and its next sample is harmless — the gauge and the
            // once-per-crossing warning are idempotent.
            log.debug("Baseline-time WAL sampler of project {} did not stop within 5 s;"
                    + " leaving it to exit on its own", project.getId());
        }
    }

    /**
     * One baseline-time sample on its OWN source connection, so the running full load never
     * has to share (or wait for) it. Never throws: an unreachable source or an exhausted
     * pool means "no reading right now", which is exactly what a null gauge says — a
     * diagnostic must not disturb the load that is the actual job.
     */
    void sampleRetainedWalDuringBaseline(String slotName, PgLogicalDialect serverDialect) {
        Connection conn = null;
        try {
            // Prefer a fresh unpooled connection: the baseline's parallel load may be using
            // the whole source pool, and a diagnostic must never wait behind it (or starve
            // another worker by holding a pooled slot). Fall back to the pool when fresh
            // opening is unavailable (hand-built tests / restricted drivers).
            if (ctx != null && ctx.getSourceConfig() != null) {
                try {
                    conn = dataSourceManager.openFreshConnection(ctx.getSourceConfig());
                } catch (SQLException | RuntimeException e) {
                    log.debug("Could not open a fresh WAL-sample connection for project {}: {}",
                            project.getId(), e.getMessage());
                }
            }
            if (conn == null) {
                conn = dataSourceManager.getConnection(ctx.getSourceConfig());
            }
            sampleRetainedWal(conn, slotName, serverDialect, false);
        } catch (Throwable e) {
            log.debug("Baseline-time WAL sample for slot '{}' of project {} failed: {}",
                    slotName, project.getId(), e.getMessage());
        } finally {
            closeQuietly(conn);
        }
    }

    /**
     * Sample the slot's retained WAL at most once per interval.
     *
     * <p>The busy path polls every few milliseconds, and this needs a statement round-trip;
     * a slow-changing disk-watermark value does not. 30 s keeps the panel current without
     * measurable overhead on the source.
     */
    private void sampleRetainedWal(Connection conn, String slotName,
                                   PgLogicalDialect serverDialect) {
        sampleRetainedWal(conn, slotName, serverDialect, false);
    }

    private void sampleRetainedWal(Connection conn, String slotName,
                                   PgLogicalDialect serverDialect,
                                   boolean allowDiagnostics) {
        if (!serverDialect.canMeasureRetainedWal()) {
            // openGauss has no pg_lsn type, so the gauge's statement can never succeed
            // there. Asking anyway would spend one round trip plus one log line every
            // 30 seconds, forever, on a server we already know cannot answer.
            return;
        }
        long now = System.nanoTime();
        if (now - lastWalSampleNs < WAL_SAMPLE_INTERVAL_NS) {
            return;
        }
        lastWalSampleNs = now;
        SlotWalSample sample = readSlotWalSample(conn, slotName);
        if (sample == null) {
            // Transient (the slot row was just verified on this very connection): leave the
            // last value alone rather than flicker the row in and out of the panel.
            return;
        }
        Long bytes = sample.retainedBytes();
        if (bytes < 0) {
            // The row exists but restart_lsn is NULL: PostgreSQL invalidated the slot.
            // Its previous "10 GB retained" sample is stale; drop it instead of warning
            // about WAL a dead slot no longer pins.
            stats.clearRetainedWal();
            if (allowDiagnostics) {
                stats.clearLagDiagnosis();
            }
            return;
        }
        long warnBytes = properties.getCdc().getPg().getWalRetentionWarnBytes();
        sampleSourceSlots(conn, slotName, warnBytes);
        boolean crossed = stats.recordRetainedWal(bytes, warnBytes);
        boolean retainedHigh = warnBytes > 0 && bytes > warnBytes;
        if (crossed) {
            // The panel only helps someone looking at it. A slot that stops advancing —
            // target down, consumer parked, flush slower than the write rate — fills the
            // source disk, which takes the whole database down rather than just this
            // project, so the crossing has to reach the log too. Once per crossing, not
            // per sample: 2880 identical lines a day is noise, not a signal.
            log.warn("PG 复制槽滞留 WAL 告警（项目 {}，槽 {}）：槽在重启点之后滞留了 {} WAL，"
                            + "超过告警阈值 {}。通常说明槽没有在推进：可能任务已停车、目标写入失败或很慢，"
                            + "或消费者正在重放旧位置的大量变更（例如重建基线前旧槽未释放）。"
                            + "这些 WAL 会持续占用源库磁盘，严重时写满源库盘；请检查任务状态和目标错误，"
                            + "无法恢复时释放复制槽并重建基线。",
                    project.getId(), slotName, stats.getRetainedWalLabel(),
                    CdcRuntimeStats.formatBytes(warnBytes));
        }
        boolean lagHigh = recordSlotLag(slotName, sample.lagBytes());
        if (allowDiagnostics) {
            maybeRunLagDiagnostics(conn, slotName, lagHigh, retainedHigh);
        }
    }

    /** One query returns both distances from {@code pg_replication_slots}. */
    private record SlotWalSample(Long retainedBytes, Long lagBytes) {
    }

    /**
     * Reads retained WAL ({@code restart_lsn}) and decode lag ({@code confirmed_flush_lsn})
     * in one round trip. SQL NULL becomes the same -1 sentinel the individual readers use
     * for an invalidated slot; a missing row or query failure is null ("unknown").
     */
    private SlotWalSample readSlotWalSample(Connection conn, String slotName) {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn),"
                             + " pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)"
                             + " FROM pg_replication_slots WHERE slot_name = '"
                             + slotName.replace("'", "''")
                             + "' AND database = current_database()")) {
            if (!rs.next()) {
                return null;
            }
            long retained = rs.getLong(1);
            boolean retainedNull = rs.wasNull();
            long lag = rs.getLong(2);
            boolean lagNull = rs.wasNull();
            return new SlotWalSample(retainedNull ? -1L : retained,
                    lagNull ? -1L : lag);
        } catch (SQLException e) {
            log.debug("Could not sample the slot distances of '{}' ({}); the panel will"
                    + " leave the rows out", slotName, e.getMessage());
            return null;
        }
    }

    /**
     * Records how far the slot's {@code confirmed_flush_lsn} lags the source's current WAL.
     * A small value means the consumer is keeping up even when the source writes a lot;
     * a value over the configured threshold means the consumer (target apply, parsing or
     * a parked task) is falling behind and the slot is pinning WAL as it goes.
     */
    private boolean recordSlotLag(String slotName, Long lag) {
        if (lag == null) {
            return stats.isSlotLagHigh();
        }
        if (lag < 0) {
            stats.clearSlotLag();
            return false;
        }
        long warnBytes = properties.getCdc().getPg().getSlotLagWarnBytes();
        if (stats.recordSlotLag(lag, warnBytes)) {
            log.warn("PG 复制槽解码延迟告警（项目 {}，槽 {}）：confirmed_flush 位点比源库当前 WAL"
                            + "落后约 {}，超过告警阈值 {}。说明消费跟不上，常见卡点："
                            + "① 重建基线前旧复制槽未释放，正在重放旧 WAL；"
                            + "② 源库存在未提交的长事务，阻塞逻辑解码推进；"
                            + "③ 目标库写入慢、等锁或连接池不足；"
                            + "④ 源库同一实例多个任务/槽重复解码占满 CPU/IO。"
                            + "请核对任务详情页 CDC 状态面板（解码延迟、已应用行、目标批量耗时）"
                            + "以及源库 pg_stat_activity 长事务、目标慢 SQL/锁等待。",
                    project.getId(), slotName, stats.getSlotLagLabel(),
                    CdcRuntimeStats.formatBytes(warnBytes));
        }
        return stats.isSlotLagHigh();
    }

    /**
     * When the slot lags or retains WAL, inspect source long transactions and target
     * slow/lock-waiting sessions (PostgreSQL-family endpoints), record the result on the
     * status panel and write one Chinese WARN — at most once per 5 minutes. Also runs the
     * no-progress watchdog: rowsApplied unchanged for 5 minutes while the slot is behind.
     */
    private void maybeRunLagDiagnostics(Connection sourceConn, String slotName,
                                        boolean lagHigh, boolean retainedHigh) {
        long now = System.nanoTime();
        long rows = stats.getRowsApplied();
        boolean highNow = lagHigh || retainedHigh;
        if (!highNow) {
            lagHighActive = false;
            stats.clearLagDiagnosis();
            noProgressWarned = false;
            lastProgressRows = rows;
            lastProgressAtNs = now;
            return;
        }
        // Start the no-progress window when the high state begins, not when rows last
        // changed while the stream was healthy: an idle source can leave rowsApplied
        // untouched for hours before a burst creates a fresh backlog, and the watchdog
        // must not fire immediately on the first high sample.
        if (!lagHighActive) {
            lagHighActive = true;
            lastProgressRows = rows;
            lastProgressAtNs = now;
            noProgressWarned = false;
        } else if (rows != lastProgressRows) {
            lastProgressRows = rows;
            lastProgressAtNs = now;
            noProgressWarned = false;
        } else if (lastProgressAtNs == 0L) {
            lastProgressAtNs = now;
        }
        if (now - lastLagDiagNs >= LAG_DIAG_INTERVAL_NS) {
            lastLagDiagNs = now;
            try {
                String sourceFinding = inspectSourceLongTransaction(sourceConn);
                String targetFinding = inspectTargetSlowQuery();
                String diagnosis = "Source: " + sourceFinding + "\n"
                        + "Target: " + targetFinding + "\n"
                        + "Where to look: the task's CDC status panel (decode lag, retained WAL, "
                        + "applied rows, target batch time); if a rebuild is involved: stop the "
                        + "task, release the replication slot, then rebuild the baseline.";
                stats.recordLagDiagnosis(diagnosis);
                log.warn("PG CDC 卡点诊断（项目 {}，槽 {}，{}）：\n{}",
                        project.getId(), slotName,
                        lagHigh ? "解码延迟超阈值" : "槽滞留 WAL 超阈值", diagnosis);
            } catch (RuntimeException e) {
                log.debug("PG lag diagnostics failed for project {}: {}",
                        project.getId(), e.getMessage());
            }
        }
        long stalledNs = now - lastProgressAtNs;
        if (stalledNs >= NO_PROGRESS_WARN_NS && !noProgressWarned) {
            noProgressWarned = true;
            long minutes = stalledNs / 60_000_000_000L;
            String lastError = stats.getLastError();
            log.warn("PG CDC 无进展告警（项目 {}，槽 {}）：已 {} 分钟没有新的已应用行（累计 {} 行），"
                            + "同时复制槽{}。最近错误：{}。{}",
                    project.getId(), slotName, minutes, rows,
                    lagHigh ? "解码延迟持续超过告警阈值" : "滞留 WAL 超过告警阈值",
                    lastError == null || lastError.isBlank() ? "无" : lastError,
                    stats.getLagDiagnosis() == null
                            ? "请检查任务是否停车、源库长事务和目标写入情况。"
                            : "卡点诊断：" + stats.getLagDiagnosis().replace('\n', ' '));
        }
    }

    /** Oldest uncommitted transaction in the current source database (>=30s), in Chinese. */
    private String inspectSourceLongTransaction(Connection conn) {
        String finding = readSourceLongTransaction(conn);
        return finding != null ? finding : "no uncommitted transaction older than 30s";
    }

    static String readSourceLongTransaction(Connection conn) {
        String sql = "SELECT pid, state,"
                + " COALESCE(EXTRACT(EPOCH FROM (now() - xact_start))::bigint, 0),"
                + " COALESCE(left(query, 160), '')"
                + " FROM pg_stat_activity"
                + " WHERE pid <> pg_backend_pid()"
                + " AND datname = current_database()"
                + " AND xact_start IS NOT NULL"
                + " AND state IN ('active', 'idle in transaction',"
                + " 'idle in transaction (aborted)')"
                + " AND EXTRACT(EPOCH FROM (now() - xact_start)) >= 30"
                + " ORDER BY xact_start ASC LIMIT 1";
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            if (!rs.next()) {
                return null;
            }
            return "long transaction pid=" + rs.getLong(1) + " state=" + rs.getString(2)
                    + " age=" + rs.getLong(3) + "s, SQL: " + rs.getString(4)
                    + " (logical decoding cannot pass until it commits)";
        } catch (SQLException e) {
            return "could not query source pg_stat_activity: " + e.getMessage();
        }
    }

    /** Slow or lock-waiting session on a PostgreSQL-family target, in Chinese. */
    private String inspectTargetSlowQuery() {
        DatabaseConfig target = ctx == null ? null : ctx.getTargetConfig();
        if (target == null) {
            return "target is not a database connection; session check skipped";
        }
        DatabaseType.DialectFamily family;
        try {
            family = ctx.resolveTargetFamily();
        } catch (RuntimeException e) {
            family = null;
        }
        if (family != DatabaseType.DialectFamily.POSTGRES) {
            return "automatic slow SQL / lock wait inspection is not available for target type "
                    + target.effectiveType() + "; use the target batch time on the panel";
        }
        if (dataSourceManager.isPoolSaturated(target)) {
            return "target connection pool is full (all connections in use); tasks/queries wait for a connection";
        }
        try (Connection conn = dataSourceManager.getConnection(target)) {
            String finding = readTargetSlowQuery(conn);
            return finding != null ? finding : "no SQL running over 5s and no lock wait found";
        } catch (SQLException | RuntimeException e) {
            return "could not query target pg_stat_activity: " + e.getMessage();
        }
    }

    static String readTargetSlowQuery(Connection conn) {
        String sql = "SELECT pid, state, COALESCE(wait_event_type, ''), COALESCE(wait_event, ''),"
                + " COALESCE(EXTRACT(EPOCH FROM (now() - query_start))::bigint, 0),"
                + " COALESCE(left(query, 160), '')"
                + " FROM pg_stat_activity"
                + " WHERE pid <> pg_backend_pid()"
                + " AND datname = current_database()"
                + " AND state <> 'idle'"
                + " AND query_start IS NOT NULL"
                + " AND EXTRACT(EPOCH FROM (now() - query_start)) >= 5"
                + " ORDER BY query_start ASC LIMIT 1";
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            if (!rs.next()) {
                return null;
            }
            String waitType = rs.getString(3);
            String waitEvent = rs.getString(4);
            String waiting = waitType == null || waitType.isBlank() ? ""
                    : " wait=" + waitType + (waitEvent == null || waitEvent.isBlank()
                            ? "" : ":" + waitEvent);
            return "slow SQL / lock wait pid=" + rs.getLong(1) + " state=" + rs.getString(2)
                    + waiting + " running=" + rs.getLong(5) + "s, SQL: " + rs.getString(6);
        } catch (SQLException e) {
            return "could not query target pg_stat_activity: " + e.getMessage();
        }
    }

    /**
     * Shared source-wide slot sample across consumers on the same source instance: the
     * pg_replication_slots view is instance-wide, so a dozen projects on one server paid
     * the same query a dozen times every 30 seconds. The cache TTL is shorter than the
     * 30-second sampling cadence, so each consumer still gets a fresh value on its own
     * next sample while bursts collapse into one query.
     */
    private record SourceSlotSample(int count, int inactive, long totalBytes,
                                    java.util.List<String> inactiveNames, long atNs) {
    }

    private static final long SOURCE_SLOT_CACHE_TTL_NS = 20_000_000_000L;
    private static final int SOURCE_SLOT_CACHE_MAX = 128;
    private static final Map<String, SourceSlotSample> SOURCE_SLOT_CACHE =
            new java.util.concurrent.ConcurrentHashMap<>();
    private static final java.util.Set<String> SOURCE_SLOT_HIGH_LOGGED =
            java.util.concurrent.ConcurrentHashMap.newKeySet();

    /**
     * Source-wide view of the project's PG-family slots: each project only looks at its own
     * slot, but several projects on one source decode the same WAL independently and an
     * inactive slot pins WAL forever. Sampled on the same 30-second cadence as the slot's
     * own retained-WAL gauge; a failed query leaves the previous sample alone.
     */
    void sampleSourceSlots(Connection conn, String currentSlot, long warnBytes) {
        String prefix = slotPrefix(properties);
        String cacheKey = sourceSlotCacheKey(prefix);
        long nowNs = System.nanoTime();
        SourceSlotSample sample = SOURCE_SLOT_CACHE.get(cacheKey);
        if (sample == null || nowNs - sample.atNs() < 0
                || nowNs - sample.atNs() >= SOURCE_SLOT_CACHE_TTL_NS) {
            sample = querySourceSlots(conn, prefix);
            if (sample == null) {
                return;
            }
            if (SOURCE_SLOT_CACHE.size() >= SOURCE_SLOT_CACHE_MAX) {
                SOURCE_SLOT_CACHE.entrySet().removeIf(
                        e -> nowNs - e.getValue().atNs() >= SOURCE_SLOT_CACHE_TTL_NS);
                if (SOURCE_SLOT_CACHE.size() >= SOURCE_SLOT_CACHE_MAX) {
                    SOURCE_SLOT_CACHE.clear();
                }
            }
            SOURCE_SLOT_CACHE.put(cacheKey, sample);
        }
        int count = sample.count();
        int inactive = sample.inactive();
        long total = sample.totalBytes();
        java.util.List<String> inactiveNames = new java.util.ArrayList<>(sample.inactiveNames());
        // A polling consumer's own slot is inactive between peek calls (pg_replication_slots
        // .active only reflects an open decoding session). This sampling runs inside that
        // running consumer, so its own slot is managed and must not be reported as an
        // abandoned/inactive slot or trigger the "merge tasks" warning.
        if (currentSlot != null) {
            boolean removed = inactiveNames.removeIf(
                    name -> name.equalsIgnoreCase(currentSlot));
            if (removed) {
                inactive = Math.max(0, inactive - 1);
            }
        }
        // Polling-mode slots are normally inactive between peeks, so an inactive count alone
        // is not an alarm; require either a meaningful retained-WAL amount or a slot count
        // above the task-consolidation hint.
        boolean high = count > 4
                || (warnBytes > 0 && total > warnBytes * 2)
                || (inactive > 0 && (warnBytes <= 0 || total > warnBytes));
        stats.recordSourceSlots(count, inactive, total, high, inactiveNames);
        boolean firstHigh;
        if (high) {
            firstHigh = SOURCE_SLOT_HIGH_LOGGED.add(cacheKey);
        } else {
            SOURCE_SLOT_HIGH_LOGGED.remove(cacheKey);
            firstHigh = false;
        }
        if (high && firstHigh) {
            log.warn("源库 PG 复制槽汇总告警（项目 {}）：当前源数据库共有 {} 个 Jync 槽，"
                            + "其中 {} 个未激活{}，累计滞留 {} WAL。每个槽都会独立解码 WAL，"
                            + "未激活槽会持续保留 WAL。建议把同源库的表合并到更少的任务，"
                            + "并释放停用任务的槽；如果是多个源库同步到同一个目标库，"
                            + "请重点检查目标库写入瓶颈（连接池、锁等待、慢 SQL）。",
                    project.getId(), count, inactive,
                    inactiveNames.isEmpty() ? "" : "（" + String.join(", ", inactiveNames) + "）",
                    CdcRuntimeStats.formatBytes(total));
        }
    }

    private String sourceSlotCacheKey(String prefix) {
        DatabaseConfig source = ctx == null ? null : ctx.getSourceConfig();
        String instance = source == null
                ? "project:" + project.getId()
                : com.qqmu.jync.util.DatabaseEndpointKey.instanceOf(source);
        // The sample is scoped to the current source database; a different database on
        // the same server/instance has its own slots and must not reuse this cached sample.
        String database = source == null || source.getDatabaseName() == null
                ? "project:" + project.getId()
                : source.getDatabaseName().trim().toLowerCase(Locale.ROOT);
        return instance + "|" + database + "|" + prefix;
    }

    private SourceSlotSample querySourceSlots(Connection conn, String prefix) {
        String escapedPrefix = prefix.replace("'", "''");
        // left(...) = prefix avoids treating '_' in the configured prefix as a LIKE wildcard.
        String sql = "SELECT count(*),"
                + " COALESCE(SUM(CASE WHEN active THEN 0 ELSE 1 END), 0),"
                + " COALESCE(SUM(CASE WHEN restart_lsn IS NULL THEN 0"
                + " ELSE pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) END), 0),"
                + " COALESCE(string_agg(CASE WHEN active THEN NULL ELSE slot_name END, ','), '')"
                + " FROM pg_replication_slots WHERE left(slot_name, " + prefix.length()
                + ") = '" + escapedPrefix + "' AND database = current_database()";
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            if (!rs.next()) {
                return null;
            }
            int count = rs.getInt(1);
            int inactive = rs.getInt(2);
            long total = Math.max(0L, rs.getLong(3));
            String namesText = rs.getString(4);
            java.util.List<String> inactiveNames = new java.util.ArrayList<>();
            if (namesText != null && !namesText.isBlank()) {
                for (String name : namesText.split(",")) {
                    if (!name.isBlank()) {
                        inactiveNames.add(name.trim());
                    }
                }
            }
            return new SourceSlotSample(count, inactive, total,
                    java.util.List.copyOf(inactiveNames), System.nanoTime());
        } catch (SQLException e) {
            log.debug("Could not sample source-wide replication slots for project {}: {}",
                    project.getId(), e.getMessage());
            return null;
        }
    }

    /**
     * How far the slot's {@code confirmed_flush_lsn} lags behind the source's current WAL,
     * or null when unknown. -1 means the slot row exists but {@code confirmed_flush_lsn} is
     * NULL (never advanced or invalidated), distinct from "unknown" (null).
     */
    static Long readSlotLagBytes(Connection conn, String slotName) {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)"
                             + " FROM pg_replication_slots WHERE slot_name = '"
                             + slotName.replace("'", "''")
                             + "' AND database = current_database()")) {
            if (!rs.next()) {
                return null;
            }
            long bytes = rs.getLong(1);
            return rs.wasNull() ? -1L : bytes;
        } catch (SQLException e) {
            log.debug("Could not read the decode lag of slot '{}' ({}); the panel will"
                    + " leave the row out", slotName, e.getMessage());
            return null;
        }
    }

    /**
     * True only when the slot exists in this database and its confirmed_flush_lsn has
     * caught up to the current WAL insert position — i.e. no WAL at all has been written
     * after the slot's confirmation point, so a peek cannot return anything. Any query
     * failure or NULL/invalid slot state returns false so the normal peek path (and its
     * diagnostics) still runs.
     */
    static boolean syslogicalSlotHasNoPendingWal(Connection conn, String slotName) {
        if (conn == null || slotName == null || slotName.isBlank()) {
            return false;
        }
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)"
                             + " FROM pg_replication_slots WHERE slot_name = '"
                             + slotName.replace("'", "''")
                             + "' AND database = current_database()")) {
            if (!rs.next()) {
                return false;
            }
            long diff = rs.getLong(1);
            return !rs.wasNull() && diff <= 0L;
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not check pending WAL of Kingbase slot '{}' ({}); peeking"
                    + " normally", slotName, e.getMessage());
            // A server-side SQL error aborts the enclosing source transaction (25P02).
            // The probe runs before any data read, so rolling it back is safe and lets the
            // normal peek start on a clean transaction instead of failing every cycle.
            try {
                conn.rollback();
            } catch (SQLException | RuntimeException rollbackFailure) {
                log.debug("Could not roll back the Kingbase pending-WAL probe on slot '{}': {}",
                        slotName, rollbackFailure.getMessage());
            }
            return false;
        }
    }

    static Long readRetainedWalBytes(Connection conn, String slotName) {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)"
                             + " FROM pg_replication_slots WHERE slot_name = '"
                             + slotName.replace("'", "''")
                             + "' AND database = current_database()")) {
            if (!rs.next()) {
                return null;
            }
            long bytes = rs.getLong(1);
            // The slot row exists but pg_wal_lsn_diff is NULL: restart_lsn is NULL, i.e.
            // PostgreSQL invalidated the slot. -1 is distinct from "unknown" (null) so the
            // panel can clear a stale retained-WAL value.
            return rs.wasNull() ? -1L : bytes;
        } catch (SQLException e) {
            log.debug("Could not read the WAL retained by slot '{}' ({}); the panel will"
                    + " leave the row out", slotName, e.getMessage());
            return null;
        }
    }

    /**
     * P2-10: PG accepts only [a-z0-9_] in a replication slot name. Failing fast at
     * name composition beats shipping an escaped name that PG then rejects at CREATE
     * time with its own error — this points at the misconfiguration directly.
     */
    static boolean isSafeSlotName(String name) {
        if (name == null || name.isEmpty()) {
            return false;
        }
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_')) {
                return false;
            }
        }
        return true;
    }

    public static String slotName(long projectId, SyncProperties properties) {
        String name = slotPrefix(properties) + projectId;
        if (!isSafeSlotName(name)) {
            throw new IllegalStateException("PG replication slot name '" + name
                    + "' is outside PostgreSQL's [a-z0-9_] whitelist — fix"
                    + " sync.cdc.pg.slot-prefix to lowercase letters/digits/underscore");
        }
        return name;
    }

    private static String slotPrefix(SyncProperties properties) {
        String prefix = properties == null || properties.getCdc() == null
                || properties.getCdc().getPg() == null ? null
                : properties.getCdc().getPg().getSlotPrefix();
        return prefix == null || prefix.isBlank() ? "jync_" : prefix;
    }

    private static String publicationPrefix(SyncProperties properties) {
        String prefix = properties == null || properties.getCdc() == null
                || properties.getCdc().getPg() == null ? null
                : properties.getCdc().getPg().getPublicationPrefix();
        return prefix == null || prefix.isBlank() ? "jync_pub_" : prefix;
    }

    /**
     * Brings the pgoutput publication in line with the project's current table selection.
     * Called before every polling drain and every streaming cycle: auto-sync can add a
     * table between cycles, and a publication that still lists only the old tables would
     * silently omit the new one from the stream.
     */
    private void refreshPublicationIfNeeded(Connection conn) throws SQLException {
        if (!binaryOutput) {
            return;
        }
        String signature = currentPublicationSignature();
        if (signature.equals(publishedSignature)) {
            return;
        }
        ensurePublication(conn, publicationName, ctx);
        // Make the DDL durable before recording the signature; a later rollback of this
        // cycle's stream must not leave a signature for an undone publication.
        if (!conn.getAutoCommit()) {
            conn.commit();
        }
        publishedSignature = signature;
    }

    /**
     * Creates or updates the publication pgoutput needs. The selected tables come from the
     * project config; a legacy project with no explicit selection publishes ALL TABLES
     * (which needs a superuser). Permission failures surface with the remedy in the message.
     */
    /** Target clause shared by the real publication and the auto-probe publication. */
    private static String publicationTarget(Connection conn, SyncContext ctx, String plugin)
            throws SQLException {
        List<String> tables = ctx.getConfig() == null || ctx.getConfig().getTables() == null
                ? List.of() : new ArrayList<>(ctx.getConfig().getTables());
        if (tables.isEmpty() && ctx.getConfig() != null
                && ctx.getConfig().isObjectSelectionExplicit()) {
            throw new SQLException("binary logical decoding needs at least one selected table");
        }
        if (tables.isEmpty()) {
            return "ALL TABLES";
        }
        String sourceSchema = ctx.getSourceSchema();
        List<String[]> selected = new ArrayList<>(tables.size());
        for (String table : tables) {
            selected.add(new String[]{sourceSchema, table});
        }
        boolean partitionRoot = supportsPublishViaPartitionRoot(conn, plugin);
        boolean directPublication = partitionRoot || PgLogicalDialect.isGaussDb(conn);
        return "TABLE " + String.join(", ", qualifiedTablesForPublication(conn, selected,
                directPublication));
    }

    /**
     * Expands selected partitioned tables to their leaf partitions for publication on
     * servers that cannot publish a partitioned parent directly (KingbaseES, PG < 13).
     * Regular tables come back unchanged. A partitioned table with no leaf partition is
     * rejected with a clear message rather than sending an unsupported parent to
     * CREATE PUBLICATION.
     */
    static List<String[]> expandPublicationTables(Connection conn, List<String[]> tables)
            throws SQLException {
        if (tables == null || tables.isEmpty()) {
            return List.of();
        }
        // One round trip for every selected table: the recursive catalog walk runs on the
        // server for all roots at once instead of one query per table (a 200+ table
        // project would otherwise issue 200+ catalog round trips on publication refresh).
        List<String[]> inputs = new ArrayList<>(tables.size());
        StringBuilder roots = new StringBuilder();
        for (String[] table : tables) {
            if (table == null || table.length < 2 || table[1] == null || table[1].isBlank()) {
                continue;
            }
            int ord = inputs.size();
            if (roots.length() > 0) {
                roots.append(", ");
            }
            roots.append("(CAST(? AS integer), CAST(? AS text), CAST(? AS text))");
            String schema = table[0] == null || table[0].isBlank() ? "" : table[0];
            inputs.add(new String[]{String.valueOf(ord), schema, table[1]});
        }
        if (inputs.isEmpty()) {
            return List.of();
        }
        String sql = "WITH RECURSIVE roots(ord, schema_name, table_name) AS (VALUES "
                + roots + "), tree(ord, input_schema, input_table, oid, relname, nspname,"
                + " relkind) AS ("
                + " SELECT r.ord, r.schema_name, r.table_name, c.oid, c.relname, n.nspname,"
                + " c.relkind"
                + " FROM roots r"
                + " JOIN pg_class c ON c.relname = r.table_name"
                + " JOIN pg_namespace n ON n.oid = c.relnamespace"
                + " WHERE r.schema_name = '' OR n.nspname = r.schema_name"
                + " UNION ALL"
                + " SELECT t.ord, t.input_schema, t.input_table, ch.oid, ch.relname,"
                + " cn.nspname, ch.relkind"
                + " FROM tree t"
                + " JOIN pg_inherits i ON i.inhparent = t.oid"
                + " JOIN pg_class ch ON ch.oid = i.inhrelid"
                + " JOIN pg_namespace cn ON cn.oid = ch.relnamespace)"
                + " SELECT t.ord, t.input_schema, t.input_table, t.nspname, t.relname,"
                + " t.relkind,"
                + " EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhparent = t.oid)"
                + " AS has_children"
                + " FROM tree t ORDER BY t.ord";
        List<List<String[]>> rowsByOrd = new ArrayList<>(inputs.size());
        for (int i = 0; i < inputs.size(); i++) {
            rowsByOrd.add(new ArrayList<>());
        }
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            int idx = 1;
            for (String[] input : inputs) {
                ps.setInt(idx++, Integer.parseInt(input[0]));
                ps.setString(idx++, input[1]);
                ps.setString(idx++, input[2]);
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    int ord = rs.getInt(1);
                    if (ord < 0 || ord >= rowsByOrd.size()) {
                        continue;
                    }
                    rowsByOrd.get(ord).add(new String[]{rs.getString(4), rs.getString(5),
                            rs.getString(6), rs.getString(7)});
                }
            }
        }
        List<String[]> expanded = new ArrayList<>();
        for (int i = 0; i < inputs.size(); i++) {
            String[] input = inputs.get(i);
            List<String[]> rows = rowsByOrd.get(i);
            String[] original = new String[]{input[1], input[2]};
            if (rows.isEmpty()) {
                // Let the server report the missing/invalid table with its usual message.
                expanded.add(original);
                continue;
            }
            List<String[]> leaves = new ArrayList<>();
            boolean partitioned = false;
            for (String[] row : rows) {
                String relkind = row[2];
                boolean hasChildren = "t".equalsIgnoreCase(row[3])
                        || "true".equalsIgnoreCase(row[3]);
                if ("p".equals(relkind)) {
                    partitioned = true;
                }
                if (!hasChildren && !"p".equals(relkind)) {
                    leaves.add(new String[]{row[0], row[1]});
                }
            }
            if (leaves.isEmpty()) {
                if (partitioned) {
                    throw new SQLException("partitioned table " + input[2]
                            + " has no leaf partitions to publish; create a partition first");
                }
                expanded.add(original);
            } else {
                expanded.addAll(leaves);
            }
        }
        return expanded;
    }

    static List<String> qualifiedTablesForPublication(Connection conn, List<String[]> tables,
                                                      boolean publishViaPartitionRoot)
            throws SQLException {
        List<String[]> actual = publishViaPartitionRoot ? tables
                : expandPublicationTables(conn, tables);
        List<String> quoted = new ArrayList<>(actual.size());
        java.util.Set<String> seen = new java.util.LinkedHashSet<>();
        for (String[] table : actual) {
            if (table == null || table.length < 2 || table[1] == null || table[1].isBlank()) {
                continue;
            }
            String q = quotePgQualified(table[0], table[1]);
            if (seen.add(q)) {
                quoted.add(q);
            }
        }
        if (quoted.isEmpty()) {
            throw new SQLException("binary logical decoding has no publishable selected table");
        }
        return quoted;
    }

    private void ensurePublication(Connection conn, String publication, SyncContext ctx)
            throws SQLException {
        String target = publicationTarget(conn, ctx, decodingPlugin);
        boolean tablesSpecified = !"ALL TABLES".equals(target);
        String quotedPub = quotePgIdentifier(publication);
        boolean partitionRoot = supportsPublishViaPartitionRoot(conn);
        boolean exists = false;
        boolean allTables = false;
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT puballtables FROM pg_publication WHERE pubname = ?")) {
            ps.setString(1, publication);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    exists = true;
                    allTables = rs.getBoolean(1);
                }
            }
        }
        try (Statement st = conn.createStatement()) {
            if (exists && allTables && !tablesSpecified) {
                // Already publishes exactly what this project needs; still make sure the
                // partition-root option is on for PG13+ (it may be a publication created by
                // an older Jync version or by hand). A legacy hand-made ALL TABLES
                // publication may not be owned by the replication user — keep the old
                // working behavior and only warn instead of parking on the optional ALTER.
                if (partitionRoot) {
                    try {
                        st.execute("ALTER PUBLICATION " + quotedPub
                                + " SET (publish_via_partition_root = true)");
                    } catch (SQLException e) {
                        log.warn("PG publication '{}' does not enable publish_via_partition_root"
                                + " and could not be altered ({}); partitioned tables may emit"
                                + " leaf partition names", publication, e.getMessage());
                    }
                }
                return;
            }
            if (exists && (!tablesSpecified || allTables)) {
                if (kingbaseSource && PLUGIN_SYSLOGICAL_OUTPUT.equals(decodingPlugin)) {
                    // KingbaseES syslogical_output caches the publication resolved when the
                    // slot was created; a dropped/recreated publication has a new OID and
                    // the slot can never resolve it again. Refuse the switch instead of
                    // silently breaking a live slot.
                    throw new SQLException("KingbaseES syslogical_output cannot switch existing"
                            + " publication " + quotedPub + " between ALL TABLES and an"
                            + " explicit table list without recreating the publication;"
                            + " keep the current publication mode or release the replication"
                            + " slot and rebuild the baseline");
                }
                // ALTER cannot turn a FOR ALL TABLES publication into an explicit table
                // list (PostgreSQL rejects SET TABLE on it), nor reliably switch an
                // existing publication to ALL TABLES on every supported version; recreate.
                // No stream is attached at this point (checked before a cycle starts).
                st.execute("DROP PUBLICATION " + quotedPub);
                exists = false;
            }
            st.execute((exists ? "ALTER PUBLICATION " + quotedPub + " SET "
                    : "CREATE PUBLICATION " + quotedPub + " FOR ") + target);
            if (partitionRoot) {
                // Emit changes for a partitioned table with the root table's identity/schema
                // instead of the leaf partition's name. Without this, selecting the parent
                // publishes leaf tables and events are silently filtered out as unselected.
                st.execute("ALTER PUBLICATION " + quotedPub
                        + " SET (publish_via_partition_root = true)");
            }
        } catch (SQLException e) {
            throw new SQLException("binary logical decoding needs a publication; configuring " + quotedPub
                    + " failed (the replication user needs CREATE on the database and"
                    + " ownership of the published tables): " + e.getMessage(), e);
        }
    }

    /**
     * Whether this pgoutput source supports {@code publish_via_partition_root} (PG 13+).
     * Restrict to the native PostgreSQL driver/product so Kingbase/openGauss publications,
     * which may not implement the option, are never altered with it.
     */
    private boolean supportsPublishViaPartitionRoot(Connection conn) {
        return supportsPublishViaPartitionRoot(conn, decodingPlugin);
    }

    static boolean supportsPublishViaPartitionRoot(Connection conn, String plugin) {
        if (!PLUGIN_PGOUTPUT.equals(plugin)) {
            return false;
        }
        try {
            java.sql.DatabaseMetaData md = conn.getMetaData();
            if (md == null) {
                return false;
            }
            String product = md.getDatabaseProductName();
            return product != null
                    && product.toLowerCase(Locale.ROOT).contains("postgresql")
                    && md.getDatabaseMajorVersion() >= 13;
        } catch (SQLException | RuntimeException e) {
            return false;
        }
    }

    /** Publication signature with a one-entry cache for unchanged table selections. */
    private String currentPublicationSignature() {
        com.qqmu.jync.dto.SyncConfig config = ctx.getConfig();
        if (config == null) {
            return "none";
        }
        java.util.Set<String> tables = config.getTables();
        if (tables == null) {
            return publicationSignature(ctx);
        }
        boolean explicit = config.isObjectSelectionExplicit();
        // Compare the copied content, not the Set reference: auto-sync mutates the same
        // Set instance in place, and a same-size replacement would otherwise keep a stale
        // publication signature (and skip refreshing the publication).
        long nowNs = System.nanoTime();
        if (cachedPublicationSignature != null && explicit == signatureExplicit) {
            // Idle projects call this every 500 ms: trust the live Set identity+size for at
            // most 30 s, then re-verify content so an in-place same-size replacement cannot
            // leave the publication stale forever.
            if (tables == signatureSource && tables.size() == signatureSourceSize
                    && nowNs - lastSignatureVerifyNs < 30_000_000_000L) {
                return cachedPublicationSignature;
            }
            if (signatureTables != null && signatureTables.equals(tables)) {
                signatureSource = tables;
                signatureSourceSize = tables.size();
                lastSignatureVerifyNs = nowNs;
                return cachedPublicationSignature;
            }
        }
        lastSignatureVerifyNs = nowNs;
        String computed = publicationSignature(ctx);
        signatureTables = new java.util.HashSet<>(tables);
        signatureSource = tables;
        signatureSourceSize = tables.size();
        signatureExplicit = explicit;
        cachedPublicationSignature = computed;
        return computed;
    }

    private static String publicationSignature(SyncContext ctx) {
        if (ctx.getConfig() == null) {
            return "none";
        }
        java.util.Set<String> tables = ctx.getConfig().getTables();
        if (tables == null || tables.isEmpty()) {
            return ctx.getConfig().isObjectSelectionExplicit() ? "none" : "ALL";
        }
        List<String> sorted = new ArrayList<>(tables);
        java.util.Collections.sort(sorted);
        return String.join(",", sorted);
    }

    private static String quotePgIdentifier(String name) {
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }

    /**
     * Publication list entry for the {@code publication_names} slot option: plain
     * lower-case identifiers keep their historical unquoted form (maximally compatible with
     * PG-family forks); anything with upper case/special characters is quoted so it is not
     * folded or split by PostgreSQL's identifier-list parser.
     */
    static String publicationOptionName(String name) {
        if (name == null || name.isEmpty()) {
            return name;
        }
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_')) {
                return quotePgIdentifier(name);
            }
        }
        return name;
    }

    private static String quotePgQualified(String schema, String table) {
        String quotedTable = quotePgIdentifier(table);
        return schema == null || schema.isBlank() ? quotedTable
                : quotePgIdentifier(schema) + "." + quotedTable;
    }

    /** Best-effort publication release; missing publications are ignored. */
    private static void dropPublicationQuietly(Connection conn, long projectId,
                                               SyncProperties properties) {
        dropPublicationQuietly(conn, projectId, null, properties);
    }

    private static void dropPublicationQuietly(Connection conn, long projectId,
                                               String recordedPublication,
                                               SyncProperties properties) {
        String configured = publicationPrefix(properties) + projectId;
        dropPublicationByName(conn, configured);
        if (recordedPublication != null && !recordedPublication.isBlank()
                && !recordedPublication.equals(configured)) {
            dropPublicationByName(conn, recordedPublication);
        }
    }

    /** Best-effort exact-name publication release; returns false when the drop failed. */
    static boolean dropPublicationByName(Connection conn, String name) {
        try (Statement st = conn.createStatement()) {
            st.execute("DROP PUBLICATION IF EXISTS " + quotePgIdentifier(name));
            log.info("Released PG publication '{}'", name);
            return true;
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not release PG publication '{}': {}", name, e.getMessage());
            return false;
        }
    }

    /**
     * Best-effort slot release for every path that leaves the slot with no consumer: the
     * project is deleted, its capture strategy moves away from PG logical decoding, or its
     * source moves to another server. A replication slot outlives the process that created
     * it — left behind, the source keeps WAL for it forever and the disk fills on account
     * of a project nobody looks at anymore.
     *
     * <p>Never throws — an unreachable source must not block the local change; the failure
     * is a WARN a DBA can act on (drop the slot by hand). Callers own the connection's
     * lifecycle, and must have stopped the consumer first: PG refuses to drop a slot that
     * is still active (55006).
     */
    public static boolean dropSlotQuietly(Connection conn, long projectId,
                                          SyncProperties properties) {
        return dropSlotQuietly(conn, projectId, null, properties);
    }

    /**
     * Releases a specific slot name when the project was baselined under an older
     * {@code slot-prefix} (recorded in {@code CdcPosition.pgSlotName}). Without this the
     * release would compute today's configured name, miss the old slot, and leave it
     * pinning WAL forever after the recorded name is deleted.
     *
     * @return true when the slot is gone (dropped, or already absent); false when the drop
     *         could not be completed and a later sweep/retry should try again
     */
    public static boolean dropSlotQuietly(Connection conn, long projectId, String recordedSlot,
                                          SyncProperties properties) {
        return dropSlotQuietly(conn, projectId, recordedSlot, null, properties);
    }

    /**
     * Releases a slot and the publication(s) it used; {@code recordedPublication} covers a
     * publication-prefix change made after the baseline.
     */
    public static boolean dropSlotQuietly(Connection conn, long projectId, String recordedSlot,
                                          String recordedPublication,
                                          SyncProperties properties) {
        // slotName() inside the try: P2-10 validation throws IllegalStateException for
        // an off-whitelist prefix, and the "never blocks the caller" contract still holds
        // — the WARN names the prefix instead of the slot.
        String slotName = null;
        try {
            // Validate the prefix before sending ANY SQL (P2-10): an invalid configuration
            // must never block project deletion.
            slotName = slotName(projectId, properties);
            if (recordedSlot != null && !recordedSlot.isBlank()
                    && !recordedSlot.equals(slotName)) {
                if (!isSafeSlotName(recordedSlot)) {
                    throw new IllegalStateException("PG replication slot name '" + recordedSlot
                            + "' is outside PostgreSQL's [a-z0-9_] whitelist");
                }
                slotName = recordedSlot;
            }
            // Drop the publication only after the slot is confirmed gone: if the slot
            // drop fails (typically 55006 because a consumer still holds it), the old
            // slot survives, and a KingbaseES syslogical_output slot cannot resolve a
            // publication that was recreated after the slot was created.
            try (Statement st = conn.createStatement()) {
                // pg_drop_replication_slot drops by name across the whole cluster, while
                // pg_replication_slots lists every database's slots. Check the slot belongs
                // to THIS database first so releasing a project in one database can never
                // drop another database's slot that happens to share the project id (for
                // example a second Jync deployment on the same PostgreSQL server).
                String quotedSlot = slotName.replace("'", "''");
                Boolean ownedByThisDatabase = null;
                try (ResultSet rs = st.executeQuery(
                        "SELECT database = current_database() FROM pg_replication_slots"
                                + " WHERE slot_name = '" + quotedSlot + "'")) {
                    if (!rs.next()) {
                        log.debug("PG replication slot '{}' of project {} is already gone —"
                                + " nothing to release", slotName, projectId);
                    } else {
                        ownedByThisDatabase = rs.getBoolean(1);
                    }
                }
                if (ownedByThisDatabase == null) {
                    // Slot already absent; fall through to clean up any leftover
                    // publication (IF EXISTS, and also covers a project-level pgoutput
                    // override while the deployment default is test_decoding).
                } else if (!ownedByThisDatabase) {
                    log.warn("Not dropping PG replication slot '{}' of project {}: the slot"
                            + " belongs to another database on the same server",
                            slotName, projectId);
                    return false;
                } else {
                    st.execute("SELECT pg_drop_replication_slot('" + quotedSlot + "')");
                    log.info("Released PG replication slot '{}' of project {}",
                            slotName, projectId);
                }
            }
            dropPublicationQuietly(conn, projectId, recordedPublication, properties);
            return true;
        } catch (SQLException e) {
            // 42704 undefined_object: there was nothing to drop — the project never ran
            // CDC, a DBA cleaned up already, or an earlier release did. Warning here would
            // train operators to ignore the one line that matters (a slot that still
            // exists and keeps accumulating WAL). The slot is gone, so the leftover
            // publication can be cleaned up as well.
            if ("42704".equals(e.getSQLState())) {
                log.debug("PG replication slot '{}' of project {} is already gone —"
                        + " nothing to release", slotName, projectId);
                dropPublicationQuietly(conn, projectId, recordedPublication, properties);
                return true;
            }
            // 55006 object_in_use: the consumer has not fully exited yet. "Drop it by
            // hand" is an instruction PG itself refuses to honour for an active slot, so
            // name the real cause instead.
            String hint = "55006".equals(e.getSQLState())
                    ? "the slot is still in use — stop the project's consumer and retry"
                    : "drop it by hand or the source WAL will grow without bound";
            log.warn("Could not release PG replication slot '{}' on the source (project {}):"
                    + " {} — {}", slotName, projectId, e.getMessage(), hint);
            return false;
        } catch (RuntimeException e) {
            // slotName() validation (P2-10) throws for an off-whitelist prefix; the WARN
            // then names the prefix problem instead of a slot.
            log.warn("Could not release the PG replication slot of project {}: {}",
                    projectId, e.getMessage());
            return false;
        }
    }

    /**
     * One WARN per (table, missing-column set) for rows the binding cannot apply whole.
     * The panel's {@code unsupportedTables} set is the persistent signal; this line is the
     * actionable one — nothing else tells the operator why a table stopped receiving
     * changes, or which source DDL triggered it.
     */
    private final Map<String, String> droppedColumnWarnings = new ConcurrentHashMap<>();

    private void warnDroppedColumns(String table, List<String> dropped) {
        String description = String.join(", ", dropped);
        if (description.equals(droppedColumnWarnings.put(table, description))) {
            return;
        }
        log.warn("PG slot rows on {} carry column(s) [{}] absent from fresh source metadata"
                + " (the row was committed before a DROP COLUMN, or the reader no longer"
                + " reports them); projecting those values away and applying the rest",
                table, description);
    }

    private void warnAbsentColumns(String table, List<String> absent) {
        String description = String.join(", ", absent);
        if (description.equals(absentColumnWarnings.put(table, description))) {
            return;
        }
        stats.addUnsupportedTable(table);
        log.warn("PG slot rows on {} omit column(s) [{}] that the source metadata still"
                + " reports — applying them would overwrite the target's values with NULL,"
                + " so they are being SKIPPED (counted on the panel). This happens when the"
                + " stream replays a row committed before a source ADD COLUMN; if it"
                + " persists, rebuild the CDC baseline so the binding and the stream agree",
                table, description);
    }

    /**
     * Counts one change the stream could not deliver completely (an unchanged TOASTed value
     * that no update-only statement could recover) and warns with the table name, throttled
     * per table: a hot table would otherwise flood the log.
     */
    private void recordMissingLobSkip(String qualifiedTable, String reason) {
        String tableKey = qualifiedTable == null ? "(unknown table)" : qualifiedTable;
        CdcRuntimeStats.MissingLobHit hit = stats.recordMissingLob(tableKey,
                properties.getLob().getMetricsLogIntervalMs());
        if (hit.warnDue()) {
            log.warn("{} change(s) on {} skipped so far: {} — the value is not in the logical"
                    + " stream, so the target keeps its previous version; run a full sync of"
                    + " the table to catch up.", hit.count(), tableKey, reason);
        } else {
            log.debug("Skipping PG slot row on {}: {}", tableKey, reason);
        }
        stats.addSkippedUnsupported(1);
    }

    private void recordMissedPartialUpdates(CdcTableBinding binding, int missed) {
        CdcTargetCapabilities.recordMissedPartialUpdates(stats, binding, missed,
                properties.getLob().getMetricsLogIntervalMs(), log);
    }


    private boolean parseStrikeOut() {
        return parseFailures.get() > MAX_PARSE_FAILURES;
    }

    /** F-10:> 5 consecutive failing drain cycles with no applied transaction between. */
    private boolean applyStrikeOut() {
        return applyFailures.get() > MAX_APPLY_FAILURES;
    }

    private void fatalStop(long projectId, Throwable failure, CdcFailureClassifier.Kind kind) {
        if (!running || Thread.currentThread().isInterrupted()) {
            log.info("PG consumer for project {} is stopping; not parking it in ERROR",
                    projectId);
            return;
        }
        String label;
        if (kind != CdcFailureClassifier.Kind.TRANSIENT) {
            label = kind.name();
        } else if (applyStrikeOut()) {
            // 每周期都失败但分类 TRANSIENT(典型:目标表缺列,42703):重试在同一毒
            // 事务上空转,等人处置结构漂移。
            label = "APPLY_STRIKE_OUT";
        } else {
            label = "PARSE_STRIKE_OUT";
        }
        String detail = label + ": " + (failure == null
                ? parseStrikeOutDetail()
                : CdcFailureClassifier.describe(failure));
        stats.setLastError(detail);
        taskStore.recordCdcFailure(projectId, detail);
        stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                ChangeType.ERROR, detail, false, 0L);
        log.error("PG consumer for project {} parking in ERROR — {}", projectId, detail);
    }

    private String parseStrikeOutDetail() {
        String reason = lastParseFailureReason;
        if (reason == null || reason.isBlank()) {
            return "repeated PG failures";
        }
        String sample = lastParseFailureSample;
        return "repeated PG failures: " + reason
                + (sample == null || sample.isBlank() ? "" : " (sample: " + sample + ")");
    }

    private static String truncate(String s, int max) {
        if (s == null) return "";
        return s.length() <= max ? s : s.substring(0, max) + "...";
    }

    private static void closeQuietly(AutoCloseable c) {
        if (c != null) {
            try { c.close(); } catch (Exception ignored) { }
        }
    }

    /** Writes the throttled position; a failure here must never fail the cycle. */
    private void flushPosition(Long projectId) {
        try {
            positionStore.flush(projectId);
        } catch (RuntimeException e) {
            log.warn("Could not flush the CDC position for project {}: {}",
                    projectId, e.getMessage());
        }
    }

    @Override
    public void requestStop() {
        running = false;
        // Do not close the source connection here: it will be closed in the finally block
        // after the drain loop exits. Closing it mid-flight causes "Connection closed"
        // exceptions that are misclassified as fatal when stopping normally. Cancelling the
        // statement is different: the drain's own error path handles it, and without it a
        // poll blocked in the driver would keep the stop (and a waiting re-baseline) parked
        // until the driver's socket timeout.
        Statement active = activeStatement;
        if (active != null) {
            try {
                active.cancel();
            } catch (SQLException | RuntimeException ignored) {
                // Already closed, or the driver does not support cancel — the stop flag
                // still takes effect as soon as the call returns.
            }
        }
        PgReplicationBridge.Stream stream = activeStream;
        if (stream != null) {
            // Closing the stream is the only way to unblock a read that is waiting for
            // the next WAL message; the loop itself also checks `running` between reads.
            stream.close();
        }
    }

    /**
     * Per-table binding cache — PG lower-cases unquoted identifiers; the caller passes
     * the already-lower-case "{@code schema.table}" qualified name from the slot stream.
     */
    private final class BindingSupplier {

        /**
         * Cached resolutions keyed by "{@code schema.table}"; a table that cannot be applied
         * is cached too (with a null binding): without that, every row event of a no-PK/hot
         * table re-opens a source connection, re-reads metadata and logs the same WARN — the
         * exact storm SqlServerCdcConsumer's sentinel prevents.
         */
        private final Map<String, Resolution> cache = new ConcurrentHashMap<>();
        /** Tables already warned as unmappable; rechecks stay silent until mapped again. */
        private final Set<String> warnedUnmappable = ConcurrentHashMap.newKeySet();

        Resolution resolve(String qualified) {
            Resolution cached = cache.get(qualified);
            if (cached != null && (cached.binding != null
                    || !cached.recheckDue(System.currentTimeMillis()))) {
                return cached;
            }
            return read(qualified);
        }

        /**
         * Re-read after the stream contradicted the cached column list (see the caller).
         * Always re-reads: the caller aborts the cycle when the fresh metadata still does
         * not cover the row, so a per-row metadata storm is impossible.
         */
        Resolution refresh(String qualified) {
            return read(qualified);
        }

        private Resolution read(String qualified) {
            String[] parts = PgTestDecodingParser.splitQualifiedTable(qualified);
            String schema = parts[0] == null ? "public" : parts[0];
            String table = parts[1];
            Resolution resolution;
            try (Connection conn = openMetadataConnection()) {
                MetadataReader reader = ctx.getSourceReader();
                TableMeta meta = reader.readTable(conn, schema, table);
                if (meta == null || !meta.hasPrimaryKey()) {
                    // The 10-minute unmappable recheck exists to notice a later ADD PRIMARY
                    // KEY. Logging every recheck repeated the same WARN forever for a table
                    // that simply stays keyless; warn once per unmappable spell instead.
                    CdcTableBinding targetBinding = meta == null ? null
                            : CdcTableBinding.of(schema, table, meta,
                                    ctx.getConfig().targetTableName(meta.getName()),
                                    Collections.emptyMap());
                    if (warnedUnmappable.add(qualified)) {
                        log.warn("PG 无法映射源表 {}.{}（源表不存在或没有主键），已跳过该表的数据变更",
                                schema, table);
                    } else {
                        log.debug("PG 源表 {}.{} 仍无法映射（缺少主键或不存在），继续跳过",
                                schema, table);
                    }
                    resolution = Resolution.unmappable(System.currentTimeMillis(),
                            targetBinding);
                } else {
                    warnedUnmappable.remove(qualified);
                    CdcTableBinding b = CdcTableBinding.of(schema, table, meta,
                            ctx.getConfig().targetTableName(meta.getName()),
                            Collections.emptyMap());
                    resolution = Resolution.of(b);
                }
            } catch (SQLException e) {
                throw new IllegalStateException(
                        "PG metadata read failed for " + qualified, e);
            }
            // The logical stream has no DDL event: this metadata read (startup, or the
            // refresh caused by a row whose shape changed) is the only notice that the
            // source gained a column. Align the target here, outside every apply
            // transaction, so the first write carrying the new column succeeds instead of
            // projecting it away forever.
            if (resolution.binding != null) {
                CdcTargetColumnAutoAdd.addMissingNullableColumns(ctx, resolution.binding, stats);
            }
            cache.put(qualified, resolution);
            return resolution;
        }
    }

    /**
     * Metadata connection for binding reads. The polling drain already holds one source
     * pool connection with an open cursor; when the pool is saturated (notably a size-1
     * pool) borrowing another would wait until timeout and replay the same row forever.
     * Use a short-lived unpooled connection in that case and fall back to the pool when a
     * fresh open is not possible.
     */
    private Connection openMetadataConnection() throws SQLException {
        DatabaseConfig source = ctx == null ? null : ctx.getSourceConfig();
        if (source != null && dataSourceManager.isPoolSaturated(source)) {
            try {
                Connection fresh = dataSourceManager.openFreshConnection(source);
                if (fresh != null) {
                    return fresh;
                }
            } catch (SQLException | RuntimeException e) {
                log.debug("Could not open a fresh metadata connection for project {}: {}",
                        project.getId(), e.getMessage());
            }
        }
        return dataSourceManager.getConnection(source);
    }

    /**
     * A short-lived connection for the streaming idle flush. On KingbaseES the binary peek
     * leaks a relcache callback per invocation on the backend, so it must never run on a
     * pooled connection; a fresh connection is closed at the end of the flush instead.
     */
    private Connection openIdleFlushConnection() throws SQLException {
        if (kingbaseSource && dataSourceManager != null && ctx != null
                && ctx.getSourceConfig() != null) {
            Connection fresh = dataSourceManager.openFreshConnection(ctx.getSourceConfig());
            if (fresh != null) {
                return fresh;
            }
        }
        return openMetadataConnection();
    }

    /**
     * One table's cached metadata plus the column set it describes. The caller compares that
     * set against each decoded row: logical replication carries no DDL, so a row whose
     * columns disagree with the cache is the only evidence that the source schema moved.
     */
    static final class Resolution {
        final CdcTableBinding binding;
        /**
         * Binding usable for table-level operations (TRUNCATE) even when the table has no
         * primary key and {@link #binding} is intentionally null for row events.
         */
        final CdcTableBinding targetBinding;
        private final Set<String> columns;
        /** When an "unmappable" verdict was formed; unused for a real binding. */
        private final long createdAtMillis;

        private Resolution(CdcTableBinding binding, CdcTableBinding targetBinding,
                           Set<String> columns, long createdAtMillis) {
            this.binding = binding;
            this.targetBinding = targetBinding;
            this.columns = columns;
            this.createdAtMillis = createdAtMillis;
        }

        static Resolution of(CdcTableBinding binding) {
            return new Resolution(binding, binding,
                    new LinkedHashSet<>(binding.columnNames()), 0L);
        }

        static Resolution unmappable(long createdAtMillis) {
            return unmappable(createdAtMillis, null);
        }

        static Resolution unmappable(long createdAtMillis, CdcTableBinding targetBinding) {
            return new Resolution(null, targetBinding, Collections.emptySet(), createdAtMillis);
        }

        /** See {@link #BINDING_UNMAPPABLE_RECHECK_MS}. */
        boolean recheckDue(long nowMillis) {
            return binding == null && nowMillis - createdAtMillis >= BINDING_UNMAPPABLE_RECHECK_MS;
        }

        /**
         * INSERT and UPDATE carry every live column of the table (test_decoding prints the
         * whole new tuple), so the sets must be equal — that is what catches both an added
         * and a dropped column. A DELETE under REPLICA IDENTITY DEFAULT carries the key
         * columns only, so it only has to be a subset.
         */
        /** Every value-present column of the change is known to the binding. */
        boolean coversChangeValues(PgTestDecodingParser.ParsedChange change) {
            if (binding == null) {
                return false;
            }
            if (change.row instanceof CompactRow compact) {
                if (compact.overflowEntries() == null
                        && (compact.schema == binding.rowSchema()
                                || compact.schema.sameColumns(binding.rowSchema()))) {
                    return true;
                }
                return compact.hasOnlyKeysIn(columns);
            }
            return columns.containsAll(change.row.keySet());
        }

        boolean describes(PgTestDecodingParser.ParsedChange change) {
            if (binding == null) {
                return true;
            }
            if (change.op == PgTestDecodingParser.Op.DELETE) {
                if (change.row instanceof CompactRow compact) {
                    return compact.hasOnlyKeysIn(columns);
                }
                return columns.containsAll(change.row.keySet());
            }
            if (change.op == PgTestDecodingParser.Op.UPDATE
                    && !change.unchangedColumns.isEmpty()) {
                // The stream cannot print unchanged TOASTed values, so they are absent from
                // the row by design. Their names still have to match the binding. Check in
                // place: a per-row HashSet allocated on every partial-TOAST update was the
                // hot-path cost of this guard.
                Set<String> unchanged = change.unchangedColumns;
                if (change.row.size() + unchanged.size() < columns.size()) {
                    return false;
                }
                for (String column : binding.columnNames()) {
                    if (!change.row.containsKey(column) && !unchanged.contains(column)) {
                        return false;
                    }
                }
                if (change.row instanceof CompactRow compact) {
                    return compact.hasOnlyKeysIn(columns);
                }
                for (String key : change.row.keySet()) {
                    if (key == null || !columns.contains(key)) {
                        return false;
                    }
                }
                return true;
            }
            if (change.row instanceof CompactRow compact) {
                // Parser rows share one RowSchema per column order, binding another; when
                // the ordered names match this is the common full-image case. Comparing the
                // two name arrays avoids a HashSet lookup per column on every row.
                if (compact.overflowEntries() == null
                        && (compact.schema == binding.rowSchema()
                                || compact.schema.sameColumns(binding.rowSchema()))) {
                    return true;
                }
                return compact.hasSameKeysAs(columns);
            }
            return columns.equals(change.row.keySet());
        }

        /**
         * Columns the applier would have to bind but the row does not carry — binding them
         * means an explicit NULL, which overwrites whatever the target already holds. A
         * DELETE only binds its primary keys, so only those have to be present; an
         * INSERT/UPDATE binds every binding column. Extra columns in the row are harmless
         * (they are simply not applied) and are not reported here — that direction is what
         * {@link #describes} handles by triggering the metadata refresh.
         */
        List<String> absentColumns(PgTestDecodingParser.ParsedChange change) {
            if (binding == null) {
                return List.of();
            }
            List<String> required = change.op == PgTestDecodingParser.Op.DELETE
                    ? binding.pkNames() : binding.columnNames();
            List<String> absent = null;
            for (String column : required) {
                if (change.row.containsKey(column)) {
                    continue;
                }
                // An UPDATE may omit a TOASTed column this statement did not modify: the
                // target keeps its current value. A key column is never excused — without
                // the key the update cannot locate the row.
                if (change.op == PgTestDecodingParser.Op.UPDATE
                        && !containsIgnoreCase(binding.pkNames(), column)
                        && containsIgnoreCase(change.unchangedColumns, column)) {
                    continue;
                }
                if (absent == null) {
                    absent = new ArrayList<>();
                }
                absent.add(column);
            }
            return absent == null ? List.of() : absent;
        }
    }
}
