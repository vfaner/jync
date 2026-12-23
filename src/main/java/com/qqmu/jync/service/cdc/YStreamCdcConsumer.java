package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.cdc.YStreamEvent.Kind;
import com.qqmu.jync.service.cdc.YStreamEvent.Operation;
import com.qqmu.jync.service.cdc.YStreamPositionCodec.YStreamPosition;
import com.qqmu.jync.service.cdc.YStreamServiceLifecycle.Outcome;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.sync.LockLostException;
import com.qqmu.jync.service.lob.LobSpillStore;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

import lombok.extern.slf4j.Slf4j;

/**
 * Long-lived YashanDB YStream CDC pipeline (v1.9.0).
 *
 * <p>Shape mirrors {@link LogMinerCdcConsumer} / {@link PgLogicalCdcConsumer}: baseline gate →
 * endless drain loop with lease renewal at the top, {@code requestStop()} as the quiet exit,
 * fatal-stop on non-transient verdicts, catch-all quiet-vs-park distinction, lease release
 * and an INFO stop line in the {@code finally} block.
 *
 * <p>What YStream changes:
 * <ul>
 *   <li>the stream carries its own transaction boundaries ({@code YSTREAM_XACT} BEGIN /
 *       COMMIT / SAVEPOINT / ROLLBACK_TO_SAVEPOINT), so the buffer is a fold plus a savepoint
 *       stack ({@link YStreamTransactionAssembler}) — no SCN-change batching heuristic;</li>
 *   <li>the position is a five-tuple packed into {@code cdc_position.lsn}
 *       ({@link YStreamPositionCodec}); Jync is the authority, never the server's periodic
 *       checkpoint;</li>
 *   <li>the service lifecycle is decided once per run ({@link YStreamServiceLifecycle}); a
 *       reconnect only re-opens the client at the last committed position;</li>
 *   <li>anything the stream cannot deliver whole (a chunked LOB row) parks the project —
 *       half a transaction applied is worse than none.</li>
 * </ul>
 *
 * <p>Position discipline (data-first): one source transaction = one target commit → lease
 * re-check → {@code advanceLsn}. A crash between commit and advanceLsn replays the
 * transaction; upserts are idempotent.
 */
@Slf4j
public final class YStreamCdcConsumer implements ManagedCdcConsumer {

    /** Consecutive failed APPLY cycles before the project parks (mirrors the other engines). */
    static final int MAX_APPLY_FAILURES = 5;

    /**
     * Extra idle pause between cycles. Zero by default: a healthy stream stays open across
     * its check points, so the loop only circles after a failure, where the reconnect
     * backoff already paces it. A project-level {@code cdcIdlePollMs} override is honored
     * as an extra pause.
     */
    private static final long ENGINE_IDLE_POLL_MS = 0L;

    /**
     * How often one table+operation may repeat the "row carries no primary-key image"
     * warning. A missing key image loses every row of that operation, so the counter and
     * one line per table are enough; a warning per row would flood the log.
     */
    private static final long UNMAPPABLE_WARN_INTERVAL_MS = 300_000L;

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
    private final YStreamClientFactory clientFactory;
    private final YStreamServiceLifecycle lifecycle;
    private final YStreamServiceOpsFactory opsFactory;

    private final CdcTargetTransactionFactory targetTransactions;
    /**
     * Targeted repair for a deleted target table; null when the engine was built without
     * it (tests, hand-built consumers) — then a missing table parks instead of looping.
     */
    private final CdcTargetRepairService targetRepair;
    private final YStreamTransactionAssembler tx = new YStreamTransactionAssembler();
    /** Owns the files of the buffered transaction(s); reset when their rows are consumed. */
    private final CdcSpillerHolder spillers = new CdcSpillerHolder();
    private final LazyLobSpillStore lobSpillStore = new LazyLobSpillStore();
    /** Cross-transaction group commit window, or null when the opt-in is off. */
    private final CdcGroupWindow groupWindow;
    /** True only when an MQ target explicitly requested UPDATE before-images. */
    private boolean includeBefore;
    /** Early per-value before-image byte cap (0 when before is not requested). */
    private int beforeImageMaxBytes;
    /** Position of the last transaction folded into {@link #groupWindow}. */
    private YStreamPosition groupPosition;
    /** When the current group received its first transaction; 0 while empty. */
    private long groupStartedAtMs;
    /** Shared budget charged by the currently open group window (released when it flushes). */
    private long groupChargedRows;
    private long groupChargedBytes;
    /** Replaced after an escalation so the replay uses the raised limit. */
    private CdcTransactionBudget budget;
    private final CdcChangeWindowLogger windowLogger;
    private final BindingSupplier bindings = new BindingSupplier();
    /** Last time each table+operation warned about a keyless row; see {@link #skipWithoutKey}. */
    private final Map<String, Long> unmappableWarnedAt = new ConcurrentHashMap<>();
    /** Test seam for the warning throttle. */
    private LongSupplier clock = System::currentTimeMillis;

    private volatile boolean running = true;

    /**
     * Last source-catalog scan for tables created after auto-sync was enabled. A table the
     * YStream service does not cover never produces a row, so the catalog is asked once a
     * minute instead of waiting for a change that cannot arrive.
     */
    private volatile long lastAutoSyncCheckMs;

    /** Service the current stream is attached to; the drain loop's auto-sync scan needs it. */
    private volatile String activeServiceName;
    /** The open stream; {@code requestStop()} closes it so a blocking poll returns at once. */
    private volatile YStreamClientAdapter currentAdapter;

    private final AtomicReference<Throwable> lastFailure = new AtomicReference<>();
    private final AtomicInteger applyFailures = new AtomicInteger();
    private final AtomicLong connectedAtNs = new AtomicLong();
    /** Whether THIS cycle failed while writing the target (only those count towards the cap). */
    private boolean applyFailedThisCycle;

    private CdcReconnectBackoff backoff;
    /** Where the next client opens; the last committed position (or the baseline anchor). */
    private YStreamPosition attachFrom;
    /** Last position seen on any LCR — a COMMIT without one still checkpoints here. */
    private YStreamPosition lastSeen;
    /** The last position reported to the open stream; never ahead of {@link #attachFrom}. */
    private YStreamPosition acknowledged;
    /** Throttles acknowledgements (and their synchronous durable flush) to once per second. */
    private long lastAckAtMs;
    /** Budget totals at the current source transaction's BEGIN (for discard release). */
    private long transactionBudgetStartRows;
    private long transactionBudgetStartBytes;
    /** True between a source BEGIN and its COMMIT; a new BEGIN then means rollback/discard. */
    private boolean sourceTransactionOpen;

    public YStreamCdcConsumer(Project project, SyncLockService.LockHandle lock,
                              SyncContext ctx, CdcPositionStore positionStore,
                              CdcBaselineService baselineService, SyncTaskStore taskStore,
                              SyncStateWriter stateWriter, DataSourceManager dataSourceManager,
                              CdcRuntimeStats stats, SyncProperties properties,
                              YStreamClientFactory clientFactory,
                              YStreamServiceLifecycle lifecycle) {
        this(project, lock, ctx, positionStore, baselineService, taskStore, stateWriter,
                dataSourceManager, stats, properties, clientFactory, lifecycle,
                JdbcYStreamServiceOps::new,
                new CdcTargetTransactionFactory(stats, properties.getQueryTimeoutSeconds(), properties::cdcApplyBatchSize));
    }

    YStreamCdcConsumer(Project project, SyncLockService.LockHandle lock, SyncContext ctx,
                       CdcPositionStore positionStore, CdcBaselineService baselineService,
                       SyncTaskStore taskStore, SyncStateWriter stateWriter,
                       DataSourceManager dataSourceManager, CdcRuntimeStats stats,
                       SyncProperties properties, YStreamClientFactory clientFactory,
                       YStreamServiceLifecycle lifecycle,
                       YStreamServiceOpsFactory opsFactory) {
        this(project, lock, ctx, positionStore, baselineService, taskStore, stateWriter,
                dataSourceManager, stats, properties, clientFactory, lifecycle, opsFactory,
                new CdcTargetTransactionFactory(stats, properties.getQueryTimeoutSeconds(), properties::cdcApplyBatchSize));
    }

    YStreamCdcConsumer(Project project, SyncLockService.LockHandle lock, SyncContext ctx,
                       CdcPositionStore positionStore, CdcBaselineService baselineService,
                       SyncTaskStore taskStore, SyncStateWriter stateWriter,
                       DataSourceManager dataSourceManager, CdcRuntimeStats stats,
                       SyncProperties properties, YStreamClientFactory clientFactory,
                       YStreamServiceLifecycle lifecycle,
                       YStreamServiceOpsFactory opsFactory,
                       CdcTargetTransactionFactory targetTransactions) {
        this(project, lock, ctx, positionStore, baselineService, taskStore, stateWriter,
                dataSourceManager, stats, properties, clientFactory, lifecycle, opsFactory,
                targetTransactions, null);
    }

    YStreamCdcConsumer(Project project, SyncLockService.LockHandle lock, SyncContext ctx,
                       CdcPositionStore positionStore, CdcBaselineService baselineService,
                       SyncTaskStore taskStore, SyncStateWriter stateWriter,
                       DataSourceManager dataSourceManager, CdcRuntimeStats stats,
                       SyncProperties properties, YStreamClientFactory clientFactory,
                       YStreamServiceLifecycle lifecycle,
                       YStreamServiceOpsFactory opsFactory,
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
        this.clientFactory = clientFactory;
        this.lifecycle = lifecycle;
        this.opsFactory = opsFactory;
        this.targetTransactions = targetTransactions;
        this.targetRepair = targetRepair;
        this.budget = CdcBudgetEscalation.budgetFor(project.getId(), properties);
        this.tx.setBudget(budget);
        this.groupWindow = properties.getCdc().getYstream().isGroupCommit()
                ? new CdcGroupWindow(
                        properties.getCdc().getYstream().getGroupCommitTransactions(),
                        properties.getCdc().getYstream().getGroupCommitMaxRows(), budget)
                : null;
        this.windowLogger = new CdcChangeWindowLogger(project.getId(), stats, stateWriter,
                taskStore, properties.getCdc().getChangeWindowMs());
    }

    @Override
    public void run() {
        long projectId = project.getId();
        // Pair the stop line with a start line so restarts do not read as a crash loop.
        try {
            stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                    ChangeType.INFO, "YStream consumer started", true, 0L);
        } catch (RuntimeException e) {
            log.warn("Could not record the YStream start log for project {}: {}",
                    projectId, e.getMessage());
        }
        try {
            // Inside the try so a failed task-store write still reaches the finally that
            // releases the daemon lease.
            taskStore.markCdcRunning(projectId);
            this.includeBefore = targetTransactions != null
                    && targetTransactions.wantsBefore(project);
            this.beforeImageMaxBytes = includeBefore
                    ? targetTransactions.beforeImageMaxBytes(project) : 0;
            tx.setTrackBefore(includeBefore);
            tx.setBudget(budget);
            if (targetRepair != null) {
                targetRepair.clearAttempts(projectId);
            }
            Outcome outcome = prepare(projectId);
            activeServiceName = outcome.serviceName();
            if (outcome.baselineRequired()) {
                // The service was started BEFORE the baseline, so every change the baseline
                // is about to read is already inside the stream; replaying from the anchor
                // afterwards is an idempotent overlap, not a gap.
                baselineService.runBaseline(ctx, lock::renew, stats);
            }
            // Tables added to the selection while stopped: the lifecycle above already
            // extended the service's scope; give only those tables their snapshot. The
            // stored attach position and every previously covered table stay untouched.
            baselineService.reconcileNewSelectedTablesStrict(ctx);
            attachFrom = outcome.attachFrom();
            backoff = new CdcReconnectBackoff(
                    properties.getCdc().getReconnectBackoffMs(),
                    properties.getCdc().getReconnectBackoffMaxMs());
            long idlePollMs = CdcReconnectBackoff.effectiveIdlePollMs(
                    ctx.getConfig().getCdcIdlePollMs(), ENGINE_IDLE_POLL_MS);
            CdcIdleLadder idleLadder = properties.getCdc().getIdleBackoffMaxMs() > 0
                    ? new CdcIdleLadder(idlePollMs,
                            Math.max(idlePollMs, properties.getCdc().getIdleBackoffMaxMs()))
                    : null;
            stats.markStarted();
            windowLogger.start();
            while (running && !Thread.currentThread().isInterrupted()) {
                if (!lock.renew()) {
                    log.warn("YStream consumer for project {} stopping: lease lost (another"
                            + " node may have taken over)", projectId);
                    stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                            ChangeType.INFO, "YStream consumer stopped: lease lost", true, 0L);
                    break;
                }
                lastFailure.set(null);
                connectedAtNs.set(0L);
                applyFailedThisCycle = false;
                // Between attach cycles is the only safe point: the targeted load opens its
                // own source connection and writes the target.
                reconcileAutoSync(projectId, outcome.serviceName());
                int applied;
                YStreamClientAdapter adapter = null;
                try {
                    adapter = clientFactory.open(ctx.getSourceConfig(),
                            outcome.serviceName(), attachFrom);
                    if (adapter instanceof YstreamLcrAdapter lcrAdapter) {
                        // Filter residual unselected tables before column-map conversion.
                        lcrAdapter.setTableFilter(this::matchesProjectTable);
                    }
                    currentAdapter = adapter;
                    // The stream opens AT this position: telling it so again is a no-op.
                    acknowledged = attachFrom;
                    // lastSeen is a resume fallback, not a ledger: it records what this
                    // stream only SAW, which may be a transaction that never committed.
                    // Carrying it across a reconnect lets a positionless COMMIT push the
                    // stored position past data this run never applied — a crash right
                    // after would then skip that data. Each stream starts from its anchor.
                    lastSeen = attachFrom;
                    stats.setConnected(true);
                    stats.setLastError(null);
                    connectedAtNs.set(System.nanoTime());
                    applied = drain(adapter);
                } catch (Exception e) {
                    // JDK Errors must kill this thread, not loop on unchanged state.
                    // A target outage (refused / link failure) rides the backoff loop like
                    // on the MySQL engine: same failure mode, same self-healing behaviour.
                    if (applyFailedThisCycle && !CdcFailureClassifier.isTargetConnectivity(e)) {
                        applyFailures.incrementAndGet();
                    }
                    lastFailure.compareAndSet(null, e);
                    applied = 0;
                    stats.setConnected(false);
                } finally {
                    if (adapter != null) {
                        adapter.close();
                    }
                    currentAdapter = null;
                    // The next open resumes from the last committed position, so anything
                    // still buffered here (an open group or partial source transaction) is
                    // replayed by the source; discard it and its budget/spill state rather
                    // than folding replayed rows into the stale buffer and charging twice.
                    discardCycleBuffers();
                    // Cycle boundary: the position throttle may still hold the newest
                    // committed position; write it before the stream goes away.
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
                    // A cycle that reached its end without an exception proves the
                    // open/read/apply path is healthy, so the old tally must go.
                    applyFailures.set(0);
                }
                // Whatever this cycle committed is in the store; the next open resumes
                // there even when the cycle died on a later transaction.
                attachFrom = refreshedAnchor(projectId, attachFrom);
                if (failure instanceof LockLostException) {
                    log.info("YStream consumer for project {} stopping: lease lost during a"
                            + " cycle ({})", projectId, failure.toString());
                    break;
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
                        applyFailures.set(0);
                        stats.setLastError(null);
                        log.warn("YStream consumer for project {}: {}; replaying from the"
                                + " same position", projectId, repair.detail());
                        continue;
                    }
                    if (repair.status() == CdcTargetRepairService.Status.DEFERRED) {
                        repairDeferred = true;
                    } else {
                        if (!lock.renew()) {
                            log.warn("YStream consumer for project {} stopping: lease lost (a"
                                    + " takeover owns the position); not parking the shared task",
                                    projectId);
                            stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                                    ChangeType.INFO, "YStream consumer stopped: lease lost", true, 0L);
                            break;
                        }
                        fatalStop(projectId, new SQLException("targeted repair "
                                + repair.status() + ": " + repair.detail()),
                                CdcFailureClassifier.Kind.TARGET_TABLE_MISSING);
                        break;
                    }
                }
                // A transaction the buffer limit refused is retried once the limit is
                // raised, provided the heap can afford it; the position never advanced,
                // so the next open replays the very same transaction.
                String escalationNote = CdcBudgetEscalation.escalateIfTooLarge(projectId, failure, properties);
                if (escalationNote != null) {
                    stats.setLastError(null);
                    stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                            ChangeType.INFO, escalationNote, true, 0L);
                    // This consumer keeps one budget across reconnects (unlike the
                    // per-connection budgets of the other engines): swap it for one with
                    // the raised limits before the replay starts.
                    budget = CdcBudgetEscalation.budgetFor(projectId, properties);
                    tx.setBudget(budget);
                    if (groupWindow != null) {
                        groupWindow.setBudget(budget);
                    }
                    continue;
                }
                if (!repairDeferred
                        && (kind != CdcFailureClassifier.Kind.TRANSIENT || applyStrikeOut())) {
                    if (!lock.renew()) {
                        log.warn("YStream consumer for project {} stopping: lease lost (a"
                                + " takeover owns the position); not parking the shared task",
                                projectId);
                        stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                                ChangeType.INFO, "YStream consumer stopped: lease lost", true, 0L);
                        break;
                    }
                    fatalStop(projectId, failure, kind);
                    break;
                }
                // R3b mirror: reset the backoff only when the stream demonstrably lived.
                long connectedAt = connectedAtNs.get();
                long dwellMs = connectedAt == 0L
                        ? 0L : (System.nanoTime() - connectedAt) / 1_000_000L;
                if (dwellMs >= CdcConsumer.MIN_BACKOFF_RESET_DWELL_MS) {
                    backoff.reset();
                }
                long delay = CdcReconnectBackoff.nextCycleDelayMs(
                        failure, applied > 0, backoff, idlePollMs, idleLadder);
                if (failure == null) {
                    stats.setLastError(null);
                    log.debug("YStream cycle for project {} drained; next cycle in {} ms",
                            projectId, delay);
                } else {
                    String detail = CdcFailureClassifier.describe(failure);
                    stats.setLastError(detail);
                    log.warn("YStream cycle for project {} failed ({}); next cycle in {} ms",
                            projectId, detail, delay);
                }
                if (!CdcWaits.sleepWhileRunning(() -> running, delay)) {
                    break;
                }
            }
        } catch (RuntimeException | Error | SQLException e) {
            if (e instanceof LockLostException) {
                // The baseline lost the lease to another node; that node owns the position
                // row and will redo the baseline. Quiet exit, never ERROR.
                log.info("YStream consumer for project {} stopped: lease lost during the"
                        + " baseline ({}); not parking it in ERROR", projectId, e.toString());
            } else if (!running || Thread.currentThread().isInterrupted()) {
                log.info("YStream consumer for project {} stopped by request while unwinding"
                        + " ({}); not parking it in ERROR", projectId, e.toString());
            } else {
                // Same verdict label the loop-time fatal path uses, so a startup gate
                // (missing supplemental logging, spent service budget) reads identically
                // in the panel instead of as a bare message.
                CdcFailureClassifier.Kind kind = CdcFailureClassifier.classify(e);
                String detail = CdcFailureClassifier.describe(e);
                if (kind == CdcFailureClassifier.Kind.TRANSIENT) {
                    stats.setLastError(detail);
                    log.warn("YStream consumer for project {} hit a transient failure;"
                            + " supervision will retry: {}", projectId, detail);
                } else {
                    String labelled = kind.name() + ": " + detail;
                    stats.setLastError(labelled);
                    taskStore.recordCdcFailure(projectId, labelled);
                    stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                            ChangeType.ERROR, "YStream consumer failed: " + labelled, false, 0L);
                    log.error("YStream consumer for project {} failed", projectId, e);
                }
            }
        } finally {
            YStreamClientAdapter adapter = currentAdapter;
            if (adapter != null) {
                adapter.close();
            }
            currentAdapter = null;
            resetSpiller();
            windowLogger.close();
            lock.close();
            stats.setConnected(false);
            try {
                stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                        ChangeType.INFO, "YStream consumer stopped", true, 0L);
            } catch (RuntimeException e) {
                log.warn("Could not record the YStream stop log for project {}: {}",
                        projectId, e.getMessage());
            }
        }
    }

    /**
     * The startup gate: refuse a source whose selected tables lack table-level supplemental
     * logging (their DML silently never enters the stream), then leave the service started
     * and the position row holding the anchor.
     */
    private Outcome prepare(long projectId) throws SQLException {
        List<String> tables = selectedTables();
        try (Connection conn = dataSourceManager.getConnection(ctx.getSourceConfig())) {
            List<String> missing = missingSupplementalLogging(conn, tables);
            if (!missing.isEmpty()) {
                throw YStreamFatalException.blocked("table-level supplemental logging is"
                        + " missing for " + summarize(missing) + "; their changes never enter"
                        + " the YStream stream. Have a DBA run:\n" + alterScript(missing));
            }
            return lifecycle.ensure(projectId, tables, opsFactory.create(conn));
        }
    }

    /** {@code SCHEMA.TABLE} for every selected table, in configuration order. */
    private List<String> selectedTables() {
        return qualifiedTables(ctx.getConfig().getTables());
    }

    /** {@code SCHEMA.TABLE} for the given names, in the order given. */
    private List<String> qualifiedTables(java.util.Collection<String> tables) {
        String schema = ctx.getSourceSchema();
        List<String> qualified = new ArrayList<>();
        for (String table : tables) {
            if (table == null || table.isBlank()) {
                continue;
            }
            String trimmed = table.trim();
            if (trimmed.indexOf('.') >= 0) {
                qualified.add(trimmed);
            } else if (schema == null || schema.isBlank()) {
                throw new IllegalArgumentException("YStream CDC requires the source schema to"
                        + " qualify table '" + trimmed + "'");
            } else {
                qualified.add(schema.trim() + "." + trimmed);
            }
        }
        return qualified;
    }

    /**
     * Adds source tables created after auto-sync was enabled: their ALL COLUMN LOGGING is
     * enabled first (a table without it silently produces no change rows), then the running
     * service's scope is extended — before the targeted load, so changes made between the
     * snapshot and the attach are already inside the stream. Runs between attach cycles; a
     * failure leaves the existing tables streaming and is retried on the next scan.
     */
    private void reconcileAutoSync(long projectId, String serviceName) {
        // Runs on the same 60s tick but is throttled to 10 minutes inside the service and
        // gated on the auto-add switch, so it costs nothing when the feature is off.
        try {
            baselineService.recheckMissingColumns(ctx);
        } catch (RuntimeException e) {
            log.debug("Project {}: idle column re-check failed: {}", projectId, e.toString());
        }

        if (!ctx.getConfig().isAutoSyncNewTables()) {
            return;
        }
        long now = System.currentTimeMillis();
        if (now - lastAutoSyncCheckMs < 60_000L) {
            return;
        }
        lastAutoSyncCheckMs = now;
        try {
            baselineService.reconcileAutoSync(ctx, added -> extendService(serviceName, added));
        } catch (Exception e) {
            log.warn("Project {}: auto-sync reconciliation failed; existing tables keep"
                    + " streaming and the new ones are retried on a later scan: {}",
                    projectId, e.toString());
            stats.setLastError("auto-sync: " + CdcFailureClassifier.describe(e));
        }
    }

    void extendService(String serviceName, List<String> added) {
        List<String> qualified = qualifiedTables(added);
        try (Connection conn = dataSourceManager.getConnection(ctx.getSourceConfig())) {
            List<String> missing = missingSupplementalLogging(conn, qualified);
            for (String table : missing) {
                String sql = "ALTER TABLE " + YStreamServiceAdmin.quoteQualified(table)
                        + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS";
                try (Statement st = conn.createStatement()) {
                    st.execute(sql);
                } catch (SQLException e) {
                    throw new IllegalStateException("auto-sync: cannot enable ALL COLUMN"
                            + " LOGGING on " + table + " (" + e.getMessage()
                            + "); run manually: " + sql, e);
                }
            }
            opsFactory.create(conn).addTables(serviceName, qualified);
            log.info("Auto-sync: YStream service {} now captures {} new table(s): {}",
                    serviceName, qualified.size(), qualified);
        } catch (SQLException e) {
            throw new IllegalStateException("auto-sync: cannot extend YStream service "
                    + serviceName + " with " + qualified + " (" + e.getMessage() + "); run"
                    + " DBMS_YSTREAM_ADM.ADD_TABLES manually", e);
        }
    }

    /**
     * The selected tables that carry no {@code (ALL) COLUMNS} supplemental log group, in
     * upper case. Read-only: Jync never adds the group itself, it reports the ALTER script.
     */
    static List<String> missingSupplementalLogging(Connection conn, List<String> qualifiedTables)
            throws SQLException {
        Set<String> logged = new HashSet<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT OWNER, TABLE_NAME FROM ALL_LOG_GROUPS WHERE LOG_GROUP_TYPE='ALL'")) {
            while (rs.next()) {
                String owner = rs.getString(1);
                String table = rs.getString(2);
                if (owner != null && table != null) {
                    logged.add((owner + "." + table).toUpperCase(Locale.ROOT));
                }
            }
        }
        List<String> missing = new ArrayList<>();
        for (String qualified : qualifiedTables) {
            if (!logged.contains(qualified.toUpperCase(Locale.ROOT))) {
                missing.add(qualified);
            }
        }
        return missing;
    }

    private static String summarize(List<String> tables) {
        int listed = Math.min(5, tables.size());
        String names = String.join(", ", tables.subList(0, listed));
        return tables.size() > listed ? names + " and " + (tables.size() - listed) + " more"
                : names;
    }

    private static String alterScript(List<String> tables) {
        StringBuilder script = new StringBuilder();
        for (String qualified : tables) {
            if (script.length() > 0) {
                script.append('\n');
            }
            script.append("ALTER TABLE ").append(YStreamServiceAdmin.quoteQualified(qualified))
                    .append(" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;");
        }
        return script.toString();
    }

    /**
     * Drains the open stream until a stop request or a failure.
     *
     * <p>A null is a check point packet — the source sends one several times a minute on a
     * healthy stream — not the end of the cycle. Breaking on it tore the stream down and
     * re-attached about once a second; the source refuses an immediate re-attach
     * ({@code YAS-02731 YStream server status is invalid, current status: RUNNING}), so the
     * consumer spent its life in the reconnect backoff and never applied a row. The lease
     * keeps renewing itself meanwhile (daemon handle watchdog), so a long-lived stream
     * holds it exactly like a short-lived cycle did.
     */
    private int drain(YStreamClientAdapter adapter) throws Exception {
        int applied = 0;
        while (running && !Thread.currentThread().isInterrupted()) {
            YStreamEvent event = adapter.next();
            if (event == null) {
                // A check point tick: the only recurring pulse this long-lived stream gives
                // us, so the between-cycles auto-sync scan runs here (it is throttled
                // internally). It used to run before next(), i.e. once per row, which cost
                // a string build and map/system-property lookups on the hot path.
                reconcileAutoSync(ctx.projectId(), activeServiceName);
                if (targetRepair != null) {
                    CdcTargetTableMissingException missingTarget =
                            targetRepair.detectMissingTargetIfDue(ctx);
                    if (missingTarget != null) {
                        throw missingTarget;
                    }
                }
                // Also the only pulse that can flush a partial group while the source is
                // quiet (the stream stays open for hours).
                flushGroupIfDue();
                acknowledgeApplied(adapter);
                continue;
            }
            applied += handle(event);
            // The source checkpoints only a few times a minute. A slow transaction trickle
            // that does not reach the group's transaction/row bound must still commit within
            // groupCommitFlushMs, not wait for the next checkpoint pulse.
            flushGroupIfOverdue();
            acknowledgeApplied(adapter);
        }
        return applied;
    }

    /**
     * Reports the committed position back to the stream, once per advance.
     *
     * <p>The library sends its applied position to the source in every check point; without
     * this call the source kept seeing the position the stream was opened at, so the
     * project's progress looked frozen on the source side (and redo was held longer than
     * needed). A failure here is only ever cosmetic — the stored position, not the source's
     * view of it, is what a restart resumes from — so it must not break the cycle.
     */
    private void acknowledgeApplied(YStreamClientAdapter adapter) {
        YStreamPosition position = attachFrom;
        if (position == null || position.equals(acknowledged)) {
            return;
        }
        long now = System.currentTimeMillis();
        if (now - lastAckAtMs < 1_000L) {
            return;
        }
        // Throttle failed attempts too: without this a metadata-store outage or a refused
        // acknowledgement retried synchronously on every single LCR, hammering the store
        // and flooding the WARN log at stream rate.
        lastAckAtMs = now;
        // Tell the source only what is durable in the metadata DB: a hard kill after an ack
        // but before the throttled position write would let the source release redo for a
        // range the restarted consumer no longer knows it applied.
        if (!positionStore.flushDurably(project.getId())) {
            return;
        }
        try {
            adapter.setAppliedPosition(position);
            acknowledged = position;
        } catch (RuntimeException e) {
            log.debug("Project {}: the stream refused applied position {}: {}", project.getId(),
                    position.text(), e.toString());
        }
    }

    /**
     * Handles one LCR. Package-private so the transaction contract is testable without a
     * source: every branch here maps one stream shape to "nothing", "buffered" or "applied".
     *
     * @return net rows committed to the target by this event (non-zero only for COMMIT)
     */
    int handle(YStreamEvent event) throws SQLException {
        if (event == null) {
            return 0;
        }
        Kind kind = event.kind();
        if (kind == null) {
            return 0;
        }
        // A table left in the YStream service after it was unselected may still emit
        // DML/CHUNK/DDL events. They are ignored below and must not move the project's
        // activity/lag reading either (that would make an idle project look caught up).
        boolean untrackedTable = (kind == Kind.DML || kind == Kind.CHUNK || kind == Kind.DDL)
                && (kind != Kind.DDL || event.table() != null)
                && !matchesProjectTable(event.schema(), event.table());
        if (event.position() != null) {
            lastSeen = event.position();
            if (!untrackedTable) {
                if (event.sourceTimeMillis() > 0) {
                    // DML 带 SCN 时间戳:那才是「落后源库多久」的真实读数。用到达时刻会恒为 0。
                    stats.touchEvent(event.sourceTimeMillis());
                } else {
                    // COMMIT / DDL / 元数据没有源时间:算活动,但不覆盖行事件已经测到的延迟。
                    stats.touchActivity();
                }
            }
        }
        switch (kind) {
            case XACT_BEGIN:
                boolean discarded = tx.begin();
                boolean aborted = sourceTransactionOpen;
                long droppedRows = 0L;
                long droppedBytes = 0L;
                if (aborted || discarded) {
                    droppedRows = Math.max(0L, budget.usedRows() - transactionBudgetStartRows);
                    droppedBytes = Math.max(0L,
                            budget.usedBytes() - transactionBudgetStartBytes);
                    budget.releaseRolledBackRows(droppedRows, droppedBytes);
                    if (aborted || droppedRows > 0 || droppedBytes > 0) {
                        // The source rolled its whole transaction back without saying so
                        // (the rollback LCR itself is delivered as BEGIN of the next
                        // transaction), or a new BEGIN discarded buffered rows. Release
                        // every charge it made, including rows that folded to a net-empty
                        // buffer and savepoint snapshots.
                        log.warn("Project {}: a YStream transaction ended without COMMIT; its"
                                + " buffered rows are dropped and will not be applied",
                                project.getId());
                    }
                }
                // Only one spiller exists per consumer: it may still own files referenced
                // by an unflushed group. Reset it only when nothing else is buffered.
                if (groupWindow == null || !groupWindow.hasTransactions()) {
                    resetSpiller();
                    // Keep the budget charged for transactions folded into an open group;
                    // it is reset when that group commits in applyCommitted.
                    budget.reset();
                }
                transactionBudgetStartRows = budget.usedRows();
                transactionBudgetStartBytes = budget.usedBytes();
                sourceTransactionOpen = true;
                return 0;
            case XACT_COMMIT: {
                int appliedOnCommit = flushTransaction(event);
                sourceTransactionOpen = false;
                return appliedOnCommit;
            }
            case XACT_SAVEPOINT:
                // The snapshot duplicates everything folded so far; charge those copies to the
                // transaction budget so a savepoint-per-row transaction parks with a clear
                // verdict instead of growing the heap until it OOMs and replays forever.
                budget.addSavepointSnapshot(tx.savepoint(event.savepointSsn()));
                return 0;
            case XACT_ROLLBACK_TO_SAVEPOINT: {
                YStreamTransactionAssembler.Rollback released =
                        tx.rollbackToSavepointDetailed(event.savepointSsn());
                if (released.restoreBudget()) {
                    // Restore the exact counters captured at the savepoint: identity-diff
                    // refunds miss rows superseded by a later write inside the savepoint.
                    budget.restore(released.budgetRows(), released.budgetBytes());
                }
                return 0;
            }
            case DDL:
                if (untrackedTable) {
                    return 0;
                }
                if (event.truncateTable()) {
                    onTruncate(event);
                    return 0;
                }
                onDdl(event);
                return 0;
            case CHUNK:
                if (untrackedTable) {
                    return 0;
                }
                throw YStreamFatalException.blocked("a chunked LOB row of "
                        + qualifier(event) + " cannot be assembled; the transaction was not"
                        + " applied. Exclude the table from the project or switch it to"
                        + " polling capture");
            case DML:
                if (untrackedTable) {
                    return 0;
                }
                onDml(event);
                return 0;
            case IGNORED:
            default:
                return 0;
        }
    }

    private static String qualifier(YStreamEvent event) {
        String schema = event.schema();
        String table = event.table();
        return schema == null ? String.valueOf(table) : schema + "." + table;
    }

    private void onDml(YStreamEvent event) {
        if (event.chunked()) {
            throw YStreamFatalException.blocked("a row of " + qualifier(event)
                    + " carries chunked LOB data that cannot be assembled; the transaction"
                    + " was not applied. Exclude the table from the project or switch it to"
                    + " polling capture");
        }
        CdcTableBinding binding = bindings.binding(event.schema(), event.table());
        if (binding == null) {
            return;   // untracked / no primary key: already counted and warned
        }
        Map<String, Object> after = event.newValues();
        Map<String, Object> before = event.oldValues();
        Operation operation = event.operation();
        if (operation == null) {
            return;
        }
        switch (operation) {
            case INSERT:
                if (after == null || !hasKey(after, binding)) {
                    skipWithoutKey(binding, operation);
                    return;
                }
                if (!hasAllBindingColumns(after, binding)) {
                    skipIncompleteImage(binding, operation, after);
                    return;
                }
                buffer(binding, after, operation);
                return;
            case UPDATE: {
                Map<String, Object> image = postImage(binding, before, after);
                if (!hasKey(image, binding)) {
                    skipWithoutKey(binding, operation);
                    return;
                }
                if (!hasAllBindingColumns(image, binding)) {
                    skipIncompleteImage(binding, operation, image);
                    return;
                }
                // A key move is a delete of the old key plus an upsert of the new image;
                // an upsert alone would leave the old row behind forever.
                if (before != null && hasKey(before, binding)
                        && CdcPrimaryKey.changed(before, image, binding)) {
                    Map<String, Object> keyRow = keyRow(binding, before);
                    budget.add(keyRow);
                    tx.delete(binding, keyRow);
                }
                Map<String, Object> beforeImage = null;
                if (includeBefore && before != null
                        && CdcBeforeImages.containsAllColumns(before, binding)) {
                    beforeImage = binding.rowSchema().newRow(before);
                }
                if (includeBefore) {
                    if (beforeImage != null && beforeImageMaxBytes > 0
                            && CdcBeforeImages.anyValueExceeds(beforeImage,
                                    beforeImageMaxBytes)) {
                        beforeImage = null;
                        CdcBeforeImages.recordOversize(stats,
                                "YStream UPDATE on " + binding.qualifiedName());
                    } else {
                        CdcBeforeImages.record(stats, true, beforeImage,
                                "YStream UPDATE", binding);
                    }
                }
                buffer(binding, image, operation, beforeImage, true);
                return;
            }
            case DELETE:
                if (before == null || !hasKey(before, binding)) {
                    skipWithoutKey(binding, operation);
                    return;
                }
                Map<String, Object> keyRow = keyRow(binding, before);
                budget.add(keyRow);
                tx.delete(binding, keyRow);
                return;
            default:
        }
    }

    /**
     * The whole row after an UPDATE: the pre-update image with the post-update columns laid
     * over it.
     *
     * <p>Measured on YashanDB 23.4.7.100: an UPDATE LCR's new image carries only the columns
     * the statement changed ({@code UPDATE ... SET name=?} delivers just NAME), while the old
     * image — thanks to (ALL) COLUMNS supplemental logging — is the entire pre-update row.
     * Upserting the new image alone therefore had no primary key and no unchanged columns;
     * every ordinary update of a live table was skipped with a "no primary-key image"
     * warning and the target kept the old values.
     */
    private static Map<String, Object> postImage(CdcTableBinding binding,
                                                 Map<String, Object> before,
                                                 Map<String, Object> after) {
        if (before == null || before.isEmpty()) {
            return after == null ? Map.of() : after;
        }
        if (after == null || after.isEmpty()) {
            return before;
        }
        // Build the compact row directly instead of copying the pre-image into a
        // LinkedHashMap that buffer() would immediately convert again.
        Map<String, Object> image = binding.rowSchema().newRow();
        image.putAll(before);
        image.putAll(after);
        return image;
    }

    private static Map<String, Object> keyRow(CdcTableBinding binding,
                                              Map<String, Object> image) {
        Map<String, Object> keyRow = binding.keyRowSchema().newRow();
        for (String pk : binding.pkNames()) {
            if (image.containsKey(pk)) {
                keyRow.put(pk, image.get(pk));
            }
        }
        return keyRow;
    }

    private void buffer(CdcTableBinding binding, Map<String, Object> row,
                        Operation operation) {
        buffer(binding, row, operation, null);
    }

    private void buffer(CdcTableBinding binding, Map<String, Object> row,
                        Operation operation, Map<String, Object> before) {
        buffer(binding, row, operation, before, false);
    }

    private void buffer(CdcTableBinding binding, Map<String, Object> row,
                        Operation operation, Map<String, Object> before, boolean keyChecked) {
        if (row == null || (!keyChecked && !hasKey(row, binding))) {
            skipWithoutKey(binding, operation);
            return;
        }
        Map<String, Object> stored = row instanceof CompactRow
                ? row : binding.rowSchema().newRow(row);
        // Spill before charging: oversized values become small replay handles, so the
        // budget estimates the heap actually retained (and a later rollback releases the
        // same estimate the row was charged).
        Map<String, Object> spilled = spiller().spill(binding, stored);
        budget.add(spilled);
        tx.upsert(binding, spilled, before);
    }

    /** Whether the row carries every binding column, as a complete upsert image requires. */
    private static boolean hasAllBindingColumns(Map<String, Object> row,
                                                CdcTableBinding binding) {
        if (row == null || row.isEmpty()) {
            return false;
        }
        for (String column : binding.columnNames()) {
            if (!row.containsKey(column)) {
                return false;
            }
        }
        return true;
    }

    /** Whether the image carries every primary-key column — without it the row has no identity. */
    private static boolean hasKey(Map<String, Object> row, CdcTableBinding binding) {
        for (String pk : binding.pkNames()) {
            if (row.get(pk) == null) {
                return false;
            }
        }
        return true;
    }

    private void skipWithoutKey(CdcTableBinding binding, Operation operation) {
        stats.addUnmappable(1);
        // A table whose supplemental logging omits the key loses every row of that operation.
        // The counter carries the volume; the log line would otherwise repeat for every row and
        // bury the rest of the cycle's output.
        String key = binding.getDatabase() + '\u0000' + binding.getTable()
                + '\u0000' + operation;
        long now = clock.getAsLong();
        Long last = unmappableWarnedAt.get(key);
        if (last != null && now - last < UNMAPPABLE_WARN_INTERVAL_MS) {
            return;
        }
        unmappableWarnedAt.put(key, now);
        log.warn("YStream {} row of {}.{} carries no primary-key image; skipping it — check"
                + " the table's (ALL) COLUMNS supplemental logging",
                operation, binding.getDatabase(), binding.getTable());
    }

    private void skipIncompleteImage(CdcTableBinding binding, Operation operation,
                                     Map<String, Object> row) {
        stats.addSkippedUnsupported(1);
        String key = "incomplete\u0000" + binding.getDatabase() + '\u0000'
                + binding.getTable() + '\u0000' + operation;
        long now = clock.getAsLong();
        Long last = unmappableWarnedAt.get(key);
        if (last != null && now - last < UNMAPPABLE_WARN_INTERVAL_MS) {
            return;
        }
        unmappableWarnedAt.put(key, now);
        List<String> missing = new ArrayList<>();
        for (String column : binding.columnNames()) {
            if (row == null || !row.containsKey(column)) {
                missing.add(column);
            }
        }
        log.warn("YStream {} row of {}.{} is missing column(s) {}; skipping it — the row"
                        + " image is narrower than the target binding, check the table's"
                        + " (ALL) COLUMNS supplemental logging",
                operation, binding.getDatabase(), binding.getTable(), missing);
    }

    /** Test seam: the warning throttle reads this clock. */
    void setClock(LongSupplier clock) {
        this.clock = clock;
    }

    /** This consumer's LOB spiller, disposed when the buffered rows are applied. */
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

    private volatile LobSpillStore resolvedSpillStore;
    private volatile boolean spillStoreResolved;

    private LobSpillStore spillStore() {
        if (!spillStoreResolved) {
            resolvedSpillStore = lobSpillStore.get(properties,
                    LazyLobSpillStore.spillSafe(project, ctx));
            spillStoreResolved = true;
        }
        return resolvedSpillStore;
    }

    /** Writes the throttled position; a failure here must never fail the cycle. */
    private void flushPosition(long projectId) {
        try {
            positionStore.flush(projectId);
        } catch (RuntimeException e) {
            log.warn("Could not flush the CDC position for project {}: {}",
                    projectId, e.getMessage());
        }
    }

    private void onDdl(YStreamEvent event) throws SQLException {
        // Commit pre-DDL transactions while their bindings are still valid; mixing them
        // with post-DDL rows in one group can apply an old-binding DELETE after a
        // new-binding UPSERT, deleting a row the source still has.
        flushOpenTransactionBeforeDdl();
        flushGroupNow();
        stats.addSkippedDdl(1);
        log.warn("YStream DDL on {} skipped (Jync does not apply source DDL); cached columns"
                + " of that table are dropped and re-read on its next row", qualifier(event));
        bindings.invalidate(event.schema(), event.table());
    }

    /**
     * Replays a source TRUNCATE (the stream identifies it with {@code DdlType.TRUNCATE_TABLE}).
     * Pre-truncate transactions are committed first, then the target table is truncated as
     * its own committed step at the DDL's position, so later transactions apply after it.
     */
    private void onTruncate(YStreamEvent event) throws SQLException {
        CdcTableBinding binding = bindings.binding(event.schema(), event.table());
        if (binding == null) {
            log.warn("YStream TRUNCATE on {} skipped: the table cannot be mapped to a target"
                    + " binding", qualifier(event));
            return;
        }
        flushOpenTransactionBeforeDdl();
        flushGroupNow();
        boolean restartIdentity = event.ddlText() != null
                && event.ddlText().toUpperCase(java.util.Locale.ROOT)
                        .replaceAll("\\s+", " ")
                        .contains("RESTART IDENTITY");
        CdcTransactionBuffer truncate = new CdcTransactionBuffer();
        truncate.truncate(binding, restartIdentity);
        YStreamPosition position = event.position() != null ? event.position() : lastSeen;
        applyCommitted(truncate, position);
    }

    /**
     * Folds a source transaction still buffered when a DDL/TRUNCATE event arrives into the
     * pre-DDL group. The event's own position is deliberately not used: advancing to it
     * before the DDL applies would let a crash skip the truncate/drop.
     */
    private void flushOpenTransactionBeforeDdl() throws SQLException {
        if (tx.isEmpty()) {
            return;
        }
        CdcTransactionBuffer open = tx.take();
        sourceTransactionOpen = false;
        if (groupWindow == null) {
            applyCommitted(open, null);
            return;
        }
        groupWindow.add(open);
    }

    /**
     * Drops buffers that were never committed to the target at a connection boundary. The
     * source resumes from {@code attachFrom} (the last committed position), so every
     * buffered row/group is replayed and must not keep its budget or spill charge.
     */
    private void discardCycleBuffers() {
        tx.reset();
        if (groupWindow != null) {
            groupWindow.clear();
        }
        groupPosition = null;
        groupStartedAtMs = 0L;
        groupChargedRows = 0L;
        groupChargedBytes = 0L;
        budget.reset();
        transactionBudgetStartRows = 0L;
        transactionBudgetStartBytes = 0L;
        sourceTransactionOpen = false;
        resetSpiller();
    }

    /**
     * Commits the buffered transaction on the target, re-checks the lease, then advances the
     * stored position — data first, position second, so a crash in between replays the same
     * transaction against idempotent upserts instead of losing it.
     */
    private int flushTransaction(YStreamEvent event) throws SQLException {
        CdcTransactionBuffer committed = tx.take();
        YStreamPosition position = event.position() != null ? event.position() : lastSeen;
        if (groupWindow == null) {
            return applyCommitted(committed, position);
        }
        groupWindow.add(committed);
        // At a source COMMIT boundary no newer transaction has charged the shared budget
        // yet, so the used counters are exactly this group's charge.
        groupChargedRows = budget.usedRows();
        groupChargedBytes = budget.usedBytes();
        if (groupStartedAtMs == 0L) {
            groupStartedAtMs = System.currentTimeMillis();
        }
        if (position != null) {
            groupPosition = position;
        }
        if (!groupWindow.shouldFlush() && !groupSpillPressure()) {
            return 0;
        }
        return flushGroupNow();
    }

    /** Flushes a partial group when the configured quiet-period bound has elapsed. */
    private void flushGroupIfDue() throws SQLException {
        if (groupWindow == null || !groupWindow.hasTransactions()) {
            return;
        }
        long flushMs = properties.getCdc().getYstream().getGroupCommitFlushMs();
        if (flushMs > 0 && !groupOverdue(flushMs)) {
            return;
        }
        flushGroupNow();
    }

    /**
     * Time-only partial-group flush checked on every LCR so a slow stream still commits
     * within {@code groupCommitFlushMs} without waiting for a checkpoint pulse. A zero
     * flush interval keeps its documented meaning (only at checkpoints).
     */
    private void flushGroupIfOverdue() throws SQLException {
        if (groupWindow == null || !groupWindow.hasTransactions()) {
            return;
        }
        long flushMs = properties.getCdc().getYstream().getGroupCommitFlushMs();
        if (flushMs > 0 && groupOverdue(flushMs)) {
            flushGroupNow();
        }
    }

    private boolean groupOverdue(long flushMs) {
        return groupStartedAtMs > 0
                && System.currentTimeMillis() - groupStartedAtMs >= flushMs;
    }

    /** Commits the open group now (transaction/row bound, checkpoint due, or a DDL). */
    private int flushGroupNow() throws SQLException {
        if (groupWindow == null || !groupWindow.hasTransactions()) {
            return 0;
        }
        CdcTransactionBuffer folded = groupWindow.take();
        groupStartedAtMs = 0L;
        YStreamPosition groupAt = groupPosition;
        groupPosition = null;
        long releaseRows = groupChargedRows;
        long releaseBytes = groupChargedBytes;
        groupChargedRows = 0L;
        groupChargedBytes = 0L;
        boolean openTransaction = !tx.isEmpty();
        int applied = applyCommitted(folded, groupAt);
        if (openTransaction) {
            // The group committed while a newer source transaction is still open; release
            // only the group's share of the shared transaction budget and shift the open
            // transaction's baseline/savepoints by the same amount.
            budget.releaseRolledBackRows(releaseRows, releaseBytes);
            tx.discountBudgetFromSavepoints(releaseRows, releaseBytes);
            transactionBudgetStartRows = Math.max(0L, transactionBudgetStartRows - releaseRows);
            transactionBudgetStartBytes = Math.max(0L,
                    transactionBudgetStartBytes - releaseBytes);
        } else {
            transactionBudgetStartRows = 0L;
            transactionBudgetStartBytes = 0L;
        }
        return applied;
    }

    /** Commits one (possibly folded) buffer and advances to {@code position}. */
    private int applyCommitted(CdcTransactionBuffer committed, YStreamPosition position)
            throws SQLException {
        int rows = committed.size();
        String packedPosition = position == null ? null : YStreamPositionCodec.encode(position);
        if (!committed.isEmpty()) {
            // Opening the connection stays outside the try so a failure to borrow one keeps
            // its old classification (transient) instead of feeding the apply-failure cap.
            CdcTargetTransaction target = targetTransactions.open(project, ctx);
            try {
                for (Map.Entry<CdcTableBinding, Boolean> e : committed.truncates().entrySet()) {
                    target.applyTruncate(e.getKey(), Boolean.TRUE.equals(e.getValue()));
                }
                for (Map.Entry<CdcTableBinding, Map<List<Object>, Map<String, Object>>> e
                        : committed.upsertEntries().entrySet()) {
                    CdcBeforeImages.apply(target, committed, e.getKey(), e.getValue());
                }
                for (Map.Entry<CdcTableBinding, List<Map<String, Object>>> e
                        : committed.deletes().entrySet()) {
                    target.applyDeletes(e.getKey(), e.getValue());
                }
                // Fan-out only: the packed YStream position every target worker records.
                if (packedPosition != null) {
                    target.notePosition(com.qqmu.jync.service.fanout.FanoutRuntime
                            .TOKEN_YSTREAM + packedPosition);
                }
                target.commit();
            } catch (RuntimeException | SQLException e) {
                applyFailedThisCycle = true;   // only target write failures feed the cap
                throw e;
            } finally {
                target.close();
            }
        }
        ctx.requireLease();
        if (packedPosition != null) {
            positionStore.advanceLsn(project.getId(), packedPosition);
            stats.recordPositionLsn(packedPosition);
            attachFrom = position;
        } else {
            log.warn("Project {}: a YStream COMMIT carried no position; the next open replays"
                    + " from {}", project.getId(),
                    attachFrom == null ? "the baseline anchor" : attachFrom.text());
        }
        if (tx.isEmpty()) {
            // An open source transaction's rows are still referenced by tx and still
            // charged in this budget; resetting here would drop their row/byte charges.
            // A spilled file must survive while an open source transaction still references
            // it; the group's own rows are consumed here, hence the tx.isEmpty() guard.
            budget.reset();
            resetSpiller();
        }
        // A transaction genuinely landed: earlier failed cycles are old news.
        applyFailures.set(0);
        if (CdcBudgetEscalation.installed() != null) {
            // The retry allowance refills; the raised limit itself stays.
            CdcBudgetEscalation.installed().committed(project.getId());
        }
        if (targetRepair != null) {
            // A committed transaction proves the target is healthy again, so a later
            // deletion gets the full repair budget instead of the exhausted one.
            targetRepair.resetAttempts(project.getId());
        }
        return rows;
    }

    /**
     * The position to resume from after a cycle: the stored one when it moved past the local
     * anchor, the anchor otherwise. Never rewinds — a store that lags (a node that lost the
     * lease, an older row) must not drag the stream backwards.
     */
    private YStreamPosition refreshedAnchor(long projectId, YStreamPosition anchor) {
        CdcPosition row;
        try {
            row = positionStore.find(projectId).orElse(null);
        } catch (RuntimeException e) {
            log.debug("Could not re-read the YStream position of project {} after a cycle: {}",
                    projectId, e.getMessage());
            return anchor;
        }
        if (row == null || row.getLsn() == null || row.getLsn().isBlank()) {
            return anchor;
        }
        try {
            YStreamPosition stored = YStreamPositionCodec.decode(row.getLsn());
            if (anchor != null && CdcPositionStore.compareLsn(row.getLsn(),
                    YStreamPositionCodec.encode(anchor)) < 0) {
                return anchor;
            }
            return stored;
        } catch (IllegalArgumentException e) {
            return anchor;
        }
    }

    /** Small allocation-free membership cache for interleaved multi-table transactions. */
    private final CdcTableNameCache<Boolean> matchCache = new CdcTableNameCache<>();

    private boolean matchesProjectTable(String schema, String table) {
        if (table == null) {
            return false;
        }
        com.qqmu.jync.dto.SyncConfig config = ctx.getConfig();
        int selectionSize = config.getTables().size();
        boolean explicit = config.isObjectSelectionExplicit();
        int signature = (selectionSize << 1) | (explicit ? 1 : 0);
        Boolean cached = matchCache.get(schema, table, signature);
        if (cached != null) {
            return cached;
        }
        // Schema gate: two schemas with same-named tables must not both flow into CDC.
        String expected = ctx.getSourceSchema();
        boolean match = !(expected != null && !expected.isBlank() && schema != null
                && !schema.equalsIgnoreCase(expected))
                && config.includesTable(table);
        matchCache.put(schema, table, signature, match);
        return match;
    }

    private boolean applyStrikeOut() {
        return applyFailures.get() > MAX_APPLY_FAILURES;
    }

    private void fatalStop(long projectId, Throwable failure,
                           CdcFailureClassifier.Kind kind) {
        if (!running || Thread.currentThread().isInterrupted()) {
            log.info("YStream consumer for project {} is stopping; not parking it in ERROR",
                    projectId);
            return;
        }
        String label = kind != CdcFailureClassifier.Kind.TRANSIENT
                ? kind.name() : "APPLY_STRIKE_OUT";
        String detail = label + ": " + (failure == null
                ? "repeated YStream failures"
                : CdcFailureClassifier.describe(failure));
        stats.setLastError(detail);
        taskStore.recordCdcFailure(projectId, detail);
        stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                ChangeType.ERROR, detail, false, 0L);
        log.error("YStream consumer for project {} parking in ERROR — {}", projectId, detail);
    }

    @Override
    public void requestStop() {
        running = false;
        YStreamClientAdapter adapter = currentAdapter;
        if (adapter != null) {
            // next() blocks up to its poll timeout; closing the client is what makes a
            // stop take effect within one poll instead of at the next commit. The buffered
            // transaction replays from the stored position on the next start.
            try {
                adapter.close();
            } catch (RuntimeException e) {
                log.debug("Closing the YStream client on stop threw; ignoring", e);
            }
        }
    }

    /**
     * Per-table binding cache (mirrors {@code LogMinerCdcConsumer.BindingSupplier}). Yashan
     * keeps the dictionary spelling, so metadata is read with the upper-case name the
     * generic reader's exact-name filter expects.
     */
    private final class BindingSupplier {

        /** Marker for "this table cannot be applied" — cached so a hot table warns once. */
        private final Object unmappable = new Object();
        private final Map<String, Object> cache =
                Collections.synchronizedMap(new LinkedHashMap<>());
        /** Bindings removed by a DDL, so in-flight deletes/partials can be rebound. */
        private final Map<String, CdcTableBinding> stale =
                Collections.synchronizedMap(new LinkedHashMap<>());
        /** Allocation-free front cache for interleaved tables (keyed case-insensitively). */
        private final CdcTableNameCache<Object> nameCache = new CdcTableNameCache<>();

        private void remember(String schema, String table, Object cached) {
            nameCache.put(schema, table, 0, cached);
        }

        CdcTableBinding binding(String schema, String table) {
            if (schema == null || table == null) {
                return null;
            }
            Object front = nameCache.get(schema, table, 0);
            if (front != null) {
                return front == unmappable ? null : (CdcTableBinding) front;
            }
            String key = (schema + "." + table).toUpperCase(Locale.ROOT);
            Object cached = cache.get(key);
            if (cached != null) {
                remember(schema, table, cached);
                return cached == unmappable ? null : (CdcTableBinding) cached;
            }
            try (Connection conn = dataSourceManager.getConnection(ctx.getSourceConfig())) {
                MetadataReader reader = ctx.getSourceReader();
                // Yashan normally folds to upper case, but a quoted lower-case table keeps
                // its dictionary spelling. Try the event's spelling first and fall back to
                // upper case; forcing upper case alone reads such a table as column-less and
                // reports it under "no primary key" even when it has one.
                String metadataSchema = schema;
                String metadataTable = table;
                TableMeta meta = reader.readTable(conn, metadataSchema, metadataTable);
                if ((meta == null || !meta.hasPrimaryKey())
                        && (!schema.equals(schema.toUpperCase(Locale.ROOT))
                            || !table.equals(table.toUpperCase(Locale.ROOT)))) {
                    String upperSchema = schema.toUpperCase(Locale.ROOT);
                    String upperTable = table.toUpperCase(Locale.ROOT);
                    TableMeta upper = reader.readTable(conn, upperSchema, upperTable);
                    if (upper != null && (meta == null || upper.hasPrimaryKey())) {
                        meta = upper;
                        metadataSchema = upperSchema;
                        metadataTable = upperTable;
                    }
                }
                if (meta == null || !meta.hasPrimaryKey()) {
                    // The panel lists it with the other engines' "No-PK tables"; a WARN
                    // alone left every change silently dropped with nothing on the page.
                    stats.addUnsupportedTable(schema + "." + table);
                    log.warn("YStream cannot map source table {}.{} (missing or no PK);"
                            + " skipping its row events", schema, table);
                    cache.put(key, unmappable);
                    remember(schema, table, unmappable);
                    return null;
                }
                CdcTableBinding binding = CdcTableBinding.of(metadataSchema, metadataTable, meta,
                        ctx.getConfig().targetTableName(meta.getName()),
                        Collections.emptyMap());
                // YStream reports a DDL event without its statement, so the DDL-task path
                // cannot rebuild it. The invalidated binding is re-read here on the next
                // DML; align the target (nullable columns only) while no apply transaction
                // is open instead of projecting the new column away forever.
                CdcTargetColumnAutoAdd.addMissingNullableColumns(ctx, binding, stats);
                CdcTableBinding old = stale.remove(key);
                if (old != null && old != binding) {
                    // Deletes and update-only images buffered before the DDL key by the old
                    // binding; without moving them the fold sees two buckets for one PK and
                    // the applier's upsert-before-delete order can delete a live row.
                    tx.rebind(old, binding);
                }
                cache.put(key, binding);
                remember(schema, table, binding);
                return binding;
            } catch (SQLException e) {
                throw new IllegalStateException("YStream metadata read failed for "
                        + schema + "." + table, e);
            }
        }

        /** Drop the cached binding so the next DML on this table re-reads source columns. */
        void invalidate(String schema, String table) {
            nameCache.clear();
            if (schema == null || table == null) {
                // Keep every old binding as stale so a later DML in the same transaction
                // rebinds its buffered rows instead of mixing old/new buckets (which would
                // apply a stale DELETE after the new UPSERT and remove a live row).
                for (Map.Entry<String, Object> entry : cache.entrySet()) {
                    if (entry.getValue() instanceof CdcTableBinding binding) {
                        stale.put(entry.getKey(), binding);
                    }
                }
                cache.clear();
                log.info("Invalidated all YStream bindings after DDL event without table");
                return;
            }
            String key = (schema + "." + table).toUpperCase(Locale.ROOT);
            Object removed = cache.remove(key);
            if (removed instanceof CdcTableBinding binding) {
                stale.put(key, binding);
                log.info("Invalidated YStream binding for {}.{} after DDL event", schema, table);
            }
        }
    }
}
