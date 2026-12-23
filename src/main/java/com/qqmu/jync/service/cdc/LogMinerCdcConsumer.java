package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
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
import com.qqmu.jync.service.sync.StopRequestedException;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

import lombok.extern.slf4j.Slf4j;

/**
 * Long-lived Oracle LogMiner CDC pipeline (v1.6.0). Lifecycle mirrors {@link CdcConsumer}
 * one-for-one: baseline gate → endless mine/parse/apply loop with lease renewal at the top,
 * requestStop as the quiet exit, fatal-stop on PURGED/AUTH/PARSE_STRIKE_OUT/APPLY_STRIKE_OUT,
 * catch-all
 * quiet-vs-park distinction, finally-block lease release + INFO stop line.
 *
 * <p>Position discipline (data-first): one CSCN = one target commit → lease re-check →
 * {@code positionStore.advanceScn}. A crash between commit and advanceScn replays the whole
 * transaction; upserts are idempotent.
 *
 * <p>Differences from the binlog consumer are all forced by the source:
 * <ul>
 *   <li>position is a single SCN (no binlog file/pos/gtid triple);</li>
 *   <li>each mine cycle opens a fresh {@link LogMinerSession} (logfiles rotate, online redo
 *       switches); an ORA-01291 mid-mine is classified PURGED and fatally parks;</li>
 *   <li>transactions are batched by CSCN change (COMMITTED_DATA_ONLY guarantees one XID per
 *       CSCN);</li>
 *   <li>rows arrive as SQL_REDO text parsed by {@link SqlRedoParser}; unsupported statements
 *       are skipped + counted, never guessed.</li>
 * </ul>
 */
@Slf4j
public final class LogMinerCdcConsumer implements ManagedCdcConsumer {

    /** Named in warnings and in the fail-policy park message, so the remedy is searchable. */
    static final String MISSING_LOB_POLICY_KEY = "sync.cdc.logminer.missing-lob-policy";
    /** Parse strike-out: same threshold as {@link CdcConsumer} (5 consecutive poison rows). */
    static final int MAX_PARSE_FAILURES = 5;
    /**
     * F-12: apply/cycle strike-out — same threshold as the PG consumer's APPLY_STRIKE_OUT
     * and the binlog consumer's deserializationFailures (more than 5 consecutive failed
     * mine cycles with no successfully applied transaction between them).
     */
    static final int MAX_APPLY_FAILURES = 5;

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
    private final LogMinerSessionFactory sessionFactory;
    /** DM on-demand archive switch throttling; see SyncConfig#isDmSwitchArchiveOnDemand. */
    private static final long DM_SWITCH_THROTTLE_MS = 5_000L;
    private volatile long lastDmSwitchAtMs;
    private volatile boolean dmSwitchWarned;

    private final CdcTargetTransactionFactory targetTransactions;
    /** 目标表被删时的定向修复;null 表示本实例没有接线(测试/手工构造),遇到即停机。 */
    private final CdcTargetRepairService targetRepair;
    private final SqlRedoParser parser = new SqlRedoParser();
    private final BindingSupplier supplier = new BindingSupplier();
    /**
     * DM {@code RLOG_APPEND_LOGIC=1} compatibility: an UPDATE whose redo omits unchanged
     * columns is applied as a partial-column UPDATE on a direct JDBC target. Disabled for
     * fan-out / event / cache targets, which need a complete row.
     */
    private final boolean dmPartialUpdateEnabled;
    /** Set per opened session: true when the dialect is DM (custom DM connections too). */
    private volatile boolean currentSessionDm;

    private volatile boolean running = true;

    /**
     * Last source-catalog scan for tables created after auto-sync was enabled. The redo
     * stream carries other tables' rows only once mining starts on them, so the catalog is
     * asked once a minute instead.
     */
    private volatile long lastAutoSyncCheckMs;
    private volatile Connection currentSource;
    /** P0-2: second connection to CDB$ROOT when mining via a common user; null otherwise. */
    private volatile Connection currentMining;
    /**
     * Unpooled CDB$ROOT connection kept across poll cycles. Opening it per cycle paid a
     * fresh login every poll even when nothing changed; a broken handle is dropped on the
     * failed cycle and reopened by the normal retry path.
     */
    private volatile Connection cachedRootMining;
    private volatile LogMinerSession currentSession;
    /**
     * Oldest continuously mineable SCN, sampled on a PURGED cycle while the source
     * connection is still open, for the fatal-stop detail. Null when the cycle was not a
     * purge or the probe could not read it.
     */
    private volatile Long purgeFloorScn;
    /**
     * Actual file-discovery floor used by the failed open (the open transaction / persisted
     * resume floor), when it was older than the resume SCN. Included in the PURGED hint so
     * an uncovered long transaction is not blamed on the newer resume point.
     */
    private volatile Long purgeMiningStartScn;
    /** Throttle for the status panel's source archive-floor sample. */
    private static final long ARCHIVE_FLOOR_SAMPLE_INTERVAL_MS = 60_000L;
    private volatile long lastArchiveFloorSampleMs;
    /** P0-2: decided once per consumer lifetime; see {@link #decideMiningPlan}. */
    private volatile MiningPlan miningPlan;
    /** P0-2: CDB name (= root service name), resolved with the plan when ROOT. */
    private volatile String miningCdbName;
    /**
     * CON_ID of the connection's current container. On a non-CDB this is 0/1 and the
     * SRC_CON_ID filter below is a no-op. On a CDB mined from CDB$ROOT, only rows with
     * this con_id are in scope; rows from other PDBs are discarded.
     */
    private volatile int ownConId = -1;

    private final AtomicReference<Throwable> lastFailure = new AtomicReference<>();
    private final AtomicInteger parseFailures = new AtomicInteger();
    /** F-12: consecutive failed mine cycles (target flush rejection, connect failure...). */
    private final AtomicInteger applyFailures = new AtomicInteger();
    /**
     * Highest SCN this session may persist. Normally MAX; while a transaction that was
     * already open at session start is uncommitted, it is that transaction's start SCN.
     */
    private volatile long advanceCeilingScn = Long.MAX_VALUE;
    /** Highest commit SCN delivered in the current session (DM +1 advance boundary guard). */
    private volatile long lastDeliveredCommitScn = -1L;
    /**
     * Fixed high-water target that must be reached before a persisted resume floor may be
     * cleared. Captured once from the first session that saw no open transaction (not
     * recomputed every poll), otherwise a continuously advancing live upper bound could
     * never be caught by the archived/current high-water and the floor would never clear.
     */
    private volatile long floorClearTargetScn = -1L;
    /**
     * Whether THIS cycle failed while applying to the target. Set only around a target
     * flush (see {@link #drainSession}), so a source-side read failure mid-mining retries
     * with backoff instead of accumulating towards APPLY_STRIKE_OUT.
     */
    private boolean applyFailedThisCycle;
    /** True only when an MQ target asked for complete UPDATE before-images. */
    private boolean includeBefore;
    /** Early per-value before-image byte cap (0 when before is not requested). */
    private int beforeImageMaxBytes;
    private final AtomicLong connectedAtNs = new AtomicLong();

    private CdcReconnectBackoff backoff;

    /** Per-table aggregated change-log flusher (10s windows, final flush on stop). */
    private final CdcChangeWindowLogger windowLogger;

    /** LOB spill store for buffered rows, built on first use; null when switched off. */
    private final LazyLobSpillStore lobSpillStore = new LazyLobSpillStore();
    /** Owns the files of the buffered transaction; reset on every boundary. */
    private final CdcSpillerHolder spillers = new CdcSpillerHolder();

    public LogMinerCdcConsumer(Project project, SyncLockService.LockHandle lock,
                               SyncContext ctx, CdcPositionStore positionStore,
                               CdcBaselineService baselineService, SyncTaskStore taskStore,
                               SyncStateWriter stateWriter, DataSourceManager dataSourceManager,
                               CdcRuntimeStats stats, SyncProperties properties,
                               LogMinerSessionFactory sessionFactory) {
        this(project, lock, ctx, positionStore, baselineService, taskStore, stateWriter,
                dataSourceManager, stats, properties, sessionFactory,
                new CdcTargetTransactionFactory(stats, properties.getQueryTimeoutSeconds(), properties::cdcApplyBatchSize));
    }

    public LogMinerCdcConsumer(Project project, SyncLockService.LockHandle lock,
                               SyncContext ctx, CdcPositionStore positionStore,
                               CdcBaselineService baselineService, SyncTaskStore taskStore,
                               SyncStateWriter stateWriter, DataSourceManager dataSourceManager,
                               CdcRuntimeStats stats, SyncProperties properties,
                               LogMinerSessionFactory sessionFactory,
                               CdcTargetTransactionFactory targetTransactions) {
        this(project, lock, ctx, positionStore, baselineService, taskStore, stateWriter,
                dataSourceManager, stats, properties, sessionFactory, targetTransactions, null);
    }

    public LogMinerCdcConsumer(Project project, SyncLockService.LockHandle lock,
                               SyncContext ctx, CdcPositionStore positionStore,
                               CdcBaselineService baselineService, SyncTaskStore taskStore,
                               SyncStateWriter stateWriter, DataSourceManager dataSourceManager,
                               CdcRuntimeStats stats, SyncProperties properties,
                               LogMinerSessionFactory sessionFactory,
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
        this.sessionFactory = sessionFactory;
        this.targetTransactions = targetTransactions;
        this.targetRepair = targetRepair;
        // Target capability only: the per-session dialect check (DmLogMinerDialect) also
        // gates partial updates, so an Oracle/CUSTOM-Oracle source never enters this path.
        this.dmPartialUpdateEnabled = DmRlogAppendLogic.supportsPartialUpdate(
                project, ctx == null ? null : ctx.getConfig());
        this.windowLogger = new CdcChangeWindowLogger(project.getId(), stats, stateWriter,
                taskStore, properties.getCdc().getChangeWindowMs());
    }

    @Override
    public void run() {
        long projectId = project.getId();
        // Pair the stop line with a start line so restarts do not read as a crash loop.
        try {
            stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                    ChangeType.INFO, "LogMiner consumer started", true, 0L);
        } catch (RuntimeException e) {
            log.warn("Could not record the LogMiner start log for project {}: {}",
                    projectId, e.getMessage());
        }
        try {
            // Inside the try: a metadata-store failure here must reach the finally that
            // closes the daemon lease, exactly like the baseline below.
            taskStore.markCdcRunning(projectId);
            this.includeBefore = targetTransactions != null
                    && targetTransactions.wantsBefore(project);
            this.beforeImageMaxBytes = includeBefore
                    ? targetTransactions.beforeImageMaxBytes(project) : 0;
            // A fresh consumer run starts a fresh repair budget: the cause a previous run
            // could not clear deserves another look now that a human restarted the project.
            if (targetRepair != null) {
                targetRepair.clearAttempts(projectId);
            }
            CdcPosition position = positionStore.find(projectId).orElse(null);
            if (position == null || !Boolean.TRUE.equals(position.isBaselineDone())) {
                baselineService.runBaseline(ctx, lock::renew, stats);
                position = positionStore.find(projectId).orElse(null);
            }
            if (position == null || position.getScn() == null) {
                throw new IllegalStateException("LogMiner baseline completed without a"
                        + " recorded SCN anchor; refusing to mine from an unknown position");
            }
            baselineService.reconcileNewSelectedTablesStrict(ctx);
            long lastScn = position.getScn();
            Long resumeFloorScn = position.getResumeFloorScn();
            backoff = new CdcReconnectBackoff(
                    properties.getCdc().getReconnectBackoffMs(),
                    properties.getCdc().getReconnectBackoffMaxMs());
            long idlePollMs = CdcReconnectBackoff.effectiveIdlePollMs(
                    ctx.getConfig().getCdcIdlePollMs(),
                    properties.getCdc().getLogminer().getIdlePollMs());
            // A quiet project would otherwise re-run a full mining session every idle poll;
            // consecutive empty cycles stretch the wait, any applied row snaps it back.
            CdcIdleLadder idleLadder = new CdcIdleLadder(idlePollMs,
                    Math.max(idlePollMs, CdcIdleLadder.DEFAULT_CEILING_MS));
            windowLogger.start();
            // The throughput window covers the whole run, not one mining cycle: the panel
            // divides the cumulative rows applied by the elapsed window. Stamping it inside
            // the loop reported 0.0 right after every poll and an ever-growing rate once a
            // cycle took longer than a second (CdcRuntimeStats.eventsPerSecond's floor).
            stats.markStarted();
            while (running && !Thread.currentThread().isInterrupted()) {
                if (!lock.renew()) {
                    log.warn("LogMiner consumer for project {} stopping: lease lost (another"
                            + " node may have taken over)", projectId);
                    stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                            ChangeType.INFO, "LogMiner consumer stopped: lease lost", true, 0L);
                    break;
                }
                lastFailure.set(null);
                purgeFloorScn = null;
                purgeMiningStartScn = null;
                connectedAtNs.set(0L);
                // Between mining sessions is the only safe point: the targeted load opens
                // its own source connection and writes the target.
                reconcileAutoSync(projectId);
                // F-12 counts APPLY failures only. drain marks this when a target flush
                // fails; a source read/stream failure mid-mining leaves it false, so it
                // retries with backoff (the same rule as "source unreachable"). Counting
                // every drain exception parked the project after ~30 s of network trouble.
                applyFailedThisCycle = false;
                lastDeliveredCommitScn = -1L;
                int drained;
                try {
                    Connection conn = dataSourceManager.getConnection(ctx.getSourceConfig());
                    currentSource = conn;
                    // P0-2: on a CDB the session must run on a CDB$ROOT connection made
                    // with the mining account; on anything else this returns conn itself.
                    Connection miningConn = resolveMiningConnection(conn, projectId);
                    maybeSwitchDmArchive(miningConn, lastScn);
                    int batchSize = (int) Math.min(Integer.MAX_VALUE,
                            properties.getCdc().getLogminer().getBatchSize());
                    LogMinerSession session = sessionFactory.open(miningConn, conn, lastScn,
                            batchSize, resumeFloorScn, contentsFilter());
                    currentSession = session;
                    currentSessionDm = session.isDmDialect();
                    long safeResumeScn = session.safeResumeScn();
                    advanceCeilingScn = safeResumeScn;
                    Long activeFloor = session.activeTransactionFloorScn();
                    sampleArchiveFloor(session, lastScn, resumeFloorScn);
                    // Compare with the position this session is about to persist, not the
                    // anchor it opened at: a transaction that started between the anchor and
                    // the high-water still has pre-advance DML in files the new anchor alone
                    // would exclude once it commits later.
                    if (activeFloor != null && activeFloor > 0 && activeFloor < safeResumeScn) {
                        // Persist the file floor before applying: if this process dies, the
                        // next session must still include the open transaction's DML files.
                        // Only write when the floor actually lowers: a long-lived open
                        // transaction otherwise cost a REQUIRES_NEW find/save on every poll.
                        long nextFloor = resumeFloorScn == null
                                ? activeFloor : Math.min(resumeFloorScn, activeFloor);
                        if (resumeFloorScn == null || nextFloor < resumeFloorScn) {
                            // Persist the throttled SCN first, so the floor save cannot be
                            // overwritten by a pending position write carrying the old row.
                            positionStore.flush(projectId);
                            positionStore.recordResumeFloorScn(projectId, nextFloor);
                            resumeFloorScn = nextFloor;
                            floorClearTargetScn = -1L;
                        }
                    }
                    stats.setConnected(true);
                    stats.setLastError(null);
                    connectedAtNs.set(System.nanoTime());
                    drained = drain(session);
                    if (resumeFloorScn != null
                            && running && !Thread.currentThread().isInterrupted()) {
                        // A fully drained session saw no open transaction: the floor did its
                        // job once the high-water reaches the bound captured at the first
                        // such session (not a moving bound recomputed every poll).
                        boolean canClear = session.activeTransactionKnown()
                                && session.activeTransactionFloorScn() == null;
                        if (canClear) {
                            Long bound = session.floorClearUpperBoundScn();
                            if (bound != null) {
                                if (floorClearTargetScn <= 0L) {
                                    floorClearTargetScn = bound;
                                }
                                canClear = session.highWaterScn() >= floorClearTargetScn;
                            }
                        } else if (session.activeTransactionFloorScn() != null) {
                            floorClearTargetScn = -1L;
                        }
                        if (canClear) {
                            try {
                                positionStore.flush(projectId);
                                positionStore.clearResumeFloorScn(projectId);
                                resumeFloorScn = null;
                                floorClearTargetScn = -1L;
                            } catch (RuntimeException e) {
                                log.warn("Could not clear the LogMiner resume floor for project"
                                        + " {}: {}", projectId, e.toString());
                            }
                        }
                    }
                    // Advance the local anchor only to the safe resume SCN: normally this
                    // session's high-water, but capped at the start SCN of any transaction
                    // that was already open when the session began. positionStore.advanceScn
                    // already persisted each committed CSCN during drain (also capped).
                    long safeResume = session.safeResumeScn();
                    if (currentSessionDm && lastDeliveredCommitScn >= 0
                            && lastDeliveredCommitScn < Long.MAX_VALUE) {
                        safeResume = Math.max(safeResume, lastDeliveredCommitScn + 1);
                    }
                    lastScn = safeResume;
                    session.close();
                } catch (Exception e) {
                    // JDK Errors (OOM, StackOverflow) must kill this thread rather than
                    // re-enter the reconnect loop on unchanged state.
                    // drain's per-row parse skips are counted separately (parseFailures),
                    // and only an APPLY failure escalates: a connect/open failure is the
                    // source being unreachable for a few seconds, which backoff-retry
                    // fixes (and is how the MySQL consumer already behaves).
                    if (applyFailedThisCycle && !CdcFailureClassifier.isTargetConnectivity(e)) {
                        applyFailures.incrementAndGet();
                    }
                    lastFailure.compareAndSet(null, e);
                    // Sample the source's redo floor here, not in fatalStop: the finally
                    // below closes and nulls the mining connection before the loop classifies
                    // this failure. Only a PURGED failure uses it, so a transient blip costs
                    // no extra round trip.
                    if (CdcFailureClassifier.classify(e) == CdcFailureClassifier.Kind.PURGED) {
                        purgeFloorScn = probeOldestMineableScn();
                        purgeMiningStartScn = miningStartFromFailure(e, lastScn, resumeFloorScn);
                        stats.recordArchiveFloor(purgeFloorScn, lastScn, resumeFloorScn,
                                properties.getCdc().getLogminer().getArchiveFloorWarnScns());
                    }
                    drained = 0;
                    // A cycle can commit transactions and then die (stream reset, network
                    // drop, target hiccup on a later transaction). The successful path below
                    // is the only place that raises the local anchor, so without this the
                    // next session re-mines from the cycle's starting SCN: every already
                    // committed transaction is replayed against the target (idempotent, but
                    // real write work) and advanceScn's "refusing to rewind" guard logs a
                    // WARN per transaction for the whole backoff window. The store already
                    // holds the committed SCN — one query per FAILED cycle is cheap.
                    lastScn = refreshedAnchor(projectId, lastScn);
                    // The mining loop opens a connection per cycle, so "connected" cannot be
                    // tied to the connection's lifetime: between cycles there is none, and the
                    // panel would show 已断开 for almost the whole run of a healthy consumer.
                    // The status means "the cycle's read path works", so only a failed cycle
                    // drops it; a healthy cycle leaves the panel green until the next poll.
                    stats.setConnected(false);
                } finally {
                    closeQuietly(currentSession);
                    Connection mining = currentMining;
                    currentMining = null;
                    if (mining != null) {
                        if (mining == cachedRootMining && lastFailure.get() == null) {
                            // Healthy cycle: keep the unpooled CDB$ROOT connection so the
                            // next poll does not pay a fresh login. END_LOGMNR already ran
                            // in session.close(), so the connection is clean for reuse.
                        } else {
                            if (mining == cachedRootMining) {
                                cachedRootMining = null;
                            }
                            closeQuietly(mining);
                        }
                    }
                    closeQuietly(currentSource);
                    currentSession = null;
                    currentSource = null;
                    advanceCeilingScn = Long.MAX_VALUE;
                    // Cycle boundary: the position throttle may still hold the newest
                    // committed SCN; write it before the mining session goes away.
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
                if (failure != null) {
                    // The failed cycle's wait is the reconnect backoff's; the idle ladder
                    // must start over so recovery is detected at the configured poll.
                    idleLadder.reset();
                }
                if (failure == null) {
                    // F-12 counts CONSECUTIVE failed cycles. A cycle that completed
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
                        applyFailures.set(0);
                        parseFailures.set(0);
                        stats.setLastError(null);
                        log.warn("LogMiner consumer for project {}: {}; replaying from the"
                                + " same SCN", projectId, repair.detail());
                        continue;
                    }
                    if (repair.status() == CdcTargetRepairService.Status.DEFERRED) {
                        repairDeferred = true;
                    } else {
                        if (!lock.renew()) {
                            log.warn("LogMiner consumer for project {} stopping: lease lost (a"
                                    + " takeover owns the position); not parking the shared task",
                                    projectId);
                            stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                                    ChangeType.INFO, "LogMiner consumer stopped: lease lost", true, 0L);
                            break;
                        }
                        fatalStop(projectId, new SQLException("targeted repair "
                                + repair.status() + ": " + repair.detail()),
                                CdcFailureClassifier.Kind.TARGET_TABLE_MISSING, lastScn);
                        break;
                    }
                }
                // A transaction the buffer limit refused is retried once the limit is
                // raised, provided the heap can afford it; the watermark never advanced,
                // so the next session mines the very same transaction.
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
                        log.warn("LogMiner consumer for project {} stopping: lease lost (a"
                                + " takeover owns the position); not parking the shared task",
                                projectId);
                        stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                                ChangeType.INFO, "LogMiner consumer stopped: lease lost", true, 0L);
                        break;
                    }
                    fatalStop(projectId, failure, kind, lastScn);
                    break;
                }
                // R3b mirror: reset the backoff only when the session demonstrably lived.
                long connectedAt = connectedAtNs.get();
                long dwellMs = connectedAt == 0L
                        ? 0L : (System.nanoTime() - connectedAt) / 1_000_000L;
                if (dwellMs >= CdcConsumer.MIN_BACKOFF_RESET_DWELL_MS) {
                    backoff.reset();
                }
                // 繁忙轮(捞到数据)立即开下一轮,把高峰延迟压到一个挖掘周期;
                // 只有真正空闲才休眠 idlePollMs(连续空轮按阶梯拉长),失败走指数退避。
                long delay = failure != null
                        ? backoff.nextDelayMs()
                        : idleLadder.nextDelayMs(drained > 0);
                // lastError feeds the project panel's "last error" row, which the template
                // renders only when non-null. A healthy cycle must leave it null, and its
                // completion line belongs at DEBUG: idle mining polls every 1000 ms by
                // default, so logging it at WARN flooded the log of every healthy project.
                if (failure == null) {
                    stats.setLastError(null);
                    log.debug("LogMiner cycle for project {} drained; next cycle in {} ms",
                            projectId, delay);
                } else {
                    String detail = CdcFailureClassifier.describe(failure);
                    stats.setLastError(detail);
                    log.warn("LogMiner cycle for project {} failed ({}); next cycle in {} ms",
                            projectId, detail, delay);
                }
                if (!CdcWaits.sleepWhileRunning(() -> running, delay)) {
                    break;
                }
            }
        } catch (RuntimeException | Error e) {
            if (e instanceof LockLostException) {
                // R1: the baseline lost the lease to another node; that node owns the
                // position row and will redo the baseline. Quiet exit, never ERROR.
                log.info("LogMiner consumer for project {} stopped: lease lost during the"
                        + " baseline ({}); not parking it in ERROR", projectId, e.toString());
            } else if (!running || Thread.currentThread().isInterrupted()) {
                log.info("LogMiner consumer for project {} stopped by request while unwinding"
                        + " ({}); not parking it in ERROR", projectId, e.toString());
            } else if (CdcFailureClassifier.isTransient(e)) {
                String detail = CdcFailureClassifier.describe(e);
                stats.setLastError(detail);
                log.warn("LogMiner consumer for project {} hit a transient failure;"
                        + " supervision will retry: {}", projectId, detail);
            } else {
                String detail = CdcFailureClassifier.describe(e);
                stats.setLastError(detail);
                taskStore.recordCdcFailure(projectId, detail);
                stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                        ChangeType.ERROR, "LogMiner consumer failed: " + detail, false, 0L);
                log.error("LogMiner consumer for project {} failed", projectId, e);
            }
        } finally {
            closeQuietly(currentSession);
            Connection mining = currentMining;
            currentMining = null;
            Connection root = cachedRootMining;
            cachedRootMining = null;
            if (mining != null && mining != root) {
                closeQuietly(mining);
            }
            closeQuietly(root);
            closeQuietly(currentSource);
            windowLogger.close();
            lock.close();
            stats.setConnected(false);
            try {
                stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                        ChangeType.INFO, "LogMiner consumer stopped", true, 0L);
            } catch (RuntimeException e) {
                log.warn("Could not record the LogMiner stop log for project {}: {}",
                        projectId, e.getMessage());
            }
        }
    }

    /** P0-2: where the LogMiner session runs. */
    enum MiningPlan {
        /** Mine on the configured source connection (non-CDB, or a direct root connection). */
        SOURCE,
        /** Mine on a second CDB$ROOT connection opened with the mining account. */
        ROOT
    }

    /**
     * The CDB mining-mode decision, as a pure function for direct testing.
     *
     * <ul>
     *   <li>not a CDB (or indeterminate — 11g has no CDB column) → SOURCE, the v1.6.0 path;</li>
     *   <li>connected to CDB$ROOT (CON_ID 1) → SOURCE, the legacy root-only capture: only
     *       root-container objects match, which someone may rely on, so it stays but the
     *       caller WARNs once about the capture scope;</li>
     *   <li>PDB connection + mining account configured → ROOT;</li>
     *   <li>PDB connection without one → fail fast with ORA-65040's own error code, naming
     *       the fix, instead of dying at the first START_LOGMNR with a bare Oracle message.</li>
     * </ul>
     */
    static MiningPlan decideMiningPlan(Boolean isCdb, int conId, boolean minerConfigured)
            throws SQLException {
        if (!Boolean.TRUE.equals(isCdb) || conId <= 1) {
            return MiningPlan.SOURCE;
        }
        if (minerConfigured) {
            return MiningPlan.ROOT;
        }
        throw new SQLException("ORA-65040: source is a CDB and DBMS_LOGMNR may only run in"
                + " CDB$ROOT — configure the mining account (miner username/password, a"
                + " C## common user) on this connection, or the first mine will fail with"
                + " ORA-65040 anyway");
    }

    /**
     * Resolve which connection this cycle's session runs on, deciding the mining plan on
     * first call. SOURCE returns {@code conn}; ROOT opens a fresh unpooled CDB$ROOT
     * connection via the mining account (tracked in {@link #currentMining} so requestStop
     * and the finally blocks close it).
     */
    private Connection resolveMiningConnection(Connection conn, long projectId)
            throws SQLException {
        if (ownConId < 0) {
            int cid = OracleCdbSupport.currentConId(conn);
            if (cid >= 0) {
                ownConId = cid;             // -1 stays "unknown" so it is retried next cycle
            }
        }
        if (miningPlan == null) {
            Boolean cdb = OracleCdbSupport.isCdb(conn);
            DatabaseConfig cfg = ctx.getSourceConfig();
            boolean minerConfigured = cfg.getMinerUsername() != null
                    && !cfg.getMinerUsername().isBlank()
                    && cfg.getMinerPassword() != null && !cfg.getMinerPassword().isBlank();
            if (cdb == null) {
                java.sql.DatabaseMetaData md = null;
                try {
                    md = conn.getMetaData();
                } catch (SQLException | RuntimeException ignored) {
                    // no metadata: hand-built test connections keep the SOURCE fallback
                }
                if (md == null) {
                    miningPlan = MiningPlan.SOURCE;
                } else {
                    int major = 0;
                    try {
                        major = md.getDatabaseMajorVersion();
                    } catch (SQLException | RuntimeException ignored) {
                        // unknown version on a real driver: do not cache a guess
                    }
                    if (major >= 12 || major <= 0) {
                        // Indeterminate on 12c+ is not proof of a non-CDB; do not cache a
                        // guess that would later park on ORA-65040.
                        throw new SQLException("Oracle CDB detection failed: V$DATABASE.CDB is"
                                + " unreadable — grant SELECT ON V$DATABASE to the source"
                                + " account so Jync can choose the mining container");
                    }
                    miningPlan = MiningPlan.SOURCE;
                }
            } else if (Boolean.TRUE.equals(cdb) && ownConId <= 0) {
                // Never guess the container on a CDB: ROOT mining without a positive CON_ID
                // disables both the SQL and Java SRC_CON_ID gates and leaks other PDBs' rows.
                throw new SQLException("Oracle CDB detected but SYS_CONTEXT('USERENV',"
                        + "'CON_ID') is unreadable; cannot isolate this PDB's rows — retry"
                        + " after checking the source session/grants");
            } else {
                miningPlan = decideMiningPlan(cdb, ownConId, minerConfigured);
            }
            if (Boolean.TRUE.equals(cdb) && ownConId == 1) {
                log.warn("Project {}: connected directly to CDB$ROOT — only root-container"
                        + " objects are captured; to mine a PDB, configure its service plus"
                        + " the mining account", projectId);
            }
            if (miningPlan == MiningPlan.ROOT) {
                miningCdbName = OracleCdbSupport.cdbName(conn);
                if (miningCdbName == null) {
                    throw new SQLException("ORA-65040: source is a CDB but V$DATABASE.NAME"
                            + " is unreadable — grant SELECT ON V_$DATABASE to the source"
                            + " account so the CDB$ROOT service can be derived");
                }
                log.info("Project {}: CDB detected — mining via CDB$ROOT service '{}'"
                        + " as '{}', capturing container CON_ID {}", projectId,
                        miningCdbName, cfg.getMinerUsername(), ownConId);
            }
        }
        if (miningPlan == MiningPlan.ROOT) {
            Connection cached = cachedRootMining;
            if (cached != null) {
                try {
                    if (!cached.isClosed()) {
                        currentMining = cached;
                        return cached;
                    }
                } catch (SQLException ignored) {
                    // Treat an unreadable handle as gone and reopen below.
                }
                cachedRootMining = null;
                closeQuietly(cached);
            }
            Connection mining = dataSourceManager.openOracleRootConnection(
                    ctx.getSourceConfig(), miningCdbName);
            cachedRootMining = mining;
            currentMining = mining;
            return mining;
        }
        return conn;
    }

    /**
     * DM LogMiner reads only archived files. When the project opted in and the source has
     * changes above the archive high-water, switch the archive log so this cycle can mine
     * them — this is what turns DM CDC from "wait for the source's own cadence" into
     * roughly one poll interval of latency. Throttled so a busy table does not create one
     * archive file per second; a missing ALTER SYSTEM privilege warns once and keeps the
     * old behaviour.
     */
    private void maybeSwitchDmArchive(Connection conn, long positionScn) {
        if (ctx == null || ctx.getConfig() == null
                || !ctx.getConfig().isDmSwitchArchiveOnDemand()
                || ctx.getSourceConfig() == null
                || ctx.getSourceConfig().getType()
                        != com.qqmu.jync.model.DatabaseType.DM) {
            return;
        }
        long now = System.currentTimeMillis();
        if (now - lastDmSwitchAtMs < DM_SWITCH_THROTTLE_MS) {
            return;
        }
        lastDmSwitchAtMs = now;
        try {
            if (DmLogMinerDialect.INSTANCE.hasUnarchivedChanges(conn, positionScn)) {
                DmLogMinerDialect.INSTANCE.switchArchive(conn);
                log.debug("Switched the DM archive log for project {} to lower CDC latency",
                        project.getId());
            }
        } catch (SQLException | RuntimeException e) {
            if (!dmSwitchWarned) {
                dmSwitchWarned = true;
                log.warn("Could not switch the DM archive log for project {} (the mining "
                        + "account needs ALTER SYSTEM): {}", project.getId(),
                        e.getMessage());
            }
        }
    }

    /**
     * Drain one session: accumulate rows per transaction key (CSCN) and flush on CSCN change
     * (target commit → lease renew → advanceScn). The return value is the number of rows
     * applied, not the rows themselves: zero means the session found nothing past lastScn —
     * the caller idles. Returning the rows kept every SQL_REDO of the window alive until the
     * cycle ended for the sole benefit of an isEmpty() test.
     */
    private int drain(LogMinerSession session) throws Exception {
        try {
            return drainSession(session);
        } finally {
            // A half transaction is re-mined next session; its spilled files have no
            // reader left.
            resetSpiller();
        }
    }

    private int drainSession(LogMinerSession session) throws Exception {
        long projectId = project.getId();
        long currentCsn = -1L;
        CdcTransactionBuffer tx = new CdcTransactionBuffer();
        tx.trackBefore(includeBefore);
        CdcTransactionBudget budget = CdcBudgetEscalation.budgetFor(projectId, properties);
        tx.trackBudget(budget);
        CdcGroupWindow group = properties.getCdc().getLogminer().isGroupCommit()
                ? new CdcGroupWindow(
                        properties.getCdc().getLogminer().getGroupCommitTransactions(),
                        properties.getCdc().getLogminer().getGroupCommitMaxRows(), budget)
                : null;
        long groupCsn = -1L;
        int applied = 0;
        // Only a fully drained cursor proves the last buffered transaction is complete:
        // nextBatch caps at MAX_BATCH_ROWS without aligning to transaction boundaries, so a
        // stop mid-window leaves the rest of that CSCN's rows unread. Flushing it anyway
        // commits half a source transaction and advances the watermark to its CSCN; the
        // restart then mines `CSCN > watermark` and never reads the remainder — silent data
        // loss. Discarding it re-mines the whole transaction next session (idempotent
        // upserts absorb the replay), the same rule the PG and SQL Server paths follow.
        boolean cursorDrained = false;
        while (running && !Thread.currentThread().isInterrupted()) {
            List<LogMinerSession.Row> batch = session.nextBatch();
            if (batch.isEmpty()) {
                cursorDrained = true;
                break;
            }
            for (LogMinerSession.Row row : batch) {
                // CDB isolation: on a CDB mined from CDB$ROOT, rows from other PDBs carry
                // a different SRC_CON_ID. Drop them here so cross-PDB same-name tables
                // cannot leak through the owner+table match below. On non-CDB ownConId=0
                // and every row passes (SRC_CON_ID is NULL/0 in V$LOGMNR_CONTENTS).
                if (ownConId > 0 && row.srcConId > 0 && row.srcConId != ownConId) {
                    continue;
                }
                if (!"DDL".equals(row.operation)
                        && !"INSERT".equals(row.operation)
                        && !"UPDATE".equals(row.operation)
                        && !"DELETE".equals(row.operation)) {
                    continue;
                }
                // DM's V$LOGMNR_CONTENTS reports SEG_OWNER=NULL on DDL rows (only
                // TABLE_NAME is populated). Treat a DDL row without an owner as the
                // project's configured schema so structural DDL still reaches the skip
                // path and invalidates the cached binding for that table.
                String rowOwner = row.segOwner;
                if (rowOwner == null && "DDL".equals(row.operation)) {
                    // DM reports SEG_OWNER NULL on DDL rows; take the schema from SQL_REDO's
                    // qualified table head when present instead of assuming this project's
                    // schema (another schema's same-named table would file a false task).
                    String sqlOwner = CdcDdlTaskService.qualifiedSchema(
                            row.sqlRedo == null ? "" : row.sqlRedo);
                    rowOwner = sqlOwner == null || sqlOwner.isBlank()
                            ? ctx.getSourceSchema() : sqlOwner;
                }
                if (!matchesProjectTable(rowOwner, row.tableName)) {
                    continue;
                }
                if ("DDL".equals(row.operation)) {
                    // L5: matchesProjectTable gate above means only DDL on tracked tables
                    // reaches here — previously DDL on unrelated tables flooded the WARN
                    // log and invalidated caches.
                    String sql = row.sqlRedo == null ? "" : row.sqlRedo;
                    if (sql.isBlank()) {
                        int failures = parseFailures.incrementAndGet();
                        stats.addSkippedUnsupported(1);
                        log.warn("Skipping DDL row on {}.{} with NULL SQL_REDO at SCN {};"
                                + " the redo could not be reconstructed",
                                row.segOwner, row.tableName, row.csn);
                        if (failures > MAX_PARSE_FAILURES) {
                            throw new IllegalStateException("LogMiner parse failed for more"
                                    + " than " + MAX_PARSE_FAILURES + " consecutive rows");
                        }
                        continue;
                    }
                    if (CdcDdlStatements.isTruncateTable(sql)) {
                        CdcTableBinding truncateBinding = supplier.binding(rowOwner,
                                row.tableName);
                        if (truncateBinding != null && truncateBinding.isApplicable()) {
                            boolean restartIdentity = sql.toUpperCase(Locale.ROOT)
                                    .replaceAll("\\s+", " ").contains("RESTART IDENTITY");
                            if (group != null) {
                                if (!tx.isEmpty() && currentCsn >= 0) {
                                    group.add(tx);
                                    tx.clear();
                                    groupCsn = currentCsn;
                                }
                                flushGroup(projectId, groupCsn, group, budget);
                                groupCsn = -1L;
                            } else {
                                if (currentCsn >= 0 && !tx.isEmpty()) {
                                    try {
                                        flushTransaction(projectId, currentCsn, tx);
                                    } catch (Exception e) {
                                        if (!isStopUnwind(e)) {
                                            applyFailedThisCycle = true;
                                        }
                                        throw e;
                                    }
                                    if (CdcBudgetEscalation.installed() != null) {
                                        CdcBudgetEscalation.installed().committed(projectId);
                                    }
                                }
                                tx.clear();
                                budget.reset();
                                resetSpiller();
                            }
                            currentCsn = row.csn;
                            tx.truncate(truncateBinding, restartIdentity);
                            if (row.rowTime != null) {
                                stats.touchEvent(row.rowTime.getTime());
                            }
                            applied++;
                            continue;
                        }
                    }
                    if (!CdcDdlStatements.changesTableStructure(sql)) {
                        // SHRINK/MOVE/ALTER INDEX REBUILD and friends are storage maintenance:
                        // the target's columns did not change, so neither a pending task nor
                        // a skipped-DDL alert is warranted.
                        log.info("Ignoring storage-only DDL in LogMiner stream ({}): {}",
                                rowOwner, sql);
                        continue;
                    }
                    stats.addSkippedDdl(1);
                    log.error("Skipping DDL in LogMiner stream ({}): {}", rowOwner, sql);
                    try {
                        // The change log's object column names the table. The schema alone
                        // ("APP") says nothing: several tables live in it.
                        String objectName = row.tableName == null || row.tableName.isBlank()
                                ? rowOwner : row.tableName;
                        // The commit SCN identifies the event exactly, like the binlog file/pos
                        // does for MySQL: dedup then stays status-blind (a replayed, already
                        // PROCESSED statement is not re-filed) while a genuinely repeated
                        // statement at a later SCN still gets its own task. Position-less
                        // filing could only dedup against OPEN tasks and re-filed processed
                        // DDL on every replay overlap.
                        stateWriter.recordSkippedDdl(projectId, objectName, sql,
                                "SCN", row.csn);
                    } catch (RuntimeException e) {
                        log.debug("Could not file the skipped DDL in the change log: {}",
                                e.toString());
                    }
                    if (group != null) {
                        // Commit everything buffered before the DDL, including the current
                        // transaction: pre-DDL rows are bound to the old binding, and a group
                        // that mixed them with post-DDL rows could apply an old-binding
                        // DELETE after a new-binding UPSERT (the row would vanish).
                        if (!tx.isEmpty() && currentCsn >= 0) {
                            group.add(tx);
                            tx.clear();
                            groupCsn = currentCsn;
                        }
                        // Flush even when the fold cancelled to empty: flushGroup's empty
                        // branch also clears the window counters and releases spilled LOBs.
                        flushGroup(projectId, groupCsn, group, budget);
                        groupCsn = -1L;
                        // The DDL auto-committed: the next DML row starts a fresh source
                        // transaction. Leaving the old currentCsn here makes that row fold
                        // an empty transaction into the next group and overwrite groupCsn
                        // with the pre-DDL commit before the new CSN is recorded.
                        currentCsn = -1L;
                    }
                    supplier.invalidate(rowOwner, row.tableName);
                    continue;
                }
                CdcTableBinding binding = supplier.binding(row.segOwner, row.tableName);
                if (binding == null || !binding.isApplicable()) {
                    stats.addUnsupportedTable(row.segOwner + "." + row.tableName);
                    continue;
                }
                SqlRedoParser.Op op;
                switch (row.operation) {
                    case "INSERT": op = SqlRedoParser.Op.INSERT; break;
                    case "UPDATE": op = SqlRedoParser.Op.UPDATE; break;
                    default: op = SqlRedoParser.Op.DELETE; break;
                }
                // H1 fix: seed currentCsn from EVERY row BEFORE parsing. Previously the
                // seed was set only after a successful parse, so a poison first row of a
                // transaction (parse failure → continue) left currentCsn=-1; the second
                // row of the SAME transaction then became the seed, and the third row
                // triggered a CSN change → flush dropped rows 2..n only, losing row 1
                // forever (retry re-reads the same archived log and skips it again).
                if (currentCsn < 0) {
                    currentCsn = row.csn;
                } else if (row.csn != currentCsn) {
                    if (group != null) {
                        group.add(tx);
                        tx.clear();
                        // Keep row/before-image bytes charged across the folded group; the
                        // shared budget is released only when the group actually commits.
                        groupCsn = currentCsn;
                        if (group.shouldFlush() || spillPressure()) {
                            flushGroup(projectId, groupCsn, group, budget);
                            groupCsn = -1L;
                        }
                    } else {
                        // A transaction whose every change was skipped (out-of-line LOB,
                        // parse rejection) has nothing to write: committing an empty target
                        // transaction only pays a pool checkout and a BEGIN/COMMIT.
                        if (!tx.isEmpty()) {
                            try {
                                flushTransaction(projectId, currentCsn, tx);
                            } catch (Exception e) {
                                // 写目标端失败才计入熔断。提交成功后的租约/停止检查也会从
                                // flushTransaction 抛出,那是一笔已经落库的事务,不是写失败。
                                if (!isStopUnwind(e)) {
                                    applyFailedThisCycle = true;
                                }
                                throw e;
                            }
                            if (CdcBudgetEscalation.installed() != null) {
                                // A transaction landed: the retry allowance refills; the
                                // raised limit itself stays.
                                CdcBudgetEscalation.installed().committed(projectId);
                            }
                        }
                        tx.clear();
                        budget.reset();
                        resetSpiller();
                    }
                    currentCsn = row.csn;
                }
                SqlRedoParser.ParsedChange parsed = parser.parse(op, row.sqlRedo, binding,
                        dmPartialUpdateEnabled && session.isDmDialect(), includeBefore);
                if (parsed.op == null) {
                    if (!parsed.missingColumns.isEmpty()) {
                        skipMissingColumns(row, parsed);
                        continue;
                    }
                    int failures = parseFailures.incrementAndGet();
                    stats.addSkippedUnsupported(1);
                    log.warn("Skipping {} row on {}.{}: {} (sample: {})", row.operation,
                            row.segOwner, row.tableName, parsed.unsupportedReason,
                            truncate(row.sqlRedo, 120));
                    if (failures > MAX_PARSE_FAILURES) {
                        throw new IllegalStateException("LogMiner parse failed for more than "
                                + MAX_PARSE_FAILURES + " consecutive rows");
                    }
                    continue;
                }
                if (!parsed.missingColumns.isEmpty()) {
                    // DM RLOG_APPEND_LOGIC=1 partial UPDATE candidate (or, for Oracle, the
                    // parser never produces one of these). A key move cannot be applied with
                    // an UPDATE-by-old-key, and a changed out-of-line LOB value is missing
                    // from redo; both keep the safe skip-and-count path.
                    boolean keyMoved = parsed.previousKey != null
                            && CdcPrimaryKey.changed(parsed.previousKey, parsed.row, binding);
                    if (parsed.changedOutOfLineLob || keyMoved) {
                        skipMissingColumns(row, parsed);
                        continue;
                    }
                    parseFailures.set(0);
                    if (includeBefore) {
                        CdcBeforeImages.record(stats, true, null, "LogMiner UPDATE", binding);
                    }
                    Map<String, Object> buffered = spiller().spill(binding, parsed.row);
                    tx.partialUpsert(binding, buffered);
                    budget.add(buffered);
                    if (row.rowTime != null) {
                        stats.touchEvent(row.rowTime.getTime());
                    }
                    applied++;
                    continue;
                }
                // H3 fix: a successfully parsed row resets the consecutive-failure counter.
                // The javadoc on MAX_PARSE_FAILURES says "5 CONSECUTIVE poison rows";
                // previously the counter only cleared at flushTransaction, so a single
                // clean row between poison batches could not save a project from
                // strike-out parking.
                parseFailures.set(0);
                if (op == SqlRedoParser.Op.DELETE) {
                    // Deletes bind primary keys only; no reason to write their payload.
                    tx.delete(binding, parsed.row);
                    budget.add(parsed.row);
                } else {
                    // A statement that moved the primary key must also delete the old key:
                    // the upsert only writes the new one, and the old target row would stay
                    // behind forever (the source no longer has it, so no DELETE will come).
                    // Compared BEFORE spilling — PK columns are force-inline, but comparing
                    // the parsed row keeps the check independent of that policy.
                    if (parsed.previousKey != null
                            && CdcPrimaryKey.changed(parsed.previousKey, parsed.row, binding)) {
                        tx.delete(binding, parsed.previousKey);
                        budget.add(parsed.previousKey);
                    }
                    Map<String, Object> buffered = spiller().spill(binding, parsed.row);
                    Map<String, Object> beforeImage = includeBefore ? parsed.beforeImage : null;
                    if (includeBefore && op == SqlRedoParser.Op.UPDATE) {
                        if (beforeImage != null && beforeImageMaxBytes > 0
                                && CdcBeforeImages.anyValueExceeds(beforeImage,
                                        beforeImageMaxBytes)) {
                            beforeImage = null;
                            CdcBeforeImages.recordOversize(stats,
                                    "LogMiner UPDATE on " + binding.qualifiedName());
                        } else {
                            CdcBeforeImages.record(stats, true, beforeImage,
                                    "LogMiner UPDATE", binding);
                        }
                    }
                    tx.upsert(binding, buffered, beforeImage);
                    budget.add(buffered);
                }
                if (row.rowTime != null) {
                    stats.touchEvent(row.rowTime.getTime());
                }
                applied++;
            }
        }
        if (cursorDrained) {
            if (group != null) {
                if (!tx.isEmpty()) {
                    group.add(tx);
                    groupCsn = currentCsn;
                    tx.clear();
                }
                if (!group.isEmpty()) {
                    flushGroup(projectId, groupCsn, group, budget);
                }
            } else if (currentCsn >= 0 && !tx.isEmpty()) {
                try {
                    flushTransaction(projectId, currentCsn, tx);
                } catch (Exception e) {
                    if (!isStopUnwind(e)) {
                        applyFailedThisCycle = true;    // 写目标端失败才计入熔断
                    }
                    throw e;
                }
                if (CdcBudgetEscalation.installed() != null) {
                    // A landed transaction clears the retry allowance, exactly like the
                    // other commit paths; otherwise a later large transaction parks without
                    // its one-time escalation chance.
                    CdcBudgetEscalation.installed().committed(projectId);
                }
            }
        }
        if (cursorDrained) {
            // A healthy session with no tracked DML (idle tables, only untracked traffic,
            // only skipped rows) never reaches flushTransaction, so the persisted SCN would
            // stay frozen at the last committed CSCN while the archive retention clock keeps
            // running. A restart then opens LogMiner at an SCN whose logs are already purged
            // (ORA-01291 → PURGED) and parks a project over data that was never lost. The
            // whole cursor was consumed, so the safe resume SCN is persisted. It is normally
            // the session high-water, but remains capped at an open transaction's start SCN
            // so a later COMMIT can still be mined from the files holding its DML.
            // Lease first, like flushTransaction: a node that lost ownership mid-drain must
            // not move the position the takeover node resumes from. A no-change idle session
            // (no mining started, safe resume == anchor) has nothing new to persist: skip
            // the extra lease renew and position write on idle polls.
            long resumeScn = session.safeResumeScn();
            if (currentSessionDm && lastDeliveredCommitScn >= 0
                    && lastDeliveredCommitScn < Long.MAX_VALUE) {
                resumeScn = Math.max(resumeScn, lastDeliveredCommitScn + 1);
            }
            if (!(session.isIdle() && resumeScn == session.startScn())) {
                ctx.requireLease();
                positionStore.advanceScn(projectId, resumeScn);
            }
        }
        return applied;
    }

    /**
     * Adds source tables created after auto-sync was enabled. On Oracle the new table first
     * gets ALL COLUMN LOGGING (a table without it would mine only changed columns); DM's
     * system parameter covers every table. Runs between mining sessions; a failure leaves the
     * existing tables streaming and is retried on the next scan.
     */
    private void reconcileAutoSync(long projectId) {
        if (!ctx.getConfig().isAutoSyncNewTables()) {
            return;
        }
        long now = System.currentTimeMillis();
        if (now - lastAutoSyncCheckMs < 60_000L) {
            return;
        }
        lastAutoSyncCheckMs = now;
        try {
            // 与 PG/SqlServer/YStream 对齐：源端新增的可空列要自动补到目标，
            // 否则该列的变更会被投影裁剪后默默丢弃。
            baselineService.recheckMissingColumns(ctx);
            baselineService.reconcileAutoSync(ctx);
        } catch (Exception e) {
            log.warn("Project {}: auto-sync reconciliation failed; existing tables keep"
                    + " streaming and the new ones are retried on a later scan: {}",
                    projectId, e.toString());
            stats.setLastError("auto-sync: " + CdcFailureClassifier.describe(e));
        }
    }

    /**
     * A folded group shares one LOB spill session; flush before it approaches the configured
     * cap instead of letting the next transaction trip it (the cap breach parks the project,
     * so a premature flush is the safer outcome).
     */
    private boolean spillPressure() {
        long cap = properties.getLob() == null ? 0L : properties.getLob().getSpillMaxBytes();
        if (cap <= 0) {
            return false;
        }
        return spiller().spilledBytes() >= cap - cap / 4L;
    }

    /**
     * Commits one folded group and resets the per-group resources (spiller, budget). The
     * per-transaction failure classification is preserved: only a target write failure
     * feeds the apply cap; a stop/lease unwind after the commit does not.
     */
    private void flushGroup(long projectId, long csn, CdcGroupWindow group,
                            CdcTransactionBudget budget) throws Exception {
        if (group.isEmpty()) {
            // Only empty transactions were folded; drop their counters so the window does
            // not keep reporting "due" on every transaction boundary. Their fold may have
            // cancelled every row (insert+delete, REPLACE churn, an update superseding a
            // large LOB), so the group's spill files and retained budget must be released
            // here too — otherwise spillPressure() keeps firing while no flush ever
            // reclaims the bytes, and a net-empty LOB stream trips the cap forever.
            group.clear();
            budget.reset();
            resetSpiller();
            return;
        }
        CdcTransactionBuffer folded = group.take();
        try {
            flushTransaction(projectId, csn, folded);
        } catch (Exception e) {
            if (!isStopUnwind(e)) {
                applyFailedThisCycle = true;
            }
            throw e;
        }
        budget.reset();
        resetSpiller();
        if (CdcBudgetEscalation.installed() != null) {
            CdcBudgetEscalation.installed().committed(projectId);
        }
    }

    private void flushTransaction(long projectId, long csn, CdcTransactionBuffer tx)
            throws Exception {
        try (CdcTargetTransaction target = targetTransactions.open(project, ctx)) {
            for (Map.Entry<CdcTableBinding, Boolean> e : tx.truncates().entrySet()) {
                target.applyTruncate(e.getKey(), Boolean.TRUE.equals(e.getValue()));
            }
            for (Map.Entry<CdcTableBinding, Map<List<Object>, Map<String, Object>>> e
                    : tx.fullUpsertEntries().entrySet()) {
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
            // Fan-out only: carries this transaction's SCN to every target worker. The
            // direct JDBC handle ignores it and the engine persists the SCN below.
            target.notePosition(com.qqmu.jync.service.fanout.FanoutRuntime.TOKEN_SCN + csn);
            target.commit();
        }
        ctx.requireLease();
        // DM's cursor is inclusive (CSCN >= ?) because its resume SCN is a file boundary.
        // Persisting the just-committed CSCN verbatim would re-read that same transaction
        // after any later failure/stop in the session; advancing one past the commit keeps
        // the boundary semantics for future commits while excluding this one.
        long nextScn = currentSessionDm && csn < Long.MAX_VALUE ? csn + 1 : csn;
        long advanceTo;
        if (currentSessionDm) {
            // Allow +1 past the session ceiling when the delivered commit sits exactly on
            // it (DM's inclusive cursor may return a row at highWater); otherwise the
            // boundary transaction would replay next cycle. A row above the ceiling is
            // still capped defensively.
            if (csn > advanceCeilingScn) {
                advanceTo = advanceCeilingScn;
            } else {
                advanceTo = nextScn;
            }
        } else {
            advanceTo = Math.min(csn, advanceCeilingScn);
        }
        if (csn <= advanceCeilingScn && csn > lastDeliveredCommitScn) {
            lastDeliveredCommitScn = csn;
        }
        positionStore.advanceScn(projectId, advanceTo);
        stats.recordPositionScn(advanceTo);
        if (targetRepair != null) {
            // A transaction landed: the repair incident is over, so a later drop gets the
            // full allowance instead of inheriting this one's spent attempts.
            targetRepair.resetAttempts(projectId);
        }
        parseFailures.set(0);
        // F-12: a transaction genuinely landed — any earlier failed cycles are old news
        // and must not park the project later.
        applyFailures.set(0);
    }

    /** This transaction's spiller, disposed at the CSN boundary. */
    private CdcLobSpiller spiller() {
        return spillers.get(ctx, properties, spillStore());
    }

    private void resetSpiller() {
        spillers.reset();
    }

    /**
     * The LOB spill store, or {@code null} when streaming is switched off. Resolved once per
     * consumer run: the target kind/config do not change while the consumer lives, and the
     * previous per-row check ran for every buffered row.
     */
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

    /**
     * The owner/table predicate pushed into V$LOGMNR_CONTENTS. An explicit table selection is
     * included up to Oracle's IN-list budget; larger selections keep the owner predicate and
     * rely on {@link #matchesProjectTable} for the table part instead of failing the query.
     */
    private static final int MAX_SQL_TABLE_FILTER = 900;
    /** Maximum IN-list chunks OR'd into one predicate (7200 tables at 65 bind cap). */
    private static final int MAX_SQL_TABLE_CHUNKS = 8;

    private volatile LogMinerSession.ContentsFilter cachedContentsFilter;
    private volatile String cachedFilterOwner;
    private volatile int cachedFilterContainer = -1;
    private volatile java.util.Set<String> cachedFilterTables;

    private LogMinerSession.ContentsFilter contentsFilter() {
        String owner = ctx.getSourceSchema();
        java.util.Set<String> selected = null;
        if (ctx.getConfig() != null) {
            java.util.Set<String> configured = ctx.getConfig().getTables();
            if (configured != null && !configured.isEmpty()) {
                // includesTable() filters a non-empty set regardless of the legacy explicit
                // flag, so the SQL predicate must follow it too; otherwise old projects with
                // a saved subset would fetch every table of the owner.
                selected = configured;
            } else if (ctx.getConfig().isObjectSelectionExplicit()) {
                selected = java.util.Set.of();
            }
        }
        LogMinerSession.ContentsFilter cached = cachedContentsFilter;
        if (cached != null
                && java.util.Objects.equals(cachedFilterOwner, owner)
                && cachedFilterContainer == ownConId
                && (cachedFilterTables == null
                        ? selected == null : cachedFilterTables.equals(selected))) {
            return cached;
        }
        List<String> tables = List.of();
        java.util.Set<String> rowTables = null;
        if (selected != null) {
            if (selected.isEmpty()) {
                // Explicit "sync none": drop every row before SQL_REDO is materialised.
                rowTables = java.util.Set.of();
            } else if (selected.size() <= MAX_SQL_TABLE_FILTER * MAX_SQL_TABLE_CHUNKS) {
                // Large selections are OR'd into multiple IN-list chunks by the query
                // builder, so V$LOGMNR_CONTENTS filters them server-side instead of
                // shipping every owner table's SQL_REDO across the wire.
                tables = List.copyOf(selected);
            } else {
                // Beyond safe SQL/bind limits: the SQL keeps only the owner predicate,
                // while the session drops unselected tables before materialising SQL_REDO.
                rowTables = java.util.Set.copyOf(selected);
            }
        }
        LogMinerSession.ContentsFilter filter =
                new LogMinerSession.ContentsFilter(owner, tables, ownConId, rowTables);
        cachedFilterOwner = owner;
        cachedFilterContainer = ownConId;
        cachedFilterTables = selected == null ? null : java.util.Set.copyOf(selected);
        cachedContentsFilter = filter;
        return filter;
    }

    /** Small allocation-free membership cache for interleaved multi-table transactions. */
    private final CdcTableNameCache<Boolean> matchCache = new CdcTableNameCache<>();

    /** Generated engine tables that must never enter CDC (mirrors the metadata filter). */
    private static final String[] INTERNAL_TABLE_PREFIXES = {
            "BIN$", "MLOG$", "RUPD$", "MVIEW$_", "SYS_IOT_"
    };

    private boolean matchesProjectTable(String owner, String table) {
        if (owner == null || table == null) {
            return false;
        }
        for (String prefix : INTERNAL_TABLE_PREFIXES) {
            if (startsWithIgnoreCase(table, prefix)) {
                return false;
            }
        }
        if (table.startsWith("##") && (currentSessionDm
                || (ctx != null && ctx.getSourceConfig() != null
                        && ctx.getSourceConfig().getType() == DatabaseType.DM))) {
            return false;
        }
        com.qqmu.jync.dto.SyncConfig config = ctx.getConfig();
        int selectionSize = config.getTables().size();
        boolean explicit = config.isObjectSelectionExplicit();
        int signature = (selectionSize << 1) | (explicit ? 1 : 0)
                | (currentSessionDm ? 4 : 0);
        Boolean cached = matchCache.get(owner, table, signature);
        if (cached != null) {
            return cached;
        }
        // Schema gate: two schemas with same-named tables must not both flow into CDC.
        // Oracle delivers SEG_OWNER in uppercase; the connection's source schema is
        // configured by the user and may have been entered in any case.
        String expected = ctx.getSourceSchema();
        boolean match = !(expected != null && !expected.isBlank()
                && !owner.equalsIgnoreCase(expected))
                && config.includesTable(table);
        matchCache.put(owner, table, signature, match);
        return match;
    }

    private static boolean startsWithIgnoreCase(String text, String prefix) {
        return text.length() >= prefix.length()
                && text.regionMatches(true, 0, prefix, 0, prefix.length());
    }

    private String missingColumnHint() {
        boolean dm = currentSessionDm || (ctx != null && ctx.getSourceConfig() != null
                && ctx.getSourceConfig().getType() == DatabaseType.DM);
        return dm ? "DM RLOG_APPEND_LOGIC≠2" : "missing Oracle ALL COLUMN LOGGING";
    }

    /**
     * Records one change whose redo lacks binding columns (out-of-line LOB, Oracle MINIMAL
     * supplemental logging, or a DM partial UPDATE that cannot be applied because the key
     * moved / a LOB changed). Counts it, throttles the warning per table, and honours the
     * fail policy before the caller moves on.
     */
    private void skipMissingColumns(LogMinerSession.Row row, SqlRedoParser.ParsedChange parsed) {
        String tableKey = row.segOwner + "." + row.tableName;
        CdcRuntimeStats.MissingLobHit hit = stats.recordMissingLob(tableKey,
                properties.getLob().getMetricsLogIntervalMs());
        String hint = missingColumnHint();
        if (hit.warnDue()) {
            log.warn("{} change(s) on {} skipped: redo missing column(s) {}"
                    + " (out-of-line LOB or {}). Target kept; run a full sync after fixing"
                    + " ({}={}).",
                    hit.count(), tableKey,
                    String.join(", ", parsed.missingColumns), hint,
                    MISSING_LOB_POLICY_KEY, missingLobPolicy());
        }
        if (missingLobPolicyFail()) {
            // Fail loudly at the first such change and never advance the position past it:
            // the stream is now permanently incomplete.
            parseFailures.set(MAX_PARSE_FAILURES + 1);
            // The policy key leads the message: the park detail is truncated downstream,
            // and this is the part users search for.
            throw new IllegalStateException(MISSING_LOB_POLICY_KEY + "=fail: "
                    + tableKey + " change carries no value for column(s) "
                    + String.join(", ", parsed.missingColumns)
                    + " (out-of-line LOB or " + hint + ")."
                    + " Applying it would NULL those target columns; run a full sync of "
                    + tableKey + " and set the policy back to skip to continue.");
        }
        // The row was recognised and deliberately skipped (not a parse failure): break the
        // consecutive-poison run exactly like a clean row does.
        parseFailures.set(0);
        stats.addSkippedUnsupported(1);
        log.debug("Skipping {} row on {}.{}: {}", row.operation, row.segOwner,
                row.tableName, parsed.unsupportedReason);
    }

    private void recordMissedPartialUpdates(CdcTableBinding binding, int missed) {
        CdcTargetCapabilities.recordMissedPartialUpdates(stats, binding, missed,
                properties.getLob().getMetricsLogIntervalMs(), log);
    }

    /** Configured policy; anything unrecognised is read as the default, {@code skip}. */
    private String missingLobPolicy() {
        String policy = properties.getCdc().getLogminer().getMissingLobPolicy();
        return policy == null || policy.isBlank() ? "skip" : policy.trim();
    }

    private boolean missingLobPolicyFail() {
        return "fail".equalsIgnoreCase(missingLobPolicy());
    }

    private boolean parseStrikeOut() {
        return parseFailures.get() > MAX_PARSE_FAILURES;
    }

    private boolean applyStrikeOut() {
        return applyFailures.get() > MAX_APPLY_FAILURES;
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

    /**
     * Whether an exception is a deliberate unwind after the target commit — the lease was
     * taken away or the run was asked to stop. The data is already in the target, so such a
     * cycle is not a write failure and must not count towards the apply strike-out; the
     * caller rethrows it so the run winds down the same way it does at the loop head.
     */
    private static boolean isStopUnwind(Throwable failure) {
        for (Throwable c = failure; c != null; c = c.getCause() == c ? null : c.getCause()) {
            if (c instanceof LockLostException || c instanceof StopRequestedException) {
                return true;
            }
        }
        return false;
    }

    /**
     * The SCN to mine from after a failed cycle: the stored position when it moved past the
     * local anchor during that cycle, the anchor otherwise.
     *
     * <p>Only moves forward — a store that lags (a node that lost the lease, an older
     * position row) must never drag the mining window backwards. A lookup failure is not
     * worth a cycle: the old anchor replays idempotently, which is exactly what happened
     * before this existed.
     */
    private long refreshedAnchor(long projectId, long anchor) {
        try {
            return positionStore.find(projectId)
                    .map(CdcPosition::getScn)
                    .filter(scn -> scn != null && scn > anchor)
                    .orElse(anchor);
        } catch (RuntimeException e) {
            log.debug("Could not re-read the position for project {} after a failed cycle: {}",
                    projectId, e.getMessage());
            return anchor;
        }
    }

    private void fatalStop(long projectId, Throwable failure,
                           CdcFailureClassifier.Kind kind, long anchorScn) {
        if (!running || Thread.currentThread().isInterrupted()) {
            log.info("LogMiner consumer for project {} is stopping; not parking it in ERROR",
                    projectId);
            return;
        }
        String label;
        if (kind != CdcFailureClassifier.Kind.TRANSIENT) {
            label = kind.name();
        } else if (failure != null && failure.getMessage() != null
                && failure.getMessage().contains(MISSING_LOB_POLICY_KEY)) {
            label = "MISSING_LOB_POLICY";
        } else if (applyStrikeOut()) {
            // F-12: checked before parse — a poison-row-only project keeps its old label.
            label = "APPLY_STRIKE_OUT";
        } else {
            label = "PARSE_STRIKE_OUT";
        }
        String detail = label + ": " + (failure == null
                ? "repeated LogMiner failures"
                : CdcFailureClassifier.describe(failure));
        if (kind == CdcFailureClassifier.Kind.PURGED) {
            // The vendor text names neither the SCN the stream was resuming from nor how
            // old the source's redo still goes; without both, "missing logfile" cannot be
            // told apart from "archive retention is one hour too short". The floor was
            // read on the failing cycle itself (purgeFloorScn) — by the time this runs the
            // cycle's finally block has already closed and nulled the source connection.
            detail = CdcFailureClassifier.withPurgeHint(detail, anchorScn,
                    purgeMiningStartScn, purgeFloorScn);
        }
        stats.setLastError(detail);
        taskStore.recordCdcFailure(projectId, detail);
        stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                ChangeType.ERROR, detail, false, 0L);
        log.error("LogMiner consumer for project {} parking in ERROR — {}", projectId, detail);
    }

    /**
     * Refreshes the status panel's source archive floor at most once a minute. Uses the
     * already-open mining connection, so the 5-second fragment refresh never hits the
     * source; failures only drop the diagnostic sample.
     */
    private void sampleArchiveFloor(LogMinerSession session, long positionScn,
                                    Long resumeFloorScn) {
        long now = System.currentTimeMillis();
        if (now - lastArchiveFloorSampleMs < ARCHIVE_FLOOR_SAMPLE_INTERVAL_MS) {
            return;
        }
        lastArchiveFloorSampleMs = now;
        try {
            Long floor = session.oldestMineableScn();
            stats.recordArchiveFloor(floor, positionScn, resumeFloorScn,
                    properties.getCdc().getLogminer().getArchiveFloorWarnScns());
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not sample the source archive floor for project {}: {}",
                    project.getId(), e.getMessage());
        }
    }

    private static Long miningStartFromFailure(Throwable failure, long anchorScn,
                                               Long resumeFloorScn) {
        for (Throwable c = failure; c != null; c = c.getCause() == c ? null : c.getCause()) {
            if (c instanceof LogMinerSession.ArchiveCoverageException gap) {
                return gap.miningStartScn() < anchorScn ? gap.miningStartScn() : null;
            }
        }
        if (resumeFloorScn != null && resumeFloorScn > 0 && resumeFloorScn < anchorScn) {
            return resumeFloorScn;
        }
        return null;
    }

    /**
     * The source's oldest still-mineable SCN for the PURGED detail, best effort. The
     * mining connection is the right one to ask (a CDB source mines from CDB$ROOT): the
     * configured PDB connection cannot read V$ARCHIVED_LOG. Any failure — DM, missing
     * privilege, connection already closed by the failure — just drops that half of the
     * hint; it must never replace the real error with a diagnostic error.
     */
    private Long probeOldestMineableScn() {
        Connection conn = currentMining != null ? currentMining : currentSource;
        if (conn == null) {
            return null;
        }
        try {
            return MiningDialects.detect(conn).oldestMineableScn(conn);
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not read the source's oldest mineable SCN for the PURGED"
                    + " detail: {}", e.getMessage());
            return null;
        }
    }

    private static String truncate(String s, int max) {
        if (s == null) {
            return "";
        }
        return s.length() <= max ? s : s.substring(0, max) + "...";
    }

    private static void closeQuietly(AutoCloseable c) {
        if (c != null) {
            try {
                c.close();
            } catch (Exception e) {
                // best-effort: pooled connection return + END_LOGMNR are both benign failures
            }
        }
    }

    @Override
    public void requestStop() {
        // Do NOT close the session here. Its JDBC objects belong to the consumer thread, and
        // this runs on a web-request thread: closing the cursor and issuing END_LOGMNR while
        // the drain is iterating them is concurrent use of one Connection (undefined
        // behaviour), and it parks the caller on a database round trip. Unlike the streaming
        // consumers, nothing here blocks waiting for new data — the query is bounded by the
        // session's end SCN — so flipping the flag lets the owner exit within one drain and
        // close the session in its own finally block.
        running = false;
    }

    /**
     * Per-table binding cache (mirrors {@code CdcConsumer.BindingSupplier}). Oracle names
     * are upper-case by default; {@code MetadataReader.readTable} is called with the
     * UPPER-case spelling so the generic reader's exact-name filter matches.
     */
    private final class BindingSupplier {
        /**
         * Marker for "this table cannot be applied". Cached like a binding: without it every
         * row event of a no-PK/hot table re-opens a source connection, re-reads metadata and
         * logs the same WARN — the exact storm SqlServerCdcConsumer's sentinel prevents. A
         * DDL event on the table evicts the marker, so a later PK addition self-heals.
         */
        private final Object unmappable = new Object();
        private final Map<String, Object> cache =
                Collections.synchronizedMap(new LinkedHashMap<>());
        /** Allocation-free front cache for interleaved tables (keyed case-insensitively). */
        private final CdcTableNameCache<Object> nameCache = new CdcTableNameCache<>();

        private void remember(String owner, String table, Object cached) {
            nameCache.put(owner, table, 0, cached);
        }

        CdcTableBinding binding(String owner, String table) {
            if (owner == null || table == null) {
                return null;
            }
            Object front = nameCache.get(owner, table, 0);
            if (front != null) {
                return front == unmappable ? null : (CdcTableBinding) front;
            }
            String key = (owner + "." + table).toUpperCase(Locale.ROOT);
            Object cached = cache.get(key);
            if (cached != null) {
                remember(owner, table, cached);
                return cached == unmappable ? null : (CdcTableBinding) cached;
            }
            try (Connection conn = dataSourceManager.getConnection(ctx.getSourceConfig())) {
                MetadataReader reader = ctx.getSourceReader();
                // Oracle folds unquoted names to upper case, but DM (and quoted tables) can
                // keep the spelling LogMiner reports. Read the reported case first, then fall
                // back to the upper-case form that Oracle's dictionary expects. Without this,
                // a lower-case DM table is read as a table with no columns and therefore
                // reported as keyless even though it has a primary key.
                String metadataOwner = owner;
                String metadataTable = table;
                TableMeta meta = reader.readTable(conn, metadataOwner, metadataTable);
                if ((meta == null || !meta.hasPrimaryKey())
                        && (!owner.equals(owner.toUpperCase(Locale.ROOT))
                            || !table.equals(table.toUpperCase(Locale.ROOT)))) {
                    String upperOwner = owner.toUpperCase(Locale.ROOT);
                    String upperTable = table.toUpperCase(Locale.ROOT);
                    TableMeta upper = reader.readTable(conn, upperOwner, upperTable);
                    if (upper != null && (meta == null || upper.hasPrimaryKey())) {
                        meta = upper;
                        metadataOwner = upperOwner;
                        metadataTable = upperTable;
                    }
                }
                if (meta == null || !meta.hasPrimaryKey()) {
                    log.warn("LogMiner cannot map source table {}.{} (missing or no PK);"
                            + " skipping its row events", owner, table);
                    cache.put(key, unmappable);
                    remember(owner, table, unmappable);
                    return null;
                }
                CdcTableBinding b = CdcTableBinding.of(metadataOwner, metadataTable, meta,
                        ctx.getConfig().targetTableName(meta.getName()),
                        Collections.emptyMap());
                cache.put(key, b);
                remember(owner, table, b);
                return b;
            } catch (java.sql.SQLException e) {
                throw new IllegalStateException("LogMiner metadata read failed for "
                        + owner + "." + table, e);
            }
        }

        /** Drop the cached binding so the next DML on this table re-reads source columns. */
        void invalidate(String owner, String table) {
            nameCache.clear();
            String key = (owner + "." + table).toUpperCase(Locale.ROOT);
            Object removed = cache.remove(key);
            if (removed != null) {
                log.info("Invalidated LogMiner binding for {}.{} after DDL event",
                        owner, table);
            }
        }
    }
}
