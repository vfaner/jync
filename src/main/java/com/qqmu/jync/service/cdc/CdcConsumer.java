package com.qqmu.jync.service.cdc;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.lob.LobSpillStore;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.sync.LockLostException;
import com.qqmu.jync.service.sync.StopRequestedException;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;
import com.qqmu.jync.util.JdbcUtil;

import lombok.extern.slf4j.Slf4j;

/**
 * The long-lived CDC pipeline of one project (task book B6/B7): baseline if needed, then
 * an endless connect → stream → drop → classify → backoff → reconnect loop that owns the
 * project's daemon lease for its whole life.
 *
 * <p>Exit paths, each with its own bookkeeping contract:
 * <ul>
 *   <li><b>requestStop</b> (manager stop / shutdown): the client is disconnected, the loop
 *       breaks cleanly, no failure is recorded — the buffered transaction simply replays
 *       after the next start (at-least-once, zero loss).</li>
 *   <li><b>stop-requested baseline abort</b> (final review FIX 2): a stop whose join budget
 *       expired interrupts the chunked load; the abort surfaces at the catch-all, which
 *       exits quietly when {@code running} is false or the interrupt flag is set — no
 *       ERROR hat, no recordCdcFailure, and the baseline stays not-done.</li>
 *   <li><b>lease loss</b> (controller ruling R1): detected by an explicit
 *       {@code lock.renew()} at the top of every loop iteration, before a new client is
 *       built. Exits quietly with an INFO log — never ERROR, never recordCdcFailure: the
 *       takeover node may already have marked the project RUNNING, and an ERROR here would
 *       stomp that state and freeze every node's supervise through the ERROR-skip.</li>
 *   <li><b>fatal stream failure</b> (PURGED / SERVER_ID_CONFLICT / AUTH_FAILURE, or the
 *       deserialization strike-out): recordCdcFailure + ERROR log, then the thread ends.
 *       The registration stays in the manager until supervise prunes it (R2); the ERROR
 *       hat blocks restarts until a human rebaselines (B7).</li>
 * </ul>
 *
 * <p>Position discipline is data-first: one binlog XID = one target commit, then the lease
 * is re-checked, then (and only then) the position advances. A crash anywhere in between
 * replays the transaction against idempotent upserts.
 */
@Slf4j
public final class CdcConsumer implements ManagedCdcConsumer {

    /** Consecutive deserialization failures above this count, with no successful
     * transaction in between, are treated as fatal (data corruption / version skew). */
    private static final int MAX_DESERIALIZATION_FAILURES = 5;

    /** Consecutive writes the target rejected for a column the source has, above this count
     * with no successful transaction in between: the drift cannot be projected away (the
     * missing column is the primary key, say), so replaying would fail the same way forever. */
    private static final int MAX_SCHEMA_MISMATCH_FAILURES = 5;

    /** Consecutive transactions the target refused to apply (connection loss, deadlock,
     * full disk) above this count with no success in between: reconnecting meets the same
     * wall, so the project parks under APPLY_STRIKE_OUT — the verdict the other three
     * engines already use for this failure. */
    private static final int MAX_APPLY_FAILURES = 5;

    private final Project project;
    private final SyncLockService.LockHandle lock;
    private final SyncContext ctx;
    private final BinlogClientFactory clientFactory;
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
    private final CdcEventStreamHandler.TransactionSink sink;
    /** True only when an MQ target opted in to complete UPDATE before-images. */
    private final boolean includeBefore;
    /** Partial row images are applicable only on a direct JDBC target (not fan-out/MQ/Redis). */
    private final boolean partialUpdatesEnabled;
    /** Opt-in: buffer several source transactions into one target transaction. */
    private final boolean mysqlGroupCommit;
    private final int groupTransactions;
    private final long groupMaxRows;
    private final long groupFlushMs;
    private final Object groupLock = new Object();
    private CdcTargetTransaction groupTarget;
    private CdcPositionMark groupMark;
    /** Rows of every folded transaction, net by primary key, applied once at flush. */
    private final CdcTransactionBuffer groupBuffer = new CdcTransactionBuffer();
    private int groupTxns;
    private long groupRows;
    private ScheduledExecutorService groupTimer;
    /** Layout signatures of every transaction in the open group (position metadata). */
    private Map<String, String> groupLayouts = new java.util.LinkedHashMap<>();
    /**
     * Set when a group apply/commit fails. Until the stream reconnects, no new group may be
     * opened: its later commit would advance the persisted position past the rolled-back
     * group, permanently skipping those rows.
     */
    private volatile boolean groupPoisoned;
    /** First failure that poisoned the open group; preserved as the cause of later throws. */
    private volatile Throwable groupPoisonedCause;
    private final BindingSupplier supplier;

    /** Cross-thread stop flag: requestStop is called from manager/scheduler threads. */
    private volatile boolean running = true;
    /** The client of the current loop iteration; requestStop disconnects it. */
    private volatile BinaryLogClient client;
    /** Targeted-baseline replay floors loaded at run start; empty for ordinary runs. */
    private java.util.Map<String, String> tableBaselineAnchors = java.util.Map.of();

    /**
     * Last binlog file seen, for the NULL-file guard: the handler's currentFile stays null
     * until the first ROTATE event and a mid-file resume produces no initial ROTATE, so a
     * position mark can legitimately carry a null file. Seeded from the resume position;
     * never pass a null file to {@code positionStore.advance}.
     */
    private volatile String lastFile;

    private final AtomicReference<Throwable> lastFailure = new AtomicReference<>();
    /** True when {@link #lastFailure} came from a communication drop that keep-alive may heal. */
    private final java.util.concurrent.atomic.AtomicBoolean lastFailureCommunication =
            new java.util.concurrent.atomic.AtomicBoolean();
    /**
     * Set by {@link #transactionSink()} when the TARGET rejected a transaction. The handler
     * rethrows the same failure, and its own budget (schema-mismatch / apply / connectivity)
     * already counted it; without this flag the reconnect loop would also spend the
     * deserialization budget on it and park a target outage under the wrong verdict.
     */
    private final java.util.concurrent.atomic.AtomicBoolean targetFailure =
            new java.util.concurrent.atomic.AtomicBoolean();
    private final AtomicInteger deserializationFailures = new AtomicInteger();
    /** Consecutive writes the target rejected for a column the source has. */
    private final AtomicInteger schemaMismatchFailures = new AtomicInteger();
    /** Consecutive transactions the target refused to apply for any other reason. */
    private final AtomicInteger applyFailures = new AtomicInteger();
    /** Most recent skipped DDL, so a flush failure can name the statement that caused it. */
    private final AtomicReference<String> lastSkippedDdl = new AtomicReference<>();

    /** Assigned in run() before the loop; the retry path consults it after the stream ends. */
    private CdcReconnectBackoff backoff;

    /** Per-table aggregated change-log flusher (10s windows, final flush on stop). */
    private final CdcChangeWindowLogger windowLogger;

    /**
     * Temp files for oversized values in a buffered binlog transaction. Built on first
     * use, and only when {@code sync.lob.streaming-enabled} is on.
     */
    private final LazyLobSpillStore lobSpillStore = new LazyLobSpillStore();

    /**
     * Ruling R3b: a connection must demonstrably LIVE before the reconnect backoff may
     * reset — an unconditional reset in onConnect turned a server that accepts and
     * immediately kicks (the purge case before R3a classified it) into a 1s hot loop
     * forever instead of escalating 1s→2s→4s…→60s. {@code connectedAtNs} is the nanoTime
     * of the current connection's onConnect (0 = this iteration never connected); the run
     * loop measures the dwell after the stream ends and resets only past the threshold.
     */
    private final AtomicLong connectedAtNs = new AtomicLong();
    /** Auto-sync table discovery is a metadata listing; do not pay it on every tight reconnect. */
    private volatile long lastAutoSyncCheckMs;
    /** A CREATE advanced the anchor; do not stream until reconciliation has added the table. */
    private volatile boolean autoSyncRetryPending;

    /** Minimum demonstrated connection lifetime before the backoff resets (ruling R3b). */
    static final long MIN_BACKOFF_RESET_DWELL_MS = 30_000L;

    public CdcConsumer(Project project, SyncLockService.LockHandle lock, SyncContext ctx,
                       BinlogClientFactory clientFactory, CdcPositionStore positionStore,
                       CdcBaselineService baselineService, SyncTaskStore taskStore,
                       SyncStateWriter stateWriter, DataSourceManager dataSourceManager,
                       CdcRuntimeStats stats, SyncProperties properties) {
        this(project, lock, ctx, clientFactory, positionStore, baselineService, taskStore,
                stateWriter, dataSourceManager, stats, properties,
                new CdcTargetTransactionFactory(stats, properties.getQueryTimeoutSeconds(), properties::cdcApplyBatchSize));
    }

    public CdcConsumer(Project project, SyncLockService.LockHandle lock, SyncContext ctx,
                       BinlogClientFactory clientFactory, CdcPositionStore positionStore,
                       CdcBaselineService baselineService, SyncTaskStore taskStore,
                       SyncStateWriter stateWriter, DataSourceManager dataSourceManager,
                       CdcRuntimeStats stats, SyncProperties properties,
                       CdcTargetTransactionFactory targetTransactions) {
        this(project, lock, ctx, clientFactory, positionStore, baselineService, taskStore,
                stateWriter, dataSourceManager, stats, properties, targetTransactions, null);
    }

    public CdcConsumer(Project project, SyncLockService.LockHandle lock, SyncContext ctx,
                       BinlogClientFactory clientFactory, CdcPositionStore positionStore,
                       CdcBaselineService baselineService, SyncTaskStore taskStore,
                       SyncStateWriter stateWriter, DataSourceManager dataSourceManager,
                       CdcRuntimeStats stats, SyncProperties properties,
                       CdcTargetTransactionFactory targetTransactions,
                       CdcTargetRepairService targetRepair) {
        this.project = project;
        this.lock = lock;
        this.ctx = ctx;
        this.clientFactory = clientFactory;
        this.positionStore = positionStore;
        this.baselineService = baselineService;
        this.taskStore = taskStore;
        this.stateWriter = stateWriter;
        this.dataSourceManager = dataSourceManager;
        this.stats = stats;
        this.properties = properties;
        // R3: the same timeout source DataSyncService uses (SyncProperties.queryTimeoutSeconds),
        // so CDC apply statements are bounded exactly like polling write statements.
        this.targetTransactions = targetTransactions;
        this.targetRepair = targetRepair;
        // 聚合变更日志:按表累计 upsert/delete,到龄一条;停机兜底刷剩余。
        this.windowLogger = new CdcChangeWindowLogger(project.getId(), stats, stateWriter,
                taskStore, properties.getCdc().getChangeWindowMs());
        // Any single target can commit a whole group; fan-out still needs per-transaction
        // delivery order, so it stays excluded. Before-image delivery also stays per source
        // transaction: group folding must not invent a before-image across commits.
        this.includeBefore = targetTransactions != null
                && targetTransactions.wantsBefore(project);
        this.partialUpdatesEnabled = CdcTargetCapabilities.supportsPartialUpdates(
                project, ctx == null ? null : ctx.getConfig());
        this.mysqlGroupCommit = properties.getCdc().isMysqlGroupCommit()
                && !fanoutTargets(ctx) && !includeBefore;
        this.groupTransactions = Math.max(1,
                properties.getCdc().getMysqlGroupCommitTransactions());
        this.groupMaxRows = properties.getCdc().getMysqlGroupCommitMaxRows();
        this.groupFlushMs = Math.max(20, properties.getCdc().getMysqlGroupCommitFlushMs());
        this.sink = transactionSink();
        this.supplier = new BindingSupplier();
    }

    @Override
    public void run() {
        long projectId = project.getId();
        try {
            // Inside the try: a metadata write failure here must run the finally that
            // releases the lease handle, not kill the thread with an open lock.
            taskStore.markCdcRunning(projectId);
            if (targetRepair != null) {
                targetRepair.clearAttempts(projectId);
            }
            startGroupTimer();
            // The stop line alone reads like a crash loop on the change log: every restart
            // writes "stopped" but nothing says a new consumer came up. Pair it with a start
            // line so a restart is visibly one stop + one start. Best-effort: a failed audit
            // write must not keep the stream from running.
            try {
                stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                        ChangeType.INFO, "CDC consumer started", true, 0L);
            } catch (RuntimeException e) {
                log.warn("Could not record the CDC start log for project {}: {}",
                        projectId, e.getMessage());
            }
            CdcPosition position = positionStore.find(projectId).orElse(null);
            if (position == null || !Boolean.TRUE.equals(position.isBaselineDone())) {
                baselineService.runBaseline(ctx, lock::renew, stats);   // 抛异常 → catch-all 走停机
                position = positionStore.find(projectId).orElse(null);  // 基线写入了新位点
            }
            if (position != null) {
                lastFile = position.getBinlogFile();             // NULL-FILE 守卫的种子
            }
            if (position != null && Boolean.TRUE.equals(position.isBaselineDone())) {
                baselineService.reconcileNewSelectedTablesStrict(ctx);
                tableBaselineAnchors = positionStore.tableBaselineAnchors(projectId);
                reconcileAutoSync(projectId);
            }
            backoff = new CdcReconnectBackoff(
                    properties.getCdc().getReconnectBackoffMs(),
                    properties.getCdc().getReconnectBackoffMaxMs());
            windowLogger.start();
            while (running && !Thread.currentThread().isInterrupted()) {
                // R1: between-transaction lease liveness. requireLease only covers the write
                // path; without this check a lost lease classifies as TRANSIENT and the loop
                // reconnects forever, writing WITHOUT a lease while the takeover node also
                // writes — a double writer, which B6 forbids.
                if (!lock.renew()) {
                    log.warn("CDC consumer for project {} stopping: lease lost (another node"
                            + " may have taken over)", projectId);
                    stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                            ChangeType.INFO, "CDC consumer stopped: lease lost", true, 0L);
                    break;                                       // 安静退出:绝不 ERROR
                }
                if (position != null && Boolean.TRUE.equals(position.isBaselineDone())) {
                    boolean reconciled = reconcileAutoSync(projectId);
                    if (autoSyncRetryPending && !reconciled) {
                        if (!CdcWaits.sleepWhileRunning(() -> running, 1_000L)) {
                            break;
                        }
                        continue;
                    }
                    if (reconciled) {
                        autoSyncRetryPending = false;
                    }
                }
                lastFailure.set(null);
                lastFailureCommunication.set(false);
                connectedAtNs.set(0L);                             // R3b:本轮连接的存活计时从零起
                CdcPosition resume = positionStore.find(projectId).orElse(null);
                if (resume == null || !Boolean.TRUE.equals(resume.isBaselineDone())) {
                    // Never connect without an anchor: the connector would start from the
                    // source's CURRENT position and silently skip everything between the old
                    // anchor and now (reset races, manual row deletion, meta-store outage).
                    throw new IllegalStateException("CDC position for project " + projectId
                            + " is missing or not baseline-done; refusing to resume from the"
                            + " source's current position");
                }
                BinaryLogClient client = clientFactory.createClient(
                        ctx.getSourceConfig(), projectId, resume);
                BinlogClientFactory.applyTableFilter(client, ctx.getConfig(),
                        ctx.getSourceSchema());
                this.client = client;
                // Row images are positional: tell the supplier which layouts the position was
                // written with, so a binding built from a catalog that has since changed is
                // refused instead of decoding values into the wrong columns.
                supplier.beginStream(resume == null ? null : resume.getSchemaSignatures());
                CdcEventStreamHandler handler = wire(client);      // handler + sink + lifecycle
                try {
                    client.connect(properties.getCdc().getConnectTimeoutMs());
                    awaitStreamEnd(client);
                } catch (Exception e) {
                    lastFailure.compareAndSet(null, e);
                } finally {
                    // Stop this client's reader/keepalive FIRST: an interrupted consumer
                    // (awaitStreamEnd returns on interrupt while still connected) would
                    // otherwise race target events into closeOpenGroup/flushPosition, and
                    // a dropped client's keepalive would reconnect with the same server_id
                    // against the next round's client. disconnect() shuts both down.
                    disconnectQuietly(client);
                    // An open group belongs to this connection's replay window. Commit it
                    // now if the target accepts it (data-first), or roll it back; never let
                    // it survive into the next connection, where reloaded bindings would
                    // split its PK folds and a stale target transaction could still commit
                    // interleaved rows.
                    closeOpenGroup();
                    // A failed flush keeps its buffer (and spilled files) for the replay
                    // story, but this handler dies with the connection: release now.
                    handler.releaseSpill();
                    // Cycle boundary: the position throttle may still hold the newest
                    // committed position; write it before the connection goes away.
                    flushPosition(projectId);
                }
                stats.setConnected(false);
                if (!running) {
                    break;                                       // requestStop 路径:干净退出
                }
                // R1: the handler-failure ref comes FIRST. 0.41.5 swallows listener
                // exceptions, so a choke inside event handling never reaches
                // onCommunicationFailure — the handler stores the failure, disconnects the
                // client itself, and this ref is the only carrier of the real cause. Each
                // observed handler failure counts toward the strike-out (repeated poison
                // events park the project; a single transient sink failure classifies
                // TRANSIENT below and reconnects, and one applied transaction resets the
                // counter to zero).
                Throwable handlerFailure = handler.takeFailure();
                boolean fromTarget = targetFailure.getAndSet(false);
                Throwable failure = handlerFailure != null ? handlerFailure : lastFailure.get();
                // Lease-loss/stop unwinds are control flow, not transient stream or apply
                // failures: exit immediately instead of counting strikes and sleeping through
                // the reconnect backoff while another node already owns the position.
                if (failure instanceof LockLostException
                        || failure instanceof StopRequestedException) {
                    stats.setConnected(false);
                    if (failure instanceof LockLostException) {
                        log.info("CDC consumer for project {} stopping: lease lost during the"
                                + " stream ({})", projectId, failure.toString());
                        stateWriter.recordLog(projectId, ObjectType.PROJECT,
                                project.getName(), ChangeType.INFO,
                                "CDC consumer stopped: lease lost", true, 0L);
                    } else {
                        log.info("CDC consumer for project {} stopped by request during the"
                                + " stream ({})", projectId, failure.toString());
                    }
                    break;
                }
                // Only an unclassified handler failure can be a decode failure: genuine
                // deserialization failures are also counted by the lifecycle listener, and
                // a target apply failure already spent its own budget inside the sink.
                // Counting a target outage here parked the project in ERROR under
                // DESERIALIZATION_STRIKE_OUT and kept it parked after the target recovered.
                if (countsAsDeserialization(handlerFailure, fromTarget)) {
                    deserializationFailures.incrementAndGet();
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
                        deserializationFailures.set(0);
                        schemaMismatchFailures.set(0);
                        applyFailures.set(0);
                        stats.setLastError(null);
                        log.warn("CDC consumer for project {}: {}; replaying from the same"
                                + " position", projectId, repair.detail());
                        continue;
                    }
                    if (repair.status() == CdcTargetRepairService.Status.DEFERRED) {
                        // Pool contention, not a failed repair: back off and retry instead
                        // of parking the project under the permanent ERROR hat.
                        repairDeferred = true;
                    } else {
                        if (!ctx.renewLease()) {
                            log.warn("CDC consumer for project {} stopping: lease lost (a takeover"
                                    + " owns the position); not parking the shared task", projectId);
                            stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                                    ChangeType.INFO, "CDC consumer stopped: lease lost", true, 0L);
                            break;
                        }
                        fatalStop(projectId, new SQLException("targeted repair "
                                + repair.status() + ": " + repair.detail()),
                                CdcFailureClassifier.Kind.TARGET_TABLE_MISSING.name());
                        break;
                    }
                }
                // A transaction the buffer limit refused is retried once the limit is
                // raised when the heap can afford it; the position was never persisted,
                // so the reconnect replays the very same transaction. Every gate that
                // declines (disabled, ceiling, free heap) returns null and parks below.
                String escalationNote = CdcBudgetEscalation.escalateIfTooLarge(projectId, failure, properties);
                if (escalationNote != null) {
                    stats.setLastError(null);
                    stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                            ChangeType.INFO, escalationNote, true, 0L);
                    continue;
                }
                if (!repairDeferred
                        && (kind != CdcFailureClassifier.Kind.TRANSIENT || deserializationStrikeOut()
                        || schemaMismatchStrikeOut() || applyStrikeOut())) {
                    // The classification only knows the driver's wording; the strike-out
                    // counters know which repeated failure actually parked the project.
                    String reason = kind != CdcFailureClassifier.Kind.TRANSIENT
                            ? kind.name()
                            : schemaMismatchStrikeOut()
                                    ? "SCHEMA_MISMATCH_STRIKE_OUT"
                                    : applyStrikeOut()
                                            ? "APPLY_STRIKE_OUT"
                                            : "DESERIALIZATION_STRIKE_OUT";
                    if (!ctx.renewLease()) {
                        log.warn("CDC consumer for project {} stopping: lease lost (a takeover"
                                + " owns the position); not parking the shared task", projectId);
                        stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                                ChangeType.INFO, "CDC consumer stopped: lease lost", true, 0L);
                        break;
                    }
                    fatalStop(projectId, failure, reason);       // ERROR + recordLog + break
                    break;
                }
                // R3b: reset the escalation only when the connection that just ended had
                // demonstrably lived; an immediate accept-then-kick must keep escalating.
                long connectedAt = connectedAtNs.get();
                long dwellMs = connectedAt == 0L
                        ? 0L : (System.nanoTime() - connectedAt) / 1_000_000L;
                if (shouldResetBackoff(dwellMs)) {
                    backoff.reset();
                }
                long delay = backoff.nextDelayMs();
                // failure can legitimately be null (a clean server-side drop records no
                // cause); describe(null) would NPE into the catch-all and park the project
                // in ERROR over a benign reconnect.
                // C3:断流期间面板给出原因(红点只说「断了」,这里说「为什么」);
                // 重连成功由 onConnect 清空,不会留下过期错误。
                stats.setLastError(failure == null
                        ? "stream dropped: no failure recorded"
                        : CdcFailureClassifier.describe(failure));
                // #10 fix: a benign reconnect (no failure recorded) is INFO — it is the
                // normal lifecycle on DST / idle-NAT / source restart. Only a drop with
                // a real failure is WARN.
                if (failure == null) {
                    log.info("CDC stream for project {} dropped cleanly, retrying in {} ms",
                            projectId, delay);
                } else {
                    log.warn("CDC stream for project {} dropped ({}), retrying in {} ms",
                            projectId, CdcFailureClassifier.describe(failure), delay);
                }
                if (!CdcWaits.sleepWhileRunning(() -> running, delay)) {
                    break;   // requestStop 落在退避期:≤100ms 内退出(分片 sleep)
                }
            }
        } catch (RuntimeException | Error e) {
            if (e instanceof LockLostException) {
                // R1 reached through the baseline path: the lease went away while the
                // full load ran, and runBaseline left the position row for the takeover
                // node. Quiet exit — an ERROR here would stomp the owner's state.
                log.info("CDC consumer for project {} stopped: lease lost during the"
                        + " baseline ({}); not parking it in ERROR", projectId, e.toString());
            } else if (!running || Thread.currentThread().isInterrupted()) {
                // Stop-requested abort (final review FIX 2): the failure surfaced while a
                // stop was in flight — typically the baseline's chunked load interrupted at
                // a chunk boundary. Exit quietly: no ERROR hat, no recordCdcFailure (an
                // ERROR here would freeze every node's supervise over a legitimate stop,
                // and the stopper already owns the task state). The baseline stays
                // not-done and reruns on the next start; the finally block below releases
                // the lease and records the ordinary INFO stop line.
                log.info("CDC consumer for project {} stopped by request while unwinding"
                        + " ({}); not parking it in ERROR", projectId, e.toString());
            } else if (CdcFailureClassifier.isTransient(e)) {
                // Transient never earns the ERROR hat: supervision restarts this project
                // on its next tick, and a reconnect is exactly the remedy the classifier
                // already recommends on the in-loop path.
                String detail = CdcFailureClassifier.describe(e);
                stats.setLastError(detail);
                log.warn("CDC consumer for project {} hit a transient failure; supervision"
                        + " will retry: {}", projectId, detail);
            } else {
                String detail = CdcFailureClassifier.describe(e);
                stats.setLastError(detail);  // C3:catch-all 停机也让面板说出原因
                taskStore.recordCdcFailure(projectId, detail);
                stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                        ChangeType.ERROR, "CDC consumer failed: " + detail, false, 0L);
                log.error("CDC consumer for project {} failed", projectId, e);
            }
        } finally {
            stopGroupTimer();
            flushGroupOnStop();
            flushPosition(projectId);
            disconnectQuietly(this.client);                      // 覆盖 stop 落在建流窗口的边界
            windowLogger.close();                                // 先断流再兜底刷聚合日志,顺序在 stop 标记之前
            lock.close();                                        // 释放租约:他节点可立即接管
            stats.setConnected(false);
            try {
                stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                        ChangeType.INFO, "CDC consumer stopped", true, 0L);
            } catch (RuntimeException e) {
                log.warn("Could not record the CDC stop log for project {}: {}",
                        projectId, e.getMessage());
            }
        }
    }

    /**
     * Stops the consumer: the stream is disconnected, {@code connect} returns, the loop
     * exits through the clean path (no failure recorded). The transaction currently
     * buffered in the handler is dropped with its position un-advanced — the next start
     * replays it (zero loss).
     */
    @Override
    public void requestStop() {
        running = false;
        BinaryLogClient current = this.client;
        if (current != null) {
            try {
                // 无条件:断流期间 isConnected() 是 false,但 keepalive 线程还活着,
                // 只在该分支断开会把重连留给 keepalive —— 停机后仍在拉流(见 disconnectQuietly)。
                current.disconnect();
            } catch (IOException | RuntimeException e) {
                log.warn("Disconnecting the CDC stream for project {} failed: {}",
                        project.getId(), e.getMessage());
            }
        }
    }

    /** The backoff-reset dwell gate (ruling R3b); package-private for tests. */
    static boolean shouldResetBackoff(long dwellMs) {
        return dwellMs >= MIN_BACKOFF_RESET_DWELL_MS;
    }

    /** The reconnect backoff this consumer escalates with; package-private for tests (R3b). */
    CdcReconnectBackoff backoffForTest() {
        return backoff;
    }

    /** The binding supplier this consumer feeds the stream handler; package-private for tests. */
    CdcTableMetaSupplier supplierForTest() {
        return supplier;
    }

    /** The transaction sink the stream handler calls; package-private for tests. */
    CdcEventStreamHandler.TransactionSink sinkForTest() {
        return sink;
    }

    /** Exercises the graceful-stop group flush; package-private for tests. */
    void flushGroupOnStopForTest() {
        flushGroupOnStop();
    }

    /** Exercises the empty-transaction position hook; package-private for tests. */
    CdcEventStreamHandler.EmptyTransactionSink emptyTransactionSinkForTest() {
        return emptyTransactionSink();
    }

    /**
     * Blocks until the stream ends. {@code connect(timeoutMs)} in the Debezium fork only
     * bounds the handshake: it returns once the connection is up and the event loop keeps
     * running on the client's own thread. This wait restores the blocking-until-disconnect
     * contract the reconnect loop is written against; 100ms slices keep requestStop
     * responsive without depending on the disconnect landing first.
     */
    private void awaitStreamEnd(BinaryLogClient client) {
        while (running && !Thread.currentThread().isInterrupted() && client.isConnected()) {
            try {
                Thread.sleep(100L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (targetRepair != null) {
                CdcTargetTableMissingException missing =
                        targetRepair.detectMissingTargetIfDue(ctx);
                if (missing != null) {
                    // Replace a stale communication failure a successful keep-alive reconnect
                    // left behind; otherwise the repair gate would classify the old transient
                    // error and delay rebuilding the missing table.
                    lastFailureCommunication.set(false);
                    lastFailure.set(missing);
                    log.warn("CDC target table {} disappeared while the stream was idle;"
                            + " dropping the stream so targeted repair can rebuild and"
                            + " reload it from the same position",
                            missing.targetTable());
                    disconnectQuietly(client);
                    return;
                }
            }
        }
    }

    /** Delegates the idle probe to the shared targeted-repair service. */
    CdcTargetTableMissingException detectMissingTargetTable() {
        return targetRepair == null ? null : targetRepair.detectMissingTarget(ctx);
    }

    /**
     * Whether a handler failure is charged to the deserialization strike budget. A target
     * apply failure already spent its own budget inside the sink (schema / apply /
     * connectivity), so charging it here too parked target outages under
     * DESERIALIZATION_STRIKE_OUT and kept them parked after recovery.
     */
    static boolean countsAsDeserialization(Throwable handlerFailure, boolean fromTarget) {
        return handlerFailure != null && !fromTarget
                && !CdcFailureClassifier.isTargetConnectivity(handlerFailure);
    }

    /** > 5 consecutive deserialization failures with no successful transaction between. */
    private boolean deserializationStrikeOut() {
        return deserializationFailures.get() > MAX_DESERIALIZATION_FAILURES;
    }

    /**
     * The target kept rejecting the writes for a column the source has. Projecting cannot
     * help when the missing column is the primary key, so replaying would fail identically
     * forever — the project parks for a human, like any other unresolvable drift.
     */
    private boolean schemaMismatchStrikeOut() {
        return schemaMismatchFailures.get() > MAX_SCHEMA_MISMATCH_FAILURES;
    }

    /**
     * The target kept refusing to apply transactions for reasons other than a missing
     * column (connection loss, deadlock victim, full disk, constraint violation). The
     * binlog side is healthy — reconnecting replays the same transaction into the same
     * wall, so after the escalation budget the project parks under APPLY_STRIKE_OUT.
     * Connectivity loss to the target is deliberately NOT one of those walls: it does not
     * increment the counter (see the apply catch), so an outage retries and self-heals.
     */
    private boolean applyStrikeOut() {
        return applyFailures.get() > MAX_APPLY_FAILURES;
    }



    /** Whether the failure is the sentinel the applier raises for a missing target column. */
    private static boolean isSchemaMismatch(Throwable failure) {
        for (Throwable c = failure; c != null; c = c.getCause() == c ? null : c.getCause()) {
            String message = c.getMessage();
            if (message != null && message.contains("cdc schema mismatch")) {
                return true;
            }
        }
        return false;
    }

    /** ERROR 帽子 + 审计日志,线程随后结束(B7:等人处置,不自动重启)。 */
    private void fatalStop(long projectId, Throwable failure, String label) {
        if (!running || Thread.currentThread().isInterrupted()) {
            log.info("CDC consumer for project {} is stopping; not parking it in ERROR",
                    projectId);
            return;
        }
        String fallback = "SCHEMA_MISMATCH_STRIKE_OUT".equals(label)
                ? "the target kept rejecting rows for a column the source has"
                : "APPLY_STRIKE_OUT".equals(label)
                        ? "the target kept refusing to apply transactions"
                        : "repeated binlog deserialization failures";
        String detail = label + ": " + (failure == null
                ? fallback
                : CdcFailureClassifier.describe(failure));
        stats.setLastError(detail);      // C3:面板与 sync_task 收到同一份措辞
        taskStore.recordCdcFailure(projectId, detail);
        stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                ChangeType.ERROR, detail, false, 0L);
        log.error("CDC consumer for project {} parking in ERROR — {}", projectId, detail);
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

    private void disconnectQuietly(BinaryLogClient client) {
        if (client == null) {
            return;
        }
        try {
            // 无条件 disconnect():keepalive 线程只在 disconnect() 里被 shutdownNow。
            // 被源端踢掉(fatal park)或断流重连期间 isConnected() 恰好是 false,旧代码
            // 因此跳过 disconnect,已停车的消费者仍每 ~2 分钟自动重连 —— 日志里能看到,
            // 而且它会继续占着同一个 server_id 把别的实例踢下线。未连接时该调用是空操作。
            client.disconnect();
        } catch (IOException | RuntimeException e) {
            log.debug("Disconnecting the CDC client for project {} failed: {}",
                    project.getId(), e.getMessage());
        }
    }

    /**
     * Whether auto-sync could ever add this table (it requires a primary key). A catalog
     * error answers {@code null}: not disconnecting is safe because the periodic reconcile
     * retries, and it must not be reported as a keyless table.
     */
    private Boolean autoSyncEligible(String db, String table) {
        try (java.sql.Connection conn = ctx.getConnectionProvider()
                .open(ctx.getSourceConfig())) {
            String schema = db == null || db.isBlank() ? ctx.getSourceSchema() : db;
            com.qqmu.jync.dto.meta.TableMeta meta =
                    ctx.getSourceReader().readTable(conn, schema, table);
            return meta != null && meta.hasPrimaryKey();
        } catch (Exception e) {
            log.debug("Auto-sync: cannot check {}: {}", table, e.toString());
            return null;
        }
    }

    private boolean reconcileAutoSync(long projectId) {
        if (!ctx.getConfig().isAutoSyncNewTables()) {
            return true;
        }
        long now = System.currentTimeMillis();
        if (!autoSyncRetryPending && now - lastAutoSyncCheckMs < 60_000L) {
            return true;
        }
        lastAutoSyncCheckMs = now;
        try {
            // 与 PG/SqlServer/YStream 对齐：源端新增的可空列要自动补到目标，
            // 否则该列的变更会被投影裁剪后默默丢弃。
            baselineService.recheckMissingColumns(ctx);
            if (baselineService.reconcileAutoSync(ctx)) {
                tableBaselineAnchors = positionStore.tableBaselineAnchors(projectId);
            }
            return true;
        } catch (Exception e) {
            // The baseline service already rolled the additions back; the next reconnect
            // retries. Do not park the project for a new table the operator can still see.
            log.warn("Project {}: auto-sync reconciliation failed; existing tables keep"
                    + " streaming and the new tables are retried on a later reconnect: {}",
                    projectId, e.toString());
            stats.setLastError("auto-sync: " + CdcFailureClassifier.describe(e));
            return false;
        }
    }

    /** handler(每条连接新建)+ lifecycle 监听;GTID 集合直接取自客户端。 */
    private CdcEventStreamHandler wire(BinaryLogClient client) {
        // An open DDL task means the target may still be missing a column. The projection
        // gate lives in this run's counters, which a restart clears — so it is switched back
        // on here. Without that the first transaction after a restart hits "Unknown column"
        // again and files another failure row for a fault that is already on record.
        if (stateWriter.hasOpenDdlTask(project.getId())) {
            log.info("CDC project {} has an open DDL task: the target may still be missing a"
                    + " column, so the column projection stays on for this run",
                    project.getId());
            stats.forceProjection();
        }
        CdcEventStreamHandler[] handlerRef = new CdcEventStreamHandler[1];
        CdcEventStreamHandler handler = new CdcEventStreamHandler(
                ctx.getConfig(), ctx.getSourceSchema(), supplier, new CdcRowMapper(), stats,
                new CdcGtidSetCache(client::getGtidSet), sink, spillStore(),
                properties.getLob().getCdcSpillThresholdBytes(),
                CdcBudgetEscalation.budgetFor(project.getId(), properties),
                (db, sql, file, position) -> {
                    lastSkippedDdl.set(sql);
                    // The file/position pair identifies this DDL event: the same statement
                    // may legitimately occur again later (a column is dropped and added
                    // again) and that is a new task, while a reconnect replaying the very
                    // same event is not. The pair also bounds the window in which the new
                    // column's values are not replicated. ``file`` is the handler's current
                    // binlog file — ``lastFile`` only advances on a committed transaction,
                    // so a DDL right after a rotation would be filed under the old file.
                    stateWriter.recordSkippedDdl(project.getId(), db, sql, file, position);
                },
                // The run's cache lives on the target factory; the spiller reads the same
                // compiled column rules instead of rebuilding them per transaction.
                targetTransactions.writePlans(ctx)::cleanser,
                (db, table, sql, file, position) -> {
                    // A CREATE TABLE for a table this project does not track yet: drop the
                    // stream so the loop can add it and run its per-table baseline before
                    // resuming from the stored position.
                    if (!ctx.getConfig().isAutoSyncNewTables()) {
                        return;
                    }
                    CdcEventStreamHandler h = handlerRef[0];
                    if (!ctx.renewLease()) {
                        // The lease was lost/taken over; never advance the shared position
                        // from this node after ownership changed.
                        log.info("CDC project {}: lease lost before advancing past new table"
                                + " {}.{}", project.getId(), db, table);
                        if (h != null) {
                            h.suppressNextPositionAdvance();
                        }
                        disconnectQuietly(client);
                        return;
                    }
                    if (h != null && h.hasPendingTransactionForAutonomousDdl()) {
                        // A tracked transaction/ XA branch is still buffered. Advancing past
                        // this CREATE would skip its rows on a crash or forced disconnect;
                        // drop the stream without moving the anchor and replay first.
                        log.info("CDC project {}: new table {}.{} arrived while a tracked"
                                + " transaction is still pending; reconnecting to flush it"
                                + " before auto-sync", project.getId(), db, table);
                        h.suppressNextPositionAdvance();
                        disconnectQuietly(client);
                        return;
                    }
                    Boolean eligible = autoSyncEligible(db, table);
                    if (eligible == null) {
                        // Metadata temporarily unreadable: reconnect and let the outer loop
                        // run reconcileAutoSync again; keep the CREATE unreplayed in the
                        // position (suppress the autonomous advance) so the new table is not
                        // silently filtered out forever.
                        log.info("CDC project {}: cannot check new table {}.{} for auto-sync;"
                                + " reconnecting to retry", project.getId(), db, table);
                        lastAutoSyncCheckMs = 0L;
                        if (h != null) {
                            h.suppressNextPositionAdvance();
                        }
                        disconnectQuietly(client);
                        return;
                    }
                    if (!eligible) {
                        // A keyless table is never added by the reconciler; disconnecting
                        // for it would replay the same CREATE on every reconnect, because
                        // the position never moves past a DDL nothing consumed.
                        log.info("CDC project {}: new table {}.{} has no primary key;"
                                + " auto-sync keeps streaming without it",
                                project.getId(), db, table);
                        return;
                    }
                    lastAutoSyncCheckMs = 0L;
                    // Data first, position second. Transactions folded into the open group
                    // are committed to the target before the anchor moves past this DDL;
                    // advancing first would let a crash (or a failed flush) resume after
                    // the CREATE and permanently skip those committed source rows.
                    if (mysqlGroupCommit) {
                        synchronized (groupLock) {
                            if (groupPoisoned) {
                                // The open group was already rolled back; advancing past
                                // this DDL would skip the transactions it still has to
                                // replay. Suppress the handler's autonomous advance too:
                                // the run loop may clear the poison as it closes the stream
                                // before the event thread reaches the empty-transaction sink.
                                if (h != null) {
                                    h.suppressNextPositionAdvance();
                                }
                                disconnectQuietly(client);
                                return;
                            }
                            if (groupTarget != null) {
                                try {
                                    flushGroupLocked();
                                } catch (SQLException | RuntimeException e) {
                                    poisonGroup(e);
                                    if (h != null) {
                                        h.suppressNextPositionAdvance();
                                    }
                                    log.warn("CDC project {}: new table {}.{} arrived before"
                                            + " the folded transactions could be committed"
                                            + " ({}); keeping the stored position so they are"
                                            + " replayed on the next connection",
                                            project.getId(), db, table, e.toString());
                                    disconnectQuietly(client);
                                    return;
                                }
                            }
                        }
                    }
                    // Move the anchor past this DDL now: if the per-table baseline then
                    // fails, the reconnect must not replay the CREATE and disconnect again
                    // forever (existing tables would stop with it). The table is retried by
                    // the next reconciliation instead.
                    if (file != null && position > 0) {
                        positionStore.advance(project.getId(), file, position,
                                client.getGtidSet());
                        // The reconnect resumes mid-file at the new anchor without a ROTATE
                        // event; seed the next handler from this file, not the previous
                        // transaction's file (a rotation here would make every later mark
                        // carry the old file name and fail the monotonic position check).
                        lastFile = file;
                        autoSyncRetryPending = true;
                    }
                    log.info("CDC project {}: new source table {}.{} created; reconnecting"
                            + " to run its baseline", project.getId(), db, table);
                    try {
                        client.disconnect();
                    } catch (IOException | RuntimeException e) {
                        log.debug("Could not disconnect after the new table {}: {}",
                                table, e.toString());
                    }
                });
        handlerRef[0] = handler;
        handler.setPartialUpdatesEnabled(partialUpdatesEnabled);
        handler.setIncludeBefore(includeBefore);
        handler.setBeforeImageMaxBytes(includeBefore && targetTransactions != null
                ? targetTransactions.beforeImageMaxBytes(project) : 0);
        handler.keepJsonInline(ctx.resolveTargetFamily()
                == com.qqmu.jync.model.DatabaseType.DialectFamily.MYSQL);
        handler.seedCurrentFile(lastFile);   // mid-file resume: no ROTATE for this file
        handler.useTableBaselineAnchors(tableBaselineAnchors);
        handler.attachClient(client);                            // R1:choke 时自行断连
        // A committed transaction that touched no tracked table still moves the log
        // forward. Advancing the stored position with it is loss-free (nothing was applied
        // because nothing was selected) and keeps an idle project's position from falling
        // behind the binlog until the source purges it.
        handler.onEmptyTransaction(emptyTransactionSink());
        client.registerEventListener(handler);
        client.registerLifecycleListener(new BinaryLogClient.AbstractLifecycleListener() {
            @Override
            public void onConnect(BinaryLogClient client) {
                if (lastFailureCommunication.compareAndSet(true, false)) {
                    // Keep-alive reconnected the same client after a half-open socket; the
                    // earlier communication failure is history and must not mask a later
                    // missing-target probe or get reported as this connection's cause.
                    lastFailure.set(null);
                }
                handler.resetForReconnect();                     // keep-alive may reconnect the same client mid-tx
                clearGroupPoison();                              // a replay starts from the last persisted position
                stats.setConnected(true);
                // C3:吞吐窗口从真实建流时刻起算;连上即宣告上一次失败已成历史——
                // 面板上的 lastError 随之清空(null,模板据此隐藏整行),瞬态故障
                // 恢复后绝不留下过期错误。与 setConnected 同线程写入(volatile)。
                stats.markStarted();
                stats.setLastError(null);
                // R3b: 只记录连上的时刻;是否值得把退避清零,由 run 循环按存活时长裁定
                connectedAtNs.set(System.nanoTime());
            }

            @Override
            public void onCommunicationFailure(BinaryLogClient client, Exception e) {
                lastFailureCommunication.set(true);
                lastFailure.set(e);                              // 本次连接的终止原因
            }

            @Override
            public void onEventDeserializationFailure(BinaryLogClient client, Exception e) {
                if (lastFailure.compareAndSet(null, e)) {
                    lastFailureCommunication.set(false);
                }
                int failures = deserializationFailures.incrementAndGet();
                // The connector swallows a decode failure and continues reading the next
                // event: the undecoded event would be skipped and the next commit would
                // advance the stored position past it, silently losing its rows. Drop the
                // stream immediately so the next connection replays from the last persisted
                // position; repeated failures with no successful transaction park the
                // project with the real decode error instead of corrupting the target.
                log.error("CDC binlog event deserialization failed for project {}"
                                + " ({}/{}); dropping the stream so the undecoded event is"
                                + " replayed, not skipped: {}", project.getId(), failures,
                        MAX_DESERIALIZATION_FAILURES, CdcFailureClassifier.describe(e));
                disconnectQuietly(client);
            }

            @Override
            public void onDisconnect(BinaryLogClient client) {
                stats.setConnected(false);
            }

            @Override
            public void onReconnectAbandoned(BinaryLogClient client, Throwable cause,
                                             int failedAttempts) {
                // The keep-alive thread gave up; surface its real cause so the outer
                // reconnect loop classifies/backoffs instead of treating this as a clean
                // EOF and losing e.g. an authentication or server-id error.
                if (lastFailure.compareAndSet(null, cause)) {
                    lastFailureCommunication.set(true);
                }
                stats.setConnected(false);
            }
        });
        return handler;
    }

    /** The LOB spill store, or {@code null} when streaming is switched off. */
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
     * 一个 binlog 事务 → 一次目标提交 → 一次租约复检 → 一次位点持久化(先数据后位点,
     * at-least-once)。NULL-FILE 守卫:handler 的 currentFile 在首个 ROTATE 之前为 null,
     * 中途续读也不产生初始 ROTATE——用最近已知文件名兜底,绝不把 null 传给 advance。
     */
    private static boolean fanoutTargets(SyncContext ctx) {
        if (ctx == null || ctx.getConfig() == null) {
            return false;
        }
        return (ctx.getConfig().getFanoutTargetDbIds() != null
                    && !ctx.getConfig().getFanoutTargetDbIds().isEmpty())
                || (ctx.getConfig().getFanoutKafkaTargetIds() != null
                    && !ctx.getConfig().getFanoutKafkaTargetIds().isEmpty());
    }

    private CdcEventStreamHandler.TransactionSink transactionSink() {
        return (changes, mark) -> {
            if (!mysqlGroupCommit) {
                applyOne(changes, mark);
                return;
            }
            synchronized (groupLock) {
                if (containsTruncate(changes)) {
                    if (groupPoisoned) {
                        throw groupPoisonedFailure();
                    }
                    if (groupTarget != null) {
                        flushGroupLocked();
                    }
                    applyOne(changes, mark);
                    return;
                }
                applyToGroup(changes, mark);
                if (groupTxns >= groupTransactions
                        || (groupMaxRows > 0 && groupRows >= groupMaxRows)) {
                    flushGroupLocked();
                }
            }
        };
    }

    /**
     * Persists the mark of a transaction that touched no tracked table. Kept as a method so
     * tests can drive the exact closure wired to the handler.
     */
    CdcEventStreamHandler.EmptyTransactionSink emptyTransactionSink() {
        return mark -> {
            if (!ctx.renewLease()) {
                // The takeover node owns the position. An idle stream would otherwise sit
                // on the same server_id until the next transaction arrives, keeping the new
                // owner from connecting. Drop the replication connection and let the run
                // loop exit on its lease check.
                try {
                    client.disconnect();
                } catch (IOException | RuntimeException e) {
                    log.debug("Could not disconnect the idle stream after losing its lease:"
                            + " {}", e.getMessage());
                }
                return;
            }
            if (mysqlGroupCommit) {
                synchronized (groupLock) {
                    if (groupPoisoned) {
                        // The open group was rolled back; this empty transaction's mark is
                        // ahead of rows that still need replaying. Never persist it.
                        disconnectQuietly(client);
                        return;
                    }
                    if (groupTarget != null) {
                        if (!supplier.peekDdlSeen()) {
                            // The binlog is server-wide: an untracked transaction
                            // interleaved with tracked ones used to force a target commit
                            // here, so a source with other schemas/tables writing never
                            // accumulated a group at all. Keep folding instead; the group's
                            // own timer and row/txn caps still commit it. Carry this mark
                            // as the group's final mark so a timer flush after the idle
                            // gap still advances past these untracked transactions instead
                            // of leaving the stored position behind a purgeable binlog.
                            if (mark.getPos() > 0) {
                                groupMark = mark;
                            }
                            return;
                        }
                        // A DDL arrived after the group's pre-DDL transactions (and MySQL
                        // logged it without an XID). Commit those rows first: the DDL's
                        // position is about to be persisted, and advancing past rows still
                        // sitting in an uncommitted group would lose them on a crash.
                        try {
                            flushGroupLocked();
                        } catch (SQLException | RuntimeException e) {
                            // flushGroupLocked has already rolled back and classified the
                            // failure; record it so the run loop can repair a missing target
                            // table and report the real cause, then disconnect for replay.
                            lastFailure.compareAndSet(null, e);
                            disconnectQuietly(client);
                            return;
                        }
                    }
                }
            }
            String file = mark.getFile() != null ? mark.getFile() : lastFile;
            if (file == null) {
                return;                                          // NULL-FILE 守卫
            }
            positionStore.advance(project.getId(), file, mark.getPos(), mark.getGtidSet(),
                    null, supplier.consumeDdlSeen());
            stats.recordPosition(file, mark.getPos(), mark.getGtidSet());
            stats.touchActivity();
            lastFile = file;
        };
    }

    /** Marks the open group unusable and keeps the cause for later poison rejections. */
    private void poisonGroup(Throwable cause) {
        if (groupPoisonedCause == null && cause != null) {
            groupPoisonedCause = cause;
        }
        groupPoisoned = true;
    }

    private void clearGroupPoison() {
        groupPoisoned = false;
        groupPoisonedCause = null;
    }

    private SQLException groupPoisonedFailure() {
        // This rejection is a consequence of the earlier target apply/commit failure, not a
        // binlog decode failure; keep it out of the deserialization strike budget and carry
        // the real cause so target repair/classification still sees it.
        targetFailure.set(true);
        String message = "CDC group commit failed; waiting for the stream to reconnect and"
                + " replay from the last persisted position";
        Throwable cause = groupPoisonedCause;
        return cause == null ? new SQLException(message)
                : new SQLException(message, cause);
    }

    private static boolean containsTruncate(
            List<CdcEventStreamHandler.TableChange> changes) {
        for (CdcEventStreamHandler.TableChange change : changes) {
            if (change.isTruncate()) {
                return true;
            }
        }
        return false;
    }

    /** One source transaction = one target commit (the default behavior). */
    private void applyOne(List<CdcEventStreamHandler.TableChange> changes,
                          CdcPositionMark mark) throws SQLException {
        long projectId = project.getId();
        try (CdcTargetTransaction target = targetTransactions.open(project, ctx)) {
            applyChanges(target, changes);
            target.commit();
        } catch (SQLException | RuntimeException e) {
            classifyFailure(projectId, e);
            throw e;
        }
        try {
            commitSuccess(projectId, layoutSignatures(changes), mark);
        } catch (RuntimeException e) {
            // The target commit already landed; a position/bookkeeping failure is not a
            // binlog deserialization failure. Keep it out of the deserialization strike
            // budget so a metadata-store hiccup cannot park the project under the wrong verdict.
            targetFailure.set(true);
            throw e;
        }
    }

    /** Applies a transaction into the open group transaction (no commit yet). */
    private void applyToGroup(List<CdcEventStreamHandler.TableChange> changes,
                              CdcPositionMark mark) throws SQLException {
        if (groupPoisoned) {
            throw groupPoisonedFailure();
        }
        long projectId = project.getId();
        if (groupTarget == null) {
            try {
                groupTarget = targetTransactions.open(project, ctx);
            } catch (SQLException | RuntimeException e) {
                classifyFailure(projectId, e);
                throw e;
            }
        }
        try {
            if (supplier.peekDdlSeen() && !groupBuffer.isEmpty()) {
                // Pre-DDL rows are bound to the old binding. Apply them before folding
                // post-DDL rows, or an old-binding DELETE could land after a new-binding
                // UPSERT when the folded buffer is applied (upserts first, then deletes).
                applyFolded(groupTarget);
            }
            if (containsLobValue(changes)) {
                // A spilled value's file is released when the handler's transaction buffer
                // ends; it must be bound before this call returns, so this transaction is
                // applied directly after flushing the rows folded so far.
                applyFolded(groupTarget);
                applyChanges(groupTarget, changes);
            } else {
                foldIntoGroup(changes);
            }
        } catch (SQLException | RuntimeException e) {
            rollbackGroupQuietly();
            poisonGroup(e);
            classifyFailure(projectId, e);
            throw e;
        }
        groupMark = mark;
        groupLayouts.putAll(layoutSignatures(changes));
        groupTxns++;
        groupRows += rowCount(changes);
    }

    /** Commits the buffered group. The caller holds {@link #groupLock}. */
    private void flushGroupLocked() throws SQLException {
        CdcTargetTransaction target = groupTarget;
        if (target == null) {
            return;
        }
        groupTarget = null;
        // Snapshot and clear the DDL flag once, before the target commit: the reader
        // thread sets it without groupLock, and checking it at one point while consuming
        // it later let a DDL landing in between persist pre-DDL layouts with replace=true.
        boolean ddlSeen = supplier.consumeDdlSeen();
        if (ddlSeen) {
            // A DDL ran inside this group. Earlier transactions' signatures predate it and
            // must not be written back with replaceLayouts=true: the restart check would
            // compare them with the new catalog and park as "layout changed". Clearing the
            // accumulator (and thus the persisted set) makes the next transaction re-record
            // its current signature.
            groupLayouts.clear();
        }
        try {
            applyFolded(target);
            target.commit();
        } catch (SQLException | RuntimeException e) {
            try {
                target.close();
            } catch (RuntimeException ignored) {
                // The transaction is already unusable; the failure below is the one to report.
            }
            resetGroup();
            poisonGroup(e);
            classifyFailure(project.getId(), e);
            throw e;
        }
        target.close();
        try {
            commitSuccess(project.getId(), groupLayouts, groupMark, ddlSeen);
        } catch (RuntimeException e) {
            // The target committed but the position/bookkeeping did not: the group state is
            // stale either way. Force a reconnect/replay instead of accumulating on top, and
            // do not let the run loop count this as a binlog deserialization failure.
            targetFailure.set(true);
            poisonGroup(e);
            throw e;
        } finally {
            resetGroup();
        }
    }

    private void resetGroup() {
        groupTarget = null;
        groupBuffer.clear();
        groupMark = null;
        groupLayouts = new java.util.LinkedHashMap<>();
        groupTxns = 0;
        groupRows = 0L;
    }

    private void rollbackGroupQuietly() {
        CdcTargetTransaction target = groupTarget;
        groupTarget = null;
        if (target != null) {
            try {
                target.close();
            } catch (RuntimeException ignored) {
                // Rollback/return is best-effort; the original failure is rethrown by the caller.
            }
        }
        resetGroup();
    }

    /**
     * Settles an open group when its source connection ends: tries the target commit (so a
     * failed target is classified and counted), otherwise rolls it back. Either way the
     * next connection starts with an empty group and fresh bindings; the persisted position
     * or the replay covers whatever was rolled back.
     */
    private void closeOpenGroup() {
        synchronized (groupLock) {
            try {
                if (groupTarget != null) {
                    flushGroupLocked();
                }
            } catch (SQLException | RuntimeException e) {
                // flushGroupLocked already rolled back and classified; surface the real
                // cause to the run loop and clear the poison so the reconnect may accumulate
                // the replayed transactions again.
                lastFailure.compareAndSet(null, e);
                rollbackGroupQuietly();
            } finally {
                clearGroupPoison();
                resetGroup();
            }
        }
    }

    /** Folds one source transaction into the group's net-by-primary-key buffer. */
    private void foldIntoGroup(List<CdcEventStreamHandler.TableChange> changes) {
        for (CdcEventStreamHandler.TableChange change : changes) {
            // Reuse the canonical PK tuple the handler already folded by instead of
            // rebuilding a list+hash for every row on the default group-commit path.
            for (Map.Entry<List<Object>, Map<String, Object>> e
                    : change.fullUpsertEntries().entrySet()) {
                groupBuffer.upsertByKey(change.binding, e.getKey(), e.getValue());
            }
            for (Map.Entry<List<Object>, Map<String, Object>> e
                    : change.partialUpsertEntries().entrySet()) {
                groupBuffer.partialUpsertByKey(change.binding, e.getKey(), e.getValue());
            }
            for (Map.Entry<List<Object>, Map<String, Object>> e
                    : change.deleteEntries().entrySet()) {
                groupBuffer.deleteByKey(change.binding, e.getKey(), e.getValue());
            }
        }
    }

    /** Applies the folded rows to the open target transaction, then empties the buffer. */
    private void applyFolded(CdcTargetTransaction target,
                             CdcTransactionBuffer buffer) throws SQLException {
        for (Map.Entry<CdcTableBinding, List<Map<String, Object>>> e
                : buffer.fullUpserts().entrySet()) {
            target.applyUpserts(e.getKey(), e.getValue());
        }
        for (Map.Entry<CdcTableBinding, List<Map<String, Object>>> e
                : buffer.partialUpserts().entrySet()) {
            int missed = target.applyPartialUpdates(e.getKey(), e.getValue());
            if (missed > 0) {
                recordMissedPartialUpdates(e.getKey(), missed);
            }
        }
        for (Map.Entry<CdcTableBinding, List<Map<String, Object>>> e
                : buffer.deletes().entrySet()) {
            target.applyDeletes(e.getKey(), e.getValue());
        }
        buffer.clear();
    }

    private void applyFolded(CdcTargetTransaction target) throws SQLException {
        applyFolded(target, groupBuffer);
    }

    /**
     * Whether a row carries a spilled/one-shot LOB: such a value must be bound before this
     * transaction returns, because the handler releases its spill file right afterwards.
     */
    private boolean containsLobValue(List<CdcEventStreamHandler.TableChange> changes) {
        for (CdcEventStreamHandler.TableChange change : changes) {
            // The flag is recorded while the handler maps each row, so it reflects the
            // spiller that actually ran, not a live settings read that may have changed
            // after the handler was created.
            if (change.hasLob()) {
                return true;
            }
        }
        return false;
    }

    private static long rowCount(List<CdcEventStreamHandler.TableChange> changes) {
        long rows = 0;
        for (CdcEventStreamHandler.TableChange tc : changes) {
            rows += tc.upsertCount() + tc.deleteCount();
        }
        return rows;
    }

    private void applyChanges(CdcTargetTransaction target,
                              List<CdcEventStreamHandler.TableChange> changes)
            throws SQLException {
        for (CdcEventStreamHandler.TableChange tc : changes) {
            if (tc.isTruncate()) {
                target.applyTruncate(tc.binding, tc.truncateRestartIdentity());
            }
        }
        // Upserts across every table before any delete: a transaction may move a child's FK
        // to a newly inserted parent and delete the old parent; deleting per table as it
        // appears in the binlog would remove the old parent before the child repoints away
        // from it (FK violation on targets that enforce constraints).
        for (CdcEventStreamHandler.TableChange tc : changes) {
            if (!tc.tracksBefore()) {
                List<Map<String, Object>> full = tc.fullUpserts();
                if (!full.isEmpty()) {
                    target.applyUpserts(tc.binding, full);
                }
                continue;
            }
            Map<List<Object>, Map<String, Object>> entries = tc.fullUpsertEntries();
            if (entries.isEmpty()) {
                continue;
            }
            List<Map<String, Object>> full = new ArrayList<>(entries.size());
            List<Map<String, Object>> befores = new ArrayList<>(entries.size());
            boolean any = false;
            for (Map.Entry<List<Object>, Map<String, Object>> entry : entries.entrySet()) {
                full.add(entry.getValue());
                // The folded map already owns the canonical PK tuple: look the before image
                // up by it instead of rebuilding/hashing the key for every row.
                Map<String, Object> before = tc.beforeForKey(entry.getKey());
                befores.add(before);
                if (before != null) {
                    any = true;
                }
            }
            if (any) {
                target.applyUpsertsWithBefore(tc.binding, full, befores);
            } else {
                target.applyUpserts(tc.binding, full);
            }
        }
        for (CdcEventStreamHandler.TableChange tc : changes) {
            List<Map<String, Object>> partial = tc.partialUpserts();
            if (!partial.isEmpty()) {
                int missed = target.applyPartialUpdates(tc.binding, partial);
                if (missed > 0) {
                    recordMissedPartialUpdates(tc.binding, missed);
                }
            }
        }
        for (CdcEventStreamHandler.TableChange tc : changes) {
            List<Map<String, Object>> deletes = tc.deletes();
            if (!deletes.isEmpty()) {
                target.applyDeletes(tc.binding, deletes);
            }
        }
    }

    private void recordMissedPartialUpdates(CdcTableBinding binding, int missed) {
        CdcTargetCapabilities.recordMissedPartialUpdates(stats, binding, missed,
                properties.getLob().getMetricsLogIntervalMs(), log);
    }

    /** The sink's failure classification; the caller rethrows the original exception. */
    private void classifyFailure(long projectId, Exception e) {
        targetFailure.set(true);
        if (isSchemaMismatch(e)) {
            schemaMismatchFailures.incrementAndGet();
        } else if (CdcFailureClassifier.isTargetConnectivity(e)) {
            // Connectivity loss rides the capped-backoff reconnect instead of strike-out.
        } else {
            applyFailures.incrementAndGet();
        }
        recordFlushFailure(projectId, e);
    }

    /** Data-first position/stats after a landed commit (one transaction or one group). */
    private void commitSuccess(long projectId, Map<String, String> layouts,
                               CdcPositionMark mark) {
        commitSuccess(projectId, layouts, mark, supplier.consumeDdlSeen());
    }

    private void commitSuccess(long projectId, Map<String, String> layouts,
                               CdcPositionMark mark, boolean replaceLayouts) {
        ctx.requireLease();                                  // 丢租约 → 位点不动,接管方重放
        String file = mark.getFile() != null ? mark.getFile() : lastFile;
        if (file != null) {
            positionStore.advance(projectId, file, mark.getPos(), mark.getGtidSet(),
                    layouts, replaceLayouts);
            stats.recordPosition(file, mark.getPos(), mark.getGtidSet());
            lastFile = file;
        } else {
            log.warn("CDC position for project {} not advanced: binlog file is still"
                    + " unknown (no ROTATE event and no resume file); the transaction"
                    + " will replay after the next reconnect", projectId);
        }
        // 每个行事件已经用 binlog 头里的事件时间 touchEvent() 测过延迟；提交时再
        // 按「现在」touch 一次会把那个数字覆盖成 0，延迟卡片就永远是 0。
        stats.touchActivity();
        deserializationFailures.set(0);                      // 成功事务:清零连败计数
        schemaMismatchFailures.set(0);                      // 成功事务:结构漂移连败也清零
        applyFailures.set(0);                               // 成功事务:写入连败同样清零
        if (CdcBudgetEscalation.installed() != null) {
            // A transaction landed under the current limit: the retry allowance
            // refills; the raised limit itself stays (the project needs the room).
            CdcBudgetEscalation.installed().committed(projectId);
        }
        if (targetRepair != null) {
            // A committed transaction proves the target is healthy again, so a later
            // deletion gets the full repair budget instead of the exhausted one.
            targetRepair.resetAttempts(projectId);
        }
        // 目标已跟上:此前的跳过 DDL 不再解释之后的失败(列投影也已生效),
        // 留着会把一个已解决的结构问题挂到无关的写失败上。
        lastSkippedDdl.set(null);
    }

    private void startGroupTimer() {
        if (!mysqlGroupCommit || groupTimer != null) {
            return;
        }
        groupTimer = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "jync-cdc-group-" + project.getId());
            t.setDaemon(true);
            return t;
        });
        groupTimer.scheduleWithFixedDelay(() -> {
            boolean failed = false;
            BinaryLogClient failedClient = null;
            synchronized (groupLock) {
                try {
                    flushGroupLocked();
                } catch (Exception e) {
                    // Record the real failure before dropping the stream: without it the run
                    // loop sees "stream dropped: no failure recorded", skips targeted repair
                    // and reports a generic strike-out instead of the target error.
                    lastFailure.compareAndSet(null, e);
                    failed = true;
                    failedClient = client;
                }
            }
            if (failed) {
                // Disconnect OUTSIDE groupLock: client.disconnect() waits for the binlog
                // reader thread to release its connection lock, and that thread may be
                // blocked trying to enter transactionSink() on this same groupLock. Holding
                // the lock across disconnect therefore deadlocks timer and reader.
                disconnectQuietly(failedClient);
            }
        }, groupFlushMs, groupFlushMs, TimeUnit.MILLISECONDS);
    }

    private void stopGroupTimer() {
        ScheduledExecutorService timer = groupTimer;
        groupTimer = null;
        if (timer != null) {
            timer.shutdownNow();
        }
    }

    /** Clean stop: land the buffered group so the position reflects it. */
    private void flushGroupOnStop() {
        if (!mysqlGroupCommit) {
            return;
        }
        synchronized (groupLock) {
            try {
                flushGroupLocked();
            } catch (Exception e) {
                log.warn("Could not flush the buffered CDC group of project {} on stop;"
                        + " the next start replays it: {}", project.getId(), e.getMessage());
            }
        }
        // The group commit just landed after the stream loop's own flushPosition; its
        // throttled advance lives only in memory until flushed here. Without this, a
        // graceful stop within the throttle window replays the committed group on the
        // next start (duplicate target/MQ/Redis delivery).
        flushPosition(project.getId());
    }

    /** Files a replayed flush failure with the complete DDL that left the target behind. */
    private void recordFlushFailure(long projectId, Exception failure) {
        String ddl = lastSkippedDdl.get();
        // The DDL task row already tells this story; a second row for the same statement
        // would only repeat it — and a restart would file that second row again.
        if (ddl != null && stateWriter.hasOpenDdlTask(projectId)) {
            return;
        }
        String head = isSchemaMismatch(failure)
                ? "CDC target is missing a column the source has; the column is projected away"
                        + " until the target is aligned"
                : "CDC transaction flush failed: " + failure;
        String details = head
                + (ddl == null ? "" : "\nSkipped DDL (not applied to the target):\n" + ddl);
        try {
            stateWriter.recordCdcFailureLog(projectId, project.getName(), details);
        } catch (RuntimeException e) {
            log.debug("Could not file the CDC flush failure in the change log: {}",
                    e.toString());
        }
    }

    /**
     * The column layouts this transaction was decoded with, keyed by the binding's own
     * database/table spelling. Persisted with the position so a later restart can prove the
     * catalog still describes these row images; tables with no readable metadata contribute
     * nothing (a null signature cannot be compared).
     */
    private static Map<String, String> layoutSignatures(
            List<CdcEventStreamHandler.TableChange> changes) {
        return CdcLayoutSignatures.of(changes);
    }

    /**
     * Per-table binding cache (survives reconnects; DDL invalidates). The lookup is
     * case-insensitive on purpose — checkpoint ⑦: binlog TABLE_MAP names can differ in
     * case from the configured/actual names, and while {@code SyncConfig.includesTable}
     * and {@code targetTableName} already match case-insensitively,
     * {@code MetadataReader.readTable} filters driver rows with a case-SENSITIVE exact
     * name comparison (GenericMetadataReader.isRequestedObject). Feeding it the binlog
     * spelling would return an empty TableMeta (no PK) and silently drop the table out of
     * CDC. So the actual name is resolved from information_schema first and every
     * downstream query uses that exact spelling.
     */
    private final class BindingSupplier implements CdcTableMetaSupplier {

        /** "db.table" (any case) -> binding; a case-insensitive TreeMap unifies spellings. */
        private final Map<String, CdcTableBinding> cache = Collections
                .synchronizedMap(new TreeMap<>(String.CASE_INSENSITIVE_ORDER));
        /**
         * Tables the catalog could not resolve on this connection. Without this, each
         * TABLE_MAP for a dropped/unselected table opened a source connection and ran the
         * full metadata read again, once per transaction. A DDL or reconnect clears it.
         */
        private final java.util.Set<String> missing = Collections.synchronizedSet(
                new java.util.TreeSet<>(String.CASE_INSENSITIVE_ORDER));

        /** Layout verification shared with the fan-out capture's supplier. */
        private final CdcPositionLayoutGuard layoutGuard = new CdcPositionLayoutGuard();
        /** One-entry cache for consecutive TABLE_MAP events of the same table. */
        private String lastDatabase;
        private String lastTable;
        private CdcTableBinding lastBinding;

        @Override
        public void beginStream(String persistedLayoutSignatures) {
            layoutGuard.beginStream(persistedLayoutSignatures);
            cache.clear();                       // 连接从位点重放:必须按当前 catalog 重读
            missing.clear();
            lastBinding = null;
        }

        @Override
        public CdcTableBinding binding(String database, String table) {
            CdcTableBinding last = lastBinding;
            if (last != null && database != null && table != null
                    && database.equalsIgnoreCase(lastDatabase)
                    && table.equalsIgnoreCase(lastTable)) {
                return last;
            }
            String key = database + "." + table;
            CdcTableBinding cached = cache.get(key);
            if (cached != null) {
                lastDatabase = database;
                lastTable = table;
                lastBinding = cached;
                return cached;
            }
            if (missing.contains(key)) {
                return null;
            }
            try (Connection conn = dataSourceManager.getConnection(ctx.getSourceConfig())) {
                String actual = resolveActualTableName(conn, database, table);
                if (actual == null) {
                    // The ONLY legitimate null: the table is genuinely absent (dropped
                    // mid-stream or never existed) — the handler marks it unsupported and
                    // the stream moves on.
                    if (missing.add(key)) {
                        log.warn("CDC cannot find source table {}.{}; skipping its row events"
                                + " until the next DDL or reconnect", database, table);
                    }
                    return null;
                }
                MetadataReader reader = ctx.getSourceReader();
                TableMeta meta = reader.readTable(conn, database, actual);
                CdcMysqlColumnDetails details = CdcMysqlColumnDetails.read(conn, database,
                        actual, properties.getMetadataQueryTimeoutSeconds());
                CdcTableBinding binding = CdcTableBinding.of(database, actual, meta,
                        ctx.getConfig().targetTableName(actual), details.charsets,
                        details.enums, details.unsigned);
                layoutGuard.verify(binding);
                cache.put(key, binding);
                lastDatabase = database;
                lastTable = table;
                lastBinding = binding;
                return binding;
            } catch (SQLException e) {
                // Transient metadata failures (pool exhaustion, source failover, query
                // timeout) must PROPAGATE, not degrade to "unsupported table": returning
                // null here would let the transaction commit WITHOUT this table's rows
                // while the position still advances — silent permanent row loss, breaking
                // the at-least-once contract. The thrown exception leaves onTableMap, the
                // client treats a listener failure as a communication failure and drops
                // the connection, the reconnect loop classifies it TRANSIENT and replays
                // the whole transaction from the last position. Each observed handler
                // failure also counts towards CdcConsumer.run's strike-out, so a metadata
                // read that stays broken with no successful transaction in between parks
                // the project as DESERIALIZATION_STRIKE_OUT after MAX_DESERIALIZATION_FAILURES
                // cycles — the stored detail still names this metadata failure.
                // (Wrapped because CdcTableMetaSupplier.binding declares no checked
                // exception; the cause is preserved for CdcFailureClassifier.)
                throw new IllegalStateException("CDC metadata read failed for "
                        + database + "." + table, e);
            }
            // RuntimeExceptions propagate as-is through the same listener-failure path.
        }

        boolean consumeDdlSeen() {
            return layoutGuard.consumeDdlSeen();
        }

        /** Non-consuming check, used to drop pre-DDL layout signatures before a flush. */
        boolean peekDdlSeen() {
            return layoutGuard.peekDdlSeen();
        }

        @Override
        public void invalidate(String database, String table) {
            lastBinding = null;
            if (database == null) {
                layoutGuard.markDdl();                           // 之后的 catalog 已新于旧镜像
                cache.clear();                                   // DDL:全清(Review Focus #1)
                missing.clear();
            } else {
                cache.remove(database + "." + table);
                missing.remove(database + "." + table);
            }
        }

        /** On-disk spelling of the table, matched case-insensitively; null when absent. */
        private String resolveActualTableName(Connection conn, String database, String table)
                throws SQLException {
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT TABLE_NAME FROM information_schema.TABLES"
                            + " WHERE TABLE_SCHEMA = ? AND LOWER(TABLE_NAME) = LOWER(?) LIMIT 1")) {
                JdbcUtil.applyQueryTimeout(ps, properties.getMetadataQueryTimeoutSeconds());
                ps.setString(1, database);
                ps.setString(2, table);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? rs.getString(1) : null;
                }
            }
        }

    }

}
