package com.qqmu.jync.service.cdc;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.service.fanout.FanoutMetaSupplier;
import com.qqmu.jync.service.fanout.FanoutRuntime;
import com.qqmu.jync.service.fanout.FanoutRuntimeFactory;
import com.qqmu.jync.service.sync.AutoSyncService;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

import lombok.extern.slf4j.Slf4j;

/**
 * Fan-out capture consumer (MySQL binlog, first version): one source stream feeds a
 * {@link FanoutRuntime}'s transport, and one worker per target applies it with its own
 * connection/position. The capture position in {@code cdc_position} is the shared anchor; the
 * per-target acknowledged positions live in {@code fanout_position}.
 */
@Slf4j
public final class FanoutCdcConsumer implements ManagedCdcConsumer {

    /**
     * Handler failures already disconnect the stream. Repeating one on every reconnect
     * cannot help (a poison event or a deterministic publish failure), so after this many
     * consecutive failures the capture parks instead of reconnecting forever.
     */
    private static final int MAX_HANDLER_FAILURES = 5;

    private final Project project;
    private final SyncLockService.LockHandle lock;
    private final SyncContext ctx;
    private final BinlogClientFactory clientFactory;
    private final CdcPositionStore positionStore;
    private final CdcBaselineService baselineService;
    private final SyncTaskStore taskStore;
    private final CdcRuntimeStats stats;
    private final SyncProperties properties;
    private final FanoutRuntimeFactory runtimes;
    private final com.qqmu.jync.service.fanout.FanoutRuntimeRegistry registry;
    private final AutoSyncService autoSync;
    private final SyncStateWriter stateWriter;

    private volatile boolean running = true;
    private volatile boolean rebaselineRequested;
    private volatile BinaryLogClient client;
    private final LazyLobSpillStore lobSpillStore = new LazyLobSpillStore();
    private final AtomicInteger handlerFailures = new AtomicInteger();
    /** Consecutive binlog decode failures; reset by a published transaction. */
    private final AtomicInteger deserializationFailures = new AtomicInteger();
    private final AtomicReference<Throwable> lastFailure = new AtomicReference<>();
    /** Run-scoped column cleanser cache for the LOB spiller (rules compiled once). */
    private final java.util.Map<String, com.qqmu.jync.service.sync.ColumnCleanser>
            spillCleansers = new java.util.concurrent.ConcurrentHashMap<>();
    /** R3b dwell gate, matching the single-target consumer: 0 means this attempt never connected. */
    private final AtomicLong connectedAtNs = new AtomicLong();

    public FanoutCdcConsumer(Project project, SyncLockService.LockHandle lock, SyncContext ctx,
                             BinlogClientFactory clientFactory, CdcPositionStore positionStore,
                             CdcBaselineService baselineService, SyncTaskStore taskStore,
                             CdcRuntimeStats stats, SyncProperties properties,
                             FanoutRuntimeFactory runtimes,
                             com.qqmu.jync.service.fanout.FanoutRuntimeRegistry registry,
                             AutoSyncService autoSync, SyncStateWriter stateWriter) {
        this.project = project;
        this.lock = lock;
        this.ctx = ctx;
        this.clientFactory = clientFactory;
        this.positionStore = positionStore;
        this.baselineService = baselineService;
        this.taskStore = taskStore;
        this.stats = stats;
        this.properties = properties;
        this.runtimes = runtimes;
        this.registry = registry;
        this.autoSync = autoSync;
        this.stateWriter = stateWriter;
    }

    @Override
    public void run() {
        long projectId = project.getId();
        FanoutRuntime runtime = null;
        boolean rebaselinePending = false;
        try {
            // Inside the try: a metadata failure here must not leave the caller's lease
            // handle open with an uncaught exception (the single-target path was fixed the
            // same way).
            taskStore.markCdcRunning(projectId);
            runtime = runtimes.create(project, ctx, "fanout-" + projectId, lock::renew, stats);
            boolean baselinePending = positionStore.find(projectId)
                    .map(position -> !Boolean.TRUE.equals(position.isBaselineDone()))
                    .orElse(true);
            if (runtime.needsRebaseline() || runtime.hasFailedSubscription()) {
                // A target's queue overflowed in an earlier run: the rows it missed are no
                // longer in any spool. Forget the shared anchor and reload every target.
                log.warn("Fan-out project {} dropped events for a target earlier;"
                        + " re-running the baseline", projectId);
                positionStore.delete(projectId);
                baselinePending = true;
            }
            // Pass the flag before subscribing: a brand-new Redis consumer group created for
            // a baseline can start at the stream tail instead of replaying all history.
            runtime.startWorkers(baselinePending);
            // Registered like the engine-backed fan-out consumers: an administrator DDL
            // reaches this runtime through the registry and drops the workers' cached
            // column layouts.
            registry.register(projectId, runtime);
            while (running && !Thread.currentThread().isInterrupted()) {
                if (!lock.renew()) {
                    log.warn("Fan-out consumer for project {} stopping: lease lost",
                            projectId);
                    break;
                }
                boolean reconciled = reconcileAutoSync(projectId);
                if (rebaselinePending && !reconciled) {
                    // The CREATE already moved the anchor forward; resuming the stream
                    // without the new table selected would skip its rows. Retry the
                    // reconciliation with a small pause instead of losing the table.
                    if (!CdcWaits.sleepWhileRunning(() -> running, 1_000L)) {
                        break;
                    }
                    continue;
                }
                ensureBaseline(runtime, projectId);
                rebaselinePending = false;
                if (!running) {
                    break;
                }
                stream(projectId, runtime);
                if (!running || !rebaselineRequested) {
                    break;
                }
                // A new source table arrived while streaming: the position was dropped by
                // reconcileAutoSync, so the next iteration re-baselines every target before
                // resuming. The spools keep the old rows; baseline upserts make replay safe.
                rebaselineRequested = false;
                rebaselinePending = true;
            }
        } catch (Exception e) {
            String detail = CdcFailureClassifier.describe(e);
            stats.setLastError(detail);
            if (CdcFailureClassifier.isTransient(e)) {
                // A target or the source blinking must not park the project; supervision
                // restarts the capture and the per-target spools replay from their offsets.
                log.warn("Fan-out consumer for project {} stopped transiently: {}",
                        projectId, detail);
            } else {
                log.error("Fan-out consumer for project {} stopped: {}", projectId, detail);
                taskStore.recordCdcFailure(projectId, detail);
            }
        } finally {
            try {
                registry.remove(projectId, runtime);
                if (runtime != null) {
                    runtime.close();
                }
            } finally {
                // Same contract as every other engine: release the daemon lease even when
                // the prelude failed before the first stream. An open handle renews the DB
                // lease and holds the per-project semaphore forever, so a stop would wedge
                // the project until this JVM restarts. Nested finally so a throwing
                // runtime.close() cannot skip it.
                lock.close();
            }
        }
    }

    /**
     * Moves the shared anchor past a CREATE TABLE before the reconnect. Package-private so
     * the new-table path has a direct test without requiring a live binlog.
     */
    void advancePastNewTable(String file, long position, BinaryLogClient current) {
        if (file != null && position > 0) {
            positionStore.advance(project.getId(), file, position, current.getGtidSet());
        }
    }

    private void ensureBaseline(FanoutRuntime runtime, long projectId) throws Exception {
        CdcPosition position = positionStore.find(projectId).orElse(null);
        if (position != null && Boolean.TRUE.equals(position.isBaselineDone())) {
            return;
        }
        CdcPositionMark mark = baselineService.readCurrentPosition(ctx.getSourceConfig());
        positionStore.recordBaselineStart(projectId, mark.getFile(), mark.getPos(),
                mark.getGtidSet(), clientFactory.serverIdFor(projectId));
        runtime.baseline();
        if (runtime.baselineFailed() || runtime.hasFailedSubscription()) {
            // A target transport/spool failed while the snapshot was being published; do
            // not mark the baseline complete or clear the failed marker. The supervisor
            // retries this consumer, which resets the spool and runs a fresh baseline.
            throw new IllegalStateException("fan-out baseline incomplete: a target"
                    + " transport failed during the baseline; retrying");
        }
        // Same post-load check as the single-target MySQL baseline: if the full load
        // outlasted the source's local binlog retention, the anchor was purged and the
        // first stream connect would park with a generic PURGED error. Fail here with the
        // retention verdict instead of marking the snapshot complete.
        baselineService.assertBinlogStillCovers(ctx, projectId);
        positionStore.markBaselineDone(projectId);
        runtime.clearRebaselineMarks();
        log.info("Fan-out baseline for project {} finished", projectId);
    }

    /**
     * Keyless tables are never added; null means the metadata read failed transiently and the
     * CREATE must be retried rather than silently advancing past it (which would lose the
     * new table from auto-sync).
     */
    private Boolean autoSyncEligible(String db, String table) {
        try (java.sql.Connection conn = openSource()) {
            String schema = db == null || db.isBlank() ? ctx.getSourceSchema() : db;
            com.qqmu.jync.dto.meta.TableMeta meta =
                    ctx.getSourceReader().readTable(conn, schema, table);
            return meta != null && meta.hasPrimaryKey();
        } catch (Exception e) {
            log.debug("Auto-sync: cannot check {}: {}", table, e.toString());
            return null;
        }
    }

    /**
     * Adds source tables that appeared after the auto-sync switch was enabled. A fan-out
     * re-baseline is the safe first version: the new table has no history on any target, and
     * every target must receive it before the shared stream resumes.
     */
    private boolean reconcileAutoSync(long projectId) {
        if (!ctx.getConfig().isAutoSyncNewTables()) {
            return true;
        }
        try (java.sql.Connection conn = openSource()) {
            java.util.List<String> sourceTables = ctx.getSourceReader()
                    .listTableNames(conn, ctx.getSourceSchema());
            // Only keyed tables: the fan-out baseline skips a keyless table (CDC cannot
            // address its rows), yet a table added to the selection would stay there and be
            // reported as skipped on every baseline — the single-target reconcile applies the
            // same primary-key filter.
            java.util.List<String> added = autoSync.reconcile(project, ctx.getConfig(),
                    sourceTables, name -> {
                        try {
                            var table = ctx.getSourceReader()
                                    .readTable(conn, ctx.getSourceSchema(), name);
                            return table != null && table.hasPrimaryKey();
                        } catch (java.sql.SQLException e) {
                            throw new IllegalStateException("cannot read metadata for "
                                    + name + ": " + e.getMessage(), e);
                        }
                    });
            if (!added.isEmpty()) {
                positionStore.delete(projectId);
                log.info("Fan-out auto-sync added {} table(s); dropping the capture anchor to"
                        + " re-baseline every target: {}", added.size(), added);
            }
            return true;
        } catch (Exception e) {
            // A metadata blip must not stop the existing stream; the next reconnect retries.
            log.warn("Fan-out auto-sync reconciliation failed: {}", e.toString());
            return false;
        }
    }

    private void stream(long projectId, FanoutRuntime runtime) throws Exception {
        CdcEventStreamHandler.TransactionSink capture = new CdcFanoutSink(
                runtime.transport(), stats, properties.getLob().getMetricsLogIntervalMs());
        FanoutMetaSupplier[] supplierRef = new FanoutMetaSupplier[1];
        CdcEventStreamHandler[] handlerRef = new CdcEventStreamHandler[1];
        CdcEventStreamHandler.TransactionSink sink = (changes, mark) -> {
            capture.apply(changes, mark);
            // A published transaction proves the handler is making progress again.
            handlerFailures.set(0);
            deserializationFailures.set(0);
            // The inner stream loop can run for hours without reaching its own lease check;
            // an expired/force-released lease must stop this node before it advances the
            // shared anchor, or a takeover node would stream the same window in parallel.
            ctx.requireLease();
            if (mark.getFile() != null) {
                positionStore.advance(projectId, mark.getFile(), mark.getPos(),
                        mark.getGtidSet(), CdcLayoutSignatures.of(changes),
                        supplierRef[0].consumeDdlSeen());
                stats.recordPosition(mark.getFile(), mark.getPos(), mark.getGtidSet());
            }
            stats.touchActivity();
            if (CdcBudgetEscalation.installed() != null) {
                // A transaction published: the retry allowance refills; the raised limit
                // itself stays.
                CdcBudgetEscalation.installed().committed(projectId);
            }
        };
        CdcReconnectBackoff backoff = new CdcReconnectBackoff(
                properties.getCdc().getReconnectBackoffMs(),
                properties.getCdc().getReconnectBackoffMaxMs());
        while (running && !Thread.currentThread().isInterrupted()) {
            if (!lock.renew()) {
                log.warn("Fan-out consumer for project {} stopping: lease lost", projectId);
                break;
            }
            CdcPosition resume = positionStore.find(projectId).orElse(null);
            BinaryLogClient current = clientFactory.createClient(ctx.getSourceConfig(),
                    projectId, resume);
            BinlogClientFactory.applyTableFilter(current, ctx.getConfig(),
                    ctx.getSourceSchema());
            this.client = current;
            FanoutMetaSupplier supplier = new FanoutMetaSupplier(
                    new com.qqmu.jync.service.fanout.FanoutBindingResolver(ctx));
            supplierRef[0] = supplier;
            supplier.beginStream(resume == null ? null : resume.getSchemaSignatures());
            CdcEventStreamHandler handler = new CdcEventStreamHandler(
                    ctx.getConfig(), ctx.getSourceSchema(), supplier, new CdcRowMapper(), stats,
                    new CdcGtidSetCache(current::getGtidSet), sink,
                    // This capture sink materializes spilled handles in wireRow() before
                    // publishing, unlike the wrapped-engine fan-out transaction; spilling
                    // therefore bounds the capture buffer for huge LOB transactions.
                    lobSpillStore.get(properties, true),
                    properties.getLob().getCdcSpillThresholdBytes(),
                    CdcBudgetEscalation.budgetFor(projectId, properties),
                    (db, sql, file, position) -> stateWriter.recordSkippedDdl(
                            projectId, db, sql, file, position),
                    table -> spillCleansers.computeIfAbsent(table,
                            name -> com.qqmu.jync.service.sync.ColumnCleanser.forTable(
                                    ctx.getConfig(), name)),
                    (db, table, sql, file, position) -> {
                        if (!ctx.getConfig().isAutoSyncNewTables()) {
                            return;
                        }
                        CdcEventStreamHandler h = handlerRef[0];
                        if (!ctx.renewLease()) {
                            log.info("Fan-out capture lost its lease before advancing past"
                                    + " new table {}.{}", db, table);
                            if (h != null) {
                                h.suppressNextPositionAdvance();
                            }
                            disconnect(current);
                            return;
                        }
                        if (h != null && h.hasPendingTransactionForAutonomousDdl()) {
                            // Never move the shared anchor past a CREATE while a tracked
                            // transaction/XA branch is still buffered in this handler.
                            log.info("Fan-out capture: new table {}.{} arrived while a tracked"
                                    + " transaction is still pending; reconnecting to replay"
                                    + " it before auto-sync", db, table);
                            h.suppressNextPositionAdvance();
                            disconnect(current);
                            return;
                        }
                        Boolean eligible = autoSyncEligible(db, table);
                        if (eligible == null) {
                            // Metadata temporarily unreadable: reconnect and replay this
                            // CREATE instead of advancing past it and silently losing the
                            // new table from auto-sync.
                            log.info("Fan-out capture: cannot check new table {}.{} for"
                                    + " auto-sync; reconnecting to retry", db, table);
                            if (h != null) {
                                h.suppressNextPositionAdvance();
                            }
                            disconnect(current);
                            return;
                        }
                        if (!eligible) {
                            log.info("Fan-out capture: new table {}.{} has no primary key;"
                                    + " auto-sync keeps streaming without it", db, table);
                            return;
                        }
                        // Move the shared anchor past this DDL before reconnecting. If the
                        // reconciler decides not to add the table (already known, transient
                        // metadata failure), the reconnect must not replay the same CREATE
                        // and disconnect again forever.
                        advancePastNewTable(file, position, current);
                        rebaselineRequested = true;
                        log.info("Fan-out capture saw CREATE TABLE {}.{}; reconnecting to"
                                + " re-baseline", db, table);
                        disconnect(current);
                    });
            handlerRef[0] = handler;
            handler.setPartialUpdatesEnabled(false);
            handler.setIncludeBefore(runtime.wantsBeforeImage());
            handler.setBeforeImageMaxBytes(runtime.wantsBeforeImage()
                    ? runtime.beforeImageMaxBytes() : 0);
            handler.seedCurrentFile(resume == null ? null : resume.getBinlogFile());
            handler.useTableBaselineAnchors(positionStore.tableBaselineAnchors(projectId));
            handler.onEmptyTransaction(mark -> {
                if (mark.getFile() == null) {
                    return;
                }
                if (!ctx.renewLease()) {
                    // Drop the stream so a takeover node can connect with the same
                    // server_id instead of waiting for the source to kick this one.
                    disconnect(current);
                    return;
                }
                positionStore.advance(projectId, mark.getFile(), mark.getPos(),
                        mark.getGtidSet(), null, supplierRef[0].consumeDdlSeen());
                stats.recordPosition(mark.getFile(), mark.getPos(), mark.getGtidSet());
                stats.touchActivity();
            });
            handler.attachClient(current);
            current.registerEventListener(handler);
            lastFailure.set(null);
            current.registerLifecycleListener(new BinaryLogClient.AbstractLifecycleListener() {
                @Override
                public void onConnect(BinaryLogClient client) {
                    handler.resetForReconnect();                 // keep-alive in-place reconnect replays mid-tx
                    stats.setConnected(true);
                    stats.markStarted();
                    // A successful reconnect clears the panel's stale error; the R3b dwell
                    // gate below decides whether the backoff may also reset.
                    stats.setLastError(null);
                    connectedAtNs.set(System.nanoTime());
                }

                @Override
                public void onCommunicationFailure(BinaryLogClient client, Exception e) {
                    lastFailure.compareAndSet(null, e);
                }

                @Override
                public void onEventDeserializationFailure(BinaryLogClient client, Exception e) {
                    lastFailure.compareAndSet(null, e);
                    int decodeFailures = deserializationFailures.incrementAndGet();
                    int strike = handlerFailures.incrementAndGet();
                    // The connector swallows the decode failure and continues to the next
                    // event; any later commit would advance the anchor past the undecoded
                    // rows. Drop the stream immediately so the same position is replayed.
                    log.error("Fan-out capture for project {} binlog event deserialization"
                            + " failed ({}/{}); dropping the stream so the undecoded event"
                            + " is replayed, not skipped: {}", projectId, decodeFailures,
                            Math.max(MAX_HANDLER_FAILURES, strike),
                            CdcFailureClassifier.describe(e));
                    disconnect(client);
                }

                @Override
                public void onReconnectAbandoned(BinaryLogClient client, Throwable cause,
                                                 int failedAttempts) {
                    lastFailure.compareAndSet(null, cause);
                    stats.setConnected(false);
                }
            });
            try {
                connectedAtNs.set(0L);
                current.connect(properties.getCdc().getConnectTimeoutMs());
                // connect(timeout) only waits for the handshake; the stream lives in the
                // client's own thread. Keep this consumer parked here until a disconnect or
                // stop request, exactly like the single-target consumer's awaitStreamEnd.
                while (running && current.isConnected()
                        && !Thread.currentThread().isInterrupted()) {
                    Thread.sleep(200L);
                }
            } catch (Exception e) {
                log.warn("Fan-out capture for project {} disconnected: {}", projectId,
                        e.toString());
                stats.setConnected(false);
            } finally {
                // Stop the reader/keepalive first so no event can race spill release or
                // the position flush, matching the single-target consumer ordering.
                disconnect(current);
                handler.releaseSpill();
                positionStore.flush(projectId);
                stats.setConnected(false);
                this.client = null;
            }
            if (!running || rebaselineRequested) {
                break;
            }
            if (runtime.needsRebaseline()) {
                // A target spool/transport failed mid-stream. The shared anchor was not
                // advanced past the failed publish; abort this runtime so the supervisor
                // restarts us and the startup path re-baselines every target.
                throw new IllegalStateException("fan-out capture for project " + projectId
                        + " requires a re-baseline after a target transport failure",
                        handler.takeFailure());
            }
            // The handler stores the real cause and disconnects itself; without reading it
            // here a schema-drift / poison-event / publish failure looked like a clean drop
            // and the capture reconnected forever without ever surfacing an error.
            Throwable handlerFailure = handler.takeFailure();
            // A target outage rides the reconnect backoff: counting it as a handler strike
            // would park the capture during the outage and keep it parked after recovery.
            if (handlerFailure != null
                    && !CdcFailureClassifier.isTargetConnectivity(handlerFailure)) {
                handlerFailures.incrementAndGet();
            }
            Throwable failure = handlerFailure != null ? handlerFailure : lastFailure.get();
            if (failure != null) {
                CdcFailureClassifier.Kind kind = CdcFailureClassifier.classify(failure);
                stats.setLastError(CdcFailureClassifier.describe(failure));
                // A transaction the buffer limit refused is retried once the limit is
                // raised, provided the heap can afford it; the anchor never advanced, so
                // the reconnect replays the very same transaction.
                String escalationNote = CdcBudgetEscalation.escalateIfTooLarge(projectId, failure, properties);
                if (escalationNote != null) {
                    stats.setLastError(null);
                    stateWriter.recordLog(projectId, ObjectType.PROJECT, project.getName(),
                            ChangeType.INFO, escalationNote, true, 0L);
                    handlerFailures.set(0);
                    deserializationFailures.set(0);
                    continue;
                }
                if (kind != CdcFailureClassifier.Kind.TRANSIENT
                        || handlerFailures.get() > MAX_HANDLER_FAILURES) {
                    // Rethrow so run() applies the normal fatal/transient bookkeeping
                    // (recordCdcFailure + ERROR hat). The cause chain keeps the classifier's
                    // original verdict intact; a strike-out adds a non-transient marker so a
                    // persistently undecodable stream parks instead of looping under
                    // supervision.
                    String label = kind == CdcFailureClassifier.Kind.TRANSIENT
                            ? (deserializationFailures.get() > MAX_HANDLER_FAILURES
                                    ? "DESERIALIZATION_STRIKE_OUT"
                                    : "FANOUT_STRIKE_OUT")
                            : kind.name();
                    throw new IllegalStateException(label + ": fan-out capture stopped: "
                            + CdcFailureClassifier.describe(failure), failure);
                }
            }
            // Same R3b rule as the single-target consumer: only a connection that actually
            // lived long enough may reset the escalation. Otherwise an accept-then-kick
            // server would turn into a 1-second hot loop forever.
            long connectedAt = connectedAtNs.get();
            long dwellMs = connectedAt == 0L
                    ? 0L : (System.nanoTime() - connectedAt) / 1_000_000L;
            if (CdcConsumer.shouldResetBackoff(dwellMs)) {
                backoff.reset();
            }
            long delay = backoff.nextDelayMs();
            if (failure == null) {
                log.info("Fan-out capture for project {} disconnected cleanly, retrying in"
                        + " {} ms", projectId, delay);
            } else {
                log.warn("Fan-out capture for project {} disconnected ({}), retrying in {} ms",
                        projectId, CdcFailureClassifier.describe(failure), delay);
            }
            if (!CdcWaits.sleepWhileRunning(() -> running, delay)) {
                break;
            }
        }
    }

    private java.sql.Connection openSource() throws Exception {
        return ctx.getConnectionProvider().open(ctx.getSourceConfig());
    }

    private static void disconnect(BinaryLogClient client) {
        try {
            client.disconnect();
        } catch (IOException | RuntimeException e) {
            log.debug("Fan-out client disconnect failed: {}", e.toString());
        }
    }

    @Override
    public void requestStop() {
        running = false;
        BinaryLogClient current = client;
        if (current != null) {
            disconnect(current);
        }
    }
}
