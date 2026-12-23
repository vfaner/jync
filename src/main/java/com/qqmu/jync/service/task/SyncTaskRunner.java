package com.qqmu.jync.service.task;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import jakarta.annotation.PreDestroy;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.connection.PoolContentionException;
import com.qqmu.jync.service.metrics.MetricsSampler;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncEngine;

import lombok.extern.slf4j.Slf4j;

/**
 * Runs one sync cycle for a project under that project's lock, and records the outcome.
 *
 * <p>This is the only entry point for executing a sync, whether triggered by the scheduler or
 * manually from the UI. Routing both through here is what makes the lock meaningful: a manual
 * run and a scheduled fire contend for the same lock instead of racing each other.
 *
 * <p>A manual request that arrives while a cycle is in flight is not dropped. The running
 * cycle's window was cut when it started, so changes committed after that moment would
 * otherwise wait for the next scheduled poll; instead the click is coalesced — any number of
 * clicks become one queued rerun — and served on a background thread once the lock frees up.
 */
@Service
@Slf4j
public class SyncTaskRunner {

    private final ProjectRepository projectRepository;
    private final SyncContextFactory contextFactory;
    private final SyncEngine syncEngine;
    private final SyncLockService lockService;
    private final SyncTaskStore taskStore;
    private final PoolActivity poolActivity;
    private final MetricsSampler metricsSampler;

    /** Projects whose in-flight cycle should be followed by exactly one more cycle. */
    private final Set<Long> queuedReruns = ConcurrentHashMap.newKeySet();

    /**
     * How many consecutive background attempts each queued entry has made against a lock
     * held outside this JVM.
     *
     * <p>Without a cap a stuck lock (dead instance within its TTL, long maintenance window)
     * turns one click into an endless chain: failed acquire → requeue → 1 second later,
     * failed acquire → ... Reset whenever the lock is taken or a holder inside this JVM is
     * found instead.
     */
    private final Map<Long, Integer> rerunAttempts = new ConcurrentHashMap<>();

    /** Max background attempts against an out-of-JVM holder before the click is dropped;
     *  the next scheduled poll or manual click starts a fresh chain. */
    private static final int MAX_RERUN_ATTEMPTS = 5;

    /**
     * Wait before a self-served rerun retries a still-busy lock, so a lock held by another
     * instance is polled instead of busy-spun.
     */
    private static final long RERUN_RETRY_MS = 1000L;

    /**
     * Runs queued reruns off the requesting thread, so no click ever waits for two cycles.
     *
     * <p>A cached pool rather than a single thread: one project's delayed retry (or a slow
     * cycle) must not block another project's queued rerun behind it. Submissions are rare
     * and short, and the threads are daemons.
     */
    private final ExecutorService rerunExecutor = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "jync-rerun");
        thread.setDaemon(true);
        return thread;
    });

    /** Delays queued retries without parking a worker thread in Thread.sleep. */
    private final ScheduledExecutorService rerunScheduler =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "jync-rerun-scheduler");
                thread.setDaemon(true);
                return thread;
            });

    /**
     * Per-project stop generation. {@link #requestStop} bumps it; a cycle captures the value
     * when it starts and aborts as soon as it changes. A counter rather than a flag: a run
     * that starts after the stop (the user restarts, or clicks 立即同步) must NOT inherit the
     * previous stop, and a flag cleared at start would race a cycle that is still unwinding.
     */
    private final Map<Long, AtomicLong> stopEpochs = new ConcurrentHashMap<>();

    /** Optional in unit-built runners; production injects the deployment defaults. */
    @Autowired(required = false)
    private SyncProperties properties;

    /**
     * Consecutive no-change scheduled cycles per project and the wall-clock time before the
     * next scheduled fire is allowed to run. A manual "sync now" bypasses and resets it.
     */
    private record IdleBackoff(int idleCycles, long nextAllowedAt) {
    }

    private final Map<Long, IdleBackoff> idleBackoff = new ConcurrentHashMap<>();
    private static final int IDLE_BACKOFF_AFTER_CYCLES = 3;
    private static final long IDLE_BACKOFF_MAX_MS = 30_000L;

    public SyncTaskRunner(ProjectRepository projectRepository,
                          SyncContextFactory contextFactory,
                          SyncEngine syncEngine,
                          SyncLockService lockService,
                          SyncTaskStore taskStore,
                          PoolActivity poolActivity,
                          MetricsSampler metricsSampler) {
        this.projectRepository = projectRepository;
        this.contextFactory = contextFactory;
        this.syncEngine = syncEngine;
        this.lockService = lockService;
        this.taskStore = taskStore;
        this.poolActivity = poolActivity;
        this.metricsSampler = metricsSampler;
    }

    /**
     * Executes one cycle if the lock can be taken.
     *
     * @return an {@link Outcome}: executed with the result, queued when a cycle was already
     *         in flight (this request will be served right after it), or no project
     */
    public Outcome runOnce(Long projectId) {
        return runOnce(projectId, true);
    }

    /**
     * @param coalesce when the lock is held elsewhere, remember this request as one rerun.
     *     A scheduled fire passes false: another node's cycle is already the work for this
     *     interval, and queueing it made two nodes run cycles back-to-back forever.
     */
    public Outcome runOnce(Long projectId, boolean coalesce) {
        Optional<Project> maybeProject = projectRepository.findById(projectId);
        if (maybeProject.isEmpty()) {
            log.warn("Sync requested for project {}, which no longer exists", projectId);
            return Outcome.noProject();
        }
        Project project = maybeProject.get();

        if (!coalesce) {
            IdleBackoff state = idleBackoff.get(projectId);
            if (state != null && System.currentTimeMillis() < state.nextAllowedAt()) {
                // Idle project: skip this scheduled fire. The trigger still fires, but the
                // cycle (metadata reads, MAX per table, task-row lookup, lease bookkeeping)
                // does not run.
                return Outcome.idle();
            }
        }
        taskStore.ensureTask(project);

        SyncResult result;
        try (SyncLockService.LockHandle lock = lockService.tryAcquire(projectId)) {
            if (lock == null) {
                if (!coalesce) {
                    return Outcome.busy();
                }
                // Another runner holds the lock, so the work is already happening — but this
                // click may know about changes the running cycle's window no longer covers.
                // Remember it as at most one rerun instead of dropping it.
                queuedReruns.add(projectId);
                // The holder may have released in the gap before this add; serve the entry
                // ourselves if no local holder remains to drain it.
                selfServeQueuedRerun(projectId);
                return Outcome.queued();
            }
            result = execute(project, lock, null);
            recordIdleBackoff(projectId, result, coalesce);
        }
        // 队列检查必须排在锁释放之后。持锁时检查的话，"检查为空 → 释放锁"这个窗口里到达的
        // 请求 tryAcquire 失败、入队，却再没有持锁者来消费它——条目会一直残留到该项目
        // 下一次运行时被幽灵触发（对手动项目可能是很久以后）。
        startQueuedRerun(projectId);
        return Outcome.executed(result);
    }

    /**
     * Runs one cycle restricted to a single selected table, resetting only that table's
     * progress so it is loaded from scratch. The project must still be stopped when the lock
     * is taken: a start racing the click must win, because a live consumer would write the
     * same rows while this cycle reloads them.
     *
     * <p>Unlike {@link #runOnce(Long)}, a busy lock is reported rather than queued. The
     * operator asked for one specific table and will restart the project afterwards; silently
     * folding the click into a scheduled full cycle would do much more work than requested.
     */
    public Outcome runTableReload(Long projectId, String tableName) {
        if (tableName == null || tableName.isBlank()) {
            throw new IllegalArgumentException("error.table.reload.tableRequired");
        }
        Optional<Project> maybeProject = projectRepository.findById(projectId);
        if (maybeProject.isEmpty()) {
            log.warn("Table reload requested for project {}, which no longer exists", projectId);
            return Outcome.noProject();
        }
        taskStore.ensureTask(maybeProject.get());
        Outcome outcome;
        try (SyncLockService.LockHandle lock = lockService.tryAcquire(projectId)) {
            if (lock == null) {
                return Outcome.busy();
            }
            // Re-read under the lock: the project may have been started after the caller's
            // first check. The durable enabled flag is the same one every node consults.
            Project current = projectRepository.findById(projectId).orElse(null);
            if (current == null) {
                return Outcome.noProject();
            }
            if (Boolean.TRUE.equals(current.getEnabled())) {
                throw new IllegalStateException("error.table.reload.stopFirst");
            }
            outcome = Outcome.executed(execute(current, lock, Set.of(tableName)));
        } catch (RuntimeException e) {
            // This is a lock holder like runOnce/runClaimedRerun: a queued 立即同步 that
            // arrived while the reload held the lock must not be stranded when it throws.
            startQueuedRerun(projectId);
            throw e;
        }
        // Drain after the lock is released, same ordering rule as the other two holders.
        startQueuedRerun(projectId);
        return outcome;
    }

    /**
     * Hands a coalesced rerun to the background executor now that a cycle has finished.
     *
     * <p>The rerun re-acquires the lock over there; if a scheduled fire grabbed it in between,
     * the task re-registers and is served when that cycle finishes in turn.
     */
    private void startQueuedRerun(Long projectId) {
        if (queuedReruns.remove(projectId)) {
            log.info("Sync of project {} finished; running the queued extra cycle", projectId);
            scheduleRerun(projectId, 0L);
        }
    }

    /**
     * Serves a queued entry from the background pool when no local holder is left to drain
     * it: the holder released in the gap between the failed tryAcquire and the queue add,
     * or another instance holds the database lock.
     *
     * <p>Claims the entry before scheduling so two observers racing here collapse into one
     * task; with a live holder the entry stays put for its post-cycle drain.
     */
    private void selfServeQueuedRerun(Long projectId) {
        if (lockService.isLockedInThisJvm(projectId)) {
            return;
        }
        if (queuedReruns.remove(projectId)) {
            scheduleRerun(projectId, RERUN_RETRY_MS);
        }
    }

    /**
     * Submits a claimed rerun to the background pool, waiting {@code delayMs} first. The
     * delay keeps a database lock held by another instance from turning into a busy retry.
     */
    private void scheduleRerun(Long projectId, long delayMs) {
        if (rerunExecutor.isShutdown() || rerunScheduler.isShutdown()) {
            return;
        }
        Runnable submit = () -> {
            if (rerunExecutor.isShutdown()) {
                return;
            }
            try {
                rerunExecutor.execute(() -> runClaimedRerun(projectId));
            } catch (RejectedExecutionException e) {
                log.debug("Queued rerun for project {} was not accepted by the executor",
                        projectId);
            }
        };
        try {
            if (delayMs > 0) {
                rerunScheduler.schedule(submit, delayMs, TimeUnit.MILLISECONDS);
            } else {
                submit.run();
            }
        } catch (RejectedExecutionException e) {
            log.debug("Queued rerun for project {} was not accepted by the scheduler", projectId);
        }
    }

    /**
     * Runs one cycle for an already-claimed entry, or hands the entry back to a holder that
     * appeared in the meantime.
     */
    private void runClaimedRerun(Long projectId) {
        Optional<Project> maybeProject = projectRepository.findById(projectId);
        if (maybeProject.isEmpty()) {
            log.debug("Dropping queued rerun: project {} no longer exists", projectId);
            rerunAttempts.remove(projectId);
            return;
        }
        Project project = maybeProject.get();
        if (!Boolean.TRUE.equals(project.getEnabled())) {
            // The project was stopped (or deleted-then-recreated into a disabled state) after
            // the click coalesced. Do not sneak a cycle past the user's stop.
            log.info("Dropping queued rerun for project '{}': the project is stopped",
                    project.getName());
            queuedReruns.remove(projectId);
            rerunAttempts.remove(projectId);
            return;
        }
        try (SyncLockService.LockHandle lock = lockService.tryAcquire(projectId)) {
            if (lock == null) {
                // A holder inside this JVM drains us when its cycle finishes; do not spend
                // retry attempts on that ordinary wait.
                if (lockService.isLockedInThisJvm(projectId)) {
                    queuedReruns.add(projectId);
                    // That holder may have finished between the read above and this add;
                    // it drained the queue on its way out, so nobody would serve this entry.
                    // Same gap, same remedy as runOnce.
                    selfServeQueuedRerun(projectId);
                    return;
                }
                int attempt = rerunAttempts.merge(projectId, 1, Integer::sum);
                if (attempt >= MAX_RERUN_ATTEMPTS) {
                    // Another instance holding the lock is the expected steady state, and
                    // this repeats on every scheduled fire while it lasts; keep it at DEBUG.
                    log.debug("Queued rerun for project '{}' gave up after {} attempts to take"
                            + " a lock held outside this process; it will run at the next"
                            + " scheduled or manual trigger", project.getName(), attempt);
                    queuedReruns.remove(projectId);
                    rerunAttempts.remove(projectId);
                    return;
                }
                // A holder is active; return the entry for its drain, re-checking the gap.
                queuedReruns.add(projectId);
                selfServeQueuedRerun(projectId);
                return;
            }
            execute(project, lock, null);
            rerunAttempts.remove(projectId);
        }
        // A rerun is a holder too: a click that arrived while ITS cycle ran was coalesced
        // into queuedReruns and is waiting for this drain. Same ordering rule as runOnce —
        // after the lock release, or the check-then-release window strands the entry.
        startQueuedRerun(projectId);
    }

    /**
     * Asks the project's in-flight polling cycle to stop.
     *
     * <p>Stopping only the schedule leaves the running round in charge: a full load renews
     * its lease for minutes, and while it does, every config save is refused with "stop the
     * sync first" — advice the user just followed. The cycle picks this up at its next
     * committed batch ({@link SyncContext#requireLease()}), so nothing is cut mid-write.
     *
     * <p>Deliberately not awaited here: the caller has already committed the stop, and a
     * batch can take a while. The cycle releases the lease as it unwinds, which is what the
     * config guards observe.
     */
    public void requestStop(Long projectId) {
        stopEpochs.computeIfAbsent(projectId, id -> new AtomicLong()).incrementAndGet();
    }

    private long stopEpoch(Long projectId) {
        AtomicLong epoch = stopEpochs.get(projectId);
        return epoch == null ? 0L : epoch.get();
    }

    /**
     * The project row a scheduled fire is about, read ONCE.
     *
     * <p>Existence and the durable enabled flag both come from this single read: asked as two
     * queries (existsById, then findById), a delete landing between them made the orphan
     * path read an empty row and report "project is stopped" instead of removing the job.
     *
     * <p>The flag is consulted at every scheduled fire rather than trusted from the local
     * schedule: with several instances sharing one database, a stop processed on another
     * node leaves this node's Quartz trigger alive, and the database flag is the only truth
     * all nodes see. Manual sync-now deliberately does not consult it — running one
     * deliberate cycle on a stopped project stays a feature, not a leak.
     */
    public Optional<Project> findProject(Long projectId) {
        return projectRepository.findById(projectId);
    }

    /**
     * After {@code after} consecutive successful no-change scheduled cycles, double the wait
     * before the next scheduled fire up to the cap. A changed/failed cycle resets it; a manual
     * click resets it and runs immediately.
     */
    private void recordIdleBackoff(Long projectId, SyncResult result, boolean manual) {
        if (manual || result == null || !result.isSuccess() || result.isDeferred()
                || result.hasChanges()) {
            idleBackoff.remove(projectId);
            return;
        }
        int idle = idleBackoff.containsKey(projectId)
                ? idleBackoff.get(projectId).idleCycles() + 1 : 1;
        long base = properties == null ? 2_000L : Math.max(1_000L, properties.getPollInterval());
        long delay = base;
        if (idle > IDLE_BACKOFF_AFTER_CYCLES) {
            int doublings = Math.min(10, idle - IDLE_BACKOFF_AFTER_CYCLES);
            delay = Math.min(IDLE_BACKOFF_MAX_MS, base << doublings);
        }
        idleBackoff.put(projectId,
                new IdleBackoff(idle, System.currentTimeMillis() + delay));
    }

    /**
     * Drops every in-memory trace of a project that has just been deleted.
     *
     * <p>These maps are keyed by project id and would otherwise keep one entry each until the
     * process restarts. The queue entry is the harmful one: if the id is reused, the new
     * project inherits a queued "ghost" cycle nobody asked for.
     */
    public void forget(Long projectId) {
        queuedReruns.remove(projectId);
        rerunAttempts.remove(projectId);
        stopEpochs.remove(projectId);
        idleBackoff.remove(projectId);
        SyncJob.forgetProject(projectId);
    }

    @PreDestroy
    void shutdownRerunExecutor() {
        rerunScheduler.shutdownNow();
        rerunExecutor.shutdown();
    }

    private SyncResult execute(Project project, SyncLockService.LockHandle lock,
                               Set<String> repairTables) {
        if (!poolActivity.tryEnter(project.getSourceDbId(), project.getTargetDbId())) {
            // The configuration already seats as many cycles as its pool can hold. Refusing
            // here costs nothing — no connection, no task row — and the next fire tries
            // again; admitting it would only make every worker on that pool wait.
            log.info("Sync of '{}' deferred: connection configuration is at its concurrent"
                    + " cycle ceiling", project.getName());
            SyncResult deferred = new SyncResult();
            deferred.setDeferred(true);
            return deferred;
        }
        try {
            return runAdmittedCycle(project, lock, repairTables);
        } finally {
            poolActivity.leave(project.getSourceDbId(), project.getTargetDbId());
        }
    }

    private SyncResult runAdmittedCycle(Project project, SyncLockService.LockHandle lock,
                                        Set<String> repairTables) {
        long start = System.currentTimeMillis();
        // Snapshot BEFORE the cycle does any work: a stop that lands after this point aborts
        // this run, while one that landed before it belongs to whatever ran previously.
        long stopEpoch = stopEpoch(project.getId());
        SyncContext ctx = null;
        SyncResult result;
        // The periodic sampler only visits enabled projects. A manual run on a stopped project
        // is invisible to it, and its performance page would stay empty however many rows the
        // run moved; take the points here. Enabled projects are left to the sampler — one point
        // per scheduled cycle would multiply the rows written to task_metric_sample.
        boolean sampleHere = !Boolean.TRUE.equals(project.getEnabled());
        try {
            if (sampleHere) {
                // Before the cycle AND before markRunning: the baseline the closing point
                // subtracts from. Taken after markRunning it would already carry the new
                // start time, losing the interval between "started" and the first sample.
                metricsSampler.sampleProject(project.getId());
            }
            // markRunning lives INSIDE the try: throwing before it used to escape execute()
            // entirely, so runOnce never reached the queued-rerun drain.
            taskStore.markRunning(project.getId());
            // The renewer rides on the context: the structure phase and each committed data
            // batch renew through it, so a lost lease aborts the cycle before further writes.
            // The stop signal rides along too, checked at those same safe points.
            ctx = contextFactory.build(project, lock.owner(), lock::renew,
                    () -> stopEpoch(project.getId()) != stopEpoch);
            if (repairTables != null) {
                // The engine's targeted-repair mode is exactly a one-table reload: only the
                // named table is read, its progress/cursor is reset, and structure diffs,
                // deletion scans and snapshots are left for a normal cycle. A CDC position is
                // owned by the consumer and is untouched here.
                ctx = ctx.toBuilder()
                        .repairTables(repairTables)
                        .cdcRepairRun(true)
                        .forceTruncateBeforeLoad(true)
                        .build();
            }
            result = syncEngine.runCycle(ctx);
        } catch (IllegalStateException e) {
            // Configuration problems — missing endpoint, unreachable database — land here.
            log.error("Cannot run sync for project '{}': {}", project.getName(), e.getMessage());
            result = new SyncResult();
            result.addError(e.getMessage());
        } catch (PoolContentionException e) {
            // The shared pool was still held by another task's workers. Nothing was
            // attempted, so this round is deferred: no failure, and no outcome recorded
            // (below) — the task row must not claim "No changes" for a look never taken.
            log.info("Sync of '{}' deferred: {}", project.getName(), e.getMessage());
            result = new SyncResult();
            result.setDeferred(true);
        } catch (RuntimeException e) {
            log.error("Unexpected failure syncing project '{}'", project.getName(), e);
            result = new SyncResult();
            result.addError(String.valueOf(e.getMessage()));
        }
        result.setDurationMs(System.currentTimeMillis() - start);

        // Outcome recording must not escape execute() either: a failure here previously
        // skipped startQueuedRerun, leaving the coalesced request stuck in the queue.
        try {
            // A deferred run read nothing, so nothing may be written to the task row:
            // recordOutcome would stamp "No changes" and reset the failure ladder of a task
            // that has not actually recovered. The next fire tries again.
            // A run that lost its lease may not write the row at all: the instance that took
            // the lease owns it. Recording this round climbed the failure ladder and, at
            // max-retries, raised the ERROR hat — which parks a CDC consumer for good.
            if (!result.isDeferred() && !result.isLockLost()) {
                // A run the user stopped is not a failed attempt: recording it through the
                // failure ladder would show "FAILED" for a deliberate action and push a healthy
                // project towards the max-retries ERROR hat after a few ordinary stops.
                boolean stopped = ctx != null && ctx.isStopRequested() && !result.isSuccess();
                if (stopped) {
                    // Also visible to callers: syncNow's HTTP response must say 「已停止」 rather
                    // than 「有失败项」 for a round the user ended themselves.
                    result.setStopped(true);
                    taskStore.recordStoppedOutcome(project.getId(), result);
                } else {
                    taskStore.recordOutcome(project.getId(), result);
                }
            }
        } catch (RuntimeException e) {
            log.error("Failed to record sync outcome for project '{}'",
                    project.getName(), e);
        }
        if (sampleHere) {
            // Close the manual run before sampling: markRunning left the row RUNNING, and the
            // closing point would otherwise record RUNNING for a project that is not enabled.
            // A run that lost its lease must not touch the row at all — the instance that took
            // the lease owns it now.
            if (!result.isLockLost()) {
                try {
                    taskStore.markStoppedUnlessError(project.getId());
                } catch (RuntimeException e) {
                    // Sampling below must still happen: losing one point is worse than a
                    // bookkeeping failure, which the next click overwrites anyway.
                    log.error("Failed to close the manual sync of project '{}'",
                            project.getName(), e);
                }
            }
            // After the outcome is recorded, so the closing point carries this run's verdict
            // and rows rather than the previous cycle's.
            metricsSampler.sampleProject(project.getId());
        }
        if (result.hasChanges() || !result.isSuccess() || result.isDeferred()) {
            log.info("Sync of '{}' finished: {}", project.getName(), result.summary());
        }
        return result;
    }

    /** What became of a sync request. */
    public static final class Outcome {

        public enum Kind { EXECUTED, QUEUED, BUSY, NO_PROJECT, IDLE }

        private final Kind kind;
        private final SyncResult result;

        private Outcome(Kind kind, SyncResult result) {
            this.kind = kind;
            this.result = result;
        }

        static Outcome executed(SyncResult result) {
            return new Outcome(Kind.EXECUTED, result);
        }

        static Outcome idle() {
            return new Outcome(Kind.IDLE, null);
        }

        static Outcome queued() {
            return new Outcome(Kind.QUEUED, null);
        }

        static Outcome busy() {
            return new Outcome(Kind.BUSY, null);
        }

        static Outcome noProject() {
            return new Outcome(Kind.NO_PROJECT, null);
        }

        public Kind kind() {
            return kind;
        }

        public Optional<SyncResult> result() {
            return Optional.ofNullable(result);
        }
    }
}
