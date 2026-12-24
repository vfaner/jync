package com.qqmu.jync.service.etl;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import jakarta.annotation.PreDestroy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.scheduling.support.CronTrigger;
import org.springframework.stereotype.Service;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlRunTrigger;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlTaskRepository;

/**
 * Registers ETL cron triggers on a scheduler of its own.
 *
 * <p>Nothing here touches Quartz or the real-time sync engine: an ETL job can run for as long
 * as an operator's SQL takes, and it must not occupy a thread the poll loop needs.
 *
 * <p>The pool is owned here rather than declared as a bean. Spring's {@code @Scheduled}
 * processor takes the application's single {@code TaskScheduler} bean, so an ETL scheduler bean
 * would also become the one running the CDC supervisor and the schedule reconciler — the exact
 * coupling this class exists to avoid.
 */
@Service
public class EtlScheduler {

    private static final Logger log = LoggerFactory.getLogger(EtlScheduler.class);

    private final ThreadPoolTaskScheduler scheduler = createTriggerPool();
    private final EtlTaskRepository taskRepository;
    private final EtlTaskService taskService;
    private final EtlBatchRepository batchRepository;
    private final EtlBatchService batchService;
    private final com.qqmu.jync.repository.EtlWorkflowRepository workflowRepository;
    private final EtlWorkflowRunner workflowRunner;
    private final com.qqmu.jync.repository.EtlWorkflowRunRepository workflowRuns;
    private final com.qqmu.jync.config.SyncProperties properties;
    private final Map<Long, ScheduledFuture<?>> scheduled = new ConcurrentHashMap<>();
    private final Map<Long, ScheduledFuture<?>> batchScheduled = new ConcurrentHashMap<>();
    private final Map<Long, ScheduledFuture<?>> workflowScheduled = new ConcurrentHashMap<>();
    /** Cron each live trigger was registered with, so a changed definition can be detected. */
    private final Map<Long, String> scheduledCrons = new ConcurrentHashMap<>();
    private final Map<Long, String> batchScheduledCrons = new ConcurrentHashMap<>();
    private final Map<Long, String> workflowScheduledCrons = new ConcurrentHashMap<>();

    public EtlScheduler(EtlTaskRepository taskRepository, EtlTaskService taskService,
                        EtlBatchRepository batchRepository, EtlBatchService batchService,
                        com.qqmu.jync.repository.EtlWorkflowRepository workflowRepository,
                        EtlWorkflowRunner workflowRunner,
                        com.qqmu.jync.repository.EtlWorkflowRunRepository workflowRuns,
                        com.qqmu.jync.config.SyncProperties properties) {
        this.taskRepository = taskRepository;
        this.taskService = taskService;
        this.batchRepository = batchRepository;
        this.batchService = batchService;
        this.workflowRepository = workflowRepository;
        this.workflowRunner = workflowRunner;
        this.workflowRuns = workflowRuns;
        this.properties = properties;
    }

    private static ThreadPoolTaskScheduler createTriggerPool() {
        ThreadPoolTaskScheduler triggerPool = new ThreadPoolTaskScheduler();
        triggerPool.setPoolSize(2);
        triggerPool.setThreadNamePrefix("jync-etl-trigger-");
        triggerPool.setWaitForTasksToCompleteOnShutdown(false);
        triggerPool.setRemoveOnCancelPolicy(true);
        triggerPool.initialize();
        return triggerPool;
    }

    @PreDestroy
    public void shutdown() {
        scheduler.shutdown();
    }

    @EventListener(ApplicationReadyEvent.class)
    public void scheduleAllOnStartup() {
        // Members never schedule themselves: the batch trigger runs them. Loading them here
        // would also make a member with a stale enabled flag fight its batch's schedule.
        for (EtlTask task : taskRepository.findByEnabledTrueAndBatchIdIsNull()) {
            refresh(task.getId());
            catchUpTask(task);
        }
        for (EtlBatch batch : batchRepository.findByEnabledTrue()) {
            refreshBatch(batch.getId());
            catchUpBatch(batch);
        }
        for (com.qqmu.jync.model.EtlWorkflow workflow : workflowRepository.findByEnabledTrue()) {
            refreshWorkflow(workflow.getId());
            catchUpWorkflow(workflow);
        }
    }

    /**
     * Multi-node convergence: edits arrive as local events only, so a cron/enabled change made
     * on another node would otherwise leave this node's trigger stale until restart (a
     * disabled task or batch would keep firing here). Poll the definitions and refresh only
     * rows whose cron changed or whose trigger appeared/disappeared.
     */
    @org.springframework.scheduling.annotation.Scheduled(
            initialDelayString = "${sync.etl.schedule-reconcile-ms:30000}",
            fixedDelayString = "${sync.etl.schedule-reconcile-ms:30000}")
    public synchronized void reconcileSchedules() {
        try {
            reconcileTasks();
        } catch (RuntimeException e) {
            log.warn("Could not reconcile ETL task schedules: {}", e.toString());
        }
        try {
            reconcileBatches();
        } catch (RuntimeException e) {
            log.warn("Could not reconcile ETL batch schedules: {}", e.toString());
        }
        try {
            reconcileWorkflows();
        } catch (RuntimeException e) {
            log.warn("Could not reconcile ETL workflow schedules: {}", e.toString());
        }
    }

    private void reconcileTasks() {
        Map<Long, String> wanted = new java.util.LinkedHashMap<>();
        for (EtlTask task : taskRepository.findByEnabledTrueAndBatchIdIsNull()) {
            if (shouldSchedule(task) && validCron(task.getCronExpression())) {
                wanted.put(task.getId(), normalizedCron(task.getCronExpression()));
            }
        }
        for (Long id : new java.util.ArrayList<>(scheduled.keySet())) {
            if (!wanted.containsKey(id)) {
                cancel(id);
            }
        }
        for (Map.Entry<Long, String> entry : wanted.entrySet()) {
            if (!scheduled.containsKey(entry.getKey())
                    || !entry.getValue().equals(scheduledCrons.get(entry.getKey()))) {
                refresh(entry.getKey());
            }
        }
    }

    private void reconcileBatches() {
        Map<Long, String> wanted = new java.util.LinkedHashMap<>();
        for (EtlBatch batch : batchRepository.findByEnabledTrue()) {
            if (shouldSchedule(batch) && validCron(batch.getCronExpression())) {
                wanted.put(batch.getId(), normalizedCron(batch.getCronExpression()));
            }
        }
        for (Long id : new java.util.ArrayList<>(batchScheduled.keySet())) {
            if (!wanted.containsKey(id)) {
                cancelBatch(id);
            }
        }
        for (Map.Entry<Long, String> entry : wanted.entrySet()) {
            if (!batchScheduled.containsKey(entry.getKey())
                    || !entry.getValue().equals(batchScheduledCrons.get(entry.getKey()))) {
                refreshBatch(entry.getKey());
            }
        }
    }

    private void reconcileWorkflows() {
        Map<Long, String> wanted = new java.util.LinkedHashMap<>();
        for (EtlWorkflow workflow : workflowRepository.findByEnabledTrue()) {
            if (Boolean.TRUE.equals(workflow.getEnabled())
                    && cronPresent(workflow.getCronExpression())
                    && validCron(workflow.getCronExpression())) {
                wanted.put(workflow.getId(), normalizedCron(workflow.getCronExpression()));
            }
        }
        for (Long id : new java.util.ArrayList<>(workflowScheduled.keySet())) {
            if (!wanted.containsKey(id)) {
                cancelWorkflow(id);
            }
        }
        for (Map.Entry<Long, String> entry : wanted.entrySet()) {
            if (!workflowScheduled.containsKey(entry.getKey())
                    || !entry.getValue().equals(workflowScheduledCrons.get(entry.getKey()))) {
                refreshWorkflow(entry.getKey());
            }
        }
    }

    private static String normalizedCron(String cron) {
        return cron == null ? "" : cron.trim();
    }

    private static boolean validCron(String cron) {
        if (!cronPresent(cron)) {
            return false;
        }
        try {
            CronExpression.parse(normalizedCron(cron));
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    // ── 停机错过的一次 cron 触发：启动时补跑一次（fire-and-proceed，与实时同步的
    //    Quartz misfire 语义对齐）。多实例同时启动时由执行租约裁决，只会有一个补跑。

    private boolean missedFire(String cron, Instant lastRunStart) {
        int hours = properties.getMisfireCatchupHours();
        if (hours <= 0) {
            return false;
        }
        return com.qqmu.jync.util.CronMisfires.missedFire(cron, lastRunStart, Instant.now(),
                java.time.Duration.ofHours(hours));
    }

    private void catchUpTask(EtlTask task) {
        if (!shouldSchedule(task) || !missedFire(task.getCronExpression(), task.getLastRunTime())) {
            return;
        }
        log.info("ETL task {} missed a cron firing while no instance was up; catching up",
                task.getId());
        trigger(task.getId(), EtlRunTrigger.MISFIRE);
    }

    private void catchUpBatch(EtlBatch batch) {
        if (!shouldSchedule(batch)
                || !missedFire(batch.getCronExpression(), batch.getLastRunTime())) {
            return;
        }
        log.info("ETL batch {} missed a cron firing while no instance was up; catching up",
                batch.getId());
        triggerBatch(batch.getId(), EtlRunTrigger.MISFIRE);
    }

    private void catchUpWorkflow(com.qqmu.jync.model.EtlWorkflow workflow) {
        if (!Boolean.TRUE.equals(workflow.getEnabled())
                || !cronPresent(workflow.getCronExpression())) {
            return;
        }
        Instant lastStart = workflowRuns.findFirstByWorkflowIdOrderByIdDesc(workflow.getId())
                .map(com.qqmu.jync.model.EtlWorkflowRun::getStartedAt).orElse(null);
        if (!missedFire(workflow.getCronExpression(), lastStart)) {
            return;
        }
        log.info("ETL workflow {} missed a cron firing while no instance was up; catching up",
                workflow.getId());
        triggerWorkflow(workflow.getId(), EtlRunTrigger.MISFIRE.name());
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT,
            fallbackExecution = true)
    public void onTaskChanged(EtlTaskChangedEvent event) {
        if (event.deleted()) {
            cancel(event.taskId());
        } else {
            refresh(event.taskId());
        }
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT,
            fallbackExecution = true)
    public void onBatchChanged(EtlBatchChangedEvent event) {
        if (event.deleted()) {
            cancelBatch(event.batchId());
        } else {
            refreshBatch(event.batchId());
        }
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT,
            fallbackExecution = true)
    public void onWorkflowChanged(EtlWorkflowChangedEvent event) {
        if (event.deleted()) {
            cancelWorkflow(event.workflowId());
        } else {
            refreshWorkflow(event.workflowId());
        }
    }

    /** Converges the registered trigger with the workflow's current enabled flag and cron. */
    public synchronized void refreshWorkflow(Long workflowId) {
        cancelWorkflow(workflowId);
        com.qqmu.jync.model.EtlWorkflow workflow = workflowRepository.findById(workflowId)
                .orElse(null);
        if (workflow == null || !Boolean.TRUE.equals(workflow.getEnabled())
                || !cronPresent(workflow.getCronExpression())) {
            return;
        }
        try {
            String cron = normalizedCron(workflow.getCronExpression());
            ScheduledFuture<?> future = scheduler.schedule(() -> triggerWorkflow(workflowId),
                    new CronTrigger(cron));
            workflowScheduled.put(workflowId, future);
            workflowScheduledCrons.put(workflowId, cron);
            log.info("ETL workflow {} scheduled with cron {}", workflowId, cron);
        } catch (RuntimeException e) {
            log.warn("ETL workflow {} could not be scheduled: {}", workflowId, e.getMessage());
        }
    }

    public synchronized void cancelWorkflow(Long workflowId) {
        workflowScheduledCrons.remove(workflowId);
        ScheduledFuture<?> future = workflowScheduled.remove(workflowId);
        if (future != null) {
            future.cancel(false);
        }
    }

    void triggerWorkflow(Long workflowId) {
        triggerWorkflow(workflowId, EtlRunTrigger.SCHEDULE.name());
    }

    private void triggerWorkflow(Long workflowId, String triggerType) {
        EtlWorkflow workflow = workflowRepository.findById(workflowId).orElse(null);
        if (workflow == null || !Boolean.TRUE.equals(workflow.getEnabled())
                || !cronPresent(workflow.getCronExpression())
                || !validCron(workflow.getCronExpression())) {
            // A cron firing racing a disable can still reach here after the trigger was
            // cancelled; never start (or queue) a scheduled run for a disabled workflow.
            cancelWorkflow(workflowId);
            return;
        }
        if (currentCronChanged(workflowId, workflowScheduledCrons, workflow.getCronExpression())) {
            refreshWorkflow(workflowId);
            return;
        }
        if (workflowRunner.isRunning(workflowId)) {
            handleBusyWorkflow(workflow, triggerType);
            return;
        }
        try {
            workflowRunner.start(workflow, triggerType);
        } catch (RuntimeException e) {
            if (workflowRunner.isRunning(workflowId)) {
                handleBusyWorkflow(workflow, triggerType);
            } else {
                log.warn("Scheduled ETL workflow {} could not start: {}", workflowId,
                        e.getMessage());
            }
        }
    }

    /**
     * Every cluster node registers its own cron trigger, so the same scheduled firing races
     * on all of them. The loser of {@code workflowRunner.start} sees the winner's brand-new
     * RUNNING run and must not treat that as an already-running workflow to queue behind —
     * that would execute one cron firing twice. A genuine previous run (older, or started by
     * a manual click) still queues as configured.
     */
    private static final long SAME_FIRING_WINDOW_MS = 5_000L;

    private boolean sameFiringAlreadyStarted(Long workflowId, String triggerType) {
        if (!"SCHEDULE".equals(triggerType) && !"MISFIRE".equals(triggerType)) {
            return false;
        }
        com.qqmu.jync.model.EtlWorkflowRun active = workflowRuns
                .findFirstByWorkflowIdAndStatusOrderByIdDesc(workflowId,
                        com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING)
                .orElse(null);
        if (active == null || active.getStartedAt() == null
                || !triggerType.equals(active.getTriggerType())) {
            return false;
        }
        return Math.abs(System.currentTimeMillis() - active.getStartedAt().toEpochMilli())
                <= SAME_FIRING_WINDOW_MS;
    }

    /** SKIP (default) logs and forgets; QUEUE remembers at most one pending scheduled firing. */
    private void handleBusyWorkflow(com.qqmu.jync.model.EtlWorkflow workflow,
                                    String triggerType) {
        if (workflow.concurrencyPolicyOrDefault()
                == com.qqmu.jync.model.EtlWorkflowConcurrencyPolicy.QUEUE
                && ("SCHEDULE".equals(triggerType) || "MISFIRE".equals(triggerType))) {
            if (sameFiringAlreadyStarted(workflow.getId(), triggerType)) {
                log.info("ETL workflow {} firing ({}) already started on another node;"
                        + " not queueing a duplicate", workflow.getId(), triggerType);
                return;
            }
            if (workflow.getQueuedAt() == null) {
                int updated = workflowRepository.queueIfIdle(workflow.getId(),
                        java.time.Instant.now(), triggerType);
                if (updated > 0) {
                    log.info("ETL workflow {} schedule fired while running; queued one pending"
                            + " run ({})", workflow.getId(), triggerType);
                    if (workflowRunner != null) {
                        try {
                            workflowRunner.startQueuedWhenIdle(workflow.getId());
                        } catch (RuntimeException e) {
                            log.debug("Queued ETL workflow {} could not start immediately: {}",
                                    workflow.getId(), e.toString());
                        }
                    }
                } else {
                    log.info("ETL workflow {} schedule fired while running but is no longer"
                            + " idle/enabled; not queueing", workflow.getId());
                }
            } else {
                log.info("ETL workflow {} schedule fired while running and a queued run is "
                        + "already pending; skipping", workflow.getId());
            }
            return;
        }
        log.info("ETL workflow {} schedule fired while a run is still active; skipping",
                workflow.getId());
    }

    /** Converges the registered trigger with the task's current enabled flag and cron. */
    public synchronized void refresh(Long taskId) {
        cancel(taskId);
        EtlTask task = taskRepository.findById(taskId).orElse(null);
        if (task == null || !shouldSchedule(task)) {
            return;
        }
        try {
            String cron = normalizedCron(task.getCronExpression());
            ScheduledFuture<?> future = scheduler.schedule(
                    () -> trigger(taskId), new CronTrigger(cron));
            scheduled.put(taskId, future);
            scheduledCrons.put(taskId, cron);
            log.info("ETL task {} scheduled with cron {}", taskId, cron);
        } catch (RuntimeException e) {
            log.warn("ETL task {} could not be scheduled: {}", taskId, e.getMessage());
        }
    }

    /** Converges the registered trigger with the batch's current enabled flag and cron. */
    public synchronized void refreshBatch(Long batchId) {
        cancelBatch(batchId);
        EtlBatch batch = batchRepository.findById(batchId).orElse(null);
        if (batch == null || !shouldSchedule(batch)) {
            return;
        }
        try {
            String cron = normalizedCron(batch.getCronExpression());
            ScheduledFuture<?> future = scheduler.schedule(
                    () -> triggerBatch(batchId), new CronTrigger(cron));
            batchScheduled.put(batchId, future);
            batchScheduledCrons.put(batchId, cron);
            log.info("ETL batch {} scheduled with cron {}", batchId, cron);
        } catch (RuntimeException e) {
            log.warn("ETL batch {} could not be scheduled: {}", batchId, e.getMessage());
        }
    }

    /**
     * A stale trigger firing just after a cron edit refreshes instead of running at the old
     * time. Null means the trigger was not registered by this scheduler (direct test call).
     */
    private static boolean currentCronChanged(Long id, Map<Long, String> registered,
                                              String currentCron) {
        String previous = registered.get(id);
        return previous != null && !previous.equals(normalizedCron(currentCron));
    }

    /**
     * A member's schedule belongs to its batch, so a member row never registers a trigger of
     * its own even if an old row still carries an enabled flag.
     */
    static boolean shouldSchedule(EtlTask task) {
        return task.getBatchId() == null
                && Boolean.TRUE.equals(task.getEnabled())
                && cronPresent(task.getCronExpression());
    }

    static boolean shouldSchedule(EtlBatch batch) {
        return Boolean.TRUE.equals(batch.getEnabled())
                && cronPresent(batch.getCronExpression());
    }

    private static boolean cronPresent(String cron) {
        return cron != null && !cron.isBlank();
    }

    /** One cron firing. */
    void trigger(Long taskId) {
        trigger(taskId, EtlRunTrigger.SCHEDULE);
    }

    private void trigger(Long taskId, EtlRunTrigger trigger) {
        try {
            EtlTask task = taskRepository.findById(taskId).orElse(null);
            if (task == null || !shouldSchedule(task) || !validCron(task.getCronExpression())) {
                // Disabled, deleted, or moved into a batch on another node: a stale local
                // trigger must not start it.
                cancel(taskId);
                return;
            }
            if (currentCronChanged(taskId, scheduledCrons, task.getCronExpression())) {
                refresh(taskId);
                return;
            }
            if (!taskService.submit(taskId, trigger)) {
                // The previous run has not finished. Skipping is right — a second copy would
                // race it — but the operator should be able to see why this firing did nothing.
                log.info("ETL task {} is still running; the scheduled run was skipped", taskId);
            }
        } catch (RuntimeException e) {
            // The scheduler thread only logs what the trigger throws, and a rejected
            // submission (queue full, executor shutting down) would otherwise vanish.
            log.warn("ETL task {} could not be started: {}", taskId, e.getMessage());
        }
    }

    /** One cron firing of a batch. */
    void triggerBatch(Long batchId) {
        triggerBatch(batchId, EtlRunTrigger.SCHEDULE);
    }

    private void triggerBatch(Long batchId, EtlRunTrigger trigger) {
        try {
            EtlBatch batch = batchRepository.findById(batchId).orElse(null);
            if (batch == null || !shouldSchedule(batch) || !validCron(batch.getCronExpression())) {
                cancelBatch(batchId);
                return;
            }
            if (currentCronChanged(batchId, batchScheduledCrons, batch.getCronExpression())) {
                refreshBatch(batchId);
                return;
            }
            if (!batchService.submit(batchId, trigger)) {
                log.info("ETL batch {} is still running; the scheduled run was skipped", batchId);
            }
        } catch (RuntimeException e) {
            log.warn("ETL batch {} could not be started: {}", batchId, e.getMessage());
        }
    }

    /** Next scheduled firing, or null when this task has no live trigger. */
    public Instant nextRun(Long taskId) {
        return next(scheduled.get(taskId));
    }

    public Instant nextBatchRun(Long batchId) {
        return next(batchScheduled.get(batchId));
    }

    private static Instant next(ScheduledFuture<?> future) {
        if (future == null) {
            return null;
        }
        try {
            if (future.isCancelled() || future.isDone()) {
                return null;
            }
            long delay = future.getDelay(TimeUnit.MILLISECONDS);
            return Instant.now().plusMillis(Math.max(0L, delay));
        } catch (RuntimeException e) {
            // A scheduler implementation that cannot answer must not fail a list page.
            return null;
        }
    }

    private void cancel(Long taskId) {
        scheduledCrons.remove(taskId);
        ScheduledFuture<?> future = scheduled.remove(taskId);
        if (future != null) {
            future.cancel(false);
        }
    }

    private void cancelBatch(Long batchId) {
        batchScheduledCrons.remove(batchId);
        ScheduledFuture<?> future = batchScheduled.remove(batchId);
        if (future != null) {
            future.cancel(false);
        }
    }
}
