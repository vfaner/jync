package com.qqmu.jync.service.etl;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.auth.Ownership;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlRunTrigger;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlTargetKind;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.connection.DataSourceManager;

/** CRUD, validation and execution entry points for ETL tasks. */
@Service
public class EtlTaskService {

    private static final Logger log = LoggerFactory.getLogger(EtlTaskService.class);

    private final EtlTaskRepository taskRepository;
    private final EtlRunRepository runRepository;
    private final EtlProgressStore progressStore;
    private final EtlRunControl runControl;
    private final DatabaseConfigService databaseConfigService;
    private final EtlRunner runner;
    /** Optional for hand-built service tests; Spring injects it. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private KafkaEtlRunner kafkaEtlRunner;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.kafka.KafkaTargetService kafkaTargets;
    private final EtlCheckpointStore checkpointStore;
    private final DataSourceManager dataSourceManager;
    private final EtlExecutionGuard guard;
    private final Executor executor;
    private final ApplicationEventPublisher events;
    /** Optional so unit-built services keep their constructor; Spring injects it. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private ApplicationEventPublisher openApiEvents;
    /** Optional so unit-built services keep their constructor; Spring injects it. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.EtlWorkflowNodeRepository workflowNodes;
    /** Optional so unit-built services keep their constructor; Spring injects it. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.EtlBatchRepository batchRepository;

    public EtlTaskService(EtlTaskRepository taskRepository,
                          EtlRunRepository runRepository,
                          EtlProgressStore progressStore,
                          EtlRunControl runControl,
                          DatabaseConfigService databaseConfigService,
                          EtlRunner runner,
                          EtlCheckpointStore checkpointStore,
                          DataSourceManager dataSourceManager,
                          EtlExecutionGuard guard,
                          @Qualifier("etlExecutor") Executor executor,
                          ApplicationEventPublisher events) {
        this.taskRepository = taskRepository;
        this.runRepository = runRepository;
        this.progressStore = progressStore;
        this.runControl = runControl;
        this.databaseConfigService = databaseConfigService;
        this.runner = runner;
        this.checkpointStore = checkpointStore;
        this.dataSourceManager = dataSourceManager;
        this.guard = guard;
        this.executor = executor;
        this.events = events;
    }

    @Transactional(readOnly = true)
    public List<EtlTask> findAll() {
        return taskRepository.findAllByOrderByIdDesc();
    }

    /** The ETL list's task tab: optional name search and status filter, one page at a time. */
    @Transactional(readOnly = true)
    public List<com.qqmu.jync.repository.EtlTaskListRow> searchStandalone(
            String query, String status, List<Long> runningIds,
            org.springframework.data.domain.Pageable pageable) {
        return taskRepository.searchStandalone(query, status, runningIds, pageable);
    }

    @Transactional(readOnly = true)
    public long countStandalone(String query, String status, List<Long> runningIds) {
        return taskRepository.countStandalone(query, status, runningIds);
    }

    /** Task ids this node is running right now (queued runs included). */
    public java.util.Set<Long> locallyRunningTaskIds() {
        return guard.runningTaskIds();
    }

    /** One run for the change-log drill-down. */
    @Transactional(readOnly = true)
    public java.util.Optional<EtlRun> run(Long runId) {
        return runRepository.findById(runId);
    }

    /** Name-only lookup for a batch run's member list; never loads the task SQL bodies. */
    @Transactional(readOnly = true)
    public List<com.qqmu.jync.repository.EtlTaskRepository.NameOption> namesByIds(
            List<Long> ids) {
        return ids.isEmpty() ? List.of() : taskRepository.findNameOptionsByIdIn(ids);
    }

    @Transactional(readOnly = true)
    public Optional<EtlTask> findById(Long id) {
        return taskRepository.findById(id);
    }

    /** The task detail's recent history, newest first; bounded for an old installation. */
    public List<EtlRun> recentRuns(Long taskId) {
        return runRepository.findTop20ByEtlTaskIdOrderByOccurredAtDesc(taskId);
    }

    public List<EtlRun> recentRuns(Long taskId, java.time.Instant since) {
        return since == null ? recentRuns(taskId)
                : runRepository.findTop100ByEtlTaskIdAndOccurredAtAfterOrderByOccurredAtDesc(
                        taskId, since);
    }

    /** Member runs belonging to one batch execution. */
    public List<EtlRun> runsForBatchRun(String batchRunId) {
        return runRepository.findByBatchRunIdOrderByIdAsc(batchRunId);
    }

    /** Live progress for the detail page; empty when the task is not currently copying. */
    public java.util.Optional<com.qqmu.jync.model.EtlProgress> progress(Long taskId) {
        return progressStore.task(taskId);
    }

    /** Successful writes accumulated by this task across its retained history. */
    public long totalRowsWritten(Long taskId) {
        return runRepository.sumSuccessfulAffectedRows(taskId);
    }

    /** The detail page's "last 24 hours" tiles; one aggregate query, no run loading. */
    public com.qqmu.jync.repository.EtlRunSummary summarySince(Long taskId, java.time.Instant since) {
        return runRepository.summaryForTask(taskId, since, java.time.Instant.now());
    }

    /** Requests a cooperative stop; false when this node has no live handle. */
    public boolean cancel(Long taskId) {
        // Request through the metadata store first so a run owned by another node sees it;
        // the local handle makes the same-node case immediate.
        boolean shared = progressStore.requestCancelTask(taskId, "error.etl.cancelled");
        boolean local = runControl.cancelTask(taskId);
        return shared || local;
    }

    @Transactional(readOnly = true)
    public List<DatabaseConfig> connections() {
        return databaseConfigService.findAll();
    }

    public boolean isRunning(Long id) {
        return guard.isRunning(id);
    }

    /**
     * Creates and enables in one transaction. The Open API does both in one call; a refused
     * enable (missing cron, workflow conflict) must not leave the task row behind.
     */
    @Transactional
    public EtlTask createAndEnable(EtlTask task, AccessGuard actor) {
        EtlTask saved = save(task, actor);
        setEnabled(saved.getId(), true, actor);
        return saved;
    }

    @Transactional
    public EtlTask save(EtlTask form, AccessGuard actor) {
        if (form.getTargetKindOrDefault() == EtlTargetKind.KAFKA) {
            // These fields belong to a database target. A form that switched target kind still
            // submits their old values (they stay in the DOM while hidden), and validating them
            // would reject a Kafka task over settings it cannot use.
            form.setPreSql(null);
            form.setPostSql(null);
            form.setResumeKeyColumn(null);
            form.setRangeCondition(null);
        }

        EtlTask entity;
        boolean extractionChanged = true;
        boolean preSqlChanged = false;
        EtlExecutionGuard.MutationLease extractionLease = null;
        EtlExecutionGuard.MutationLease draftBatchLease = null;
        boolean member;
        try {
        if (form.getId() == null) {
            validate(form);
            entity = new EtlTask();
            entity.setEnabled(false);
            entity.setOwnerUsername(actor.username());
            member = false;
        } else {
            entity = taskRepository.findById(form.getId())
                    .orElseThrow(() -> new IllegalArgumentException("error.etl.not.found"));
            actor.requireEditable(entity.getOwnerUsername());
            member = entity.getBatchId() != null;
            if (member && form.isDraft()) {
                // Serialize with batch enable/delete/remove: enabling reads the member list
                // under this same batch lease. Without it a complete batch could be enabled
                // while this save committed a draft member, leaving an enabled batch whose
                // runs always fail on the draft guard.
                draftBatchLease = guard.lockForMutation(
                        EtlBatchService.batchKey(entity.getBatchId()));
                if (!draftBatchLease.acquired()) {
                    throw new IllegalStateException("error.etl.batch.running");
                }
                // A batch member may be saved as a draft (SQL or target still blank). It is
                // kept out of enable/run until completed; every complete task still goes
                // through the full extraction validation below. An enabled batch is refused
                // so it cannot be turned into a batch whose every scheduled run is blocked.
                if (batchRepository != null) {
                    batchRepository.findById(entity.getBatchId())
                            .filter(batch -> Boolean.TRUE.equals(batch.getEnabled()))
                            .ifPresent(batch -> {
                                throw new IllegalArgumentException(
                                        "error.etl.batch.draftWhileEnabled");
                            });
                }
                EtlTaskValidation.validateDraftMemberBasics(form);
            } else {
                validate(form);
            }
            extractionChanged = extractionChanged(entity, form);
            preSqlChanged = !Objects.equals(trimToNull(entity.getPreSql()),
                    trimToNull(form.getPreSql()));
            if (extractionChanged || preSqlChanged) {
                // The runner read its SQL, target and resume key when it started. Clearing the
                // checkpoint now would be undone by the old query's next checkpoint write, and
                // the next run could resume from a watermark the new query never produced.
                // Pre-SQL is skipped on a continuation, so a changed pre-SQL must also
                // invalidate the checkpoint; otherwise the edited setup never runs.
                // The lease is held until this transaction commits, so a run cannot start
                // between the check and the moment the edit becomes visible.
                extractionLease = guard.lockForMutation(form.getId());
                if (!extractionLease.acquired()) {
                    throw new IllegalStateException("error.etl.running.extraction");
                }
            }
        }

        // Membership is set only by the batch service; a form must never move a task into or out
        // of a batch. A member's connections and schedule belong to the batch.
        if (!member && Boolean.TRUE.equals(entity.getEnabled())
                && (form.getCronExpression() == null || form.getCronExpression().isBlank())) {
            // setEnabled refuses to enable without a cron; editing must not produce that state,
            // or the scheduler cancels a task the page still shows as scheduled.
            throw new IllegalArgumentException("error.etl.cron.required");
        }
        if (member) {
            if (!Objects.equals(entity.getSourceDbId(), form.getSourceDbId())
                    || !Objects.equals(entity.getTargetDbId(), form.getTargetDbId())
                    || entity.getTargetKindOrDefault() != form.getTargetKindOrDefault()) {
                throw new IllegalArgumentException("error.etl.batch.connectionsLocked");
            }
            if (form.getTargetTable() != null && !form.getTargetTable().isBlank()) {
                java.util.List<EtlTask> siblings = taskRepository
                        .findByBatchIdOrderByIdAsc(entity.getBatchId()).stream()
                        .filter(sibling -> !Objects.equals(sibling.getId(), entity.getId()))
                        .filter(sibling -> sibling.getTargetTable() != null
                                && !sibling.getTargetTable().isBlank())
                        .toList();
                boolean duplicate;
                if (entity.getTargetKindOrDefault() == EtlTargetKind.KAFKA) {
                    // Compare the RESOLVED topic, not the event-table text: {table} is
                    // sanitized/lower-cased, so "Orders", "orders" and two Chinese table
                    // names can collapse onto one topic without the raw names matching.
                    KafkaTarget kafka = kafkaTargets == null || entity.getTargetDbId() == null
                            ? null : kafkaTargets.find(entity.getTargetDbId()).orElse(null);
                    String schema = databaseConfigService.findById(entity.getSourceDbId())
                            .map(DatabaseConfig::getSchemaName).orElse(null);
                    // A template without {table} intentionally puts every table in one
                    // topic; only a per-table template can collide after sanitizing.
                    boolean perTable = kafka != null
                            && kafka.getTopicTemplate() != null
                            && kafka.getTopicTemplate().contains("{table}");
                    String wantedTopic = kafka == null || !perTable ? null
                            : resolveTopic(kafka, entity.getBatchId(), schema,
                                    form.getTargetTable());
                    duplicate = siblings.stream().anyMatch(sibling -> {
                        if (wantedTopic != null) {
                            try {
                                return wantedTopic.equals(resolveTopic(kafka,
                                        entity.getBatchId(), schema,
                                        sibling.getTargetTable()));
                            } catch (RuntimeException ignored) {
                                // An invalid template is reported by validation below.
                            }
                        }
                        return form.getTargetTable().trim().equalsIgnoreCase(
                                sibling.getTargetTable().trim());
                    });
                } else {
                    // A database member compares the resolved target, not the typed text: a
                    // member may have been saved as "SCHEMA.dst" while this one says "dst".
                    DatabaseConfig memberTarget = databaseConfigService
                            .findById(entity.getTargetDbId())
                            .orElseThrow(() -> new IllegalArgumentException(
                                    "error.etl.target.missing"));
                    String wanted = EtlSqlSupport.targetKey(memberTarget,
                            form.getTargetTable());
                    duplicate = siblings.stream().anyMatch(sibling -> wanted.equals(
                            EtlSqlSupport.targetKey(memberTarget, sibling.getTargetTable())));
                }
                if (duplicate) {
                    throw new IllegalArgumentException("error.etl.batch.duplicateTarget");
                }
            }
        }

        // The form may name any existing connection; only the caller's own are a legal
        // reference. validate() above already refused a missing one.
        databaseConfigService.findById(form.getSourceDbId())
                .ifPresent(db -> Ownership.requireReferenceable(
                        db.getOwnerUsername(), db.getName(), actor));
        if (form.getTargetKindOrDefault() == EtlTargetKind.KAFKA) {
            KafkaTarget kafka = kafkaTargets == null || form.getTargetDbId() == null
                    ? null : kafkaTargets.find(form.getTargetDbId()).orElse(null);
            if (kafka == null) {
                throw new IllegalArgumentException("error.etl.kafka.target.missing");
            }
            Ownership.requireReferenceable(kafka.getOwnerUsername(), kafka.getName(), actor);
        } else {
            databaseConfigService.findById(form.getTargetDbId())
                    .ifPresent(db -> Ownership.requireReferenceable(
                            db.getOwnerUsername(), db.getName(), actor));
        }

        entity.setName(form.getName().trim());
        entity.setDescription(trimToNull(form.getDescription()));
        entity.setSourceDbId(form.getSourceDbId());
        entity.setTargetDbId(form.getTargetDbId());
        entity.setTargetKind(form.getTargetKindOrDefault());
        if (nativeMongo(form.getSourceDbId())) {
            // A native Mongo task has no extraction SQL, but the column is NOT NULL in
            // existing installations, so it stores the empty string instead.
            entity.setSourceSql("");
            entity.setSourceCollection(form.getSourceCollection().trim());
            entity.setSourceFilter(trimToNull(form.getSourceFilter()));
        } else {
            String sourceSql = trimToNull(form.getSourceSql());
            entity.setSourceSql(sourceSql != null ? sourceSql
                    : member ? EtlTask.DRAFT_PLACEHOLDER : "");
            // Switching back to a SQL source must not leave a Mongo collection behind.
            entity.setSourceCollection(null);
            entity.setSourceFilter(null);
        }
        String targetTable = trimToNull(form.getTargetTable());
        entity.setTargetTable(targetTable != null ? targetTable
                : member ? EtlTask.DRAFT_PLACEHOLDER : "");
        entity.setWriteMode(form.getWriteMode() == null
                ? EtlWriteMode.OVERWRITE : form.getWriteMode());
        entity.setRangeCondition(trimToNull(form.getRangeCondition()));
        entity.setResumeKeyColumn(trimToNull(form.getResumeKeyColumn()));
        entity.setUpsertKeyColumns(trimToNull(form.getUpsertKeyColumns()));
        entity.setPreSql(trimToNull(form.getPreSql()));
        entity.setPostSql(trimToNull(form.getPostSql()));
        entity.setVariables(trimToNull(form.getVariables()));
        // A member never schedules itself: the batch owns the cron and the enabled flag.
        entity.setCronExpression(member ? null : trimToNull(form.getCronExpression()));
        if (member) {
            entity.setEnabled(false);
        }
        entity.setTimeoutSeconds(form.getTimeoutSeconds());
        if (extractionChanged) {
            // A new task or a changed extraction is a new series: its first run reads 0.
            // ${runIndex} answers "how many runs has this query had", not "how many has this
            // row" — carrying the old query's count into an unrelated one would be a lie.
            entity.setRunIndex(0);
            // The new extraction has no successful run yet, so ${lastSuccessStart} must not
            // keep the old query's watermark.
            entity.setLastSuccessStart(null);
        }

        EtlTask saved = taskRepository.save(entity);
        if (saved.getId() != null && (extractionChanged || preSqlChanged)) {
            // A resume position only means something for the SQL/table it was produced by,
            // and a continuation skips pre-SQL, so a changed pre-SQL needs a fresh run too.
            checkpointStore.clear(saved.getId());
        }
        events.publishEvent(new EtlTaskChangedEvent(saved.getId(), false));
        return saved;
        } finally {
            // No-op inside a transaction (it releases in afterCompletion, after commit);
            // releases immediately for a hand-built caller without one. Wrapping the whole
            // post-acquisition path also releases on validation/ownership failures.
            if (extractionLease != null) {
                extractionLease.close();
            }
            if (draftBatchLease != null) {
                draftBatchLease.close();
            }
        }
    }

    @Transactional
    public void setEnabled(Long id, boolean enabled, AccessGuard actor) {
        EtlTask task = taskRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.not.found"));
        actor.requireEditable(task.getOwnerUsername());
        if (task.getBatchId() != null) {
            throw new IllegalStateException("error.etl.batch.managed");
        }
        if (enabled && workflowNodes != null && !workflowNodes.findByTaskId(id).isEmpty()) {
            // Enabling would add an independent cron beside the workflow's runs. Disabling
            // must always be allowed: it is the way to stop exactly that interleaving the
            // workflow editor warns about.
            throw new IllegalStateException("error.etl.workflow.inUse");
        }
        if (enabled) {
            if (task.getCronExpression() == null || task.getCronExpression().isBlank()) {
                throw new IllegalArgumentException("error.etl.cron.required");
            }
            // Save rejects an invalid cron, but a row written before that check existed can
            // still carry one. The scheduler would refuse its trigger and only log a warning,
            // leaving the page showing a task that is "enabled" and never fires — refuse here,
            // where the operator can see why.
            if (task.getCronExpression().trim().length() > 128) {
                throw new IllegalArgumentException("error.etl.cron.tooLong");
            }
            if (!CronExpression.isValidExpression(task.getCronExpression().trim())) {
                throw new IllegalArgumentException("error.etl.cron.invalid");
            }
        }
        taskRepository.updateEnabled(id, enabled, java.time.Instant.now());
        task.setEnabled(enabled);
        events.publishEvent(new EtlTaskChangedEvent(id, false));
    }

    @Transactional
    public void delete(Long id, AccessGuard actor) {
        EtlTask task = taskRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.not.found"));
        actor.requireEditable(task.getOwnerUsername());
        if (task.getBatchId() != null) {
            throw new IllegalStateException("error.etl.batch.managed");
        }
        if (workflowNodes != null && !workflowNodes.findByTaskId(id).isEmpty()) {
            // Workflow nodes store a plain task id (no foreign key); deleting the task would
            // leave a node that can only fail at run time. Same rule as a batch member:
            // detach it from the workflow first.
            throw new IllegalStateException("error.etl.workflow.inUse");
        }
        // The key is held until commit, not checked and dropped: a run starting after a plain
        // isLeased() check would have its checkpoint cleared under it and its lease row
        // discarded by the delete. A start during the delete now fails instead.
        try (EtlExecutionGuard.MutationLease lease = guard.lockForMutation(id)) {
            if (!lease.acquired()) {
                throw new IllegalStateException("error.etl.running");
            }
            checkpointStore.clear(id);
            taskRepository.deleteById(id);
        }
        EtlPathStats.evictTask(id);
        events.publishEvent(new EtlTaskChangedEvent(id, true));
    }

    /** Loads the task and refuses it unless the caller may edit it. */
    public EtlTask requireEditable(Long id, AccessGuard actor) {
        EtlTask task = taskRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.not.found"));
        actor.requireEditable(task.getOwnerUsername());
        return task;
    }

    /**
     * Queues one run and returns immediately. Returns false when the task is already running
     * or no executor slot is free, so the caller can tell the operator nothing was started.
     *
     * <p>No actor: the scheduler submits too, and it has no request identity. Callers that
     * answer a request must ask {@link #requireEditable(Long, AccessGuard)} first.
     */
    public boolean submit(Long id) {
        return submit(id, EtlRunTrigger.MANUAL);
    }

    /** Queues one run and records who asked for it (manual button or cron firing). */
    public boolean submit(Long id, EtlRunTrigger trigger) {
        if (!guard.tryAcquire(id)) {
            // A scheduled firing races on every cluster node: the losing nodes only see a
            // live lease elsewhere and must not add a bogus SKIPPED history row. A local
            // already-running task (or a manual click) keeps its visible skip record.
            if (trigger == EtlRunTrigger.MANUAL || guard.isRunning(id)) {
                recordSkipped(id, trigger, "already running");
            }
            return false;
        }
        EtlRunControl.Handle control = null;
        try {
            // Register before queueing, not inside the worker: the list reads "running" from
            // the guard the moment submit succeeds, so a queued run must already have a handle
            // for the cancel button to reach. (The worker may wait behind two long runs.)
            EtlTask queuedTask = taskRepository.findById(id).orElse(null);
            if (queuedTask != null && queuedTask.isDraft()) {
                throw new IllegalArgumentException("error.etl.batch.memberDraft");
            }
            Long batchId = queuedTask == null ? null : queuedTask.getBatchId();
            control = runControl.registerTask(id, batchId);
            // A shared row from submit time makes the queued run visible (and cancelable)
            // on other nodes before a worker picks it up.
            progressStore.queueTask(id, batchId, trigger, Instant.now(), control.runToken());
            EtlRunControl.Handle queued = control;
            executor.execute(() -> {
                try {
                    execute(id, trigger, queued);
                } catch (RuntimeException e) {
                    log.warn("ETL task {} crashed outside the copy loop: {}", id, e.getMessage());
                    // Logging alone would leave the previous successful run on display, as if
                    // this trigger had never happened.
                    recordFailure(id, "error.etl.task.crashed:"
                            + (e.getMessage() == null ? e.toString() : e.getMessage()),
                            trigger, null);
                } finally {
                    // executeWithin already releases; this also covers a failure before it ran.
                    // Token-scoped so a stale worker cannot delete a newer run's progress row.
                    progressStore.finishTask(id, queued.runToken());
                    runControl.release(queued);
                    guard.release(id);
                }
            });
            return true;
        } catch (RejectedExecutionException e) {
            // The queue is full. Releasing the guard matters more than the message: otherwise
            // the task would read as running until restart.
            if (control != null) {
                runControl.release(control);
                progressStore.finishTask(id, control.runToken());
            } else {
                progressStore.finishTask(id);
            }
            recordSkipped(id, trigger, "queue full");
            guard.release(id);
            throw new IllegalStateException("error.etl.queue.full");
        } catch (RuntimeException e) {
            if (control != null) {
                runControl.release(control);
                progressStore.finishTask(id, control.runToken());
            } else {
                progressStore.finishTask(id);
            }
            guard.release(id);
            throw e;
        }
    }

    private boolean batchCanceled(EtlTask task, String batchRunId) {
        return task.getBatchId() != null && batchRunId != null
                && progressStore.isBatchCancelRequested(task.getBatchId(), batchRunId);
    }

    /** A trigger that could not start is still visible in history, without replacing lastRun. */
    private void recordSkipped(Long taskId, EtlRunTrigger trigger, String reason) {
        recordSkipped(taskId, trigger, reason, null);
    }

    /**
     * Records a batch member skipped because it was already running, linked to the batch run
     * so the run detail shows it and a retry can retry it.
     */
    void recordBatchSkipped(Long taskId, String reason, EtlRunTrigger trigger,
                            String batchRunId) {
        if (taskId == null) {
            return;
        }
        recordSkipped(taskId, trigger, reason, batchRunId);
    }

    private void recordSkipped(Long taskId, EtlRunTrigger trigger, String reason,
                               String batchRunId) {
        try {
            EtlTask task = taskRepository.findById(taskId).orElse(null);
            if (task == null) {
                return;
            }
            Instant now = Instant.now();
            EtlRun run = new EtlRun();
            run.setEtlTaskId(taskId);
            run.setSuccess(false);
            run.setSkipped(true);
            run.setSkipReason(reason);
            run.setStartedAt(now);
            run.setDurationMs(0L);
            run.setBatchRunId(batchRunId);
            run.setTriggerType((trigger == null ? EtlRunTrigger.MANUAL : trigger).name());
            run.setOccurredAt(now);
            runRepository.save(run);
            log.debug("ETL task {} trigger skipped ({}); recorded in history", taskId, reason);
        } catch (RuntimeException e) {
            log.warn("Could not record the skipped ETL trigger for {}: {}",
                    taskId, e.getMessage());
        }
    }

    /** Runs synchronously; used by tests and by the submit wrapper above. */
    public EtlRunResult execute(Long id) {
        return execute(id, EtlRunTrigger.MANUAL);
    }

    public EtlRunResult execute(Long id, EtlRunTrigger trigger) {
        return execute(id, trigger, null);
    }

    /** Workflow-run scoped pools; null outside a workflow node execution. */
    private static final ThreadLocal<EtlConnectionProvider> SCOPED_CONNECTIONS =
            new ThreadLocal<>();

    static void runWithScopedConnections(EtlConnectionProvider connections, Runnable action) {
        EtlConnectionProvider previous = SCOPED_CONNECTIONS.get();
        SCOPED_CONNECTIONS.set(connections);
        try {
            action.run();
        } finally {
            if (previous == null) {
                SCOPED_CONNECTIONS.remove();
            } else {
                SCOPED_CONNECTIONS.set(previous);
            }
        }
    }

    /** Opens a run-scoped connection provider; the workflow coordinator closes it at run end. */
    EtlConnections openConnections() {
        return new EtlConnections(dataSourceManager);
    }

    EtlConnections openConnections(int maxPoolSize) {
        return new EtlConnections(dataSourceManager, maxPoolSize);
    }

    private EtlRunResult execute(Long id, EtlRunTrigger trigger, EtlRunControl.Handle control) {
        EtlConnectionProvider scoped = SCOPED_CONNECTIONS.get();
        if (scoped != null) {
            return executeWithin(id, scoped, trigger, null, control);
        }
        try (EtlConnections connections = new EtlConnections(dataSourceManager)) {
            return executeWithin(id, connections, trigger, null, control);
        }
    }

    /**
     * Runs one task on connections owned by the caller. A batch creates one
     * {@link EtlConnections} for all of its members, so the workers share the source and target
     * pools instead of opening a fresh pair per table.
     */
    public EtlRunResult executeWithin(Long id, EtlConnectionProvider connections) {
        return executeWithin(id, connections, EtlRunTrigger.MANUAL, null);
    }

    public EtlRunResult executeWithin(Long id, EtlConnectionProvider connections,
                                      EtlRunTrigger trigger, String batchRunId) {
        return executeWithin(id, connections, trigger, batchRunId, null);
    }

    /**
     * @param provided a handle registered by {@link #submit} before the run was queued, so a
     *                 cancel that arrives while it waits is visible to this execution; null
     *                 makes this call register its own
     */
    EtlRunResult executeWithin(Long id, EtlConnectionProvider connections,
                               EtlRunTrigger trigger, String batchRunId,
                               EtlRunControl.Handle provided) {
        EtlTask task = taskRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.not.found"));
        Instant startedAt = Instant.now();
        EtlRunControl.Handle control = provided != null
                ? provided : runControl.registerTask(id, task.getBatchId());
        EtlRunResult result;
        try {
            if (guard.isTaskLeaseLost(id)) {
                // Another node owns this task now; running would write the same target twice.
                result = EtlRunResult.failure(0, 0, EtlRunResult.Side.PROGRAM,
                        "error.etl.leaseLost");
            } else if (control.isCancelled()
                    || progressStore.isTaskCancelRequested(id, control.runToken())
                    || batchCanceled(task, batchRunId)) {
                // Canceled while queued: opening the pools and running pre-SQL would only do
                // work the operator already stopped. The shared checks cover a cancel written
                // on another node after this run was picked but before its user poll ran.
                result = EtlRunResult.canceled(0, 0,
                        control.isCancelled() ? control.cancelReason() : "error.etl.cancelled");
            } else if (task.isDraft()) {
                // Last-resort guard for a member that became a draft after queueing or was
                // started through a path that predates submit's check.
                result = EtlRunResult.failure(0, 0, EtlRunResult.Side.PROGRAM,
                        "error.etl.batch.memberDraft");
            } else {
                progressStore.startTask(id, task.getBatchId(), trigger, batchRunId, startedAt,
                        control.runToken());
                try {
                    DatabaseConfig source = databaseConfigService.findById(task.getSourceDbId())
                            .orElseThrow(() ->
                                    new IllegalArgumentException("error.etl.source.missing"));
                    if (task.getTargetKindOrDefault() == EtlTargetKind.KAFKA) {
                        if (kafkaEtlRunner == null) {
                            throw new IllegalArgumentException(
                                    "error.etl.kafka.runnerUnavailable");
                        }
                        result = kafkaEtlRunner.run(task, source, task.getTargetDbId(),
                                connections,
                                (rowsRead, rowsWritten) ->
                                        progressStore.updateTask(id, task.getBatchId(), rowsRead, rowsWritten),
                                control, () -> !guard.isTaskLeaseLost(id));
                    } else {
                        DatabaseConfig target = databaseConfigService.findById(
                                        task.getTargetDbId())
                                .orElseThrow(() ->
                                        new IllegalArgumentException("error.etl.target.missing"));
                        result = runner.run(task, source, target, connections,
                                (rowsRead, rowsWritten) ->
                                        progressStore.updateTask(id, task.getBatchId(), rowsRead, rowsWritten),
                                control, () -> !guard.isTaskLeaseLost(id));
                    }
                } catch (IllegalArgumentException e) {
                    result = EtlRunResult.failure(0, 0, EtlRunResult.Side.PROGRAM, e.getMessage());
                }
            }
        } finally {
            progressStore.finishTask(id, control.runToken());
            runControl.release(control);
        }

        if (guard.isTaskLeaseLost(id) && result.success()) {
            result = EtlRunResult.failure(result.rowsRead(), result.rowsWritten(),
                    EtlRunResult.Side.PROGRAM, "error.etl.leaseLost");
        }
        record(id, result, startedAt, trigger, batchRunId);
        return result;
    }

    /**
     * Records a failure the batch runner caught outside the copy loop, so a crashed member still
     * leaves a failed last-run and one failed history row rather than appearing never to have run.
     */
    boolean recordFailure(Long taskId, String detail) {
        return recordFailure(taskId, detail, EtlRunTrigger.MANUAL, null);
    }

    /**
     * @return true when the failed run was durably recorded (or the task no longer exists,
     *         so there is nothing to record); false tells crash recovery to keep the
     *         progress row and retry instead of silently losing the failure.
     */
    boolean recordFailure(Long taskId, String detail, EtlRunTrigger trigger, String batchRunId) {
        try {
            return record(taskId, EtlRunResult.failure(0, 0, EtlRunResult.Side.PROGRAM, detail),
                    Instant.now(), trigger, batchRunId);
        } catch (RuntimeException e) {
            // Bookkeeping must not turn one crash into two: the caller is already reporting it.
            log.warn("Could not record the ETL failure for task {}: {}", taskId, e.getMessage());
            return false;
        }
    }

    /**
     * Applies the outcome to the task row as it stands now, not to the entity the run loaded
     * before it started. A run can last minutes; an edit saved meanwhile bumps {@code @Version},
     * and writing the pre-run snapshot back would then lose the edit or fail the merge — and the
     * caller's crash handler would report a run that copied every row as FAILED.
     */
    private boolean record(Long taskId, EtlRunResult result, Instant startedAt,
                           EtlRunTrigger trigger, String batchRunId) {
        EtlTask task = taskRepository.findById(taskId).orElse(null);
        if (task == null) {
            log.debug("ETL task {} was deleted during its run; nothing to record", taskId);
            return true;
        }
        Instant finishedAt = Instant.now();

        // The task row only keeps the latest outcome; the dashboard's ETL line needs the
        // history, so every run leaves one row behind. Save the history first: a concurrent
        // edit bumping @Version must not drop the run that just finished.
        EtlRun run = new EtlRun();
        run.setEtlTaskId(task.getId());
        run.setSuccess(result.success());
        run.setCanceled(result.canceled());
        run.setAffectedRows((int) Math.min(Integer.MAX_VALUE, result.rowsWritten()));
        run.setRowsRead(Math.min(Integer.MAX_VALUE, result.rowsRead()));
        run.setStartedAt(startedAt);
        run.setDurationMs(Math.max(0L, java.time.Duration.between(startedAt, finishedAt).toMillis()));
        run.setTriggerType((trigger == null ? EtlRunTrigger.MANUAL : trigger).name());
        run.setBatchRunId(batchRunId);
        run.setOccurredAt(finishedAt);
        boolean historySaved = true;
        try {
            runRepository.save(run);
        } catch (RuntimeException e) {
            historySaved = false;
            log.warn("Could not record the ETL run history for task {}: {}", task.getId(), e.getMessage());
        }

        applyOutcome(task, result, startedAt, finishedAt);
        boolean taskSaved = true;
        try {
            taskRepository.save(task);
        } catch (RuntimeException first) {
            // An edit committed between our read and save bumps @Version. Re-read once and
            // apply the outcome to the new row; never let the task conflict hide the run.
            log.warn("Could not update ETL task {} after its run; retrying on a fresh row: {}",
                    taskId, first.getMessage());
            EtlTask fresh = taskRepository.findById(taskId).orElse(null);
            if (fresh != null) {
                applyOutcome(fresh, result, startedAt, finishedAt);
                try {
                    taskRepository.save(fresh);
                } catch (RuntimeException second) {
                    taskSaved = false;
                    log.warn("Could not update ETL task {} after its run: {}",
                            taskId, second.getMessage());
                }
            }
        }
        if (openApiEvents != null) {
            openApiEvents.publishEvent(new com.qqmu.jync.service.openapi.OpenApiEvent(
                    com.qqmu.jync.service.openapi.OpenApiEvent.ETL_RUN_FINISHED,
                    "etl-task", task.getId(), run.getId(), result.success(),
                    java.util.Map.of(
                            "rowsRead", result.rowsRead(),
                            "rowsWritten", result.rowsWritten(),
                            "trigger", (trigger == null ? EtlRunTrigger.MANUAL : trigger).name(),
                            "batchRunId", batchRunId == null ? "" : batchRunId)));
        }
        return historySaved && taskSaved;
    }

    private static void applyOutcome(EtlTask task, EtlRunResult result, Instant startedAt,
                                     Instant finishedAt) {
        if (result.success()) {
            // Only a successful run consumes a number: the retry of a failed run must read the
            // same value the failed attempt did, or the window it never loaded is skipped.
            task.setRunIndex((task.getRunIndex() == null ? 0 : task.getRunIndex()) + 1);
            // The watermark is this successful run's START, not its finish: rows changed while
            // the query was running then fall into the next run's window, and the overlap is
            // absorbed by idempotent UPSERT/overwrite semantics.
            task.setLastSuccessStart(startedAt);
        }
        task.setLastRunTime(finishedAt);
        task.setLastRunSuccess(result.success());
        // Columns the existing target lacks are skipped, not failed; the summary names them so
        // the page shows why fewer columns were written than the extraction selects.
        String skipped = result.skippedColumns().isEmpty()
                ? "" : " skipped=" + String.join(",", result.skippedColumns());
        task.setLastRunResult(result.canceled()
                ? "CANCELED read=" + result.rowsRead() + " written=" + result.rowsWritten()
                + skipped + " error=" + result.errorMessage()
                : result.success()
                ? "SUCCESS read=" + result.rowsRead() + " written=" + result.rowsWritten() + skipped
                : "FAILED side=" + result.failureSide() + skipped
                + " error=" + result.errorMessage());
    }

    // --- validation ---------------------------------------------------------------------

    private void validate(EtlTask task) {
        if (task.getName() == null || task.getName().isBlank()) {
            throw new IllegalArgumentException("error.etl.name.required");
        }
        if (task.getName().trim().length() > 128) {
            throw new IllegalArgumentException("error.etl.name.tooLong");
        }
        if (task.getDescription() != null && task.getDescription().trim().length() > 512) {
            throw new IllegalArgumentException("error.etl.description.tooLong");
        }
        if (task.getTargetKindOrDefault() == EtlTargetKind.KAFKA) {
            EtlTaskValidation.validateKafkaExtraction(task, databaseConfigService);
        } else {
            EtlTaskValidation.validateExtraction(task, databaseConfigService);
        }
        if (task.getCronExpression() != null && !task.getCronExpression().isBlank()) {
            String cron = task.getCronExpression().trim();
            if (cron.length() > 128) {
                throw new IllegalArgumentException("error.etl.cron.tooLong");
            }
            if (!CronExpression.isValidExpression(cron)) {
                throw new IllegalArgumentException("error.etl.cron.invalid");
            }
        }
        if (task.getTimeoutSeconds() != null && task.getTimeoutSeconds() < 0) {
            throw new IllegalArgumentException("error.etl.timeout.invalid");
        }
    }

    private boolean nativeMongo(Long sourceDbId) {
        return EtlTaskValidation.isNativeMongo(
                databaseConfigService.findById(sourceDbId).orElse(null));
    }

    private static boolean extractionChanged(EtlTask before, EtlTask after) {
        boolean renamed = !Objects.equals(trim(before.getName()), trim(after.getName()));
        return (renamed && (usesTaskName(before) || usesTaskName(after)))
                // ${taskName} is a built-in SQL variable: only a task whose SQL actually
                // references it changes its row set on rename. A plain rename must not
                // discard a resume checkpoint or block a running task.
                || !Objects.equals(before.getSourceDbId(), after.getSourceDbId())
                || !Objects.equals(before.getTargetDbId(), after.getTargetDbId())
                || before.getTargetKindOrDefault() != after.getTargetKindOrDefault()
                // A blank SQL and a missing one are the same absence: a Mongo task stores ""
                // and its edit form sends null, which must not read as an extraction change.
                || !Objects.equals(trimToNull(before.getSourceSql()), trimToNull(after.getSourceSql()))
                || !Objects.equals(trim(before.getSourceCollection()), trim(after.getSourceCollection()))
                || !Objects.equals(trimToNull(before.getSourceFilter()), trimToNull(after.getSourceFilter()))
                // The definitions decide what the query asks for just as much as the SQL does.
                || !Objects.equals(trimToNull(before.getVariables()), trimToNull(after.getVariables()))
                || !Objects.equals(trimToNull(before.getTargetTable()), trimToNull(after.getTargetTable()))
                || before.getWriteModeOrDefault() != after.getWriteModeOrDefault()
                || !Objects.equals(trim(before.getRangeCondition()), trim(after.getRangeCondition()))
                || !Objects.equals(trim(before.getResumeKeyColumn()), trim(after.getResumeKeyColumn()))
                || !Objects.equals(trim(before.getUpsertKeyColumns()),
                        trim(after.getUpsertKeyColumns()));
    }

    private static boolean usesTaskName(EtlTask task) {
        // Uses the shared reference scanner so an overridden ${taskName} does not make a
        // rename look like an extraction change, and a literal inside a variable value is
        // not mistaken for a reference (values are never re-scanned).
        return EtlSqlVariables.references(task, true, "taskName");
    }

    private static String trim(String value) {
        return value == null ? null : value.trim();
    }

    private static String trimToNull(String value) {
        String trimmed = trim(value);
        return trimmed == null || trimmed.isEmpty() ? null : trimmed;
    }

    /** Duplicate detection must use the alphabet of the target's MQ type. */
    private static String resolveTopic(KafkaTarget target, Long projectId, String schema,
                                       String table) {
        return target.getMqTypeOrDefault() == com.qqmu.jync.model.MqType.ROCKETMQ
                ? com.qqmu.jync.service.kafka.RocketMqTopics.resolve(
                        target.getTopicTemplate(), projectId, schema, table)
                : com.qqmu.jync.service.kafka.KafkaTopics.resolve(
                        target.getTopicTemplate(), projectId, schema, table);
    }
}
