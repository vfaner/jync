package com.qqmu.jync.service.alert;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.MessageSource;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import com.qqmu.jync.config.SyncProperties;

import com.qqmu.jync.model.AlertCategory;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.EtlTaskRepository.EtlAlertView;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.model.TaskStatus;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.ChangeLogDetailsLocalizer;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.cdc.CdcTargetRepairService;
import com.qqmu.jync.service.connection.DatabaseHealthService;
import com.qqmu.jync.util.DatabaseConnectionErrors;
import com.qqmu.jync.util.DatabaseSpaceErrors;

import lombok.extern.slf4j.Slf4j;

/**
 * The alert rules, each answered from state the application already keeps.
 *
 * <p>Read-only and additive: a signal source that throws costs its own category for that run,
 * never the others. Nothing here starts, stops or retries a sync — that remains the scheduler's
 * and the CDC supervisor's job.
 */
@Service
@Slf4j
public class DefaultAlertSignalCollector implements AlertSignalCollector {

    /** How recent a failure must be to describe a live fault. */
    static final Duration SYNC_FAILURE_WINDOW = Duration.ofMinutes(15);

    /** Failures of one table inside the window that make the table "failing", not blipping. */
    static final int SYNC_FAILURE_THRESHOLD = 3;

    /** A repair has just been logged; a minute of rows is enough to announce each one once. */
    static final Duration DRIFT_WINDOW = Duration.ofMinutes(5);

    /** Consecutive one-minute observations of a disconnected consumer before it is alerted. */
    static final int DISCONNECT_STREAK = 3;

    /** Consecutive failed probes before a connection is alerted; probes run every five minutes. */
    static final int HEALTH_FAILURE_STREAK = 3;

    static final Duration HEALTH_INTERVAL = Duration.ofMinutes(5);

    private final ProjectRepository projectRepository;
    private final ProjectService projectService;
    private final CdcConsumerManager cdcManager;
    private final DatabaseConfigService databaseConfigService;
    private final DatabaseHealthService healthService;
    private final ChangeLogRepository changeLogRepository;
    private final MessageSource messages;
    private final Clock clock;

    /** Optional so hand-built collector tests keep their constructor. */
    @Autowired(required = false)
    private EtlTaskRepository etlTaskRepository;
    @Autowired(required = false)
    private EtlBatchRepository etlBatchRepository;
    @Autowired(required = false)
    private com.qqmu.jync.repository.EtlWorkflowRepository etlWorkflowRepository;
    @Autowired(required = false)
    private com.qqmu.jync.repository.EtlWorkflowRunRepository etlWorkflowRunRepository;
    @Autowired(required = false)
    private com.qqmu.jync.repository.EtlWorkflowNodeRunRepository etlWorkflowNodeRunRepository;
    /** Optional so hand-built collector tests keep their constructor; production injects it. */
    @Autowired(required = false)
    private com.qqmu.jync.service.cdc.CdcBudgetEscalation cdcBudgetEscalation;
    @Autowired(required = false)
    private com.qqmu.jync.repository.MigrationTaskRepository migrationTaskRepository;
    /** Optional so hand-built collector tests keep their constructor. */
    @Autowired(required = false)
    private com.qqmu.jync.service.SystemMetrics systemMetrics;

    /**
     * Turns a parked consumer's stored verdict ("APPLY_STRIKE_OUT: ...") into the same wording
     * the change-log page shows. Optional: hand-built collectors keep their constructor and
     * pass the stored text through unchanged.
     */
    @Autowired(required = false)
    private ChangeLogDetailsLocalizer changeLogDetailsLocalizer;

    /** Optional so hand-built tests keep their constructor; production injects the thresholds. */
    @Autowired(required = false)
    private SyncProperties properties;

    /**
     * Per-node streak counters. They are deliberately in memory: a node that restarts re-earns
     * the streak, which is cheaper than persisting a count that only gates noise.
     */
    private final Map<Long, Integer> disconnectStreak = new ConcurrentHashMap<>();
    /** Consecutive one-minute observations of a live but materially lagging CDC stream. */
    private final Map<Long, Integer> cdcLagStreak = new ConcurrentHashMap<>();
    private final Map<Long, Integer> healthFailureStreak = new ConcurrentHashMap<>();
    private final Set<Long> confirmedUnhealthy = ConcurrentHashMap.newKeySet();
    private final Map<Long, String> healthNames = new ConcurrentHashMap<>();

    /**
     * Prerequisite drift of running CDC sources, observed by the watcher on this node.
     * Optional so hand-built collector tests keep their constructor: without it the
     * category simply never fires.
     */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.cdc.CdcPrereqDriftWatcher prereqDriftWatcher;
    private final Map<Long, String> healthMessages = new ConcurrentHashMap<>();
    private Instant lastHealthCheckAt;

    /**
     * Skipped-DDL counter already announced per project. The counter belongs to one consumer
     * run and resets when that consumer restarts, so a decrease re-arms the rule.
     */
    private final Map<Long, Long> announcedDdlCount = new ConcurrentHashMap<>();
    /** Cumulative in-process escalation counter already announced per project. */
    private final Map<Long, Long> announcedTxBufferEscalations = new ConcurrentHashMap<>();

    @Autowired
    public DefaultAlertSignalCollector(ProjectRepository projectRepository,
                                       ProjectService projectService,
                                       CdcConsumerManager cdcManager,
                                       DatabaseConfigService databaseConfigService,
                                       DatabaseHealthService healthService,
                                       ChangeLogRepository changeLogRepository,
                                       MessageSource messages) {
        this(projectRepository, projectService, cdcManager, databaseConfigService,
                healthService, changeLogRepository, messages, Clock.systemUTC());
    }

    DefaultAlertSignalCollector(ProjectRepository projectRepository,
                                ProjectService projectService,
                                CdcConsumerManager cdcManager,
                                DatabaseConfigService databaseConfigService,
                                DatabaseHealthService healthService,
                                ChangeLogRepository changeLogRepository,
                                MessageSource messages,
                                Clock clock) {
        this.projectRepository = projectRepository;
        this.projectService = projectService;
        this.cdcManager = cdcManager;
        this.databaseConfigService = databaseConfigService;
        this.healthService = healthService;
        this.changeLogRepository = changeLogRepository;
        this.messages = messages;
        this.clock = clock;
    }

    @Override
    public List<AlertEvent> collect(Locale locale) {
        Instant now = clock.instant();
        List<AlertEvent> events = new ArrayList<>();
        collectSyncFailures(now, events, locale);
        collectProjectConditions(now, events, locale);
        // Drift detection and targeted repairs read the same five-minute INFO window; one query
        // serves both, and a failure costs both categories rather than one.
        List<ChangeLog> infoRows = infoWindow(now);
        collectDrift(events, infoRows);
        collectTargetRepairs(events, infoRows);
        collectConnectionHealth(now, events, locale);
        collectEtlConditions(now, events, locale);
        collectWorkflowConditions(now, events);
        collectMigrationConditions(now, events, locale);
        collectDiskPressure(now, events);
        collectPrereqDrift(now, events, locale);
        return events;
    }

    /**
     * A running CDC stream whose source lost a prerequisite it was probed for. The check
     * names double as i18n suffixes (cdc.check.&lt;NAME&gt;), so the detail lists the very
     * labels the connection page shows.
     */
    private void collectPrereqDrift(Instant now, List<AlertEvent> events, Locale locale) {
        if (prereqDriftWatcher == null) {
            return;
        }
        for (com.qqmu.jync.service.cdc.CdcPrereqDriftWatcher.Drift drift
                : prereqDriftWatcher.currentDrift().values()) {
            // MySQL binlog retention is a log-retention risk, not a format/privilege drift:
            // report it under CDC_LOG_RETENTION and keep the prerequisite alert for the rest.
            if (drift.failedChecks().contains(
                    com.qqmu.jync.service.cdc.CdcProbeResult.BINLOG_RETENTION)) {
                String raw = drift.failedDetails().getOrDefault(
                        com.qqmu.jync.service.cdc.CdcProbeResult.BINLOG_RETENTION, "");
                events.add(new AlertEvent(AlertCategory.CDC_LOG_RETENTION, drift.projectId(),
                        drift.projectName(), "", "alert.detail.cdcLogRetentionBinlog",
                        new Object[]{raw}, now));
            }
            String checks = drift.failedChecks().stream()
                    .filter(name -> !com.qqmu.jync.service.cdc.CdcProbeResult.BINLOG_RETENTION
                            .equals(name))
                    .map(name -> messages.getMessage("cdc.check." + name, null, name, locale))
                    .collect(java.util.stream.Collectors.joining(", "));
            if (!checks.isEmpty()) {
                events.add(new AlertEvent(AlertCategory.CDC_PREREQ_DRIFT, drift.projectId(),
                        drift.projectName(), "", "alert.detail.cdcPrereqDrift",
                        new Object[]{checks}, now));
            }
        }
    }

    /** @return the INFO rows of the last {@link #DRIFT_WINDOW}, or null when the read failed */
    private List<ChangeLog> infoWindow(Instant now) {
        try {
            return changeLogRepository.findByChangeTypeAndOccurredAtAfter(
                    ChangeType.INFO, now.minus(DRIFT_WINDOW));
        } catch (RuntimeException e) {
            log.debug("Cannot read recent repairs for alerting: {}", e.toString());
            return null;
        }
    }

    /** ETL has no project row, so these events use projectId 0 and an etl/etl-batch object. */
    private void collectEtlConditions(Instant now, List<AlertEvent> events, Locale locale) {
        Duration staleWindow = Duration.ofHours(24);
        if (etlTaskRepository != null) {
            try {
                for (EtlAlertView task : etlTaskRepository.findAllForAlerting()) {
                    if (!Boolean.TRUE.equals(task.getEnabled()) || !cron(task.getCronExpression())) {
                        continue;
                    }
                    Instant last = task.getLastRunTime();
                    if (last != null && last.isBefore(now.minus(staleWindow))) {
                        events.add(new AlertEvent(AlertCategory.ETL_NOT_RUNNING, 0L,
                                task.getName(), "etl:" + task.getId(),
                                "alert.detail.etlNotRunning",
                                new Object[]{staleWindow.toHours()}, now));
                    } else if (last != null && Boolean.FALSE.equals(task.getLastRunSuccess())) {
                        String result = task.getLastRunResult() == null ? "" : task.getLastRunResult();
                        boolean timeout = result.contains("error.etl.timeout");
                        if (result.startsWith("CANCELED") && !timeout) {
                            // The operator asked for this stop; it is not a fault.
                            continue;
                        }
                        events.add(new AlertEvent(
                                timeout ? AlertCategory.ETL_TIMEOUT : AlertCategory.ETL_FAILURE, 0L,
                                task.getName(), "etl:" + task.getId(),
                                timeout ? "alert.detail.etlTimeout" : "alert.detail.etlFailure",
                                new Object[]{withKnownHint(result, locale)}, now));
                    }
                }
            } catch (RuntimeException e) {
                log.debug("Cannot evaluate ETL task alerts: {}", e.toString());
            }
        }
        if (etlBatchRepository != null) {
            try {
                for (EtlBatch batch : etlBatchRepository.findByEnabledTrue()) {
                    if (!Boolean.TRUE.equals(batch.getEnabled()) || !cron(batch.getCronExpression())) {
                        continue;
                    }
                    Instant last = batch.getLastRunTime();
                    if (last != null && last.isBefore(now.minus(staleWindow))) {
                        events.add(new AlertEvent(AlertCategory.ETL_NOT_RUNNING, 0L,
                                batch.getName(), "etl-batch:" + batch.getId(),
                                "alert.detail.etlNotRunning",
                                new Object[]{staleWindow.toHours()}, now));
                    } else if (last != null && Boolean.FALSE.equals(batch.getLastRunSuccess())) {
                        String result = batch.getLastRunResult() == null ? "" : batch.getLastRunResult();
                        boolean timeout = result.contains("error.etl.timeout");
                        if (result.startsWith("CANCELED") && !timeout) {
                            continue;
                        }
                        boolean partial = result.startsWith("PARTIAL");
                        AlertCategory category = timeout ? AlertCategory.ETL_TIMEOUT
                                : partial ? AlertCategory.ETL_PARTIAL : AlertCategory.ETL_FAILURE;
                        String detail = timeout ? "alert.detail.etlTimeout"
                                : partial ? "alert.detail.etlPartial"
                                : "alert.detail.etlFailure";
                        events.add(new AlertEvent(category, 0L, batch.getName(),
                                "etl-batch:" + batch.getId(), detail,
                                new Object[]{withKnownHint(result, locale)}, now));
                    }
                }
            } catch (RuntimeException e) {
                log.debug("Cannot evaluate ETL batch alerts: {}", e.toString());
            }
        }
    }

    /**
     * Dedicated migration tasks mirror the ETL rules: an enabled scheduled task whose last
     * success is older than the stale window has quietly stopped, and an enabled task whose
     * latest run failed is a live fault. A CANCELLED run is the operator's own stop, not a
     * fault; INTERRUPTED (a crash) is.
     */
    private void collectMigrationConditions(Instant now, List<AlertEvent> events, Locale locale) {
        if (migrationTaskRepository == null) {
            return;
        }
        try {
            Duration staleWindow = Duration.ofHours(24);
            for (com.qqmu.jync.model.MigrationTask task : migrationTaskRepository.findByEnabledTrue()) {
                if (!Boolean.TRUE.equals(task.getEnabled())) {
                    continue;
                }
                Instant last = task.getLastRunTime();
                if (last != null && cron(task.getCronExpression())
                        && last.isBefore(now.minus(staleWindow))) {
                    events.add(new AlertEvent(AlertCategory.MIGRATION_NOT_RUNNING, 0L,
                            task.getName(), "migration:" + task.getId(),
                            "alert.detail.migrationNotRunning",
                            new Object[]{staleWindow.toHours()}, now));
                } else if (last != null && Boolean.FALSE.equals(task.getLastRunSuccess())) {
                    String result = task.getLastRunResult() == null ? "" : task.getLastRunResult();
                    if (result.startsWith("CANCELLED")) {
                        continue;
                    }
                    events.add(new AlertEvent(AlertCategory.MIGRATION_FAILURE, 0L,
                            task.getName(), "migration:" + task.getId(),
                            "alert.detail.migrationFailure",
                            new Object[]{withKnownHint(result, locale)}, now));
                }
            }
        } catch (RuntimeException e) {
            log.debug("Cannot evaluate migration task alerts: {}", e.toString());
        }
    }

    /** Warn before a full volume takes every writer on the node down with it. */
    static final double DISK_PRESSURE_PERCENT = 90.0;

    private void collectDiskPressure(Instant now, List<AlertEvent> events) {
        if (systemMetrics == null) {
            return;
        }
        try {
            com.qqmu.jync.service.SystemMetrics.Snapshot snapshot = systemMetrics.snapshot();
            if (snapshot == null || snapshot.diskPercent() < DISK_PRESSURE_PERCENT) {
                return;
            }
            String volume = snapshot.volumePath() == null || snapshot.volumePath().isBlank()
                    ? "-" : snapshot.volumePath();
            events.add(new AlertEvent(AlertCategory.DISK_PRESSURE, 0L, volume, "",
                    "alert.detail.diskPressure",
                    new Object[]{snapshot.diskPercentText(), snapshot.diskText()}, now));
        } catch (RuntimeException e) {
            log.debug("Cannot evaluate disk pressure: {}", e.toString());
        }
    }

    /**
     * Scheduled workflows get the same two rules scheduled tasks/batches get: the latest run
     * FAILED is a fault, and an enabled cron workflow whose latest run is older than the stale
     * window has quietly stopped. CANCELED is the operator's own doing and RUNNING is not an
     * outcome yet. A workflow that has never run stays quiet — like a never-run task/batch, its
     * first scheduled fire has simply not happened yet, and alerting at creation time would
     * make every new workflow look broken. The latest runs come from one grouped query, not
     * one per workflow.
     *
     * <p>Independently of schedule/outcome, a RUNNING run whose nodes have made no progress
     * for longer than {@code sync.etl.workflow-stuck-ms} raises {@link AlertCategory#WORKFLOW_STUCK}.
     */
    private void collectWorkflowConditions(Instant now, List<AlertEvent> events) {
        if (etlWorkflowRepository == null) {
            return;
        }
        List<com.qqmu.jync.model.EtlWorkflow> workflows;
        try {
            workflows = etlWorkflowRepository.findAllByOrderByNameAsc();
        } catch (RuntimeException e) {
            log.debug("Cannot evaluate workflow alerts: {}", e.toString());
            return;
        }
        if (workflows == null) {
            workflows = List.of();
        }
        Map<Long, String> names = new LinkedHashMap<>();
        for (com.qqmu.jync.model.EtlWorkflow workflow : workflows) {
            names.put(workflow.getId(), workflow.getName());
        }
        collectStuckWorkflows(now, events, names);
        if (etlWorkflowRunRepository == null) {
            return;
        }
        try {
            Duration staleWindow = Duration.ofHours(24);
            List<com.qqmu.jync.model.EtlWorkflow> scheduled = new ArrayList<>();
            for (com.qqmu.jync.model.EtlWorkflow workflow : workflows) {
                if (Boolean.TRUE.equals(workflow.getEnabled())
                        && cron(workflow.getCronExpression())) {
                    scheduled.add(workflow);
                }
            }
            if (scheduled.isEmpty()) {
                return;
            }
            Map<Long, com.qqmu.jync.model.EtlWorkflowRun> latest = new LinkedHashMap<>();
            for (com.qqmu.jync.model.EtlWorkflowRun run : etlWorkflowRunRepository
                    .findLatestTerminalByWorkflowIds(scheduled.stream()
                            .map(com.qqmu.jync.model.EtlWorkflow::getId).toList(),
                            com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING)) {
                latest.put(run.getWorkflowId(), run);
            }
            for (com.qqmu.jync.model.EtlWorkflow workflow : scheduled) {
                com.qqmu.jync.model.EtlWorkflowRun run = latest.get(workflow.getId());
                if (run != null
                        && run.getStatus() == com.qqmu.jync.model.EtlWorkflowRunStatus.FAILED) {
                    events.add(new AlertEvent(AlertCategory.WORKFLOW_FAILURE, 0L,
                            workflow.getName(), "etl-workflow:" + workflow.getId(),
                            "alert.detail.workflowFailure",
                            new Object[]{run.getId()}, now));
                } else if (run != null && run.getStartedAt() != null
                        && run.getStartedAt().isBefore(now.minus(staleWindow))) {
                    events.add(new AlertEvent(AlertCategory.WORKFLOW_NOT_RUNNING, 0L,
                            workflow.getName(), "etl-workflow:" + workflow.getId(),
                            "alert.detail.workflowNotRunning",
                            new Object[]{staleWindow.toHours()}, now));
                }
            }
        } catch (RuntimeException e) {
            log.debug("Cannot evaluate workflow alerts: {}", e.toString());
        }
    }

    /** Default matches {@code sync.etl.workflow-stuck-ms}; used by hand-built collectors. */
    static final long DEFAULT_WORKFLOW_STUCK_MS = 30 * 60_000L;

    private void collectStuckWorkflows(Instant now, List<AlertEvent> events,
                                       Map<Long, String> workflowNames) {
        if (etlWorkflowRunRepository == null) {
            return;
        }
        long stuckMs = properties == null ? DEFAULT_WORKFLOW_STUCK_MS
                : properties.getEtl().getWorkflowStuckMs();
        if (stuckMs <= 0) {
            return;
        }
        List<com.qqmu.jync.model.EtlWorkflowRun> running;
        try {
            running = etlWorkflowRunRepository.findByStatus(
                    com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING);
        } catch (RuntimeException e) {
            log.debug("Cannot list running workflows for alerting: {}", e.toString());
            return;
        }
        if (running == null || running.isEmpty()) {
            return;
        }
        Instant cutoff = now.minusMillis(stuckMs);
        long thresholdMinutes = Math.max(1L, stuckMs / 60_000L);
        for (com.qqmu.jync.model.EtlWorkflowRun run : running) {
            if (run == null || run.getStartedAt() == null) {
                continue;
            }
            Instant lastProgress = run.getStartedAt();
            if (etlWorkflowNodeRunRepository != null) {
                try {
                    List<com.qqmu.jync.model.EtlWorkflowNodeRun> nodes =
                            etlWorkflowNodeRunRepository.findByRunIdOrderByIdAsc(run.getId());
                    if (nodes != null) {
                        for (com.qqmu.jync.model.EtlWorkflowNodeRun node : nodes) {
                            if (node.getStartedAt() != null
                                    && node.getStartedAt().isAfter(lastProgress)) {
                                lastProgress = node.getStartedAt();
                            }
                            if (node.getFinishedAt() != null
                                    && node.getFinishedAt().isAfter(lastProgress)) {
                                lastProgress = node.getFinishedAt();
                            }
                        }
                    }
                } catch (RuntimeException e) {
                    log.debug("Cannot read node progress for workflow run {}: {}",
                            run.getId(), e.toString());
                }
            }
            if (lastProgress.isAfter(cutoff)) {
                continue;
            }
            long idleMinutes = Math.max(1L, Duration.between(lastProgress, now).toMinutes());
            String name = workflowNames.getOrDefault(run.getWorkflowId(),
                    "#" + run.getWorkflowId());
            events.add(new AlertEvent(AlertCategory.WORKFLOW_STUCK, 0L, name,
                    "etl-workflow:" + run.getWorkflowId() + ":run:" + run.getId(),
                    "alert.detail.workflowStuck",
                    new Object[]{run.getId(), idleMinutes, thresholdMinutes}, now));
        }
    }

    private static boolean cron(String expression) {
        return expression != null && !expression.isBlank();
    }

    // ── 同步失败 ────────────────────────────────────────────────────────────────

    private void collectSyncFailures(Instant now, List<AlertEvent> events, Locale locale) {
        List<ChangeLog> rows;
        try {
            rows = changeLogRepository
                    .findBySuccessFalseAndOccurredAtAfter(now.minus(SYNC_FAILURE_WINDOW));
        } catch (RuntimeException e) {
            log.debug("Cannot read recent failures for alerting: {}", e.toString());
            return;
        }
        Map<String, FailureGroup> groups = new LinkedHashMap<>();
        for (ChangeLog row : rows) {
            if (!StringUtils.hasText(row.getObjectName())) {
                continue;
            }
            // A PROJECT-level error is the cycle as a whole; a table-level alert for it would
            // point the reader at a table that may be perfectly fine.
            if (row.getObjectType() == ObjectType.PROJECT) {
                continue;
            }
            String key = row.getProjectId() + "|"
                    + row.getObjectName().toUpperCase(Locale.ROOT);
            FailureGroup group = groups.computeIfAbsent(key,
                    ignored -> new FailureGroup(row.getProjectId(), row.getObjectName()));
            group.count++;
            String error = StringUtils.hasText(row.getErrorDetail())
                    ? row.getErrorDetail() : row.getDetails();
            if (StringUtils.hasText(error) && (group.lastAt == null
                    || (row.getOccurredAt() != null
                            && row.getOccurredAt().isAfter(group.lastAt)))) {
                group.errorText = error;
                group.lastAt = row.getOccurredAt();
            }
        }
        Map<Long, String> names = projectNames(groupsProjectIds(groups));
        for (FailureGroup group : groups.values()) {
            if (group.count < SYNC_FAILURE_THRESHOLD) {
                continue;
            }
            boolean space = DatabaseSpaceErrors.matches(group.errorText);
            events.add(new AlertEvent(AlertCategory.SYNC_FAILURE, group.projectId,
                    names.get(group.projectId), group.objectName,
                    space ? "alert.detail.syncFailureSpace" : "alert.detail.syncFailure",
                    space
                            ? new Object[]{group.count, SYNC_FAILURE_WINDOW.toMinutes(),
                                    spaceSnippet(group.errorText)}
                            : new Object[]{group.count, SYNC_FAILURE_WINDOW.toMinutes()},
                    now));
        }
    }

    /** One line of the driver's own text for the space alert; long SQL is cut. */
    private static String spaceSnippet(String error) {
        if (error == null) {
            return "";
        }
        String oneLine = error.replaceAll("\\s+", " ").trim();
        return oneLine.length() > 300 ? oneLine.substring(0, 300) + "…" : oneLine;
    }

    /**
     * Appends the plain-language hint for the two driver-message families an operator cannot
     * act on from the wording alone. The raw driver text stays intact (operators still see
     * ORA-01653 / 1114 / 1105 or "statement closed"); the hint only says what to do.
     */
    private String withKnownHint(String text, Locale locale) {
        String key = DatabaseSpaceErrors.matches(text)
                ? "alert.space.hint"
                : DatabaseConnectionErrors.matches(text)
                        ? "alert.connectionClosed.hint"
                        : null;
        if (key == null) {
            return text;
        }
        String hint = messages == null ? null : messages.getMessage(key, null, "", locale);
        return (text == null ? "" : text) + (hint == null ? "" : hint);
    }

    /**
     * The parked row carries a stored verdict label ("APPLY_STRIKE_OUT: ..."). Render it with
     * the change-log wording so an alert does not speak in internal constants, and append the
     * same plain-language hint the change log shows. Localization is display-only; the stored
     * message and its dedupe key stay untouched.
     */
    private String parkedDetail(String raw, Locale locale) {
        String text = raw == null ? "" : raw;
        return changeLogDetailsLocalizer == null
                ? withKnownHint(text, locale)
                : changeLogDetailsLocalizer.localize(text, locale);
    }

    private static final class FailureGroup {
        private final long projectId;
        private final String objectName;
        private int count;
        /** Newest error text of the group, used only to recognise a space failure. */
        private String errorText;
        private Instant lastAt;

        private FailureGroup(long projectId, String objectName) {
            this.projectId = projectId;
            this.objectName = objectName;
        }
    }

    private static Set<Long> groupsProjectIds(Map<String, FailureGroup> groups) {
        Set<Long> ids = new LinkedHashSet<>();
        for (FailureGroup group : groups.values()) {
            ids.add(group.projectId);
        }
        return ids;
    }

    // ── 项目状态 / CDC 停摆 / PG slot ──────────────────────────────────────────

    private void collectProjectConditions(Instant now, List<AlertEvent> events, Locale locale) {
        List<Project> projects;
        try {
            projects = projectRepository.findByEnabledTrue();
        } catch (RuntimeException e) {
            log.debug("Cannot list enabled projects for alerting: {}", e.toString());
            return;
        }
        Map<Long, SyncTask> tasks;
        try {
            List<Long> ids = new ArrayList<>();
            for (Project project : projects) {
                ids.add(project.getId());
            }
            tasks = projectService.findTasks(ids);
            if (tasks == null) {
                tasks = Map.of();
            }
        } catch (RuntimeException e) {
            log.debug("Cannot read sync tasks for alerting: {}", e.toString());
            tasks = Map.of();
        }

        for (Project project : projects) {
            try {
                collectOneProject(project, tasks.get(project.getId()), now, events, locale);
            } catch (RuntimeException e) {
                // A single unreadable project must not cost every other project's alerts.
                log.debug("Cannot evaluate project {} for alerting: {}",
                        project.getId(), e.toString());
            }
        }
    }

    private void collectOneProject(Project project, SyncTask task, Instant now,
                                   List<AlertEvent> events, Locale locale) {
        Long id = project.getId();
        CaptureStrategy strategy = cdcManager.strategyOf(project);
        if (strategy == null) {
            strategy = CaptureStrategy.POLLING;
        }
        if (!strategy.isLogCdc()) {
            ProjectService.CycleView cycle = projectService.activeCycle(id);
            if (cycle != null && cycle.stuck()) {
                events.add(new AlertEvent(AlertCategory.POLL_STUCK, id, project.getName(), "",
                        "alert.detail.pollStuck",
                        new Object[]{cycle.minutesSinceProgress(),
                                cycle.stuckThresholdMinutes()}, now));
            }
            // Kafka/RocketMQ-source projects are long-lived consumers owned by their source
            // manager, never Quartz jobs; treating isScheduled=false as "not running" raised
            // a permanent false alarm on every healthy MQ-source project.
            if (project.getSourceKindOrDefault()
                    == com.qqmu.jync.model.SyncSourceKind.JDBC
                    && !projectService.isScheduled(id)) {
                events.add(new AlertEvent(AlertCategory.PROJECT_NOT_RUNNING, id,
                        project.getName(), "", "alert.detail.projectNotRunning",
                        new Object[0], now));
            }
            disconnectStreak.remove(id);
            return;
        }

        // A parked task means the consumer already stopped: the stats below describe a run that
        // is over. Reporting the disconnected streak too would put two events on the same dedup
        // key ("CDC_STOPPED:<id>:"), and the later one would replace the parked message that
        // carries the reason.
        boolean parked = task != null && task.getStatus() == TaskStatus.ERROR;
        if (parked) {
            events.add(new AlertEvent(AlertCategory.CDC_STOPPED, id, project.getName(), "",
                    "alert.detail.cdcParked",
                    new Object[]{parkedDetail(task.getLastSyncResult(), locale)}, now));
        }

        CdcRuntimeStats stats = cdcManager.statsFor(id);
        if (stats == null) {
            // Not consumed on this node: it may be running elsewhere, so absence proves
            // nothing. The parked check above is the per-project verdict.
            disconnectStreak.remove(id);
            announcedTxBufferEscalations.remove(id);
            return;
        }
        collectLogRetention(project, stats, now, events);
        collectTxBufferPressure(project, now, events);

        // A skipped DDL leaves the target behind the source: the next row carrying a new
        // column can fail the whole stream (MySQL 1054). Announce the growth of the counter,
        // not its value — the stats are cumulative for one consumer run and start at zero
        // again when the consumer restarts, which must re-arm the rule.
        long skippedDdl = stats.getSkippedDdl();
        Long previous = announcedDdlCount.get(id);
        long baseline = previous == null || skippedDdl < previous ? 0L : previous;
        if (skippedDdl > baseline) {
            events.add(new AlertEvent(AlertCategory.DDL_SKIPPED, id, project.getName(), "",
                    "alert.detail.ddlSkipped",
                    new Object[]{skippedDdl - baseline, skippedDdl}, now));
        }
        announcedDdlCount.put(id, skippedDdl);

        boolean disconnected = !parked && !stats.isConnected()
                && stats.getLastError() != null;
        int streak = disconnected
                ? disconnectStreak.merge(id, 1, Integer::sum)
                : reset(disconnectStreak, id);
        if (streak >= DISCONNECT_STREAK) {
            events.add(new AlertEvent(AlertCategory.CDC_STOPPED, id, project.getName(), "",
                    "alert.detail.cdcDisconnected",
                    new Object[]{withKnownHint(stats.getLastError(), locale)}, now));
        }
        if (stats.isRetainedWalHigh() && stats.getRetainedWalBytes() != null) {
            events.add(new AlertEvent(AlertCategory.PG_SLOT_BACKLOG, id, project.getName(), "",
                    "alert.detail.pgSlotBacklog",
                    new Object[]{stats.getRetainedWalLabel(),
                            stats.getRetainedWalBytes()}, now));
        }
        collectCdcLag(project, stats, parked, now, events);
    }

    /** SQL Server cleanup retention below this is a risk for an outage longer than a day. */
    static final long MIN_SQLSERVER_CLEANUP_RETENTION_MINUTES = 24 * 60L;

    /**
     * Source log retention can silently remove the position the consumer still needs. The
     * engines report what they already observe: LogMiner's archive floor, SQL Server's CDC
     * cleanup retention plus watermark lag, and the MySQL binlog probe's retention verdict
     * (read from the prerequisite watcher). PG slot backlog keeps its own category.
     */
    private void collectLogRetention(Project project, CdcRuntimeStats stats, Instant now,
                                     List<AlertEvent> events) {
        if (stats.isArchiveFloorWarning() && stats.getArchiveFloorScn() != null) {
            boolean critical = stats.isArchiveFloorCritical();
            events.add(new AlertEvent(AlertCategory.CDC_LOG_RETENTION, project.getId(),
                    project.getName(), "",
                    critical ? "alert.detail.cdcLogRetentionArchiveCritical"
                            : "alert.detail.cdcLogRetentionArchiveWarn",
                    new Object[]{stats.getArchiveFloorScn(), stats.getPositionScn()}, now));
        }
        Long cleanupMinutes = stats.getCdcCleanupRetentionMinutes();
        if (cleanupMinutes != null && cleanupMinutes > 0) {
            long retentionSeconds = cleanupMinutes * 60L;
            long lagSeconds = stats.lagSeconds();
            if (lagSeconds > 0 && retentionSeconds > 0
                    && lagSeconds >= retentionSeconds * 4 / 5) {
                events.add(new AlertEvent(AlertCategory.CDC_LOG_RETENTION, project.getId(),
                        project.getName(), "", "alert.detail.cdcLogRetentionSqlServerLag",
                        new Object[]{Math.max(1L, lagSeconds / 60L), cleanupMinutes}, now));
            } else if (cleanupMinutes < MIN_SQLSERVER_CLEANUP_RETENTION_MINUTES) {
                events.add(new AlertEvent(AlertCategory.CDC_LOG_RETENTION, project.getId(),
                        project.getName(), "", "alert.detail.cdcLogRetentionSqlServerShort",
                        new Object[]{cleanupMinutes,
                                MIN_SQLSERVER_CLEANUP_RETENTION_MINUTES}, now));
            }
        }
    }

    /**
     * A large source transaction that tripped the CDC buffer is replayed under a raised limit
     * and the trip is logged before it can park. The escalation component keeps a cumulative
     * per-project counter, so a quick successful replay is still announced once; a later
     * transaction gets its own notice. When the ceiling is reached the consumer parks under
     * CDC_STOPPED as before.
     */
    private void collectTxBufferPressure(Project project, Instant now,
                                         List<AlertEvent> events) {
        if (cdcBudgetEscalation == null || properties == null) {
            return;
        }
        try {
            Map<String, Object> status =
                    cdcBudgetEscalation.statusFor(project.getId(), properties);
            long total = longValue(status.get("totalEscalations"));
            if (total <= 0) {
                announcedTxBufferEscalations.remove(project.getId());
                return;
            }
            Long previous = announcedTxBufferEscalations.get(project.getId());
            long baseline = previous == null || total < previous ? 0L : previous;
            if (total > baseline) {
                events.add(new AlertEvent(AlertCategory.CDC_TX_BUFFER_PRESSURE,
                        project.getId(), project.getName(), "",
                        "alert.detail.cdcTxBufferPressure",
                        new Object[]{status.get("effectiveRows"),
                                status.get("effectiveBytesLabel"),
                                status.get("configuredRows"),
                                status.get("configuredBytesLabel"),
                                total,
                                status.get("maxEscalations"),
                                status.get("autoEscalateMaxHeapPercent")}, now));
            }
            announcedTxBufferEscalations.put(project.getId(), total);
        } catch (RuntimeException e) {
            log.debug("Cannot evaluate CDC transaction-buffer pressure for project {}: {}",
                    project.getId(), e.toString());
        }
    }

    private static long longValue(Object value) {
        return value instanceof Number number ? number.longValue() : 0L;
    }

    /**
     * A live CDC consumer can be connected while its applied position falls behind. Require
     * three consecutive one-minute observations, and require recent event activity for the
     * position-age half of the rule: an idle source legitimately does not advance its
     * position, and alerting on that would train operators to ignore the alert.
     */
    private void collectCdcLag(Project project, CdcRuntimeStats stats, boolean parked,
                               Instant now, List<AlertEvent> events) {
        if (parked || !stats.isConnected()) {
            reset(cdcLagStreak, project.getId());
            return;
        }
        long lagWarn = properties == null ? 120L : properties.getCdc().getLagWarnSeconds();
        long stallWarn = properties == null ? 300L
                : properties.getCdc().getPositionStallWarnSeconds();
        long lag = stats.lagSeconds();
        long positionAge = stats.positionAgeSeconds();
        Instant lastEvent = stats.getLastEventAt();
        boolean recentActivity = lastEvent != null
                && Duration.between(lastEvent, now).getSeconds() <= stallWarn;
        boolean lagging = (lagWarn > 0L && lag >= lagWarn)
                || (stallWarn > 0L && positionAge >= stallWarn && recentActivity);
        if (!lagging) {
            reset(cdcLagStreak, project.getId());
            return;
        }
        int streak = cdcLagStreak.merge(project.getId(), 1, Integer::sum);
        if (streak >= 3) {
            events.add(new AlertEvent(AlertCategory.CDC_LAG, project.getId(),
                    project.getName(), "", "alert.detail.cdcLag",
                    new Object[]{lag, positionAge}, now));
        }
    }

    private static int reset(Map<Long, Integer> streak, Long id) {
        streak.remove(id);
        return 0;
    }

    // ── 数据漂移 ────────────────────────────────────────────────────────────────

    private void collectDrift(List<AlertEvent> events, List<ChangeLog> rows) {
        if (rows == null) {
            return;
        }
        // One repair can be reported once; several rows for one table inside the window must
        // collapse to the newest, or the same drift would be announced repeatedly.
        Map<String, ChangeLog> newest = new LinkedHashMap<>();
        for (ChangeLog row : rows) {
            if (!isRowCountAudit(row) && !isContentAudit(row)) {
                continue;
            }
            String key = row.getProjectId() + "|" + row.getObjectName();
            ChangeLog previous = newest.get(key);
            if (previous == null || row.getOccurredAt().isAfter(previous.getOccurredAt())) {
                newest.put(key, row);
            }
        }
        Map<Long, String> names = projectNames(projectIdsOf(newest.values()));
        for (ChangeLog row : newest.values()) {
            if (isContentAudit(row)) {
                Long differing = contentDriftRowsOf(row);
                events.add(new AlertEvent(AlertCategory.DATA_DRIFT, row.getProjectId(),
                        names.get(row.getProjectId()), row.getObjectName(),
                        "alert.detail.contentDrift",
                        new Object[]{row.getObjectName(),
                                differing == null ? 0L : differing},
                        row.getOccurredAt()));
                continue;
            }
            Long surplus = surplusOf(row);
            if (surplus == null) {
                events.add(new AlertEvent(AlertCategory.DATA_DRIFT, row.getProjectId(),
                        names.get(row.getProjectId()), row.getObjectName(),
                        "alert.detail.dataDrift",
                        new Object[]{row.getObjectName()}, row.getOccurredAt()));
            } else {
                // Nothing was repaired: the target is holding rows the source deleted, which
                // polling will never remove on its own. Saying "automatically repaired" here
                // would describe an action that did not happen.
                events.add(new AlertEvent(AlertCategory.DATA_DRIFT, row.getProjectId(),
                        names.get(row.getProjectId()), row.getObjectName(),
                        "alert.detail.dataSurplus",
                        new Object[]{row.getObjectName(), surplus}, row.getOccurredAt()));
            }
        }
    }

    /** "Row count audit: target has 3 row(s) more than the source (…)": the surplus size. */
    private static final Pattern ROW_COUNT_SURPLUS = Pattern.compile(
            "Row count audit: target has (\\d+) row\\(s\\) more than the source");

    /**
     * "Content audit: table ORDERS: 50 sampled, 3 row(s) differ (columns: …)": the number of
     * sampled rows whose values differ. The audit never repairs, so the count is the whole
     * message.
     */
    private static final Pattern CONTENT_DRIFT = Pattern.compile(
            "^Content audit: table .*: (\\d+) sampled, (\\d+) row\\(s\\) differ");

    private static boolean isContentAudit(ChangeLog row) {
        return row.getObjectType() == ObjectType.TABLE
                && row.getDetails() != null
                && row.getDetails().startsWith("Content audit: table ");
    }

    private static Long contentDriftRowsOf(ChangeLog row) {
        Matcher m = CONTENT_DRIFT.matcher(row.getDetails());
        return m.find() ? Long.valueOf(m.group(2)) : null;
    }

    /**
     * Whether a change-log row was written by the row-count audit.
     *
     * <p>An audit reaches the log two ways: as an entry of its own when the reload wrote
     * nothing, or as the cause appended after a reload's load counts. Only the first starts
     * with the audit's name, so the marker is matched anywhere in the details.
     */
    private static boolean isRowCountAudit(ChangeLog row) {
        return row.getObjectType() == ObjectType.DATA
                && row.getDetails() != null
                && row.getDetails().toLowerCase(Locale.ROOT).contains("row count audit");
    }

    /** The surplus an audit entry reports, or {@code null} when it reports a repair. */
    private static Long surplusOf(ChangeLog row) {
        Matcher m = ROW_COUNT_SURPLUS.matcher(row.getDetails());
        return m.find() ? Long.valueOf(m.group(1)) : null;
    }

    // ── CDC 目标表定向修复 ─────────────────────────────────────────────────────

    /**
     * A repair the stream performed on its own is an event: the target lost a table and got it
     * back. It is read from the change log the repair wrote, so it survives restarts and is
     * visible on nodes that did not run the consumer. One repair is announced once — several
     * entries for the same table inside the window collapse to the newest.
     */
    private void collectTargetRepairs(List<AlertEvent> events, List<ChangeLog> rows) {
        if (rows == null) {
            return;
        }
        Map<String, ChangeLog> newest = new LinkedHashMap<>();
        for (ChangeLog row : rows) {
            if (row.getDetails() == null
                    || !row.getDetails().startsWith(CdcTargetRepairService.REPAIR_LOG_MARKER)) {
                continue;
            }
            String key = row.getProjectId() + "|" + row.getObjectName();
            ChangeLog previous = newest.get(key);
            if (previous == null || row.getOccurredAt().isAfter(previous.getOccurredAt())) {
                newest.put(key, row);
            }
        }
        Map<Long, String> names = projectNames(projectIdsOf(newest.values()));
        for (ChangeLog row : newest.values()) {
            events.add(new AlertEvent(AlertCategory.CDC_TARGET_REPAIRED, row.getProjectId(),
                    names.get(row.getProjectId()), row.getObjectName(),
                    "alert.detail.cdcTargetRepaired",
                    new Object[]{row.getObjectName()}, row.getOccurredAt()));
        }
    }

    private static Set<Long> projectIdsOf(Iterable<ChangeLog> rows) {
        Set<Long> ids = new LinkedHashSet<>();
        for (ChangeLog row : rows) {
            ids.add(row.getProjectId());
        }
        return ids;
    }

    // ── 连接健康 ────────────────────────────────────────────────────────────────

    private void collectConnectionHealth(Instant now, List<AlertEvent> events, Locale locale) {
        boolean due = lastHealthCheckAt == null
                || !now.isBefore(lastHealthCheckAt.plus(HEALTH_INTERVAL));
        if (due) {
            lastHealthCheckAt = now;
            try {
                probeConnections();
            } catch (RuntimeException e) {
                log.debug("Connection health probe for alerting failed: {}", e.toString());
            }
        }
        for (Long id : new LinkedHashSet<>(confirmedUnhealthy)) {
            // The connection id is the object key: with an empty object every broken connection
            // collapses onto "DB_UNHEALTHY:0:", so all but one alert is dropped and a recovery of
            // the last one clears a still-broken connection.
            events.add(new AlertEvent(AlertCategory.DB_UNHEALTHY, 0L,
                    healthNames.getOrDefault(id, "#" + id), "#" + id,
                    "alert.detail.dbUnhealthy",
                    new Object[]{localize(healthMessages.getOrDefault(id, ""), locale)}, now));
        }
    }

    /**
     * Health verdicts carry either an i18n key (probe timeout, invalid connection) or the
     * driver's own text. The alert body must read like the connections page, so a value that
     * resolves is translated and everything else is left exactly as written.
     */
    private String localize(String message, Locale locale) {
        if (message == null || message.isEmpty()) {
            return "";
        }
        try {
            String translated = messages.getMessage(message, null, message, locale);
            return translated == null ? message : translated;
        } catch (RuntimeException e) {
            // A missing translation must not cost the alert itself.
            return message;
        }
    }

    private void probeConnections() {
        List<DatabaseConfig> configs = databaseConfigService.findAll();
        if (configs == null || configs.isEmpty()) {
            confirmedUnhealthy.clear();
            return;
        }
        Set<Long> currentIds = new LinkedHashSet<>();
        for (DatabaseConfig config : configs) {
            currentIds.add(config.getId());
            healthNames.put(config.getId(), config.getName());
        }
        confirmedUnhealthy.retainAll(currentIds);
        healthNames.keySet().retainAll(currentIds);
        healthMessages.keySet().retainAll(currentIds);
        healthFailureStreak.keySet().retainAll(currentIds);

        // 与健康页同一口径：预算按连接数与探测并发缩放，避免多个/慢连接时尾部的健康库
        // 共享固定预算被误判成超时，进而触发假的 DB_UNHEALTHY 告警。
        Duration probingBudget = DatabaseHealthService.budgetFor(configs.size());
        List<DatabaseHealthService.Health> healths =
                healthService.check(configs, true, probingBudget);
        if (healths == null) {
            return;
        }
        for (DatabaseHealthService.Health health : healths) {
            if (health == null) {
                continue;
            }
            if (health.ok()) {
                healthFailureStreak.remove(health.id());
                confirmedUnhealthy.remove(health.id());
                healthMessages.remove(health.id());
                continue;
            }
            int streak = healthFailureStreak.merge(health.id(), 1, Integer::sum);
            healthMessages.put(health.id(), health.message());
            if (streak >= HEALTH_FAILURE_STREAK) {
                confirmedUnhealthy.add(health.id());
            }
        }
    }

    // ── shared ─────────────────────────────────────────────────────────────────

    private Map<Long, String> projectNames(Set<Long> ids) {
        Map<Long, String> names = new LinkedHashMap<>();
        if (ids.isEmpty()) {
            return names;
        }
        try {
            for (Project project : projectRepository.findAllById(ids)) {
                names.put(project.getId(), project.getName());
            }
        } catch (RuntimeException e) {
            log.debug("Cannot resolve project names for alerting: {}", e.toString());
        }
        for (Long id : ids) {
            names.putIfAbsent(id, "#" + id);
        }
        return names;
    }
}
