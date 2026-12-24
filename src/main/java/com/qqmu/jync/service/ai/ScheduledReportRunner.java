package com.qqmu.jync.service.ai;

import java.time.Instant;
import java.time.YearMonth;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;

import org.springframework.context.MessageSource;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.AiProvider;
import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AlertState;
import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowRunStatus;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.ScheduledReport;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.model.TaskStatus;
import com.qqmu.jync.repository.AlertStateRepository;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlBatchSummary;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.repository.EtlRunSummary;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.EtlWorkflowRepository;
import com.qqmu.jync.repository.EtlWorkflowRunRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.SyncProgressRepository;
import com.qqmu.jync.repository.SyncTaskRepository;
import com.qqmu.jync.service.alert.AlertConfigService;
import com.qqmu.jync.service.alert.AlertRecoveryService;
import com.qqmu.jync.service.alert.AlertEmailNotifier;
import com.qqmu.jync.service.alert.AlertNotifier;
import com.qqmu.jync.service.alert.SmtpSettings;
import com.qqmu.jync.service.settings.SystemSettingService;

import lombok.extern.slf4j.Slf4j;

/**
 * Executes user-defined scheduled operations reports. Kept separate from the legacy daily AI
 * digest so a report only reads repositories and sends through the existing notification
 * channels; it never touches sync, CDC or ETL execution paths.
 */
@Component
@Slf4j
public class ScheduledReportRunner {

    static final String MARKER_PREFIX = "ai.digest.report.last-sent.";
    private static final int TOP_LIST = 5;
    private static final DateTimeFormatter HH_MM = DateTimeFormatter.ofPattern("HH:mm");
    private static final DateTimeFormatter DATE = DateTimeFormatter.ofPattern("yyyy-MM-dd");
    /** Grace window for a missed tick (restart, slow tick, or a busy scheduler thread). */
    static final int CATCH_UP_GRACE_MINUTES = 30;

    public record Result(boolean sent, String messageKey, String detail,
                         boolean retryPending, String retryChannels) {
        public Result(boolean sent, String messageKey, String detail) {
            this(sent, messageKey, detail, !sent, null);
        }

        public Result(boolean sent, String messageKey) {
            this(sent, messageKey, null);
        }
    }

    private final ScheduledReportService reports;
    private final AlertConfigService alertConfig;
    private final AlertNotifier notifier;
    private final AlertEmailNotifier emailNotifier;
    private final AiProviderService providers;
    private final AiChatClient chat;
    private final SystemSettingService settings;
    private final MessageSource messages;
    private final SyncProperties properties;
    private final ProjectRepository projects;
    private final SyncTaskRepository syncTasks;
    private final ChangeLogRepository changeLogs;
    private final SyncProgressRepository syncProgress;
    private final AlertStateRepository alertStates;
    private final EtlRunRepository etlRuns;
    private final EtlBatchRunRepository batchRuns;
    private final EtlWorkflowRunRepository workflowRuns;
    private final EtlTaskRepository etlTasks;
    private final EtlBatchRepository etlBatches;
    private final EtlWorkflowRepository etlWorkflows;
    private final AlertRecoveryService alertRecoveryService;

    private final ExecutorService workers = Executors.newSingleThreadExecutor(runnable -> {
        Thread thread = new Thread(runnable, "jync-scheduled-report");
        thread.setDaemon(true);
        return thread;
    });
    /**
     * Active (queued or running) workers per report. Manual sends acquire only when no task is
     * active; a due schedule is allowed to queue behind a manual send so clicking "send now"
     * just before the scheduled minute cannot make the scheduled delivery miss its window.
     */
    private final ConcurrentHashMap<Long, Integer> activeTasks = new ConcurrentHashMap<>();
    private final Set<Long> scheduledQueued = ConcurrentHashMap.newKeySet();

    /** Optional for hand-built tests; production always gets the shared claim store. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private ScheduledReportClaimStore claimStore;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.cluster.NodeIdentity nodeIdentity;
    private final String localOwnerId = "local:" + java.util.UUID.randomUUID();
    /** Renews a period claim while a long AI/delivery attempt is still running. */
    private static final java.util.concurrent.ScheduledExecutorService CLAIM_RENEWER =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "jync-report-claim-renew");
                thread.setDaemon(true);
                return thread;
            });

    public ScheduledReportRunner(ScheduledReportService reports,
                                 AlertConfigService alertConfig,
                                 AlertNotifier notifier,
                                 AlertEmailNotifier emailNotifier,
                                 AiProviderService providers,
                                 AiChatClient chat,
                                 SystemSettingService settings,
                                 MessageSource messages,
                                 SyncProperties properties,
                                 ProjectRepository projects,
                                 SyncTaskRepository syncTasks,
                                 ChangeLogRepository changeLogs,
                                 SyncProgressRepository syncProgress,
                                 AlertStateRepository alertStates,
                                 EtlRunRepository etlRuns,
                                 EtlBatchRunRepository batchRuns,
                                 EtlWorkflowRunRepository workflowRuns,
                                 EtlTaskRepository etlTasks,
                                 EtlBatchRepository etlBatches,
                                 EtlWorkflowRepository etlWorkflows,
                                 AlertRecoveryService alertRecoveryService) {
        this.reports = reports;
        this.alertConfig = alertConfig;
        this.notifier = notifier;
        this.emailNotifier = emailNotifier;
        this.providers = providers;
        this.chat = chat;
        this.settings = settings;
        this.messages = messages;
        this.properties = properties;
        this.projects = projects;
        this.syncTasks = syncTasks;
        this.changeLogs = changeLogs;
        this.syncProgress = syncProgress;
        this.alertStates = alertStates;
        this.etlRuns = etlRuns;
        this.batchRuns = batchRuns;
        this.workflowRuns = workflowRuns;
        this.etlTasks = etlTasks;
        this.etlBatches = etlBatches;
        this.etlWorkflows = etlWorkflows;
        this.alertRecoveryService = alertRecoveryService;
    }

    @jakarta.annotation.PreDestroy
    void shutdown() {
        workers.shutdownNow();
    }

    /**
     * Once-a-minute dispatcher for all enabled report definitions. The marker is written only
     * after delivery; a report already queued as due scheduled work is not queued twice. A
     * manual send in flight does not swallow the scheduled minute: the scheduled task queues
     * behind it and runs as soon as the worker is free.
     */
    @Scheduled(cron = "0 * * * * *", zone = "UTC")
    public void checkScheduledReports() {
        List<ScheduledReport> enabled;
        try {
            enabled = reports.findEnabled();
        } catch (RuntimeException e) {
            log.debug("Scheduled reports could not be loaded: {}", e.toString());
            return;
        }
        if (enabled == null || enabled.isEmpty()) {
            return;
        }
        // Batched metadata-store read for every enabled report's period marker per tick
        // instead of one query per report. Chunked because Oracle rejects an IN list with
        // more than 1000 bind values.
        List<String> markerKeys = enabled.stream()
                .filter(r -> r != null && r.getId() != null)
                .map(r -> markerKey(r.getId()))
                .toList();
        Map<String, String> markers = new LinkedHashMap<>();
        try {
            for (int from = 0; from < markerKeys.size(); from += 500) {
                Map<String, String> chunk = settings.findAllValues(
                        markerKeys.subList(from, Math.min(markerKeys.size(), from + 500)));
                if (chunk != null) {
                    markers.putAll(chunk);
                }
            }
        } catch (RuntimeException e) {
            log.debug("Scheduled report markers could not be read: {}", e.toString());
            return;
        }
        for (ScheduledReport report : enabled) {
            if (report == null || report.getId() == null) {
                continue;
            }
            Long id = report.getId();
            ZoneId zone = reportZone(report);
            ZonedDateTime now = ZonedDateTime.now(zone);
            String period = report.periodOrDefault();
            String token = reportToken(period, now, zone);
            boolean markerSet = token.equals(markers.get(markerKey(id)));
            boolean retryDue = retryDue(report, now);
            // A partial multi-channel delivery consumes the period marker while leaving the
            // failed channel on a retry plan; that retry must still run despite the marker.
            if (!retryDue && markerSet) {
                continue;
            }
            boolean due = reportDueWithinGrace(report, now);
            if (!due && !retryDue) {
                continue;
            }
            // A retry token for the current period means an attempt already happened for
            // this period even if no marker was written (failure, or partial delivery whose
            // marker write failed). Wait for the planned retry instead of treating every tick
            // inside the catch-up grace as a fresh SCHEDULE attempt.
            boolean attemptTrackedForPeriod = token.equals(report.getRetryToken());
            if (!retryDue && attemptTrackedForPeriod) {
                continue;
            }
            // Durable fallback when the marker write failed after a successful (possibly
            // partial-then-retried) delivery and retry state has since been cleared: the
            // claim's sentAt still proves this period was delivered.
            if (!retryDue && !markerSet && claimStore != null) {
                boolean claimSent;
                try {
                    claimSent = claimStore.isSent(id, token);
                } catch (RuntimeException e) {
                    log.debug("Scheduled report {} claim state could not be checked: {}",
                            id, e.toString());
                    continue;
                }
                if (claimSent) {
                    continue;
                }
            }
            String trigger = "SCHEDULE";
            String runToken = token;
            ZonedDateTime runNow = now;
            if (retryDue) {
                // A retry may cross midnight / week / month; anchor it to the failed period's
                // scheduled time so the marker token and report window stay on that period.
                String retryToken = report.getRetryToken();
                ZonedDateTime anchor = ScheduledReportSchedule.anchorForToken(report,
                        retryToken, zone);
                if (anchor == null) {
                    if (retryToken != null && retryToken.equals(token)) {
                        trigger = "RETRY";
                    } else {
                        continue;
                    }
                } else {
                    runToken = retryToken;
                    runNow = anchor;
                    trigger = "RETRY";
                }
            }
            // A cross-period retry (its anchor token differs from today's period) must not
            // overwrite the single marker: another attempt may already have marked the new
            // period and overwriting it with yesterday's token would send today twice.
            enqueueScheduled(report, trigger, period, runToken, runNow, zone,
                    runToken.equals(token));
        }
    }

    /**
     * Queues one due scheduled attempt. A separate guard from {@link #activeTasks} lets a due
     * schedule queue behind an in-flight manual send while still refusing duplicate schedule
     * ticks for the same report.
     */
    void enqueueScheduled(ScheduledReport report, String trigger, String period, String token,
                          ZonedDateTime now, ZoneId zone) {
        enqueueScheduled(report, trigger, period, token, now, zone, true);
    }

    void enqueueScheduled(ScheduledReport report, String trigger, String period, String token,
                          ZonedDateTime now, ZoneId zone, boolean writeMarker) {
        Long id = report.getId();
        if (id == null || !scheduledQueued.add(id)) {
            return;
        }
        acquireTask(id);
        try {
            workers.submit(() -> {
                Instant started = Instant.now();
                boolean delivered = false;
                boolean retryPending = true;
                boolean claimed = false;
                java.util.concurrent.ScheduledFuture<?> renewal = null;
                try {
                    Result result;
                    try {
                        // Use the fresh row for a queued task: the snapshot captured at the
                        // due tick may be stale after waiting behind a slow report (edited
                        // channels/scope/template or disabled meanwhile).
                        ScheduledReport current = reports.findById(id).orElse(null);
                        if (current == null) {
                            log.debug("Scheduled report {} was deleted before dispatch", id);
                            return;
                        }
                        if (!current.enabledOrFalse()) {
                            log.debug("Scheduled report {} was disabled before dispatch", id);
                            return;
                        }
                        if ("RETRY".equals(trigger)
                                && !token.equals(current.getRetryToken())) {
                            log.debug("Scheduled report {} retry state changed before dispatch",
                                    id);
                            return;
                        }
                        // Take the cross-node claim when the worker actually starts, not when
                        // this task was queued behind a slow report: the lease TTL must cover
                        // delivery, not queue wait, or another node can take over an expired
                        // queued claim and send the period twice.
                        if (!claimPeriod(id, token)) {
                            log.debug("Scheduled report {} period {} is claimed elsewhere",
                                    id, token);
                            return;
                        }
                        claimed = true;
                        if (claimStore != null) {
                            long interval = Math.max(1_000L,
                                    ScheduledReportClaimStore.LEASE_TTL_MS / 3);
                            renewal = CLAIM_RENEWER.scheduleAtFixedRate(
                                    () -> renewPeriodClaim(id, token),
                                    interval, interval, java.util.concurrent.TimeUnit.MILLISECONDS);
                        }
                        Set<String> onlyChannels = "RETRY".equals(trigger)
                                ? current.retryChannelsOrEmpty() : Set.of();
                        result = sendReport(current, false, now.toInstant(), zone,
                                onlyChannels, !onlyChannels.isEmpty(), writeMarker);
                    } catch (RuntimeException e) {
                        log.warn("Scheduled report {} failed: {}", id, e.toString());
                        recordOutcomeQuietly(id, trigger, period, token, started, false,
                                "ai.report.dispatchFailed", safeDetail(e.getMessage()),
                                true, null);
                        return;
                    }
                    delivered = result.sent();
                    retryPending = result.retryPending();
                    if (!"ai.report.alreadySent".equals(result.messageKey())) {
                        recordOutcomeQuietly(id, trigger, period, token, started,
                                result.sent(), result.messageKey(), result.detail(),
                                result.retryPending(), result.retryChannels());
                    }
                    if (!result.sent()) {
                        log.debug("Scheduled report {} not sent: {}", id,
                                result.messageKey());
                    }
                } finally {
                    if (renewal != null) {
                        renewal.cancel(false);
                    }
                    if (claimed) {
                        finishPeriodClaim(id, token, delivered && !retryPending);
                    }
                    releaseTask(id);
                    scheduledQueued.remove(id);
                }
            });
        } catch (RejectedExecutionException e) {
            releaseTask(id);
            scheduledQueued.remove(id);
            log.warn("Scheduled report {} skipped: worker unavailable", id);
        }
    }

    /** Daily retention cleanup for scheduled report history and alert recovery records. */
    @Scheduled(cron = "0 20 3 * * *", zone = "UTC")
    public void pruneReportHistory() {
        int days = 180;
        try {
            days = reports.historyRetentionDays();
        } catch (RuntimeException ignored) {
        }
        try {
            reports.pruneHistory(Instant.now().minus(days, ChronoUnit.DAYS));
        } catch (RuntimeException e) {
            log.debug("Scheduled report history pruning failed: {}", e.toString());
        }
        if (claimStore != null) {
            try {
                // Longer than a monthly period token stays current, so a delivered claim
                // remains a fallback for the marker for as long as its token can match.
                claimStore.pruneBefore(Instant.now().minus(40, ChronoUnit.DAYS));
            } catch (RuntimeException e) {
                log.debug("Scheduled report claim pruning failed: {}", e.toString());
            }
        }
        if (alertRecoveryService != null) {
            try {
                alertRecoveryService.pruneBefore(Instant.now().minus(
                        AlertRecoveryService.RETENTION_DAYS, ChronoUnit.DAYS));
            } catch (RuntimeException e) {
                log.debug("Alert recovery history pruning failed: {}", e.toString());
            }
        }
    }

    /**
     * Queues a manual send on the report worker and returns immediately. Returns false when
     * the report is not persisted or any send for it is already queued/running.
     */
    public boolean queueReport(ScheduledReport report) {
        if (report == null || report.getId() == null) {
            return false;
        }
        Long id = report.getId();
        if (!tryAcquireManual(id)) {
            return false;
        }
        ZoneId zone = reportZone(report);
        ZonedDateTime now = ZonedDateTime.now(zone);
        String period = report.periodOrDefault();
        String token = reportToken(period, now, zone);
        try {
            workers.submit(() -> {
                Instant started = Instant.now();
                try {
                    Result result;
                    try {
                        ScheduledReport current = reports.findById(id).orElse(null);
                        if (current == null) {
                            log.debug("Manual scheduled report {} was deleted before dispatch", id);
                            return;
                        }
                        result = sendReport(current, true, now.toInstant(), zone);
                    } catch (RuntimeException e) {
                        log.warn("Manual scheduled report {} failed: {}", id, e.toString());
                        recordOutcomeQuietly(id, "MANUAL", period, token, started, false,
                                "ai.report.dispatchFailed", safeDetail(e.getMessage()));
                        return;
                    }
                    recordOutcomeQuietly(id, "MANUAL", period, token, started,
                            result.sent(), result.messageKey(), result.detail(),
                            result.retryPending(), result.retryChannels());
                } finally {
                    releaseTask(id);
                }
            });
            return true;
        } catch (RejectedExecutionException e) {
            releaseTask(id);
            log.warn("Manual scheduled report {} skipped: worker unavailable", id);
            return false;
        }
    }

    private void acquireTask(Long id) {
        activeTasks.merge(id, 1, Integer::sum);
    }

    private boolean tryAcquireManual(Long id) {
        return activeTasks.putIfAbsent(id, 1) == null;
    }

    private void releaseTask(Long id) {
        activeTasks.computeIfPresent(id, (key, count) -> count <= 1 ? null : count - 1);
    }

    private void recordOutcomeQuietly(Long id, String trigger, String period, String token,
                                      Instant startedAt, boolean success, String resultKey,
                                      String detail) {
        recordOutcomeQuietly(id, trigger, period, token, startedAt, success, resultKey, detail,
                !success, null);
    }

    private void recordOutcomeQuietly(Long id, String trigger, String period, String token,
                                      Instant startedAt, boolean success, String resultKey,
                                      String detail, boolean retryPending,
                                      String retryChannels) {
        try {
            reports.recordOutcome(id, trigger, period, token, startedAt, success, resultKey,
                    detail, retryPending, retryChannels);
        } catch (RuntimeException e) {
            log.warn("Scheduled report {} outcome could not be recorded: {}", id, e.toString());
        }
    }

    private String ownerId() {
        return nodeIdentity != null ? nodeIdentity.id() : localOwnerId;
    }

    private boolean claimPeriod(Long id, String token) {
        if (claimStore == null) {
            return true;
        }
        try {
            return claimStore.claim(id, token, ownerId());
        } catch (RuntimeException e) {
            // Fail closed like the ETL lease: another node may be delivering this period.
            log.warn("Scheduled report {} claim failed; skipping this tick: {}", id,
                    e.toString());
            return false;
        }
    }

    private void finishPeriodClaim(Long id, String token, boolean fullyDelivered) {
        if (claimStore == null) {
            return;
        }
        try {
            if (fullyDelivered) {
                claimStore.markSent(id, token, ownerId());
            } else {
                claimStore.release(id, token, ownerId());
            }
        } catch (RuntimeException e) {
            log.debug("Scheduled report {} claim could not be finalized: {}", id, e.toString());
        }
    }

    private void renewPeriodClaim(Long id, String token) {
        if (claimStore == null) {
            return;
        }
        try {
            claimStore.renew(id, token, ownerId());
        } catch (RuntimeException e) {
            log.debug("Scheduled report {} claim could not be renewed: {}", id, e.toString());
        }
    }

    /** Sends one report definition; {@code force} ignores the period marker (manual button). */
    public Result sendReport(ScheduledReport report, boolean force) {
        if (report == null) {
            return new Result(false, "ai.report.noChannel");
        }
        ZoneId zone = reportZone(report);
        ZonedDateTime now = ZonedDateTime.now(zone);
        Instant started = Instant.now();
        Result result = sendReport(report, force, now.toInstant(), zone);
        if (report.getId() != null) {
            reports.recordOutcome(report.getId(), "MANUAL", report.periodOrDefault(),
                    reportToken(report.periodOrDefault(), now, zone), started,
                    result.sent(), result.messageKey(), result.detail(),
                    result.retryPending(), result.retryChannels());
        }
        return result;
    }

    static boolean reportDue(ScheduledReport report, ZonedDateTime now) {
        if (report == null || now == null) {
            return false;
        }
        if (!now.toLocalTime().format(HH_MM).equals(report.sendTimeOrDefault())) {
            return false;
        }
        return switch (report.periodOrDefault()) {
            case "WEEKLY" -> now.getDayOfWeek().getValue() == report.weekdayOrDefault();
            case "MONTHLY" -> now.getDayOfMonth() == report.monthDayOrDefault();
            default -> true;
        };
    }

    /** Due date matching exact minute (kept for callers/tests that only need exact match). */
    static boolean reportDueWithinGrace(ScheduledReport report, ZonedDateTime now) {
        if (reportDue(report, now)) {
            return true;
        }
        if (report == null || now == null) {
            return false;
        }
        ZonedDateTime last = lastScheduledAt(report, now);
        if (last == null || now.isBefore(last)
                || !now.isBefore(last.plusMinutes(CATCH_UP_GRACE_MINUTES))) {
            return false;
        }
        // Catch-up is only for the current period's occurrence; the previous day's 23:55
        // slot just after midnight belongs to yesterday's token and must not mark today's.
        String currentToken = reportToken(report.periodOrDefault(), now, now.getZone());
        String occurrenceToken = reportToken(report.periodOrDefault(), last, last.getZone());
        return currentToken.equals(occurrenceToken);
    }

    /** Latest scheduled occurrence at or before {@code now} for this report's cadence. */
    static ZonedDateTime lastScheduledAt(ScheduledReport report, ZonedDateTime now) {
        if (report == null || now == null) {
            return null;
        }
        java.time.LocalTime time;
        try {
            String text = report.sendTimeOrDefault();
            time = text == null || text.isBlank() ? java.time.LocalTime.of(9, 0)
                    : java.time.LocalTime.parse(text, HH_MM);
        } catch (RuntimeException e) {
            time = java.time.LocalTime.of(9, 0);
        }
        ZoneId zone = now.getZone();
        String period = report.periodOrDefault();
        java.time.LocalDateTime candidate;
        if ("WEEKLY".equals(period)) {
            int target = report.weekdayOrDefault();
            int days = (now.getDayOfWeek().getValue() - target + 7) % 7;
            candidate = now.toLocalDate().minusDays(days).atTime(time);
            if (candidate.isAfter(now.toLocalDateTime())) {
                candidate = candidate.minusWeeks(1);
            }
        } else if ("MONTHLY".equals(period)) {
            int day = Math.min(28, Math.max(1, report.monthDayOrDefault()));
            candidate = YearMonth.from(now).atDay(day).atTime(time);
            if (candidate.isAfter(now.toLocalDateTime())) {
                candidate = YearMonth.from(now).minusMonths(1).atDay(day).atTime(time);
            }
        } else {
            candidate = now.toLocalDate().atTime(time);
            if (candidate.isAfter(now.toLocalDateTime())) {
                candidate = candidate.minusDays(1);
            }
        }
        return candidate.atZone(zone);
    }

    /** Cross-period retry is allowed: the stored retry token is anchored by the dispatcher. */
    static boolean retryDue(ScheduledReport report, ZonedDateTime now) {
        return report != null && report.getNextRetryAt() != null
                && now != null && !now.toInstant().isBefore(report.getNextRetryAt())
                && !now.toInstant().isAfter(report.getNextRetryAt().plus(java.time.Duration.ofHours(24)))
                && report.getRetryToken() != null && !report.getRetryToken().isBlank()
                && report.retryCountOrDefault() <= ScheduledReportService.MAX_RETRIES;
    }

    static boolean retryDue(ScheduledReport report, String token, ZonedDateTime now) {
        return retryDue(report, now)
                && token != null && token.equals(report.getRetryToken());
    }

    static String markerKey(Long reportId) {
        return MARKER_PREFIX + reportId;
    }

    static String reportToken(String period, ZonedDateTime now, ZoneId zone) {
        return ScheduledReportSchedule.token(period, now, zone);
    }

    private Result sendReport(ScheduledReport report, boolean force, Instant nowInstant,
                              ZoneId zone) {
        return sendReport(report, force, nowInstant, zone, Set.of(), false, true);
    }

    private Result sendReport(ScheduledReport report, boolean force, Instant nowInstant,
                              ZoneId zone, Set<String> onlyChannels, boolean partialRetry,
                              boolean writeMarker) {
        String period = report.periodOrDefault();
        String periodCode = period;
        String token = reportToken(period, nowInstant.atZone(zone), zone);
        String marker = report.getId() == null ? null : markerKey(report.getId());
        // A partial retry intentionally runs while the marker already holds this token; the
        // marker was written by the first attempt and must not block the failed channel.
        if (!force && !partialRetry && marker != null
                && settings.findValue(marker).map(token::equals).orElse(false)) {
            return new Result(false, "ai.report.alreadySent");
        }
        AlertConfigService.Snapshot snapshot = alertConfig.snapshot();
        AlertConfig config = snapshot.config();
        Locale locale = config.alertLocale();

        boolean wantsWebhook = onlyChannels.isEmpty() || onlyChannels.contains("WEBHOOK");
        boolean wantsEmail = onlyChannels.isEmpty() || onlyChannels.contains("EMAIL");
        String url = wantsWebhook && report.webhookEnabledOrFalse()
                ? safeWebhookUrl(snapshot) : null;
        String signSecret = null;
        if (url != null) {
            try {
                signSecret = snapshot.webhookSignSecretOrNull();
            } catch (RuntimeException e) {
                signSecret = null;
            }
        }
        SmtpSettings email = null;
        if (wantsEmail && report.emailEnabledOrFalse()) {
            try {
                email = snapshot.emailSettingsOrNull();
            } catch (RuntimeException e) {
                log.warn("Scheduled report: SMTP settings unreadable ({})", e.toString());
            }
        }
        if (url == null && email == null) {
            if (!onlyChannels.isEmpty()) {
                boolean requestedButUnavailable =
                        (onlyChannels.contains("WEBHOOK") && report.webhookEnabledOrFalse())
                        || (onlyChannels.contains("EMAIL") && report.emailEnabledOrFalse());
                if (requestedButUnavailable) {
                    // The channel is still enabled on the report but currently unreadable or
                    // incomplete: keep the bounded retry rather than silently dropping it.
                    return new Result(false, "ai.report.noChannel", null, true,
                            String.join(",", onlyChannels));
                }
                // The channel that failed earlier has since been disabled; retire the retry.
                return new Result(true, "ai.report.sent", null, false, null);
            }
            return new Result(false, "ai.report.noChannel");
        }

        java.util.List<String> failures = new java.util.ArrayList<>();
        java.util.List<String> failedChannels = new java.util.ArrayList<>();
        if (wantsWebhook && report.webhookEnabledOrFalse() && url == null) {
            failures.add("Webhook: channel unavailable");
            failedChannels.add("WEBHOOK");
        }
        if (wantsEmail && report.emailEnabledOrFalse() && email == null) {
            failures.add("Email: channel unavailable");
            failedChannels.add("EMAIL");
        }

        Window window = reportWindow(period, nowInstant, zone);
        String range = window.range();
        String periodLabel = messages.getMessage(periodLabelKey(period), null, locale);
        String header = messages.getMessage("ai.report.header",
                new Object[]{periodLabel}, locale);
        ReportContent content = reportContent(report, locale, period, window.since(),
                window.until(), window.previousSince(), window.previousUntil(), config);
        String facts = content.facts();
        String aiProse = aiTextOrNull(report.aiEnabledOrFalse(), locale, periodLabel, facts);
        String conclusion = aiProse != null ? aiProse
                : deterministicConclusion(content.data(), locale);
        String summary = aiProse != null ? aiProse : facts;
        String defaultText = header + " · " + range + "\n" + conclusion + "\n\n" + facts;
        String messageText = applyTemplate(report.getMessageTemplate(), header, periodLabel,
                periodCode, range, conclusion, summary, facts, nowInstant, zone, defaultText);
        String webhookText = messageText;
        String emailSubject = header;
        String emailBody = messageText;

        boolean delivered = false;
        if (url != null) {
            try {
                AlertNotifier.Delivery d = notifier.deliverQuiet(url, config.formatOrDefault(),
                        signSecret, webhookText);
                delivered |= d.ok();
                if (!d.ok()) {
                    failures.add("Webhook: " + safeDetail(d.detail()));
                    failedChannels.add("WEBHOOK");
                }
            } catch (RuntimeException e) {
                failures.add("Webhook: " + safeDetail(e.getMessage()));
                failedChannels.add("WEBHOOK");
                log.warn("Scheduled report webhook dispatch failed: {}", e.toString());
            }
        }
        if (email != null) {
            try {
                AlertEmailNotifier.Delivery d = emailNotifier.deliverQuiet(email, emailSubject,
                        emailBody);
                delivered |= d.ok();
                if (!d.ok()) {
                    failures.add("Email: " + safeDetail(d.detail()));
                    failedChannels.add("EMAIL");
                }
            } catch (RuntimeException e) {
                failures.add("Email: " + safeDetail(e.getMessage()));
                failedChannels.add("EMAIL");
                log.warn("Scheduled report e-mail dispatch failed: {}", e.toString());
            }
        }
        if (!delivered) {
            // A full failure retries every configured channel; a partial retry keeps targeting
            // only the channel(s) whose retry failed so the delivered channel is not repeated.
            String pending = partialRetry && !failedChannels.isEmpty()
                    ? String.join(",", failedChannels) : null;
            return new Result(false, "ai.report.dispatchFailed", joinDetail(failures),
                    true, pending);
        }
        // writeMarker is false for a cross-period retry (it must not overwrite the current
        // period's token). A same-period partial retry may write the marker: if the original
        // partial attempt failed to write it, this successful retry restores the marker; if
        // it already holds the same token the write is an idempotent same-value update.
        if (!force && writeMarker && marker != null) {
            try {
                settings.putValue(marker, token);
            } catch (RuntimeException e) {
                // Delivery already happened and the successful run is recorded below; the
                // durable claim's sentAt (or the partial retry channel state) is the fallback.
                // Letting a marker write failure escape would turn this into a retry and
                // re-send the channel(s) that already received the report.
                log.warn("Scheduled report {} period marker could not be written after"
                        + " delivery: {}", report.getId(), e.toString());
            }
        }
        // At least one channel succeeded, so the period is consumed and the marker prevents
        // duplicate delivery; the failed channel alone stays on a bounded retry plan.
        if (!failures.isEmpty()) {
            // If some configured channel was skipped by onlyChannels, no new failure is hidden:
            // failedChannels holds exactly the still-undelivered channels of this attempt.
            String pending = failedChannels.isEmpty() ? null : String.join(",", failedChannels);
            return new Result(true, "ai.report.partial", joinDetail(failures), true, pending);
        }
        return new Result(true, "ai.report.sent", null, false, null);
    }

    /** Renders the current form settings using structured facts without sending or calling AI. */
    public String previewReport(ScheduledReport report) {
        if (report == null) {
            return "";
        }
        ZoneId zone = reportZone(report);
        Instant now = Instant.now();
        String period = report.periodOrDefault();
        Window window = reportWindow(period, now, zone);
        AlertConfig config = alertConfig.snapshot().config();
        Locale locale = config.alertLocale();
        String periodLabel = messages.getMessage(periodLabelKey(period), null, locale);
        String header = messages.getMessage("ai.report.header",
                new Object[]{periodLabel}, locale);
        ReportContent content = reportContent(report, locale, period, window.since(),
                window.until(), window.previousSince(), window.previousUntil(), config);
        String facts = content.facts();
        String conclusion = deterministicConclusion(content.data(), locale);
        String defaultText = header + " · " + window.range() + "\n" + conclusion + "\n\n"
                + facts;
        return applyTemplate(report.getMessageTemplate(), header, periodLabel, period,
                window.range(), conclusion, facts, facts, now, zone, defaultText);
    }

    private record Window(Instant since, Instant until, Instant previousSince,
                          Instant previousUntil, String range) {
    }

    private Window reportWindow(String period, Instant nowInstant, ZoneId zone) {
        String p = period == null ? "DAILY" : period.toUpperCase(Locale.ROOT);
        Instant until = "MONTHLY".equals(p)
                ? YearMonth.from(nowInstant.atZone(zone)).atDay(1)
                        .atStartOfDay(zone).toInstant()
                : nowInstant;
        Instant since = switch (p) {
            case "WEEKLY" -> until.minus(7, ChronoUnit.DAYS);
            case "MONTHLY" -> YearMonth.from(until.atZone(zone)).minusMonths(1)
                    .atDay(1).atStartOfDay(zone).toInstant();
            default -> until.minus(24, ChronoUnit.HOURS);
        };
        Instant previousUntil = since;
        Instant previousSince = "MONTHLY".equals(p)
                ? YearMonth.from(since.atZone(zone)).minusMonths(1)
                        .atDay(1).atStartOfDay(zone).toInstant()
                : since.minus(java.time.Duration.between(since, until));
        return new Window(since, until, previousSince, previousUntil,
                reportRange(p, since, until, zone));
    }

    private String applyTemplate(String template, String header, String periodLabel,
                                 String periodCode, String range, String conclusion,
                                 String summary, String facts, Instant nowInstant, ZoneId zone,
                                 String fallback) {
        String rendered = ReportMessageTemplates.render(template, header, periodLabel,
                periodCode, range, conclusion, summary, facts, nowInstant, zone);
        return rendered == null ? fallback : rendered;
    }

    private String aiTextOrNull(boolean useAi, Locale locale, String periodLabel, String facts) {
        if (!useAi) {
            return null;
        }
        try {
            AiProvider provider = providers.activeProvider().orElse(null);
            if (provider == null) {
                return null;
            }
            String key = providers.decryptKey(provider);
            if (key == null) {
                return null;
            }
            AiChatClient.ChatResult result = chat.complete(provider, key,
                    messages.getMessage("ai.report.system", new Object[]{periodLabel}, locale),
                    messages.getMessage("ai.digest.ask", null, locale) + "\n\n" + facts, 700);
            if (result == null || !result.isSuccess()
                    || result.getText() == null || result.getText().isBlank()) {
                return null;
            }
            return result.getText().trim();
        } catch (RuntimeException e) {
            // AI is an optional enhancement: a provider/transport failure must fall back to
            // the deterministic report facts, not fail the scheduled delivery itself.
            log.warn("Scheduled report AI summary unavailable; using structured facts: {}",
                    e.toString());
            return null;
        }
    }

    private String deterministicConclusion(ConclusionData data, Locale locale) {
        if (data.errorProjects == 0 && data.syncFailed == 0 && data.etlTaskFailed == 0
                && data.etlBatchFailed == 0 && data.etlWorkflowFailed == 0
                && data.openAlerts == 0) {
            return messages.getMessage("ai.report.conclusion.ok", null, locale);
        }
        // Only mention the categories that actually have findings, so a scoped ETL report
        // does not read as "0 projects in error, 0 sync failures, ...".
        List<String> parts = new ArrayList<>();
        if (data.errorProjects > 0) {
            parts.add(messages.getMessage("ai.report.conclusion.projects",
                    new Object[]{data.errorProjects}, locale));
        }
        if (data.syncFailed > 0) {
            parts.add(messages.getMessage("ai.report.conclusion.sync",
                    new Object[]{data.syncFailed}, locale));
        }
        if (data.etlTaskFailed > 0) {
            parts.add(messages.getMessage("ai.report.conclusion.etlTasks",
                    new Object[]{data.etlTaskFailed}, locale));
        }
        if (data.etlBatchFailed > 0) {
            parts.add(messages.getMessage("ai.report.conclusion.etlBatches",
                    new Object[]{data.etlBatchFailed}, locale));
        }
        if (data.etlWorkflowFailed > 0) {
            parts.add(messages.getMessage("ai.report.conclusion.etlWorkflows",
                    new Object[]{data.etlWorkflowFailed}, locale));
        }
        if (data.openAlerts > 0) {
            parts.add(messages.getMessage("ai.report.conclusion.alerts",
                    new Object[]{data.openAlerts}, locale));
        }
        String separator = "zh".equals(locale.getLanguage()) ? "、" : ", ";
        return messages.getMessage("ai.report.conclusion.issues",
                new Object[]{String.join(separator, parts)}, locale);
    }

    private static final class ConclusionData {
        int errorProjects;
        long syncFailed;
        long etlTaskFailed;
        long etlBatchFailed;
        long etlWorkflowFailed;
        long openAlerts;
    }

    private record ReportContent(String facts, ConclusionData data) {
    }

    String reportFacts(ScheduledReport report, Locale locale, String period, Instant since,
                       Instant until) {
        return reportFacts(report, locale, period, since, until, null, null);
    }

    String reportFacts(ScheduledReport report, Locale locale, String period, Instant since,
                       Instant until, Instant previousSince, Instant previousUntil) {
        return reportContent(report, locale, period, since, until, previousSince, previousUntil,
                alertConfig.snapshot().config()).facts();
    }

    private ReportContent reportContent(ScheduledReport report, Locale locale, String period,
                                        Instant since, Instant until, Instant previousSince,
                                        Instant previousUntil, AlertConfig alertConfig) {
        String scope = report.scopeTypeOrDefault();
        Long scopeId = report.getScopeId();
        boolean sync = report.includeSyncOrTrue();
        boolean etl = report.includeEtlOrTrue();
        boolean alerts = report.includeAlertsOrTrue();
        ConclusionData data = new ConclusionData();
        StringBuilder sb = new StringBuilder();
        switch (scope) {
            case "PROJECT" -> {
                String name = projectName(scopeId);
                sb.append(messages.getMessage("ai.report.scope.project",
                        new Object[]{name + " (#" + scopeId + ")"}, locale)).append('\n');
                if (sync) {
                    section(sb, "ai.report.section.sync", locale);
                    appendSyncFacts(sb, locale, scopeId, since, until,
                            previousSince, previousUntil, data);
                }
                if (alerts) {
                    section(sb, "ai.report.section.alerts", locale);
                    appendAlerts(sb, locale, scopeId, since, until, data, alertConfig);
                }
            }
            case "ETL_TASK" -> {
                sb.append(messages.getMessage("ai.report.scope.etlTask",
                        new Object[]{etlTaskName(scopeId) + " (#" + scopeId + ")"}, locale))
                        .append('\n');
                if (etl) {
                    section(sb, "ai.report.section.etl", locale);
                    appendEtlTaskFacts(sb, locale, scopeId, since, until,
                            previousSince, previousUntil, data);
                }
            }
            case "ETL_BATCH" -> {
                sb.append(messages.getMessage("ai.report.scope.etlBatch",
                        new Object[]{etlBatchName(scopeId) + " (#" + scopeId + ")"}, locale))
                        .append('\n');
                if (etl) {
                    section(sb, "ai.report.section.etl", locale);
                    appendEtlBatchFacts(sb, locale, scopeId, since, until, data);
                }
            }
            case "ETL_WORKFLOW" -> {
                sb.append(messages.getMessage("ai.report.scope.etlWorkflow",
                        new Object[]{etlWorkflowName(scopeId) + " (#" + scopeId + ")"}, locale))
                        .append('\n');
                if (etl) {
                    section(sb, "ai.report.section.etl", locale);
                    appendEtlWorkflowFacts(sb, locale, scopeId, since, until, data);
                }
            }
            default -> {
                sb.append(messages.getMessage("ai.report.scope.all", null, locale)).append('\n');
                section(sb, "ai.report.section.projects", locale);
                appendProjectOverview(sb, locale, data);
                if (sync) {
                    section(sb, "ai.report.section.sync", locale);
                    appendSyncFacts(sb, locale, null, since, until,
                            previousSince, previousUntil, data);
                }
                if (etl) {
                    section(sb, "ai.report.section.etl", locale);
                    appendEtlTaskFacts(sb, locale, null, since, until,
                            previousSince, previousUntil, data);
                    appendEtlBatchFacts(sb, locale, null, since, until, data);
                    appendEtlWorkflowFacts(sb, locale, null, since, until, data);
                }
                if (alerts) {
                    section(sb, "ai.report.section.alerts", locale);
                    appendAlerts(sb, locale, null, since, until, data, alertConfig);
                }
            }
        }
        return new ReportContent(sb.toString().trim(), data);
    }

    private void section(StringBuilder sb, String key, Locale locale) {
        if (sb.length() > 0) {
            sb.append('\n');
        }
        sb.append(messages.getMessage(key, null, locale)).append('\n');
    }

    private void appendProjectOverview(StringBuilder sb, Locale locale, ConclusionData data) {
        long total = projects.count();
        long enabled = projects.countByEnabledTrue();
        List<SyncTask> errors = syncTasks.findByStatus(TaskStatus.ERROR);
        data.errorProjects = errors.size();
        sb.append(messages.getMessage("ai.digest.projects",
                new Object[]{total, enabled, errors.size()}, locale)).append('\n');
        if (!errors.isEmpty()) {
            // Only the projects that can appear in the printed top-5 need their names.
            List<Long> topProjectIds = errors.stream()
                    .map(SyncTask::getProjectId)
                    .filter(java.util.Objects::nonNull)
                    .distinct()
                    .limit(TOP_LIST)
                    .toList();
            Map<Long, String> names = new LinkedHashMap<>();
            projects.findAllById(topProjectIds)
                    .forEach(p -> names.put(p.getId(), p.getName()));
            String list = errors.stream()
                    .limit(TOP_LIST)
                    .map(t -> names.getOrDefault(t.getProjectId(), "#" + t.getProjectId()))
                    .reduce((a, b) -> a + ", " + b).orElse("");
            sb.append(messages.getMessage("ai.digest.projectErrors",
                    new Object[]{list}, locale)).append('\n');
        }
    }

    private void appendSyncFacts(StringBuilder sb, Locale locale, Long projectId, Instant since,
                                 Instant until, Instant previousSince, Instant previousUntil,
                                 ConclusionData data) {
        long ok = 0;
        long failed = 0;
        for (Object[] row : changeLogs.countBySuccessBetweenScoped(since, until, projectId)) {
            long count = ((Number) row[1]).longValue();
            if (Boolean.TRUE.equals(row[0])) {
                ok += count;
            } else {
                failed += count;
            }
        }
        long changedObjects = changeLogs.countDistinctObjectsBetweenScoped(since, until, projectId);
        long periodRows = changeLogs.sumAffectedRowsBetweenScoped(since, until, projectId);
        long cumulativeRows = syncProgress.sumRowsSyncedScoped(projectId);
        data.syncFailed += failed;
        sb.append(messages.getMessage("ai.report.sync.summary",
                new Object[]{changedObjects, periodRows, cumulativeRows, ok, failed}, locale))
                .append('\n');
        if (previousSince != null && previousUntil != null) {
            long previousFailed = 0;
            for (Object[] row : changeLogs.countBySuccessBetweenScoped(
                    previousSince, previousUntil, projectId)) {
                if (!Boolean.TRUE.equals(row[0])) {
                    previousFailed += ((Number) row[1]).longValue();
                }
            }
            long previousRows = changeLogs.sumAffectedRowsBetweenScoped(
                    previousSince, previousUntil, projectId);
            sb.append(messages.getMessage("ai.report.sync.compare",
                    new Object[]{periodRows, previousRows, failed, previousFailed}, locale))
                    .append('\n');
        }
        List<ChangeLog> failures = changeLogs.topFailuresBetweenScoped(since, until, projectId,
                PageRequest.of(0, 20));
        if (failures != null && !failures.isEmpty()) {
            Map<String, Integer> counts = new LinkedHashMap<>();
            for (ChangeLog failure : failures) {
                String name = failure.getObjectName() == null ? "?" : failure.getObjectName();
                counts.merge(name, 1, Integer::sum);
            }
            String top = counts.entrySet().stream()
                    .sorted((a, b) -> Integer.compare(b.getValue(), a.getValue()))
                    .limit(TOP_LIST)
                    .map(e -> e.getKey() + " x" + e.getValue())
                    .reduce((a, b) -> a + ", " + b).orElse("");
            sb.append(messages.getMessage("ai.digest.failedObjects",
                    new Object[]{top}, locale)).append('\n');
        }
    }

    private void appendEtlTaskFacts(StringBuilder sb, Locale locale, Long taskId, Instant since,
                                    Instant until, Instant previousSince, Instant previousUntil,
                                    ConclusionData data) {
        EtlRunSummary summary = etlRuns.summaryBetween(taskId, since, until);
        long total = summary == null || summary.count() == null ? 0 : summary.count();
        long success = summary == null || summary.success() == null ? 0 : summary.success();
        long rows = summary == null || summary.rowsWritten() == null ? 0 : summary.rowsWritten();
        long failed = Math.max(0, total - success);
        data.etlTaskFailed += failed;
        sb.append(messages.getMessage("ai.report.etlTasks.summary",
                new Object[]{total, success, failed, rows}, locale)).append('\n');
        if (previousSince != null && previousUntil != null) {
            EtlRunSummary previous = etlRuns.summaryBetween(taskId, previousSince, previousUntil);
            long previousTotal = previous == null || previous.count() == null
                    ? 0 : previous.count();
            long previousSuccess = previous == null || previous.success() == null
                    ? 0 : previous.success();
            sb.append(messages.getMessage("ai.report.etlTasks.compare",
                    new Object[]{total, previousTotal, failed,
                            Math.max(0, previousTotal - previousSuccess)}, locale))
                    .append('\n');
        }
        if (failed > 0) {
            List<Object[]> topFailed = etlRuns.topFailedTasksBetween(taskId, since, until,
                    PageRequest.of(0, TOP_LIST));
            if (topFailed != null && !topFailed.isEmpty()) {
                String list = topFailed.stream().map(row -> {
                    Long id = row[0] instanceof Number n ? n.longValue() : null;
                    long count = row[1] instanceof Number n ? n.longValue() : 0;
                    return etlTaskName(id) + " x" + count;
                }).reduce((a, b) -> a + ", " + b).orElse("");
                if (!list.isEmpty()) {
                    sb.append(messages.getMessage("ai.report.etlFailedTasks",
                            new Object[]{list}, locale)).append('\n');
                }
            }
        }
    }

    private void appendEtlBatchFacts(StringBuilder sb, Locale locale, Long batchId, Instant since,
                                     Instant until, ConclusionData data) {
        EtlBatchSummary summary = batchRuns.summaryBetween(batchId, since, until);
        long total = summary == null || summary.count() == null ? 0 : summary.count();
        long success = summary == null || summary.success() == null ? 0 : summary.success();
        long rows = summary == null || summary.rowsWritten() == null ? 0 : summary.rowsWritten();
        long failed = Math.max(0, total - success);
        data.etlBatchFailed += failed;
        sb.append(messages.getMessage("ai.report.etlBatches.summary",
                new Object[]{total, success, failed, rows}, locale))
                .append('\n');
    }

    private void appendEtlWorkflowFacts(StringBuilder sb, Locale locale, Long workflowId,
                                        Instant since, Instant until, ConclusionData data) {
        long success = 0;
        long failed = 0;
        long canceled = 0;
        long running = 0;
        for (Object[] row : workflowRuns.countByStatusBetween(workflowId, since, until)) {
            long count = ((Number) row[1]).longValue();
            EtlWorkflowRunStatus status = row[0] instanceof EtlWorkflowRunStatus s ? s : null;
            if (status == EtlWorkflowRunStatus.SUCCESS) success += count;
            else if (status == EtlWorkflowRunStatus.FAILED) failed += count;
            else if (status == EtlWorkflowRunStatus.CANCELED) canceled += count;
            else if (status == EtlWorkflowRunStatus.RUNNING) running += count;
        }
        data.etlWorkflowFailed += failed;
        sb.append(messages.getMessage("ai.report.etlWorkflows.summary",
                new Object[]{success + failed + canceled + running, success, failed, canceled,
                        running}, locale)).append('\n');
    }

    private void appendAlerts(StringBuilder sb, Locale locale, Long projectId, Instant since,
                              Instant until, ConclusionData data, AlertConfig config) {
        List<AlertState> open = List.of();
        if (config != null && config.isEnabled()) {
            Set<com.qqmu.jync.model.AlertCategory> enabled = config.enabledCategorySet();
            open = alertStates.findByActiveTrueOrderByFirstSeenAtDesc().stream()
                    .filter(a -> a.getCategory() != null && enabled.contains(a.getCategory()))
                    .toList();
            if (projectId != null) {
                open = open.stream().filter(a -> projectId.equals(a.getProjectId())).toList();
            }
        }
        data.openAlerts = open.size();
        sb.append(messages.getMessage("ai.digest.alerts",
                new Object[]{open.size()}, locale)).append('\n');
        if (!open.isEmpty()) {
            String list = open.stream()
                    .limit(TOP_LIST)
                    .map(a -> a.getCategory() + " " + (a.getSubject() == null
                            ? a.getObjectKey() : a.getSubject()))
                    .reduce((a, b) -> a + "; " + b).orElse("");
            sb.append(messages.getMessage("ai.digest.alertList",
                    new Object[]{list}, locale)).append('\n');
        }
        long recovered = 0;
        if (alertRecoveryService != null) {
            try {
                recovered = alertRecoveryService.countBetween(since, until, projectId);
            } catch (RuntimeException e) {
                log.debug("Alert recovery count failed: {}", e.toString());
            }
        }
        sb.append(messages.getMessage("ai.report.alerts.recovered",
                new Object[]{recovered}, locale)).append('\n');
    }

    private String projectName(Long id) {
        return id == null ? "?" : projects.findById(id).map(Project::getName).orElse("#" + id);
    }

    private String etlTaskName(Long id) {
        if (id == null) return "?";
        try {
            List<EtlTaskRepository.NameOption> options = etlTasks.findNameOptionsByIdIn(List.of(id));
            if (options != null && !options.isEmpty() && options.get(0) != null) {
                return options.get(0).getName();
            }
        } catch (RuntimeException ignored) {
        }
        return "#" + id;
    }

    private String etlBatchName(Long id) {
        return id == null ? "?" : etlBatches.findById(id).map(EtlBatch::getName).orElse("#" + id);
    }

    private String etlWorkflowName(Long id) {
        return id == null ? "?"
                : etlWorkflows.findById(id).map(EtlWorkflow::getName).orElse("#" + id);
    }

    private String periodLabelKey(String period) {
        return switch (period) {
            case "WEEKLY" -> "ai.report.period.weekly";
            case "MONTHLY" -> "ai.report.period.monthly";
            default -> "ai.report.period.daily";
        };
    }

    private String reportRange(String period, Instant since, Instant until, ZoneId zone) {
        return switch (period) {
            case "WEEKLY" -> DATE.format(since.atZone(zone)) + " ~ "
                    + DATE.format(until.minusSeconds(1).atZone(zone));
            case "MONTHLY" -> YearMonth.from(until.minusSeconds(1).atZone(zone)).toString();
            default -> DATE.format(until.atZone(zone));
        };
    }

    private ZoneId reportZone(ScheduledReport report) {
        String configured = report.zoneOrDefault(properties.getAi().getDigestZone());
        try {
            return ZoneId.of(configured);
        } catch (RuntimeException e) {
            try {
                return ZoneId.of(properties.getAi().getDigestZone());
            } catch (RuntimeException ignored) {
                return ZoneId.systemDefault();
            }
        }
    }

    private static String safeDetail(String detail) {
        if (detail == null) {
            return "delivery failed";
        }
        String clean = detail.replaceAll("[\\r\\n]+", " ").trim();
        if (clean.length() > 400) {
            clean = clean.substring(0, 400) + "…";
        }
        return clean.isEmpty() ? "delivery failed" : clean;
    }

    private static String joinDetail(java.util.List<String> failures) {
        if (failures == null || failures.isEmpty()) {
            return null;
        }
        String joined = String.join("; ", failures);
        return joined.length() > 800 ? joined.substring(0, 800) + "…" : joined;
    }

    private String safeWebhookUrl(AlertConfigService.Snapshot snapshot) {
        try {
            return snapshot.webhookUrlOrNull();
        } catch (RuntimeException e) {
            log.warn("Scheduled report: stored webhook URL cannot be read: {}", e.toString());
            return null;
        }
    }
}
