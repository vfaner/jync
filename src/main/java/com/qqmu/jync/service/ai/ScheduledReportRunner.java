package com.qqmu.jync.service.ai;

import java.time.Instant;
import java.time.YearMonth;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.time.temporal.IsoFields;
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

    public record Result(boolean sent, String messageKey) {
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

    private final ExecutorService workers = Executors.newSingleThreadExecutor(runnable -> {
        Thread thread = new Thread(runnable, "jync-scheduled-report");
        thread.setDaemon(true);
        return thread;
    });
    private final Set<Long> inFlight = ConcurrentHashMap.newKeySet();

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
                                 EtlWorkflowRepository etlWorkflows) {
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
    }

    @jakarta.annotation.PreDestroy
    void shutdown() {
        workers.shutdownNow();
    }

    /**
     * Once-a-minute dispatcher for all enabled report definitions. The marker is written only
     * after delivery; a report in flight is skipped so a slow AI call cannot be queued twice.
     */
    @Scheduled(cron = "0 * * * * *", zone = "UTC")
    public void checkScheduledReports() {
        List<ScheduledReport> enabled;
        try {
            enabled = reports.findEnabled();
        } catch (RuntimeException e) {
            return;
        }
        if (enabled == null || enabled.isEmpty()) {
            return;
        }
        for (ScheduledReport report : enabled) {
            if (report == null || report.getId() == null) {
                continue;
            }
            ZoneId zone = reportZone(report);
            ZonedDateTime now = ZonedDateTime.now(zone);
            if (!reportDue(report, now)) {
                continue;
            }
            String token = reportToken(report.periodOrDefault(), now, zone);
            if (settings.findValue(markerKey(report.getId())).map(token::equals).orElse(false)) {
                continue;
            }
            if (!inFlight.add(report.getId())) {
                continue;
            }
            try {
                workers.submit(() -> {
                    try {
                        Result result = sendReport(report, false, now.toInstant(), zone);
                        if (!"ai.report.alreadySent".equals(result.messageKey())) {
                            reports.recordResult(report.getId(), result.messageKey());
                        }
                        if (!result.sent()) {
                            log.debug("Scheduled report {} not sent: {}", report.getId(),
                                    result.messageKey());
                        }
                    } catch (RuntimeException e) {
                        log.warn("Scheduled report {} failed: {}", report.getId(), e.toString());
                        reports.recordResult(report.getId(), "ai.report.dispatchFailed");
                    } finally {
                        inFlight.remove(report.getId());
                    }
                });
            } catch (RejectedExecutionException e) {
                inFlight.remove(report.getId());
                log.warn("Scheduled report {} skipped: worker unavailable", report.getId());
            }
        }
    }

    /** Sends one report definition; {@code force} ignores the period marker (manual button). */
    public Result sendReport(ScheduledReport report, boolean force) {
        if (report == null) {
            return new Result(false, "ai.report.noChannel");
        }
        ZoneId zone = reportZone(report);
        ZonedDateTime now = ZonedDateTime.now(zone);
        Result result = sendReport(report, force, now.toInstant(), zone);
        if (report.getId() != null) {
            reports.recordResult(report.getId(), result.messageKey());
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

    static String markerKey(Long reportId) {
        return MARKER_PREFIX + reportId;
    }

    static String reportToken(String period, ZonedDateTime now, ZoneId zone) {
        ZonedDateTime local = now.withZoneSameInstant(zone);
        return switch (period == null ? "DAILY" : period.toUpperCase(Locale.ROOT)) {
            case "WEEKLY" -> String.format(Locale.ROOT, "%04d-W%02d",
                    local.get(IsoFields.WEEK_BASED_YEAR),
                    local.get(IsoFields.WEEK_OF_WEEK_BASED_YEAR));
            case "MONTHLY" -> YearMonth.from(local).minusMonths(1).toString();
            default -> DATE.format(local);
        };
    }

    private Result sendReport(ScheduledReport report, boolean force, Instant nowInstant,
                              ZoneId zone) {
        String period = report.periodOrDefault();
        String periodCode = period;
        String token = reportToken(period, nowInstant.atZone(zone), zone);
        String marker = report.getId() == null ? null : markerKey(report.getId());
        if (!force && marker != null
                && settings.findValue(marker).map(token::equals).orElse(false)) {
            return new Result(false, "ai.report.alreadySent");
        }
        AlertConfig config = alertConfig.load();
        Locale locale = config.alertLocale();

        String url = report.webhookEnabledOrFalse() ? safeWebhookUrl() : null;
        String signSecret;
        try {
            signSecret = alertConfig.webhookSignSecretOrNull();
        } catch (RuntimeException e) {
            signSecret = null;
        }
        SmtpSettings email = null;
        if (report.emailEnabledOrFalse()) {
            try {
                email = alertConfig.emailSettingsOrNull();
            } catch (RuntimeException e) {
                log.warn("Scheduled report: SMTP settings unreadable ({})", e.toString());
            }
        }
        if (url == null && email == null) {
            return new Result(false, "ai.report.noChannel");
        }

        Instant until = "MONTHLY".equals(period)
                ? YearMonth.from(nowInstant.atZone(zone)).atDay(1)
                        .atStartOfDay(zone).toInstant()
                : nowInstant;
        Instant since = switch (period) {
            case "WEEKLY" -> until.minus(7, ChronoUnit.DAYS);
            case "MONTHLY" -> YearMonth.from(until.atZone(zone)).minusMonths(1)
                    .atDay(1).atStartOfDay(zone).toInstant();
            default -> until.minus(24, ChronoUnit.HOURS);
        };
        String range = reportRange(period, since, until, zone);
        String periodLabel = messages.getMessage(periodLabelKey(period), null, locale);
        String header = messages.getMessage("ai.report.header",
                new Object[]{periodLabel}, locale);
        String facts = reportFacts(report, locale, period, since, until);
        String summary = reportBody(report.aiEnabledOrFalse(), locale, periodLabel, facts);
        String defaultText = header + " · " + range + "\n" + summary;
        String messageText = applyTemplate(report.getMessageTemplate(), header, periodLabel,
                periodCode, range, summary, facts, nowInstant, zone, defaultText);
        String webhookText = messageText;
        String emailSubject = header;
        String emailBody = messageText;

        boolean delivered = false;
        if (url != null) {
            try {
                delivered |= notifier.deliverQuiet(url, config.formatOrDefault(), signSecret,
                        webhookText).ok();
            } catch (RuntimeException e) {
                log.warn("Scheduled report webhook dispatch failed: {}", e.toString());
            }
        }
        if (email != null) {
            try {
                delivered |= emailNotifier.deliverQuiet(email, emailSubject, emailBody).ok();
            } catch (RuntimeException e) {
                log.warn("Scheduled report e-mail dispatch failed: {}", e.toString());
            }
        }
        if (!delivered) {
            return new Result(false, "ai.report.dispatchFailed");
        }
        if (!force && marker != null) {
            settings.putValue(marker, token);
        }
        return new Result(true, "ai.report.sent");
    }

    private String applyTemplate(String template, String header, String periodLabel,
                                 String periodCode, String range, String summary, String facts,
                                 Instant nowInstant, ZoneId zone, String fallback) {
        String rendered = ReportMessageTemplates.render(template, header, periodLabel,
                periodCode, range, summary, facts, nowInstant, zone);
        return rendered == null ? fallback : rendered;
    }

    private String reportBody(boolean useAi, Locale locale, String periodLabel, String facts) {
        if (!useAi) {
            return facts;
        }
        AiProvider provider = providers.activeProvider().orElse(null);
        if (provider == null) {
            return facts;
        }
        String key = providers.decryptKey(provider);
        if (key == null) {
            return facts;
        }
        AiChatClient.ChatResult result = chat.complete(provider, key,
                messages.getMessage("ai.report.system", new Object[]{periodLabel}, locale),
                messages.getMessage("ai.digest.ask", null, locale) + "\n\n" + facts, 700);
        if (result == null || !result.isSuccess()
                || result.getText() == null || result.getText().isBlank()) {
            return facts;
        }
        return result.getText().trim();
    }

    String reportFacts(ScheduledReport report, Locale locale, String period, Instant since,
                       Instant until) {
        String scope = report.scopeTypeOrDefault();
        Long scopeId = report.getScopeId();
        StringBuilder sb = new StringBuilder();
        switch (scope) {
            case "PROJECT" -> {
                String name = projectName(scopeId);
                sb.append(messages.getMessage("ai.report.scope.project",
                        new Object[]{name + " (#" + scopeId + ")"}, locale)).append('\n');
                appendSyncFacts(sb, locale, scopeId, since, until);
                appendAlerts(sb, locale, scopeId);
            }
            case "ETL_TASK" -> {
                sb.append(messages.getMessage("ai.report.scope.etlTask",
                        new Object[]{etlTaskName(scopeId) + " (#" + scopeId + ")"}, locale))
                        .append('\n');
                appendEtlTaskFacts(sb, locale, scopeId, since, until);
            }
            case "ETL_BATCH" -> {
                sb.append(messages.getMessage("ai.report.scope.etlBatch",
                        new Object[]{etlBatchName(scopeId) + " (#" + scopeId + ")"}, locale))
                        .append('\n');
                appendEtlBatchFacts(sb, locale, scopeId, since, until);
            }
            case "ETL_WORKFLOW" -> {
                sb.append(messages.getMessage("ai.report.scope.etlWorkflow",
                        new Object[]{etlWorkflowName(scopeId) + " (#" + scopeId + ")"}, locale))
                        .append('\n');
                appendEtlWorkflowFacts(sb, locale, scopeId, since, until);
            }
            default -> {
                sb.append(messages.getMessage("ai.report.scope.all", null, locale)).append('\n');
                appendProjectOverview(sb, locale);
                appendSyncFacts(sb, locale, null, since, until);
                appendEtlTaskFacts(sb, locale, null, since, until);
                appendEtlBatchFacts(sb, locale, null, since, until);
                appendEtlWorkflowFacts(sb, locale, null, since, until);
                appendAlerts(sb, locale, null);
            }
        }
        return sb.toString().trim();
    }

    private void appendProjectOverview(StringBuilder sb, Locale locale) {
        long total = projects.count();
        long enabled = projects.countByEnabledTrue();
        List<SyncTask> errors = syncTasks.findByStatus(TaskStatus.ERROR);
        sb.append(messages.getMessage("ai.digest.projects",
                new Object[]{total, enabled, errors.size()}, locale)).append('\n');
        if (!errors.isEmpty()) {
            Map<Long, String> names = new LinkedHashMap<>();
            projects.findAllById(errors.stream().map(SyncTask::getProjectId).toList())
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
                                 Instant until) {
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
        sb.append(messages.getMessage("ai.report.sync.summary",
                new Object[]{changedObjects, periodRows, cumulativeRows, ok, failed}, locale))
                .append('\n');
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
                                    Instant until) {
        EtlRunSummary summary = etlRuns.summaryBetween(taskId, since, until);
        long total = summary == null || summary.count() == null ? 0 : summary.count();
        long success = summary == null || summary.success() == null ? 0 : summary.success();
        long rows = summary == null || summary.rowsWritten() == null ? 0 : summary.rowsWritten();
        sb.append(messages.getMessage("ai.report.etlTasks.summary",
                new Object[]{total, success, Math.max(0, total - success), rows}, locale))
                .append('\n');
    }

    private void appendEtlBatchFacts(StringBuilder sb, Locale locale, Long batchId, Instant since,
                                     Instant until) {
        EtlBatchSummary summary = batchRuns.summaryBetween(batchId, since, until);
        long total = summary == null || summary.count() == null ? 0 : summary.count();
        long success = summary == null || summary.success() == null ? 0 : summary.success();
        long rows = summary == null || summary.rowsWritten() == null ? 0 : summary.rowsWritten();
        sb.append(messages.getMessage("ai.report.etlBatches.summary",
                new Object[]{total, success, Math.max(0, total - success), rows}, locale))
                .append('\n');
    }

    private void appendEtlWorkflowFacts(StringBuilder sb, Locale locale, Long workflowId,
                                        Instant since, Instant until) {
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
        sb.append(messages.getMessage("ai.report.etlWorkflows.summary",
                new Object[]{success + failed + canceled + running, success, failed, canceled,
                        running}, locale)).append('\n');
    }

    private void appendAlerts(StringBuilder sb, Locale locale, Long projectId) {
        List<AlertState> open = alertStates.findByActiveTrueOrderByFirstSeenAtDesc();
        if (projectId != null) {
            open = open.stream().filter(a -> projectId.equals(a.getProjectId())).toList();
        }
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

    private String safeWebhookUrl() {
        try {
            return alertConfig.webhookUrlOrNull();
        } catch (IllegalStateException e) {
            return null;
        }
    }
}
