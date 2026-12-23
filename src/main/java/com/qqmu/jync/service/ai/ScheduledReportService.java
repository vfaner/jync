package com.qqmu.jync.service.ai;

import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.dto.ScheduledReportForm;
import com.qqmu.jync.model.ScheduledReport;
import com.qqmu.jync.model.ScheduledReportRun;
import com.qqmu.jync.repository.ScheduledReportRepository;
import com.qqmu.jync.repository.ScheduledReportRunRepository;
import com.qqmu.jync.service.settings.SystemSettingKey;
import com.qqmu.jync.service.settings.SystemSettingService;

/** CRUD and validation for user-defined scheduled reports. */
@Service
public class ScheduledReportService {

    private static final Set<String> PERIODS = Set.of("DAILY", "WEEKLY", "MONTHLY");
    private static final Set<String> SCOPES = Set.of(
            "ALL", "PROJECT", "ETL_TASK", "ETL_BATCH", "ETL_WORKFLOW");

    /** Bounded retry policy for failed scheduled deliveries: 5 / 15 / 30 minutes. */
    public static final int MAX_RETRIES = 3;
    static final int[] RETRY_DELAY_MINUTES = {5, 15, 30};

    static final int DEFAULT_HISTORY_MAX_ROWS = 100;
    static final int DEFAULT_HISTORY_RETENTION_DAYS = 180;

    private final ScheduledReportRepository repository;
    private final ScheduledReportRunRepository runRepository;
    private final SystemSettingService settings;

    public ScheduledReportService(ScheduledReportRepository repository,
                                  ScheduledReportRunRepository runRepository,
                                  SystemSettingService settings) {
        this.repository = repository;
        this.runRepository = runRepository;
        this.settings = settings;
    }

    public int historyMaxRows() {
        return intSetting(SystemSettingKey.REPORT_HISTORY_MAX_ROWS.key(),
                DEFAULT_HISTORY_MAX_ROWS, 10, 5000);
    }

    public int historyRetentionDays() {
        return intSetting(SystemSettingKey.REPORT_HISTORY_RETENTION_DAYS.key(),
                DEFAULT_HISTORY_RETENTION_DAYS, 1, 3650);
    }

    @Transactional
    public void saveHistorySettings(Integer maxRows, Integer days) {
        int rows = maxRows == null ? DEFAULT_HISTORY_MAX_ROWS : maxRows;
        if (rows < 10 || rows > 5000) {
            throw new IllegalArgumentException("error.report.historyMaxRows");
        }
        int keepDays = days == null ? DEFAULT_HISTORY_RETENTION_DAYS : days;
        if (keepDays < 1 || keepDays > 3650) {
            throw new IllegalArgumentException("error.report.historyDays");
        }
        settings.putValue(SystemSettingKey.REPORT_HISTORY_MAX_ROWS.key(), String.valueOf(rows));
        settings.putValue(SystemSettingKey.REPORT_HISTORY_RETENTION_DAYS.key(),
                String.valueOf(keepDays));
    }

    private int intSetting(String key, int fallback, int min, int max) {
        try {
            return settings.findValue(key).map(String::trim).map(Integer::parseInt)
                    .filter(v -> v >= min && v <= max).orElse(fallback);
        } catch (RuntimeException e) {
            return fallback;
        }
    }

    @Transactional(readOnly = true)
    public List<ScheduledReport> findAll() {
        return repository.findAllByOrderByIdAsc();
    }

    @Transactional(readOnly = true)
    public Page<ScheduledReport> page(String query, Pageable pageable) {
        String q = query == null ? "" : query.trim();
        if (q.isEmpty()) {
            return repository.findAllByOrderByIdAsc(pageable);
        }
        return repository.search(q, pageable);
    }

    @Transactional(readOnly = true)
    public List<ScheduledReport> findEnabled() {
        return repository.findByEnabledTrueOrderByIdAsc();
    }

    @Transactional(readOnly = true)
    public Optional<ScheduledReport> findById(Long id) {
        return id == null ? Optional.empty() : repository.findById(id);
    }

    @Transactional
    public ScheduledReport save(ScheduledReportForm form) {
        ScheduledReport report = form.getId() == null ? new ScheduledReport()
                : repository.findById(form.getId()).orElseThrow(
                        () -> new IllegalArgumentException("error.report.notFound"));
        String name = form.getName() == null ? "" : form.getName().trim();
        if (name.isEmpty() || name.length() > 128) {
            throw new IllegalArgumentException("error.report.name");
        }
        String description = form.getDescription() == null ? null : form.getDescription().trim();
        if (description != null && description.length() > 512) {
            throw new IllegalArgumentException("error.report.description");
        }
        String period = form.getPeriod() == null ? "DAILY"
                : form.getPeriod().trim().toUpperCase(Locale.ROOT);
        if (!PERIODS.contains(period)) {
            throw new IllegalArgumentException("error.alert.report.period");
        }
        String sendTime = form.getSendTime() == null ? "" : form.getSendTime().trim();
        if (sendTime.isEmpty()) {
            sendTime = "09:00";
        }
        if (!sendTime.matches("([01]\\d|2[0-3]):[0-5]\\d")) {
            throw new IllegalArgumentException("error.alert.report.time");
        }
        int weekday = form.getWeekday() == null ? 1 : form.getWeekday();
        if (weekday < 1 || weekday > 7) {
            throw new IllegalArgumentException("error.alert.report.weekday");
        }
        int monthDay = form.getMonthDay() == null ? 1 : form.getMonthDay();
        if (monthDay < 1 || monthDay > 28) {
            throw new IllegalArgumentException("error.alert.report.monthDay");
        }
        String zone = form.getZone() == null ? "" : form.getZone().trim();
        if (!zone.isEmpty()) {
            if (zone.length() > 64) {
                throw new IllegalArgumentException("error.alert.report.zone");
            }
            try {
                ZoneId.of(zone);
            } catch (RuntimeException e) {
                throw new IllegalArgumentException("error.alert.report.zone");
            }
        }
        String scope = form.getScopeType() == null ? "ALL"
                : form.getScopeType().trim().toUpperCase(Locale.ROOT);
        if (!SCOPES.contains(scope)) {
            throw new IllegalArgumentException("error.report.scope");
        }
        Long scopeId = form.getScopeId();
        if (!"ALL".equals(scope)) {
            if (scopeId == null || scopeId <= 0) {
                throw new IllegalArgumentException("error.report.scopeId");
            }
        } else {
            scopeId = null;
        }
        if (!form.isWebhookEnabled() && !form.isEmailEnabled()) {
            throw new IllegalArgumentException("error.report.channel");
        }
        String messageTemplate = trimToNull(form.getMessageTemplate());
        if (messageTemplate != null && messageTemplate.length() > 2000) {
            throw new IllegalArgumentException("error.alert.reportTemplateTooLong");
        }

        boolean scheduleChanged = !Objects.equals(report.getPeriod(), period)
                || !Objects.equals(report.getSendTime(), sendTime)
                || !Objects.equals(report.getWeekday(), weekday)
                || !Objects.equals(report.getMonthDay(), monthDay)
                || !Objects.equals(report.getZone(), zone.isEmpty() ? null : zone);
        report.setName(name);
        report.setDescription(description == null || description.isEmpty() ? null : description);
        report.setEnabled(form.isEnabled());
        report.setPeriod(period);
        report.setSendTime(sendTime);
        report.setWeekday(weekday);
        report.setMonthDay(monthDay);
        report.setZone(zone.isEmpty() ? null : zone);
        if (scheduleChanged) {
            report.clearRetry();
        }
        report.setScopeType(scope);
        report.setScopeId(scopeId);
        report.setWebhookEnabled(form.isWebhookEnabled());
        report.setEmailEnabled(form.isEmailEnabled());
        report.setAiEnabled(form.isAiEnabled());
        report.setMessageTemplate(messageTemplate);
        report.setIncludeSync(form.isIncludeSync());
        report.setIncludeEtl(form.isIncludeEtl());
        report.setIncludeAlerts(form.isIncludeAlerts());
        return repository.save(report);
    }

    @Transactional
    public void delete(Long id) {
        if (id != null && repository.existsById(id)) {
            runRepository.deleteByReportId(id);
            repository.deleteById(id);
            // The per-period dedup marker is an implementation detail of this report row;
            // leaving it behind leaks a system setting row for every deleted report.
            settings.removeValue(ScheduledReportRunner.markerKey(id));
        }
    }

    @Transactional(readOnly = true)
    public List<ScheduledReportRun> history(Long reportId) {
        return history(reportId, null, null);
    }

    @Transactional(readOnly = true)
    public List<ScheduledReportRun> history(Long reportId, Boolean success, String trigger) {
        return historyPage(reportId, success, trigger,
                org.springframework.data.domain.PageRequest.of(0, historyMaxRows())).getContent();
    }

    @Transactional(readOnly = true)
    public Page<ScheduledReportRun> historyPage(Long reportId, Boolean success, String trigger,
                                                 Pageable pageable) {
        if (reportId == null) {
            return Page.empty(pageable);
        }
        String normalizedTrigger = trigger == null || trigger.isBlank()
                ? null : trigger.trim().toUpperCase(Locale.ROOT);
        return runRepository.search(reportId, success, normalizedTrigger, pageable);
    }

    @Transactional
    public void recordOutcome(Long id, String trigger, String period, String token,
                              Instant startedAt, boolean success, String resultKey) {
        recordOutcome(id, trigger, period, token, startedAt, success, resultKey, null);
    }

    /**
     * Records one delivery attempt: updates the report's last state, schedules the next
     * bounded retry for a failed scheduled/retry attempt, and appends the history row.
     * Any successful attempt (including a manual send) clears a pending retry so the
     * recipient does not receive the same period twice; a failed manual send leaves the
     * automatic retry plan untouched.
     */
    @Transactional
    public void recordOutcome(Long id, String trigger, String period, String token,
                              Instant startedAt, boolean success, String resultKey,
                              String resultDetail) {
        if (id == null) {
            return;
        }
        Instant now = Instant.now();
        repository.findById(id).ifPresent(report -> {
            report.setLastResult(resultKey);
            report.setLastSentAt(now);
            if (success) {
                report.clearRetry();
            } else if (!"MANUAL".equals(trigger) && token != null) {
                if (!token.equals(report.getRetryToken())) {
                    report.setRetryCount(0);
                    report.setNextRetryAt(null);
                }
                int count = report.retryCountOrDefault();
                if (count < MAX_RETRIES) {
                    report.setRetryCount(count + 1);
                    report.setRetryToken(token);
                    report.setNextRetryAt(now.plusSeconds(
                            RETRY_DELAY_MINUTES[count] * 60L));
                } else {
                    report.setRetryToken(token);
                    report.setNextRetryAt(null);
                }
            }
            repository.save(report);

            ScheduledReportRun run = new ScheduledReportRun();
            run.setReportId(report.getId());
            run.setReportName(report.getName());
            run.setPeriod(period == null ? report.periodOrDefault() : period);
            run.setToken(token);
            run.setTriggerType(trigger == null ? "MANUAL" : trigger);
            run.setStartedAt(startedAt == null ? now : startedAt);
            run.setFinishedAt(now);
            run.setSuccess(success);
            run.setResultKey(resultKey);
            run.setResultDetail(resultDetail == null || resultDetail.isBlank()
                    ? null : (resultDetail.length() > 1000
                            ? resultDetail.substring(0, 1000) : resultDetail));
            runRepository.save(run);
            trimHistory(report.getId());
        });
    }

    /** Keeps at most the configured history rows per report (oldest rows removed). */
    private void trimHistory(Long reportId) {
        int maxRows = historyMaxRows();
        List<ScheduledReportRun> recent = runRepository.findByReportIdOrderByIdDesc(reportId,
                org.springframework.data.domain.PageRequest.of(0, maxRows));
        if (recent != null && recent.size() >= maxRows) {
            ScheduledReportRun oldest = recent.get(recent.size() - 1);
            if (oldest != null && oldest.getId() != null) {
                runRepository.deleteOlderThan(reportId, oldest.getId());
            }
        }
    }

    /** Global age-based retention for scheduled report history rows. */
    @Transactional
    public int pruneHistory(Instant cutoff) {
        return cutoff == null ? 0 : runRepository.deleteFinishedBefore(cutoff);
    }

    private static String trimToNull(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
