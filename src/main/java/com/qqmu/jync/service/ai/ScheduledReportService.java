package com.qqmu.jync.service.ai;

import java.time.ZoneId;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.dto.ScheduledReportForm;
import com.qqmu.jync.model.ScheduledReport;
import com.qqmu.jync.repository.ScheduledReportRepository;

/** CRUD and validation for user-defined scheduled reports. */
@Service
public class ScheduledReportService {

    private static final Set<String> PERIODS = Set.of("DAILY", "WEEKLY", "MONTHLY");
    private static final Set<String> SCOPES = Set.of(
            "ALL", "PROJECT", "ETL_TASK", "ETL_BATCH", "ETL_WORKFLOW");

    private final ScheduledReportRepository repository;

    public ScheduledReportService(ScheduledReportRepository repository) {
        this.repository = repository;
    }

    @Transactional(readOnly = true)
    public List<ScheduledReport> findAll() {
        return repository.findAllByOrderByIdAsc();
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

        report.setName(name);
        report.setDescription(description == null || description.isEmpty() ? null : description);
        report.setEnabled(form.isEnabled());
        report.setPeriod(period);
        report.setSendTime(sendTime);
        report.setWeekday(weekday);
        report.setMonthDay(monthDay);
        report.setZone(zone.isEmpty() ? null : zone);
        report.setScopeType(scope);
        report.setScopeId(scopeId);
        report.setWebhookEnabled(form.isWebhookEnabled());
        report.setEmailEnabled(form.isEmailEnabled());
        report.setAiEnabled(form.isAiEnabled());
        report.setMessageTemplate(messageTemplate);
        return repository.save(report);
    }

    @Transactional
    public void delete(Long id) {
        if (id != null && repository.existsById(id)) {
            repository.deleteById(id);
        }
    }

    @Transactional
    public void recordResult(Long id, String result) {
        if (id == null) {
            return;
        }
        repository.findById(id).ifPresent(report -> {
            report.setLastResult(result);
            // Timestamp the last attempt, not only successes: the list must show a failed
            // first delivery instead of falling back to "never sent".
            report.setLastSentAt(java.time.Instant.now());
            repository.save(report);
        });
    }

    private static String trimToNull(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
