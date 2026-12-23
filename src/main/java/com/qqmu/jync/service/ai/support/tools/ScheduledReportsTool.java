package com.qqmu.jync.service.ai.support.tools;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Component;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.ScheduledReport;
import com.qqmu.jync.model.ScheduledReportRun;
import com.qqmu.jync.service.ai.ScheduledReportSchedule;
import com.qqmu.jync.service.ai.ScheduledReportService;
import com.qqmu.jync.service.ai.support.ReadOnlyTool;
import com.qqmu.jync.service.ai.support.SupportArgs;
import com.qqmu.jync.service.ai.support.ToolContext;

import tools.jackson.databind.JsonNode;

/**
 * Read-only view of scheduled operations reports: the list with next send time and last
 * result, or one report with its recent delivery history (including failure details).
 */
@Component
public class ScheduledReportsTool implements ReadOnlyTool {

    private static final int MAX_REPORTS = 50;
    private static final int MAX_HISTORY = 10;

    private final ScheduledReportService reports;
    private final SyncProperties properties;

    public ScheduledReportsTool(ScheduledReportService reports, SyncProperties properties) {
        this.reports = reports;
        this.properties = properties;
    }

    @Override
    public String name() {
        return "scheduled_reports";
    }

    @Override
    public String description() {
        return "Read scheduled operations reports without changing anything. No arguments "
                + "returns up to 50 reports with schedule, scope, channels, next send time, "
                + "pending retry and last result. Pass reportId to include that report's "
                + "recent delivery history (up to 10 attempts with trigger, result and "
                + "failure detail).";
    }

    @Override
    public Map<String, Object> parameters() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("reportId", Map.of("type", "integer",
                "description", "Optional scheduled report id; omit to list all reports."));
        return Map.of("type", "object", "properties", props, "required", List.of());
    }

    @Override
    public Set<String> allowedKeys() {
        return Set.of("reportId");
    }

    @Override
    public Object execute(JsonNode args, ToolContext ctx) {
        Long parsedId = SupportArgs.optionalLong(args, "reportId");
        if (parsedId != null) {
            long id = parsedId;
            if (id <= 0) {
                throw new IllegalArgumentException("error.report.notFound");
            }
            ScheduledReport report = reports.findById(id)
                    .orElseThrow(() -> new IllegalArgumentException("error.report.notFound"));
            Map<String, Object> out = summary(report);
            List<Map<String, Object>> history = new ArrayList<>();
            // Bound the DB query at the tool's limit instead of loading the full
            // configured history (up to 5000 rows) just to keep the newest 10.
            for (ScheduledReportRun run : reports.historyPage(id, null, null,
                    PageRequest.of(0, MAX_HISTORY)).getContent()) {
                if (history.size() >= MAX_HISTORY) {
                    break;
                }
                Map<String, Object> item = new LinkedHashMap<>();
                item.put("startedAt", instant(run.getStartedAt()));
                item.put("finishedAt", instant(run.getFinishedAt()));
                item.put("trigger", run.getTriggerType());
                item.put("token", run.getToken());
                item.put("success", run.getSuccess());
                item.put("result", run.getResultKey());
                if (run.getResultDetail() != null && !run.getResultDetail().isBlank()) {
                    item.put("detail", run.getResultDetail());
                }
                history.add(item);
            }
            out.put("history", history);
            return out;
        }
        List<ScheduledReport> all = reports.findAll();
        List<Map<String, Object>> list = new ArrayList<>();
        if (all != null) {
            for (ScheduledReport report : all) {
                if (list.size() >= MAX_REPORTS) {
                    break;
                }
                list.add(summary(report));
            }
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("reports", list);
        out.put("matched", all == null ? 0 : all.size());
        out.put("truncated", all != null && all.size() > list.size());
        return out;
    }

    private Map<String, Object> summary(ScheduledReport r) {
        String fallbackZone = properties.getAi().getDigestZone();
        ZoneId zone = ScheduledReportSchedule.zone(r, fallbackZone);
        ZonedDateTime now = ZonedDateTime.now(zone);
        ZonedDateTime next = ScheduledReportSchedule.nextSendAt(r, zone, now);
        boolean retryPending = r.enabledOrFalse()
                && ScheduledReportSchedule.retryPending(r, zone, now);
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", r.getId());
        row.put("name", r.getName());
        row.put("description", r.getDescription());
        row.put("enabled", r.enabledOrFalse());
        row.put("period", r.periodOrDefault());
        row.put("sendTime", r.sendTimeOrDefault());
        row.put("weekday", r.weekdayOrDefault());
        row.put("monthDay", r.monthDayOrDefault());
        row.put("zone", r.zoneOrDefault(fallbackZone));
        row.put("scopeType", r.scopeTypeOrDefault());
        row.put("scopeId", r.getScopeId());
        row.put("webhookEnabled", r.webhookEnabledOrFalse());
        row.put("emailEnabled", r.emailEnabledOrFalse());
        row.put("aiEnabled", r.aiEnabledOrFalse());
        row.put("nextSendAt", r.enabledOrFalse() ? next.toInstant().toString() : null);
        row.put("retryPending", retryPending);
        row.put("retryAt", retryPending ? instant(r.getNextRetryAt()) : null);
        row.put("retryCount", r.retryCountOrDefault());
        row.put("lastSentAt", instant(r.getLastSentAt()));
        row.put("lastResult", r.getLastResult());
        return row;
    }

    private static String instant(Instant value) {
        return value == null ? null : value.toString();
    }
}
