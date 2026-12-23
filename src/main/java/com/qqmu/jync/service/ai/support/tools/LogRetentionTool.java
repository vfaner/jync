package com.qqmu.jync.service.ai.support.tools;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.qqmu.jync.config.MetricsProperties;
import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.service.ai.ScheduledReportService;
import com.qqmu.jync.service.ai.support.ReadOnlyTool;
import com.qqmu.jync.service.ai.support.ToolContext;
import com.qqmu.jync.service.alert.AlertRecoveryService;

import tools.jackson.databind.JsonNode;

/**
 * The retention windows in effect for the histories the pages show: change log, audit log,
 * application log, metrics and the ETL run/batch history. Read-only and cheap — the values are
 * the running configuration, not a query.
 *
 * <p>Answers "为什么日志/指标少了""保留多久" without the model guessing from the knowledge
 * base: an installation may have changed these in {@code application.yml}, and only the
 * effective value is correct. Purging by date stays a manual page action — the assistant
 * cannot delete logs.
 */
@Component
public class LogRetentionTool implements ReadOnlyTool {

    private final SyncProperties sync;
    private final MetricsProperties metrics;
    private final int logMaxHistoryDays;
    private final int etlHistoryDays;
    private final int etlWorkflowHistoryDays;
    private final int migrationHistoryDays;
    private final ScheduledReportService reports;

    public LogRetentionTool(SyncProperties sync, MetricsProperties metrics,
                            @Value("${logging.logback.rollingpolicy.max-history:30}")
                            int logMaxHistoryDays,
                            @Value("${sync.etl.history-retention-days:180}")
                            int etlHistoryDays,
                            @Value("${sync.etl.workflow-retention-days:180}")
                            int etlWorkflowHistoryDays,
                            @Value("${sync.migration.history-retention-days:180}")
                            int migrationHistoryDays,
                            ScheduledReportService reports) {
        this.sync = sync;
        this.metrics = metrics;
        this.logMaxHistoryDays = logMaxHistoryDays;
        this.etlHistoryDays = etlHistoryDays;
        this.etlWorkflowHistoryDays = etlWorkflowHistoryDays;
        this.migrationHistoryDays = migrationHistoryDays;
        this.reports = reports;
    }

    public String name() {
        return "log_retention";
    }

    public String description() {
        return "Read the retention windows currently in effect: change-log days "
                + "(sync.change-log-retention-days), audit-log days (sync.audit-retention-days), "
                + "application-log days (logback max-history), metrics days "
                + "(metrics.retention-days), ETL run/batch history days "
                + "(sync.etl.history-retention-days), ETL workflow history days "
                + "(sync.etl.workflow-retention-days), migration history days "
                + "(sync.migration.history-retention-days), scheduled-report delivery history "
                + "days/rows (report.history-retention-days / report.history-max-rows), and the "
                + "fixed alert-recovery window (180 days). Use when asked how long logs, "
                + "metrics, reports or run history are kept, why old entries disappeared, or "
                + "whether a date purge is allowed. No arguments. Cheap; deleting logs itself "
                + "is a manual action.";
    }

    public Map<String, Object> parameters() {
        return Map.of("type", "object", "properties", Map.of(), "required", List.of());
    }

    public Set<String> allowedKeys() {
        return Set.of();
    }

    public Object execute(JsonNode args, ToolContext ctx) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("changeLogDays", sync.getChangeLogRetentionDays());
        out.put("auditLogDays", sync.getAuditRetentionDays());
        out.put("applicationLogDays", logMaxHistoryDays);
        out.put("metricsDays", metrics.getRetentionDays());
        out.put("etlHistoryDays", etlHistoryDays);
        out.put("etlWorkflowHistoryDays", etlWorkflowHistoryDays);
        out.put("migrationHistoryDays", migrationHistoryDays);
        out.put("reportHistoryDays", reports == null ? 180 : reports.historyRetentionDays());
        out.put("reportHistoryMaxRows", reports == null ? 100 : reports.historyMaxRows());
        out.put("alertRecoveryDays", AlertRecoveryService.RETENTION_DAYS);
        out.put("datePurgeAllowedOn", "change log (sync / ETL task runs / ETL batch runs / "
                + "dedicated migration), audit log and system log pages "
                + "(up to the last completed day; today is never purgeable)");
        out.put("note", "A value of zero or less disables automatic pruning for that store. "
                + "Retention is applied by scheduled pruners; the assistant cannot delete logs.");
        return out;
    }
}
