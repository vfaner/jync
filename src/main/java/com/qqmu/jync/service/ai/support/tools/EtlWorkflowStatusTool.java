package com.qqmu.jync.service.ai.support.tools;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.springframework.stereotype.Component;

import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.service.ai.support.SupportArgs;
import com.qqmu.jync.service.ai.support.ReadOnlyTool;
import com.qqmu.jync.service.ai.support.ToolContext;
import com.qqmu.jync.service.etl.EtlWorkflowRunner;
import com.qqmu.jync.service.etl.EtlWorkflowService;

import tools.jackson.databind.JsonNode;

/**
 * Answers "what workflows exist and how did they run" without opening the canvas: schedule,
 * enabled flag, live run state, node count and the latest run's outcome. The per-node detail
 * of one run comes from the monitor page; this tool deliberately keeps the payload small
 * (names, timestamps, statuses and counts only).
 */
@Component
public class EtlWorkflowStatusTool implements ReadOnlyTool {

    private static final int MAX_ROWS = 50;

    private final EtlWorkflowService workflows;
    private final EtlWorkflowRunner runner;

    public EtlWorkflowStatusTool(EtlWorkflowService workflows, EtlWorkflowRunner runner) {
        this.workflows = workflows;
        this.runner = runner;
    }

    public String name() {
        return "list_etl_workflows";
    }

    public String description() {
        return "List ETL workflows (task DAGs) with id, name, cron (manual when empty), enabled, "
                + "whether a run is active now, node count and the latest run's status/start/finish. "
                + "Pass query to match names; returns at most 50. For per-node status of one "
                + "run use the workflow "
                + "monitor page; for single ETL tasks use etl_status / etl_batch_status. Cheap.";
    }

    public Map<String, Object> parameters() {
        return Map.of("type", "object",
                "properties", Map.of("query", Map.of("type", "string")),
                "required", List.of());
    }

    public Set<String> allowedKeys() {
        return Set.of("query");
    }

    public Object execute(JsonNode args, ToolContext ctx) {
        String query = SupportArgs.optionalText(args, "query");
        String needle = query == null ? null : query.toLowerCase(Locale.ROOT);
        List<Map<String, Object>> rows = new ArrayList<>();
        List<EtlWorkflow> all = workflows.findAll();
        List<Long> workflowIds = all.stream().map(EtlWorkflow::getId).toList();
        Set<Long> runningIds = runner.runningWorkflowIds(workflowIds);
        // Grouped lookups: the tool caps at 50 rows, but 2N queries for 50 workflows is
        // still avoidable with one latest-run and one node-count query.
        Map<Long, com.qqmu.jync.model.EtlWorkflowRun> lastRuns =
                workflows.latestRuns(workflowIds);
        Map<Long, Long> nodeCounts = workflows.nodeCounts(workflowIds);
        for (EtlWorkflow workflow : all) {
            if (needle != null && (workflow.getName() == null
                    || !workflow.getName().toLowerCase(Locale.ROOT).contains(needle))) {
                continue;
            }
            if (rows.size() >= MAX_ROWS) {
                break;
            }
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("id", workflow.getId());
            row.put("name", workflow.getName());
            row.put("cron", workflow.getCronExpression());
            row.put("enabled", Boolean.TRUE.equals(workflow.getEnabled()));
            row.put("running", runningIds.contains(workflow.getId()));
            row.put("nodes", nodeCounts.getOrDefault(workflow.getId(), 0L));
            com.qqmu.jync.model.EtlWorkflowRun latest = lastRuns.get(workflow.getId());
            if (latest != null) {
                com.qqmu.jync.model.EtlWorkflowRun run = latest;
                Map<String, Object> last = new LinkedHashMap<>();
                last.put("status", run.getStatus() == null ? null : run.getStatus().name());
                last.put("trigger", run.getTriggerType());
                last.put("startedAt", run.getStartedAt() == null ? null
                        : run.getStartedAt().toString());
                last.put("finishedAt", run.getFinishedAt() == null ? null
                        : run.getFinishedAt().toString());
                row.put("lastRun", last);
            }
            rows.add(row);
        }
        return Map.of("items", rows);
    }
}
