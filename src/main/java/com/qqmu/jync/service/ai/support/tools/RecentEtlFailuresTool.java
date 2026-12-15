package com.qqmu.jync.service.ai.support.tools;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Component;

import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.repository.EtlBatchFailureOwner;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.repository.EtlTaskFailureOwner;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.service.ai.support.SupportArgs;
import com.qqmu.jync.service.ai.support.ReadOnlyTool;
import com.qqmu.jync.service.ai.support.ToolContext;
import com.qqmu.jync.service.etl.EtlResultText;

import tools.jackson.databind.JsonNode;

/**
 * Failed ETL runs across all tasks and batches, the ETL counterpart of
 * {@code recent_failures}. Skips trigger attempts (they never started), keeps canceled runs
 * visible, and only carries an error summary for the newest run of a task or batch — older
 * history rows do not store their own error text.
 */
@Component
public class RecentEtlFailuresTool implements ReadOnlyTool {

    static final int DEFAULT_HOURS = 24;
    static final int MAX_HOURS = 168;
    private static final int MAX_ROWS = 15;
    private static final int FETCH = 15;
    private static final int MAX_NAME = 80;
    private static final int MAX_MESSAGE = 120;

    private final EtlRunRepository runs;
    private final EtlBatchRunRepository batchRuns;
    private final EtlTaskRepository tasks;
    private final EtlBatchRepository batches;
    private final EtlResultText resultText;

    public RecentEtlFailuresTool(EtlRunRepository runs, EtlBatchRunRepository batchRuns,
                                 EtlTaskRepository tasks, EtlBatchRepository batches,
                                 EtlResultText resultText) {
        this.runs = runs;
        this.batchRuns = batchRuns;
        this.tasks = tasks;
        this.batches = batches;
        this.resultText = resultText;
    }

    public String name() {
        return "recent_etl_failures";
    }

    public String description() {
        return "List failed or canceled ETL task and batch runs from the last N hours (default "
                + "24, max 168), newest first, at most 15. Skipped triggers are excluded; "
                + "canceled runs are marked. A localized error summary is present only for a "
                + "task's or batch's newest run (older rows store no error text). Cheap.";
    }

    public Map<String, Object> parameters() {
        return Map.of("type", "object",
                "properties", Map.of("hours", Map.of("type", "integer")),
                "required", List.of());
    }

    public Set<String> allowedKeys() {
        return Set.of("hours");
    }

    public Object execute(JsonNode args, ToolContext ctx) {
        Long requested = SupportArgs.optionalLong(args, "hours");
        if (requested != null && (requested < 1 || requested > MAX_HOURS)) {
            throw new IllegalArgumentException(SupportArgs.BAD_ARGS);
        }
        int hours = requested == null ? DEFAULT_HOURS : requested.intValue();
        Instant since = Instant.now().minus(Duration.ofHours(hours));

        List<Row> rows = new ArrayList<>();
        for (EtlRun run : runs.recentFailures(since, PageRequest.of(0, FETCH))) {
            rows.add(new Row(run.getOccurredAt(), run, null));
        }
        for (EtlBatchRun run : batchRuns.recentFailures(since, PageRequest.of(0, FETCH))) {
            rows.add(new Row(run.getFinishedAt(), null, run));
        }
        rows.sort(Comparator.comparing(Row::at,
                Comparator.nullsLast(Comparator.naturalOrder())).reversed());
        if (rows.size() > MAX_ROWS) {
            rows = rows.subList(0, MAX_ROWS);
        }

        Map<Long, EtlTaskFailureOwner> taskById = new LinkedHashMap<>();
        Map<Long, EtlBatchFailureOwner> batchById = new LinkedHashMap<>();
        List<Long> taskIds = new ArrayList<>();
        List<Long> batchIds = new ArrayList<>();
        for (Row row : rows) {
            if (row.taskRun() != null && row.taskRun().getEtlTaskId() != null
                    && !taskIds.contains(row.taskRun().getEtlTaskId())) {
                taskIds.add(row.taskRun().getEtlTaskId());
            }
            if (row.batchRun() != null && !batchIds.contains(row.batchRun().getBatchId())) {
                batchIds.add(row.batchRun().getBatchId());
            }
        }
        if (!taskIds.isEmpty()) {
            for (EtlTaskFailureOwner task : tasks.findFailureOwners(taskIds)) {
                taskById.put(task.id(), task);
            }
        }
        if (!batchIds.isEmpty()) {
            for (EtlBatchFailureOwner batch : batches.findFailureOwners(batchIds)) {
                batchById.put(batch.id(), batch);
            }
        }

        List<Map<String, Object>> out = new ArrayList<>();
        for (Row row : rows) {
            out.add(row.taskRun() != null
                    ? taskRow(row.taskRun(), taskById, ctx)
                    : batchRow(row.batchRun(), batchById, ctx));
        }
        return out;
    }

    private Map<String, Object> taskRow(EtlRun run, Map<Long, EtlTaskFailureOwner> tasksById,
                                        ToolContext ctx) {
        EtlTaskFailureOwner task = tasksById.get(run.getEtlTaskId());
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("kind", "TASK");
        out.put("taskId", run.getEtlTaskId());
        out.put("name", task == null ? null : ToolText.safe(task.name(), MAX_NAME));
        out.put("batchId", task == null ? null : task.batchId());
        out.put("batchRunId", run.getBatchRunId());
        out.put("at", instant(run.getOccurredAt()));
        out.put("trigger", run.getTriggerType());
        out.put("canceled", run.getCanceled());
        out.put("durationMs", run.getDurationMs());
        out.put("rowsRead", run.getRowsRead());
        out.put("rowsWritten", run.getAffectedRows());
        out.put("message", newestSummary(task == null ? null : task.lastRunTime(),
                run.getOccurredAt(), task == null ? null : task.lastRunResult(), ctx));
        return out;
    }

    private Map<String, Object> batchRow(EtlBatchRun run, Map<Long, EtlBatchFailureOwner> batchesById,
                                         ToolContext ctx) {
        EtlBatchFailureOwner batch = batchesById.get(run.getBatchId());
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("kind", "BATCH");
        out.put("batchId", run.getBatchId());
        out.put("name", batch == null ? null : ToolText.safe(batch.name(), MAX_NAME));
        out.put("at", instant(run.getFinishedAt()));
        out.put("trigger", run.getTriggerType());
        out.put("canceled", run.getCanceled());
        out.put("durationMs", run.getDurationMs());
        out.put("members", run.getMembers());
        out.put("okCount", run.getOkCount());
        out.put("failedCount", run.getFailedCount());
        out.put("skippedCount", run.getSkippedCount());
        out.put("rowsRead", run.getRowsRead());
        out.put("rowsWritten", run.getRowsWritten());
        out.put("message", newestSummary(batch == null ? null : batch.lastRunTime(),
                run.getFinishedAt(), batch == null ? null : batch.lastRunResult(), ctx));
        return out;
    }

    /** The stored summary belongs to this row only when it is the entity's newest run. */
    private String newestSummary(Instant entityLastRunAt, Instant rowAt, String summary,
                                 ToolContext ctx) {
        if (summary == null || entityLastRunAt == null || rowAt == null
                || !entityLastRunAt.equals(rowAt)) {
            return null;
        }
        return ToolText.safe(ToolText.localized(resultText, summary, ctx), MAX_MESSAGE);
    }

    private String instant(Instant value) {
        return value == null ? null : value.toString();
    }

    private record Row(Instant at, EtlRun taskRun, EtlBatchRun batchRun) {
    }
}
