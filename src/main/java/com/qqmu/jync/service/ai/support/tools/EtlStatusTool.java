package com.qqmu.jync.service.ai.support.tools;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.stereotype.Component;

import com.qqmu.jync.model.EtlProgress;
import com.qqmu.jync.model.EtlTargetKind;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.service.ai.support.SupportArgs;
import com.qqmu.jync.service.ai.support.ReadOnlyTool;
import com.qqmu.jync.service.ai.support.ToolContext;
import com.qqmu.jync.service.etl.EtlProgressStore;
import com.qqmu.jync.service.etl.EtlResultText;
import com.qqmu.jync.service.etl.EtlScheduler;
import com.qqmu.jync.service.etl.EtlTaskService;
import com.qqmu.jync.service.kafka.KafkaTargetService;

import tools.jackson.databind.JsonNode;

/**
 * ETL side of the same question: a task's schedule, when it last ran, whether it succeeded,
 * and the failure sentence the run page already shows.
 *
 * <p>One tool for both shapes — pass {@code taskId} for one task, {@code query} to match names,
 * or neither for the newest ten — because the model always starts from a name, and a separate
 * list tool would be one more id to resolve by hand.
 */
@Component
public class EtlStatusTool implements ReadOnlyTool {

    private static final int MAX_RESULT_DETAIL = 300;
    private static final int MAX_RESULT_LIST = 160;

    private final EtlTaskRepository tasks;
    private final EtlTaskService etlTasks;
    private final EtlProgressStore progressStore;
    private final EtlResultText resultText;
    private final EtlScheduler scheduler;
    private final KafkaTargetService kafkaTargets;

    public EtlStatusTool(EtlTaskRepository tasks, EtlTaskService etlTasks,
                         EtlProgressStore progressStore, EtlResultText resultText,
                         EtlScheduler scheduler, KafkaTargetService kafkaTargets) {
        this.tasks = tasks;
        this.etlTasks = etlTasks;
        this.progressStore = progressStore;
        this.resultText = resultText;
        this.scheduler = scheduler;
        this.kafkaTargets = kafkaTargets;
    }

    public String name() {
        return "etl_status";
    }

    public String description() {
        return "Read ETL task state: enabled, cron (MANUAL when empty), batchId (non-null means "
                + "a batch member), write mode, target kind (JDBC or message queue), whether it is running (including a queued run or "
                + "one owned by another node), the live progress counters, last run time/success/"
                + "result, the skipped columns of the last run, and the next scheduled time. Pass "
                + "taskId for one task, query to match task names, or neither to list the newest "
                + "10. Cheap.";
    }

    public Map<String, Object> parameters() {
        return Map.of("type", "object",
                "properties", Map.of(
                        "taskId", Map.of("type", "integer"),
                        "query", Map.of("type", "string")),
                "required", List.of());
    }

    public Set<String> allowedKeys() {
        return Set.of("taskId", "query");
    }

    public Object execute(JsonNode args, ToolContext ctx) {
        Long taskId = SupportArgs.optionalLong(args, "taskId");
        String query = SupportArgs.optionalText(args, "query");
        if (taskId != null) {
            EtlTask task = tasks.findById(taskId).orElse(null);
            if (task == null) {
                return Map.of("error", "error.etl.not.found");
            }
            return detail(task, ctx);
        }
        // One progress read for the whole list instead of one per row.
        Set<Long> activeTasks = activeTaskIds();
        List<EtlTask> matches = query == null || query.isBlank()
                ? tasks.findTop10ByOrderByIdDesc()
                : tasks.findTop10ByNameContainingIgnoreCaseOrderByIdDesc(query.trim());
        List<Map<String, Object>> rows = new ArrayList<>();
        for (EtlTask task : matches) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("id", task.getId());
            row.put("name", task.getName());
            row.put("batchId", task.getBatchId());
            row.put("targetKind", targetKind(task));
            row.put("target", targetName(task));
            row.put("enabled", task.getEnabled());
            row.put("scheduleMode", scheduleMode(task));
            row.put("running", running(task.getId()) || activeTasks.contains(task.getId()));
            row.put("lastRunTime", instant(task.getLastRunTime()));
            row.put("lastRunSuccess", task.getLastRunSuccess());
            row.put("lastRunResult", clamp(
                    ToolText.localized(resultText, task.getLastRunResult(), ctx),
                    MAX_RESULT_LIST));
            rows.add(row);
        }
        return rows;
    }

    private Map<String, Object> detail(EtlTask task, ToolContext ctx) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("id", task.getId());
        out.put("name", task.getName());
        out.put("enabled", task.getEnabled());
        out.put("cron", task.getCronExpression());
        out.put("scheduleMode", scheduleMode(task));
        out.put("batchId", task.getBatchId());
        out.put("writeMode", task.getWriteMode() == null ? null : task.getWriteMode().name());
        out.put("targetKind", targetKind(task));
        out.put("target", targetName(task));
        out.put("targetTable", task.getTargetTable());
        out.put("timeoutSeconds", task.getTimeoutSeconds());
        EtlProgress progress = progress(task.getId());
        out.put("running", running(task.getId()) || progress != null);
        out.put("progress", progress(progress));
        out.put("nextRun", nextRun(task.getId()));
        out.put("lastRunTime", instant(task.getLastRunTime()));
        out.put("lastRunSuccess", task.getLastRunSuccess());
        out.put("lastRunResult", clamp(
                ToolText.localized(resultText, task.getLastRunResult(), ctx),
                MAX_RESULT_DETAIL));
        out.put("lastRunSkippedColumns", skippedColumns(task.getLastRunResult()));
        out.put("runIndex", task.getRunIndex());
        return out;
    }

    private String targetKind(EtlTask task) {
        return task.getTargetKindOrDefault().name();
    }

    /** Null when an old row or a deleted target leaves the name unknowable; the id stays in the
     *  task itself, and a missing name must not fail a status call. */
    private String targetName(EtlTask task) {
        if (task.getTargetKindOrDefault() != EtlTargetKind.KAFKA || kafkaTargets == null) {
            return null;
        }
        try {
            return kafkaTargets.find(task.getTargetDbId())
                    .map(KafkaTarget::getName).orElse(null);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private String scheduleMode(EtlTask task) {
        String cron = task.getCronExpression();
        return cron == null || cron.isBlank() ? "MANUAL" : "SCHEDULED";
    }

    private boolean running(Long taskId) {
        try {
            return etlTasks.isRunning(taskId);
        } catch (RuntimeException e) {
            // A guard read is in-memory; it must not fail the whole status call.
            return false;
        }
    }

    private Set<Long> activeTaskIds() {
        if (progressStore == null) {
            return Set.of();
        }
        try {
            Set<Long> ids = new HashSet<>();
            for (EtlProgress progress : progressStore.activeSince(
                    Instant.now().minus(EtlProgressStore.STALE_AFTER))) {
                if (progress.getTaskId() != null) {
                    ids.add(progress.getTaskId());
                }
            }
            return ids;
        } catch (RuntimeException e) {
            return Set.of();
        }
    }

    private EtlProgress progress(Long taskId) {
        try {
            return progressStore == null ? null : progressStore.task(taskId).orElse(null);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private Map<String, Object> progress(EtlProgress progress) {
        if (progress == null) {
            return null;
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("startedAt", instant(progress.getStartedAt()));
        out.put("elapsedMs", progress.getElapsedMillis());
        out.put("phase", progress.getPhase());
        out.put("rowsRead", progress.getRowsRead());
        out.put("rowsWritten", progress.getRowsWritten());
        out.put("rowsPerSecond", progress.getRowsPerSecond());
        out.put("cancelRequestedAt", instant(progress.getCancelRequestedAt()));
        out.put("cancelReason", progress.getCancelReason());
        return out;
    }

    private List<String> skippedColumns(String raw) {
        try {
            return resultText == null ? List.of() : resultText.skippedColumns(raw);
        } catch (RuntimeException e) {
            return List.of();
        }
    }

    private String nextRun(Long taskId) {
        if (scheduler == null) {
            return null;
        }
        try {
            return instant(scheduler.nextRun(taskId));
        } catch (RuntimeException e) {
            return null;
        }
    }

    private String instant(Instant value) {
        return value == null ? null : value.toString();
    }

    private String clamp(String value, int max) {
        return ToolText.safe(value, max);
    }
}
