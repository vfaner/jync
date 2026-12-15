package com.qqmu.jync.service.ai.support.tools;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.stereotype.Component;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlProgress;
import com.qqmu.jync.model.EtlTargetKind;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ai.support.SupportArgs;
import com.qqmu.jync.service.ai.support.ReadOnlyTool;
import com.qqmu.jync.service.ai.support.ToolContext;
import com.qqmu.jync.service.etl.EtlBatchService;
import com.qqmu.jync.service.etl.EtlProgressStore;
import com.qqmu.jync.service.etl.EtlResultText;
import com.qqmu.jync.service.kafka.KafkaTargetService;

import tools.jackson.databind.JsonNode;

/**
 * Batch counterpart of {@link EtlStatusTool}: one batch's schedule, members, live state and the
 * bounded run history. The batch owns the members' schedule and connections, so a task-level
 * answer alone cannot explain why a batch member did not fire.
 *
 * <p>No extraction SQL, variable text or row data: names, timestamps and counts only.
 */
@Component
public class EtlBatchStatusTool implements ReadOnlyTool {

    private static final int MAX_RUNS = 10;
    private static final int MAX_RESULT_DETAIL = 300;
    private static final int MAX_RESULT_LIST = 160;

    private final EtlBatchService batches;
    private final DatabaseConfigService configs;
    private final EtlProgressStore progressStore;
    private final EtlResultText resultText;
    private final KafkaTargetService kafkaTargets;

    public EtlBatchStatusTool(EtlBatchService batches, DatabaseConfigService configs,
                              EtlProgressStore progressStore, EtlResultText resultText,
                              KafkaTargetService kafkaTargets) {
        this.batches = batches;
        this.configs = configs;
        this.progressStore = progressStore;
        this.resultText = resultText;
        this.kafkaTargets = kafkaTargets;
    }

    public String name() {
        return "etl_batch_status";
    }

    public String description() {
        return "Read ETL batch state: enabled, cron (manual when empty), source/target names and target kind, "
                + "member count, whether it is running (including a queued run on another "
                + "node), live member/row progress, the latest result, and the last 10 runs "
                + "with trigger, duration, member/count and row stats. Pass batchId for one "
                + "batch, query to match names, or neither to list the newest 10. Cheap.";
    }

    public Map<String, Object> parameters() {
        return Map.of("type", "object",
                "properties", Map.of(
                        "batchId", Map.of("type", "integer"),
                        "query", Map.of("type", "string")),
                "required", List.of());
    }

    public Set<String> allowedKeys() {
        return Set.of("batchId", "query");
    }

    public Object execute(JsonNode args, ToolContext ctx) {
        Long batchId = SupportArgs.optionalLong(args, "batchId");
        String query = SupportArgs.optionalText(args, "query");
        if (batchId != null) {
            EtlBatch batch = batches.findById(batchId).orElse(null);
            if (batch == null) {
                return Map.of("error", "error.etl.batch.not.found");
            }
            return detail(batch, ctx);
        }
        List<EtlBatch> matched = query == null || query.isBlank()
                ? batches.findTop10()
                : batches.findTop10ByName(query.trim());
        List<Long> ids = new ArrayList<>();
        for (EtlBatch batch : matched) {
            ids.add(batch.getId());
        }
        // One grouped member count and one progress read for the whole list.
        Map<Long, Long> counts = batches.memberCounts(ids);
        Set<Long> activeBatches = activeBatchIds();
        List<Map<String, Object>> rows = new ArrayList<>();
        for (EtlBatch batch : matched) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("id", batch.getId());
            row.put("name", batch.getName());
            row.put("enabled", batch.getEnabled());
            row.put("targetKind", batch.getTargetKindOrDefault().name());
            row.put("target", target(batch));
            row.put("cron", batch.getCronExpression());
            row.put("scheduleMode", scheduleMode(batch));
            row.put("memberCount", counts.getOrDefault(batch.getId(), 0L));
            row.put("running", batches.isRunning(batch.getId())
                    || activeBatches.contains(batch.getId()));
            row.put("lastRunTime", instant(batch.getLastRunTime()));
            row.put("lastRunSuccess", batch.getLastRunSuccess());
            row.put("lastRunResult", clamp(
                    ToolText.localized(resultText, batch.getLastRunResult(), ctx),
                    MAX_RESULT_LIST));
            rows.add(row);
        }
        return rows;
    }

    private Map<String, Object> detail(EtlBatch batch, ToolContext ctx) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("id", batch.getId());
        out.put("name", batch.getName());
        out.put("enabled", batch.getEnabled());
        out.put("cron", batch.getCronExpression());
        out.put("scheduleMode", scheduleMode(batch));
        out.put("source", connection(batch.getSourceDbId()));
        out.put("targetKind", batch.getTargetKindOrDefault().name());
        out.put("target", target(batch));
        out.put("memberCount", batches.countMembers(batch.getId()));
        out.put("totalRowsWritten", batches.totalRowsWritten(batch.getId()));
        out.put("lastRunTime", instant(batch.getLastRunTime()));
        out.put("lastRunSuccess", batch.getLastRunSuccess());
        out.put("lastRunResult", clamp(
                ToolText.localized(resultText, batch.getLastRunResult(), ctx),
                MAX_RESULT_DETAIL));

        EtlProgress progress = progress(batch.getId());
        boolean memberProgress = false;
        if (progress == null) {
            // A member started on its own has a task progress row carrying this batch id,
            // while the batch's own "batch:<id>" row only exists during a batch run.
            progress = memberProgress(batch.getId());
            memberProgress = progress != null;
        }
        out.put("running", batches.isRunning(batch.getId()) || progress != null);
        out.put("progressSource", memberProgress ? "MEMBER"
                : (progress != null ? "BATCH" : null));
        out.put("progress", progress(progress));

        List<EtlBatchRun> runs = batches.recentRuns(batch.getId());
        List<Map<String, Object>> rows = new ArrayList<>();
        if (runs != null) {
            for (EtlBatchRun run : runs) {
                if (rows.size() >= MAX_RUNS) {
                    break;
                }
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("startedAt", instant(run.getStartedAt()));
                row.put("finishedAt", instant(run.getFinishedAt()));
                row.put("durationMs", run.getDurationMs());
                row.put("trigger", run.getTriggerType());
                row.put("success", run.getSuccess());
                row.put("canceled", run.getCanceled());
                row.put("skipped", run.getSkipped());
                row.put("skipReason", clamp(run.getSkipReason(), 120));
                row.put("members", run.getMembers());
                row.put("okCount", run.getOkCount());
                row.put("failedCount", run.getFailedCount());
                row.put("skippedCount", run.getSkippedCount());
                row.put("rowsRead", run.getRowsRead());
                row.put("rowsWritten", run.getRowsWritten());
                rows.add(row);
            }
        }
        out.put("recentRuns", rows);
        return out;
    }

    private String scheduleMode(EtlBatch batch) {
        String cron = batch.getCronExpression();
        return cron == null || cron.isBlank() ? "MANUAL" : "SCHEDULED";
    }

    private EtlProgress memberProgress(Long batchId) {
        if (progressStore == null) {
            return null;
        }
        try {
            for (EtlProgress progress : progressStore.activeSince(
                    Instant.now().minus(EtlProgressStore.STALE_AFTER))) {
                if (batchId.equals(progress.getBatchId()) && progress.getTaskId() != null) {
                    return progress;
                }
            }
            return null;
        } catch (RuntimeException e) {
            return null;
        }
    }

    private Set<Long> activeBatchIds() {
        if (progressStore == null) {
            return Set.of();
        }
        try {
            Set<Long> ids = new HashSet<>();
            for (EtlProgress progress : progressStore.activeSince(
                    Instant.now().minus(EtlProgressStore.STALE_AFTER))) {
                if (progress.getBatchId() != null) {
                    ids.add(progress.getBatchId());
                }
            }
            return ids;
        } catch (RuntimeException e) {
            return Set.of();
        }
    }

    private EtlProgress progress(Long batchId) {
        try {
            return batches.progress(batchId).orElse(null);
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
        out.put("currentTaskId", progress.getCurrentTaskId());
        out.put("completedMembers", progress.getCompletedMembers());
        out.put("totalMembers", progress.getTotalMembers());
        out.put("rowsRead", progress.getRowsRead());
        out.put("rowsWritten", progress.getRowsWritten());
        out.put("rowsPerSecond", progress.getRowsPerSecond());
        out.put("cancelRequestedAt", instant(progress.getCancelRequestedAt()));
        out.put("cancelReason", progress.getCancelReason());
        return out;
    }

    private Map<String, Object> target(EtlBatch batch) {
        Long id = batch.getTargetDbId();
        if (batch.getTargetKindOrDefault() != EtlTargetKind.KAFKA) {
            return connection(id);
        }
        if (id == null || kafkaTargets == null) {
            return null;
        }
        KafkaTarget kafka;
        try {
            kafka = kafkaTargets.find(id).orElse(null);
        } catch (RuntimeException e) {
            return null;
        }
        if (kafka == null) {
            return null;
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("id", kafka.getId());
        out.put("name", kafka.getName());
        out.put("type", "KAFKA");
        return out;
    }

    private Map<String, Object> connection(Long id) {
        if (id == null) {
            return null;
        }
        DatabaseConfig config = configs.findById(id).orElse(null);
        if (config == null) {
            return null;
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("id", config.getId());
        out.put("name", config.getName());
        out.put("type", config.getType() == null ? null : config.getType().name());
        return out;
    }

    private String instant(Instant value) {
        return value == null ? null : value.toString();
    }

    private String clamp(String value, int max) {
        return ToolText.safe(value, max);
    }
}
