package com.qqmu.jync.service.ai.support.tools;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.service.ai.support.SupportArgs;
import com.qqmu.jync.service.ai.support.ToolContext;
import com.qqmu.jync.service.etl.EtlResultText;
import com.qqmu.jync.service.auth.AccessGuard;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * The global ETL failure view: task and batch runs merged by time, canceled marked, skipped
 * triggers excluded by the query, and an error summary only where the stored text really
 * belongs to that row (the entity's newest run).
 */
class RecentEtlFailuresToolTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final ToolContext ctx = new ToolContext(mock(AccessGuard.class));
    private final EtlRunRepository runs = mock(EtlRunRepository.class);
    private final EtlBatchRunRepository batchRuns = mock(EtlBatchRunRepository.class);
    private final EtlTaskRepository tasks = mock(EtlTaskRepository.class);
    private final EtlBatchRepository batches = mock(EtlBatchRepository.class);
    private final EtlResultText resultText = mock(EtlResultText.class);
    private final RecentEtlFailuresTool tool =
            new RecentEtlFailuresTool(runs, batchRuns, tasks, batches, resultText);

    @Test
    void taskAndBatchFailuresAreMergedNewestFirst() throws Exception {
        Instant taskAt = Instant.parse("2026-12-04T01:00:00Z");
        Instant batchAt = Instant.parse("2026-12-04T02:00:00Z");
        EtlRun taskRun = new EtlRun();
        taskRun.setEtlTaskId(7L);
        taskRun.setOccurredAt(taskAt);
        taskRun.setSuccess(false);
        taskRun.setCanceled(false);
        taskRun.setDurationMs(5_000L);
        taskRun.setRowsRead(3L);
        taskRun.setAffectedRows(2);
        taskRun.setTriggerType("MANUAL");
        EtlBatchRun batchRun = new EtlBatchRun();
        batchRun.setBatchId(5L);
        batchRun.setFinishedAt(batchAt);
        batchRun.setSuccess(false);
        batchRun.setCanceled(true);
        batchRun.setMembers(2);
        batchRun.setOkCount(1);
        batchRun.setFailedCount(1);
        batchRun.setSkippedCount(0);
        batchRun.setRowsRead(10L);
        batchRun.setRowsWritten(9L);
        EtlTask task = new EtlTask();
        task.setId(7L);
        task.setName("orders");
        task.setLastRunTime(taskAt);
        task.setLastRunResult("FAILED side=TARGET error=boom");
        EtlBatch batch = new EtlBatch();
        batch.setId(5L);
        batch.setName("nightly");
        batch.setLastRunTime(batchAt);
        batch.setLastRunResult("CANCELED members=2 ok=1 failed=1");

        when(runs.recentFailures(any(), any())).thenReturn(List.of(taskRun));
        when(batchRuns.recentFailures(any(), any())).thenReturn(List.of(batchRun));
        when(tasks.findAllById(any())).thenReturn(List.of(task));
        when(batches.findAllById(any())).thenReturn(List.of(batch));
        when(resultText.display("FAILED side=TARGET error=boom",
                java.util.Locale.SIMPLIFIED_CHINESE)).thenReturn("失败 · 端：目标 · 错误：boom");

        ObjectNode args = mapper.createObjectNode();
        args.put("hours", 24);
        JsonNode out = mapper.readTree(mapper.writeValueAsString(tool.execute(args, ctx)));

        assertThat(out.isArray()).isTrue();
        assertThat(out).hasSize(2);
        assertThat(out.get(0).path("kind").asString()).isEqualTo("BATCH");
        assertThat(out.get(0).path("name").asString()).isEqualTo("nightly");
        assertThat(out.get(0).path("canceled").asBoolean()).isTrue();
        assertThat(out.get(0).path("message").asString()).contains("CANCELED");
        assertThat(out.get(1).path("kind").asString()).isEqualTo("TASK");
        assertThat(out.get(1).path("name").asString()).isEqualTo("orders");
        assertThat(out.get(1).path("message").asString()).contains("失败").contains("boom");
    }

    @Test
    void anOlderRunCarriesNoSummaryThatBelongsToTheNewestRun() throws Exception {
        Instant at = Instant.parse("2026-12-04T01:00:00Z");
        EtlRun run = new EtlRun();
        run.setEtlTaskId(7L);
        run.setOccurredAt(at);
        run.setSuccess(false);
        EtlTask task = new EtlTask();
        task.setId(7L);
        task.setName("orders");
        task.setLastRunTime(at.plusSeconds(60));
        task.setLastRunResult("FAILED error=newer");
        when(runs.recentFailures(any(), any())).thenReturn(List.of(run));
        when(batchRuns.recentFailures(any(), any())).thenReturn(List.of());
        when(tasks.findAllById(any())).thenReturn(List.of(task));
        when(batches.findAllById(any())).thenReturn(List.of());

        ObjectNode args = mapper.createObjectNode();
        JsonNode out = mapper.readTree(mapper.writeValueAsString(tool.execute(args, ctx)));

        assertThat(out.get(0).path("message").isNull()).isTrue();
    }

    @Test
    void theWindowIsBoundedToOneWeek() {
        ObjectNode args = mapper.createObjectNode();
        args.put("hours", 200);

        assertThatThrownBy(() -> tool.execute(args, ctx))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(SupportArgs.BAD_ARGS);
    }
}
