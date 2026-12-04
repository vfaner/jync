package com.qqmu.jync.service.ai.support.tools;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlProgress;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ai.support.ToolContext;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.etl.EtlBatchService;
import com.qqmu.jync.service.etl.EtlProgressStore;
import com.qqmu.jync.service.etl.EtlResultText;

import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * A batch owns its members' schedule and connections, so the assistant needs one call that
 * answers "is the batch enabled, what is it running, what did the last run do" without
 * resolving every member task first.
 */
class EtlBatchStatusToolTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final ToolContext ctx = new ToolContext(mock(AccessGuard.class));
    private final EtlBatchService batches = mock(EtlBatchService.class);
    private final DatabaseConfigService configs = mock(DatabaseConfigService.class);
    private final EtlProgressStore progressStore = mock(EtlProgressStore.class);
    private final EtlBatchStatusTool tool =
            new EtlBatchStatusTool(batches, configs, progressStore, mock(EtlResultText.class),
                    mock(com.qqmu.jync.service.kafka.KafkaTargetService.class));

    private String run(ObjectNode args) {
        return mapper.writeValueAsString(tool.execute(args, ctx));
    }

    private static EtlBatch batch(long id, String name, String cron) {
        EtlBatch batch = new EtlBatch();
        batch.setId(id);
        batch.setName(name);
        batch.setCronExpression(cron);
        batch.setEnabled(true);
        batch.setSourceDbId(1L);
        batch.setTargetDbId(2L);
        batch.setLastRunTime(Instant.parse("2026-12-04T06:00:00Z"));
        batch.setLastRunSuccess(false);
        batch.setLastRunResult("PARTIAL members=2 ok=1 failed=1 skipped=0 read=5 written=4");
        return batch;
    }

    @Test
    void aBatchDetailCarriesItsScheduleMembersLiveProgressAndRecentRuns() {
        EtlBatch batch = batch(5L, "nightly", null);
        when(batches.findById(5L)).thenReturn(Optional.of(batch));
        when(batches.countMembers(5L)).thenReturn(2L);
        when(batches.totalRowsWritten(5L)).thenReturn(120L);
        when(batches.isRunning(5L)).thenReturn(false);
        EtlProgress progress = new EtlProgress();
        progress.setProgressKey("batch:5");
        progress.setBatchId(5L);
        progress.setStartedAt(Instant.now().minusSeconds(2));
        progress.setHeartbeatAt(Instant.now());
        progress.setPhase("RUNNING");
        progress.setCurrentTaskId(7L);
        progress.setCompletedMembers(1);
        progress.setTotalMembers(2);
        progress.setRowsRead(5L);
        progress.setRowsWritten(4L);
        when(batches.progress(5L)).thenReturn(Optional.of(progress));
        EtlBatchRun old = new EtlBatchRun();
        old.setRunId("run-1");
        old.setBatchId(5L);
        old.setStartedAt(Instant.parse("2026-12-04T05:00:00Z"));
        old.setFinishedAt(Instant.parse("2026-12-04T05:00:10Z"));
        old.setDurationMs(10_000L);
        old.setTriggerType("SCHEDULE");
        old.setSuccess(false);
        old.setCanceled(false);
        old.setSkipped(false);
        old.setMembers(2);
        old.setOkCount(1);
        old.setFailedCount(1);
        old.setSkippedCount(0);
        old.setRowsRead(5L);
        old.setRowsWritten(4L);
        when(batches.recentRuns(5L)).thenReturn(List.of(old));

        ObjectNode args = mapper.createObjectNode();
        args.put("batchId", 5);

        String json = run(args);

        assertThat(json).contains("\"scheduleMode\":\"MANUAL\"")
                .contains("\"memberCount\":2")
                .contains("\"running\":true")
                .contains("\"currentTaskId\":7")
                .contains("\"completedMembers\":1")
                .contains("\"trigger\":\"SCHEDULE\"")
                .contains("\"failedCount\":1")
                .contains("\"lastRunResult\":\"PARTIAL members=2");
    }

    @Test
    void theListFiltersByNameAndCarriesTheScheduleMode() {
        EtlBatch running = batch(5L, "nightly-orders", "0 0 2 * * *");
        when(batches.findTop10ByName("orders")).thenReturn(List.of(running));
        when(batches.memberCounts(any())).thenReturn(Map.of(5L, 1L));
        when(batches.isRunning(5L)).thenReturn(false);
        when(progressStore.activeSince(any())).thenReturn(List.of());

        ObjectNode args = mapper.createObjectNode();
        args.put("query", "orders");

        String json = run(args);

        assertThat(json).contains("nightly-orders")
                .contains("\"scheduleMode\":\"SCHEDULED\"")
                .doesNotContain("other");
    }

    @Test
    void anUnknownBatchIsReportedWithTheBatchKey() {
        when(batches.findById(99L)).thenReturn(Optional.empty());
        ObjectNode args = mapper.createObjectNode();
        args.put("batchId", 99);

        assertThat(run(args)).isEqualTo("{\"error\":\"error.etl.batch.not.found\"}");
    }

    @Test
    void aConnectionIsReturnedByNameNotByCredentials() {
        EtlBatch batch = batch(5L, "nightly", "0 0 2 * * *");
        when(batches.findById(5L)).thenReturn(Optional.of(batch));
        when(batches.countMembers(5L)).thenReturn(0L);
        when(batches.recentRuns(5L)).thenReturn(List.of());
        DatabaseConfig source = new DatabaseConfig();
        source.setId(1L);
        source.setName("src-mysql");
        source.setType(DatabaseType.MYSQL);
        when(configs.findById(1L)).thenReturn(Optional.of(source));

        ObjectNode args = mapper.createObjectNode();
        args.put("batchId", 5);

        String json = run(args);

        assertThat(json).contains("\"name\":\"src-mysql\"").contains("\"type\":\"MYSQL\"");
    }

    @Test
    void aMemberRunningOnItsOwnStillMarksTheBatchRunning() {
        EtlBatch batch = batch(5L, "nightly", "0 0 2 * * *");
        when(batches.findById(5L)).thenReturn(Optional.of(batch));
        when(batches.countMembers(5L)).thenReturn(1L);
        when(batches.recentRuns(5L)).thenReturn(List.of());
        when(batches.progress(5L)).thenReturn(Optional.empty());
        when(batches.isRunning(5L)).thenReturn(false);
        EtlProgress member = new EtlProgress();
        member.setProgressKey("task:7");
        member.setTaskId(7L);
        member.setBatchId(5L);
        member.setStartedAt(Instant.now().minusSeconds(1));
        member.setHeartbeatAt(Instant.now());
        member.setPhase("COPY");
        member.setRowsRead(3L);
        member.setRowsWritten(2L);
        when(progressStore.activeSince(any())).thenReturn(List.of(member));

        ObjectNode args = mapper.createObjectNode();
        args.put("batchId", 5);

        String json = run(args);

        assertThat(json).contains("\"running\":true")
                .contains("\"progressSource\":\"MEMBER\"")
                .contains("\"rowsWritten\":2");
    }
}
