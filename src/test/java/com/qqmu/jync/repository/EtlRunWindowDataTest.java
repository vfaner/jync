package com.qqmu.jync.repository;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;

import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlTask;

/**
 * The dashboard's ETL line reads this history over the chart's window, bucketed in the
 * database exactly like the change-log series: one row per active hour, window edges
 * inclusive, a null affectedRows coalesced to zero so a failed run still counts.
 */
@DataJpaTest
class EtlRunWindowDataTest {

    @Autowired
    private EtlRunRepository repository;

    @Autowired
    private EtlBatchRunRepository batchRunRepository;

    @Autowired
    private EtlTaskRepository taskRepository;

    @Autowired
    private EtlBatchRepository batchRepository;

    private EtlRun run(Instant occurredAt, Integer affectedRows, boolean success) {
        EtlRun run = new EtlRun();
        run.setEtlTaskId(1L);
        run.setAffectedRows(affectedRows);
        run.setSuccess(success);
        run.setOccurredAt(occurredAt);
        return repository.save(run);
    }

    @Test
    void summariesUseAggregatesInsteadOfLoadingTheWindow() {
        run(Instant.parse("2026-01-01T10:30:00Z"), 5, true);
        run(Instant.parse("2026-01-01T11:30:00Z"), 4, false);
        EtlBatchRun batchRun = new EtlBatchRun();
        batchRun.setRunId("summary-run");
        batchRun.setBatchId(5L);
        batchRun.setStartedAt(Instant.parse("2026-01-01T10:00:00Z"));
        batchRun.setFinishedAt(Instant.parse("2026-01-01T10:01:00Z"));
        batchRun.setDurationMs(60_000L);
        batchRun.setTriggerType("MANUAL");
        batchRun.setSuccess(true);
        batchRun.setMembers(1);
        batchRun.setOkCount(1);
        batchRun.setFailedCount(0);
        batchRun.setSkippedCount(0);
        batchRun.setRowsRead(1L);
        batchRun.setRowsWritten(1L);
        batchRunRepository.save(batchRun);

        EtlRunSummary tasks = repository.summaryForTask(1L,
                Instant.parse("2026-01-01T00:00:00Z"), Instant.parse("2026-01-01T23:59:59Z"));
        EtlBatchSummary batches = batchRunRepository.summaryForBatch(5L,
                Instant.parse("2026-01-01T00:00:00Z"), Instant.parse("2026-01-01T23:59:59Z"));

        assertThat(tasks.count()).isEqualTo(2L);
        assertThat(tasks.success()).isEqualTo(1L);
        assertThat(tasks.rowsWritten()).isEqualTo(9L);
        assertThat(batches.count()).isEqualTo(1L);
        assertThat(batches.success()).isEqualTo(1L);
        assertThat(batches.rowsWritten()).isEqualTo(1L);
    }

    @Test
    void reportSummariesIgnoreSkippedTriggersThatNeverStarted() {
        Instant from = Instant.parse("2026-01-01T00:00:00Z");
        Instant to = Instant.parse("2026-01-02T00:00:00Z");
        run(Instant.parse("2026-01-01T10:30:00Z"), 5, true);
        EtlRun skipped = run(Instant.parse("2026-01-01T10:40:00Z"), 0, false);
        skipped.setSkipped(true);
        repository.save(skipped);

        EtlRunSummary tasks = repository.summaryBetween(null, from, to);
        assertThat(tasks.count()).isEqualTo(1L);
        assertThat(tasks.success()).isEqualTo(1L);
        assertThat(tasks.rowsWritten()).isEqualTo(5L);
        assertThat(repository.topFailedTasksBetween(null, from, to,
                PageRequest.of(0, 5))).isEmpty();

        EtlBatchRun normal = batchRun("normal-run", false, true);
        batchRunRepository.save(normal);
        EtlBatchRun skippedBatch = batchRun("skipped-run", true, false);
        batchRunRepository.save(skippedBatch);
        EtlBatchSummary batches = batchRunRepository.summaryBetween(5L, from, to);
        assertThat(batches.count()).isEqualTo(1L);
        assertThat(batches.success()).isEqualTo(1L);
        assertThat(batches.rowsWritten()).isEqualTo(1L);
    }

    private EtlBatchRun batchRun(String runId, boolean skipped, boolean success) {
        EtlBatchRun run = new EtlBatchRun();
        run.setRunId(runId);
        run.setBatchId(5L);
        run.setStartedAt(Instant.parse("2026-01-01T10:00:00Z"));
        run.setFinishedAt(Instant.parse("2026-01-01T10:01:00Z"));
        run.setDurationMs(60_000L);
        run.setTriggerType("MANUAL");
        run.setSkipped(skipped);
        run.setSuccess(success);
        run.setMembers(skipped ? 0 : 1);
        run.setOkCount(skipped ? 0 : 1);
        run.setFailedCount(skipped ? 0 : 0);
        run.setSkippedCount(0);
        run.setRowsRead(1L);
        run.setRowsWritten(skipped ? 0L : 1L);
        return run;
    }

    @Test
    void taskHistorySearchSupportsNullAndSpecificFilters() {
        run(Instant.parse("2026-01-01T10:30:00Z"), 5, true);

        assertThat(repository.search(null, null, PageRequest.of(0, 20))).hasSize(1);
        assertThat(repository.search(1L, true, PageRequest.of(0, 20))).hasSize(1);
        assertThat(repository.search(1L, false, PageRequest.of(0, 20))).isEmpty();
    }

    @Test
    void batchHistorySearchSupportsNullAndSpecificFilters() {
        EtlBatchRun run = new EtlBatchRun();
        run.setRunId("run-1");
        run.setBatchId(5L);
        run.setStartedAt(Instant.parse("2026-01-01T10:00:00Z"));
        run.setFinishedAt(Instant.parse("2026-01-01T10:01:00Z"));
        run.setDurationMs(60_000L);
        run.setTriggerType("MANUAL");
        run.setSuccess(true);
        run.setMembers(1);
        run.setOkCount(1);
        run.setFailedCount(0);
        run.setSkippedCount(0);
        run.setRowsRead(1L);
        run.setRowsWritten(1L);
        batchRunRepository.save(run);

        assertThat(batchRunRepository.search(null, null, PageRequest.of(0, 20))).hasSize(1);
        assertThat(batchRunRepository.search(5L, true, PageRequest.of(0, 20))).hasSize(1);
        assertThat(batchRunRepository.search(5L, false, PageRequest.of(0, 20))).isEmpty();
    }

    @Test
    void runsInsideTheWindowComeBackBucketedByHour() {
        Instant from = Instant.parse("2026-01-01T08:00:00Z");
        Instant to = Instant.parse("2026-01-01T11:00:00Z");
        run(Instant.parse("2026-01-01T10:30:00Z"), 5, true);
        run(Instant.parse("2026-01-01T10:45:00Z"), 7, false);    // a failed run counts too
        run(Instant.parse("2026-01-01T09:00:00Z"), null, false); // null rows coalesce to 0
        run(Instant.parse("2026-01-01T07:59:59Z"), 100, true);   // before the window
        run(Instant.parse("2026-01-01T11:00:01Z"), 200, true);   // after the window

        List<Object[]> rows = repository.hourlySeriesBetween(from, to);

        // One row per active hour, oldest first: (year, month, day, hour, count, rows).
        assertThat(rows).hasSize(2);
        assertThat(rows.get(0)[3]).isEqualTo(9);
        assertThat(((Number) rows.get(0)[4]).longValue()).isEqualTo(1L);
        assertThat(((Number) rows.get(0)[5]).longValue()).isZero();
        assertThat(rows.get(1)[3]).isEqualTo(10);
        assertThat(((Number) rows.get(1)[4]).longValue()).isEqualTo(2L);
        assertThat(((Number) rows.get(1)[5]).longValue()).isEqualTo(12L);
    }

    @Test
    void nameProjectionsCarryOnlyTheLabelsTheChangeLogNeeds() {
        EtlTask task = new EtlTask();
        task.setName("orders");
        task.setSourceDbId(1L);
        task.setTargetDbId(2L);
        task.setSourceSql("select 1");
        task.setTargetTable("orders_copy");
        taskRepository.save(task);
        EtlBatch batch = new EtlBatch();
        batch.setName("nightly");
        batch.setSourceDbId(1L);
        batch.setTargetDbId(2L);
        batchRepository.save(batch);

        List<EtlTaskRepository.NameOption> tasks = taskRepository.findNameOptions();
        List<EtlBatchRepository.NameOption> batches = batchRepository.findNameOptions();

        assertThat(tasks).singleElement().satisfies(option -> {
            assertThat(option.getId()).isEqualTo(task.getId());
            assertThat(option.getName()).isEqualTo("orders");
        });
        assertThat(batches).singleElement().satisfies(option -> {
            assertThat(option.getId()).isEqualTo(batch.getId());
            assertThat(option.getName()).isEqualTo("nightly");
        });
    }

    @Test
    void aDatePurgeStopsAtTheCutoffAndHonorsTheVisibleFilters() {
        EtlRun oldOk = run(Instant.parse("2026-01-01T10:00:00Z"), 1, true);
        EtlRun oldFailed = run(Instant.parse("2026-01-02T10:00:00Z"), 0, false);
        EtlRun oldOtherTask = run(Instant.parse("2026-01-03T10:00:00Z"), 1, true);
        oldOtherTask.setEtlTaskId(2L);
        repository.save(oldOtherTask);
        run(Instant.parse("2026-01-10T10:00:00Z"), 1, true);
        EtlBatchRun oldBatch = new EtlBatchRun();
        oldBatch.setRunId("old-batch");
        oldBatch.setBatchId(5L);
        oldBatch.setStartedAt(Instant.parse("2026-01-01T10:00:00Z"));
        oldBatch.setFinishedAt(Instant.parse("2026-01-01T10:01:00Z"));
        oldBatch.setDurationMs(60_000L);
        oldBatch.setTriggerType("MANUAL");
        oldBatch.setSuccess(true);
        oldBatch.setMembers(1);
        oldBatch.setOkCount(1);
        oldBatch.setFailedCount(0);
        oldBatch.setSkippedCount(0);
        oldBatch.setRowsRead(1L);
        oldBatch.setRowsWritten(1L);
        batchRunRepository.save(oldBatch);
        Instant cutoff = Instant.parse("2026-01-05T00:00:00Z");

        // Task tab with taskId=1 and success=true: only oldOk qualifies.
        assertThat(repository.purgeBefore(cutoff, 1L, true)).isEqualTo(1);
        // The failed and the other task's rows keep the tab honest after a filtered purge.
        assertThat(repository.findAll()).extracting(EtlRun::getEtlTaskId)
                .contains(1L, 2L);
        assertThat(batchRunRepository.purgeBefore(cutoff, 5L, true)).isEqualTo(1);
        assertThat(batchRunRepository.findAll()).isEmpty();
    }

    @Test
    void theListQueriesPageStandaloneTasksAndGroupBatchMembers() {
        EtlTask standalone = etlTask("lone", null);
        EtlTask first = etlTask("member-1", 5L);
        EtlTask second = etlTask("member-2", 5L);
        EtlTask other = etlTask("member-3", 6L);

        assertThat(taskRepository.countStandalone(null, "ALL", List.of(-1L))).isEqualTo(1L);
        assertThat(taskRepository.searchStandalone(null, "ALL", List.of(-1L),
                        org.springframework.data.domain.PageRequest.of(0, 10)))
                .extracting(EtlTaskListRow::name).containsExactly("lone");
        assertThat(taskRepository.searchMembers(5L, null,
                        org.springframework.data.domain.PageRequest.of(0, 10, Sort.by("id"))))
                .extracting(EtlTaskListRow::id)
                .containsExactly(first.getId(), second.getId());
        assertThat(taskRepository.countByBatchId(5L)).isEqualTo(2L);

        java.util.Map<Long, Long> counts = new java.util.HashMap<>();
        for (EtlTaskRepository.BatchMemberCount row
                : taskRepository.countByBatchIds(List.of(5L, 6L))) {
            counts.put(row.getBatchId(), row.getTotal());
        }
        assertThat(counts).containsEntry(5L, 2L).containsEntry(6L, 1L);
        assertThat(standalone.getBatchId()).isNull();
        assertThat(other.getBatchId()).isEqualTo(6L);
    }

    private EtlTask etlTask(String name, Long batchId) {
        EtlTask task = new EtlTask();
        task.setName(name);
        task.setBatchId(batchId);
        task.setSourceDbId(1L);
        task.setTargetDbId(2L);
        task.setSourceSql("select 1");
        task.setTargetTable("copy_" + name);
        return taskRepository.save(task);
    }

    @Test
    void theMemberSearchFiltersAndSortsByNameOrTargetTable() {
        EtlTask beta = etlTask("beta", 5L);
        beta.setTargetTable("z_target");
        taskRepository.save(beta);
        EtlTask alpha = etlTask("alpha", 5L);
        alpha.setTargetTable("a_target");
        taskRepository.save(alpha);

        assertThat(taskRepository.searchMembers(5L, null,
                        org.springframework.data.domain.PageRequest.of(0, 10, Sort.by("name"))))
                .extracting(EtlTaskListRow::name).containsExactly("alpha", "beta");
        assertThat(taskRepository.searchMembers(5L, "z_target",
                        org.springframework.data.domain.PageRequest.of(0, 10)))
                .extracting(EtlTaskListRow::name).containsExactly("beta");
        assertThat(taskRepository.countMembers(5L, null)).isEqualTo(2L);
        assertThat(taskRepository.countMembers(5L, "alpha")).isEqualTo(1L);
    }

    @Test
    void batchesCanBeSearchedByName() {
        EtlBatch nightly = new EtlBatch();
        nightly.setName("nightly-orders");
        nightly.setSourceDbId(1L);
        nightly.setTargetDbId(2L);
        batchRepository.save(nightly);

        assertThat(batchRepository.searchBatches("night", "ALL", List.of(-1L),
                        org.springframework.data.domain.PageRequest.of(0, 10)))
                .extracting(EtlBatch::getName).containsExactly("nightly-orders");
        assertThat(batchRepository.countBatches("night", "ALL", List.of(-1L))).isEqualTo(1L);
        assertThat(batchRepository.countBatches("other", "ALL", List.of(-1L))).isZero();
    }

    @Test
    void theStatusFilterSelectsByScheduleStateAndRunningIds() {
        EtlTask manual = etlTask("manual", null);
        EtlTask enabled = etlTask("enabled", null);
        enabled.setCronExpression("0 0 2 * * ?");
        enabled.setEnabled(true);
        taskRepository.save(enabled);
        EtlTask disabled = etlTask("disabled", null);
        disabled.setCronExpression("0 0 2 * * ?");
        disabled.setEnabled(false);
        taskRepository.save(disabled);
        EtlTask blank = etlTask("blank", null);
        blank.setCronExpression("   ");
        taskRepository.save(blank);
        List<Long> none = List.of(-1L);

        assertThat(taskRepository.countStandalone(null, "ALL", none)).isEqualTo(4L);
        // A whitespace-only cron is manual on every store; TRIM may yield NULL on Oracle, so coalesce.
        assertThat(taskRepository.countStandalone(null, "MANUAL", none)).isEqualTo(2L);
        assertThat(taskRepository.countStandalone(null, "ENABLED", none)).isEqualTo(1L);
        assertThat(taskRepository.countStandalone(null, "DISABLED", none)).isEqualTo(1L);
        assertThat(taskRepository.countStandalone(null, "RUNNING", List.of(enabled.getId())))
                .isEqualTo(1L);
        assertThat(taskRepository.searchStandalone(null, "RUNNING", List.of(manual.getId()),
                        org.springframework.data.domain.PageRequest.of(0, 10)))
                .extracting(EtlTaskListRow::name).containsExactly("manual");
    }

    @Test
    void theBatchStatusFilterUsesTheSameScheduleStates() {
        EtlBatch manual = batch("manual-batch", null, false);
        EtlBatch enabled = batch("enabled-batch", "0 0 2 * * ?", true);
        EtlBatch disabled = batch("disabled-batch", "0 0 2 * * ?", false);
        List<Long> none = List.of(-1L);

        assertThat(batchRepository.countBatches(null, "ALL", none)).isEqualTo(3L);
        assertThat(batchRepository.countBatches(null, "MANUAL", none)).isEqualTo(1L);
        assertThat(batchRepository.countBatches(null, "ENABLED", none)).isEqualTo(1L);
        assertThat(batchRepository.countBatches(null, "DISABLED", none)).isEqualTo(1L);
        assertThat(batchRepository.countBatches(null, "RUNNING", List.of(manual.getId())))
                .isEqualTo(1L);
        assertThat(batchRepository.searchBatches(null, "RUNNING", List.of(enabled.getId()),
                        org.springframework.data.domain.PageRequest.of(0, 10)))
                .extracting(EtlBatch::getName).containsExactly("enabled-batch");
    }

    private EtlBatch batch(String name, String cron, boolean enabled) {
        EtlBatch batch = new EtlBatch();
        batch.setName(name);
        batch.setSourceDbId(1L);
        batch.setTargetDbId(2L);
        batch.setCronExpression(cron);
        batch.setEnabled(enabled);
        return batchRepository.save(batch);
    }
}
