package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.ApplicationEventPublisher;

import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlRunTrigger;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.connection.DataSourceManager;

@ExtendWith(MockitoExtension.class)
class EtlTaskServiceTest {

    @Mock
    private EtlTaskRepository taskRepository;
    @Mock
    private EtlRunRepository runRepository;
    @Mock
    private DatabaseConfigService databaseConfigService;
    @Mock
    private EtlRunner runner;
    @Mock
    private EtlCheckpointStore checkpointStore;
    @Mock
    private DataSourceManager dataSourceManager;
    @Mock
    private ApplicationEventPublisher events;

    private EtlExecutionGuard guard;
    private EtlTaskService service;

    @BeforeEach
    void setUp() {
        guard = new EtlExecutionGuard();
        service = new EtlTaskService(taskRepository, runRepository, mock(EtlProgressStore.class), new EtlRunControl(0), databaseConfigService, runner,
                checkpointStore, dataSourceManager, guard, Runnable::run, events);
    }

    @Test
    void saveRejectsTheSameConnectionOnBothSides() {
        stubConnections(1L, 1L);

        assertThatThrownBy(() -> service.save(form(1L, 1L), AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.same.database");
        verify(taskRepository, never()).save(any());
    }

    /**
     * MongoDB's SQL interface is read-only, so a task pointing at it as the target would be
     * accepted here and fail on its first write, after the operator had already waited for a
     * run. The refusal belongs at save time, where the operator can still change the target.
     */
    @Test
    void saveRejectsAReadOnlySqlTarget() {
        DatabaseConfig source = config(1L);
        DatabaseConfig target = config(2L);
        target.setType(DatabaseType.MONGODB);
        when(databaseConfigService.findById(1L)).thenReturn(Optional.of(source));
        when(databaseConfigService.findById(2L)).thenReturn(Optional.of(target));

        assertThatThrownBy(() -> service.save(form(1L, 2L), AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.target.readOnly");
        verify(taskRepository, never()).save(any());
    }

    @Test
    void saveRejectsARangeOverwriteWithoutACondition() {
        stubConnections(1L, 2L);
        EtlTask task = form(1L, 2L);
        task.setWriteMode(EtlWriteMode.RANGE_OVERWRITE);

        assertThatThrownBy(() -> service.save(task, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.range.required");
    }

    @Test
    void saveRejectsAnUpsertWithoutAKeyColumn() {
        stubConnections(1L, 2L);
        EtlTask task = form(1L, 2L);
        task.setWriteMode(EtlWriteMode.UPSERT);

        assertThatThrownBy(() -> service.save(task, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.upsertKey.required");
        verify(taskRepository, never()).save(any());
    }

    @Test
    void saveRejectsAnUpsertKeyThatIsNotAPlainColumnName() {
        stubConnections(1L, 2L);
        EtlTask task = form(1L, 2L);
        task.setWriteMode(EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("id; DROP TABLE dst");

        assertThatThrownBy(() -> service.save(task, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.upsertKey.invalid");
        verify(taskRepository, never()).save(any());
    }

    @Test
    void saveAcceptsAnUpsertWithOneOrMoreKeys() {
        stubConnections(1L, 2L);
        EtlTask task = form(1L, 2L);
        task.setWriteMode(EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("tenant_id, id");
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        service.save(task, AccessGuard.system());

        ArgumentCaptor<EtlTask> saved = ArgumentCaptor.forClass(EtlTask.class);
        verify(taskRepository).save(saved.capture());
        assertThat(saved.getValue().getUpsertKeyColumns()).isEqualTo("tenant_id, id");
    }

    @Test
    void saveRejectsAnInvalidCron() {
        stubConnections(1L, 2L);
        EtlTask task = form(1L, 2L);
        task.setCronExpression("every minute");

        assertThatThrownBy(() -> service.save(task, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.cron.invalid");
    }

    /**
     * Enabling a task requires a cron. Clearing it through the edit form keeps the task enabled
     * while the scheduler cancels it, so it never runs again and the list page still says it is
     * scheduled. The same stance as {@code setEnabled} has to hold on save.
     */
    @Test
    void anEnabledTaskCannotLoseItsCron() {
        stubConnections(1L, 2L);
        EtlTask existing = existing(5L, "SELECT id FROM src");
        existing.setEnabled(true);
        existing.setCronExpression("0 0 3 * * *");
        when(taskRepository.findById(5L)).thenReturn(Optional.of(existing));

        EtlTask edit = form(1L, 2L);
        edit.setId(5L);
        edit.setCronExpression(" ");
        edit.setName("renamed");

        assertThatThrownBy(() -> service.save(edit, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.cron.required");
        verify(taskRepository, never()).save(any());
    }

    /**
     * A row saved by an installation that predates save-time cron validation can still carry a
     * cron the scheduler cannot parse. Enabling it only checks for blankness, so the flag flips
     * to on and the scheduler rejects the trigger in a warn log: the list page says the task is
     * scheduled while it never fires again.
     */
    @Test
    void enablingRejectsACronTheSchedulerCannotParse() {
        EtlTask existing = existing(5L, "SELECT id FROM src");
        existing.setCronExpression("every minute");
        when(taskRepository.findById(5L)).thenReturn(Optional.of(existing));

        assertThatThrownBy(() -> service.setEnabled(5L, true, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.cron.invalid");
        verify(taskRepository, never()).save(any());
    }

    @Test
    void saveRejectsAResumeKeyThatIsNotAPlainColumnName() {
        stubConnections(1L, 2L);
        EtlTask task = form(1L, 2L);
        task.setWriteMode(EtlWriteMode.APPEND);
        task.setResumeKeyColumn("id; DROP TABLE dst");

        assertThatThrownBy(() -> service.save(task, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.resumeKey.invalid");
    }

    /**
     * The resume key field is hidden for the modes that never read it, but it is still
     * submitted. A value left there while trying another mode must not block the save: the
     * operator would be refused over a field the form no longer shows.
     */
    @Test
    void aResumeKeyInAModeThatNeverReadsItIsNotValidated() {
        stubConnections(1L, 2L);
        EtlTask task = form(1L, 2L);
        task.setResumeKeyColumn("id; DROP TABLE dst");
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        service.save(task, AccessGuard.system());

        verify(taskRepository).save(any());
    }

    @Test
    void editingTheExtractionConfigurationClearsTheCheckpoint() {
        stubConnections(1L, 2L);
        EtlTask existing = existing(5L, "SELECT id FROM src");
        when(taskRepository.findById(5L)).thenReturn(Optional.of(existing));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        EtlTask edit = form(1L, 2L);
        edit.setId(5L);
        edit.setSourceSql("SELECT id, name FROM src");
        service.save(edit, AccessGuard.system());

        verify(checkpointStore).clear(5L);
    }

    @Test
    void editingPreSqlClearsTheCheckpoint() {
        stubConnections(1L, 2L);
        EtlTask existing = existing(5L, "SELECT id FROM src");
        when(taskRepository.findById(5L)).thenReturn(Optional.of(existing));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        EtlTask edit = form(1L, 2L);
        edit.setId(5L);
        edit.setSourceSql("SELECT id FROM src");
        edit.setPreSql("DELETE FROM dst");
        service.save(edit, AccessGuard.system());

        verify(checkpointStore).clear(5L);
    }

    @Test
    void changingPreSqlOfARunningTaskIsRefused() {
        stubConnections(1L, 2L);
        EtlTask existing = existing(5L, "SELECT id FROM src");
        when(taskRepository.findById(5L)).thenReturn(Optional.of(existing));
        guard.tryAcquire(5L);

        EtlTask edit = form(1L, 2L);
        edit.setId(5L);
        edit.setSourceSql("SELECT id FROM src");
        edit.setPreSql("DELETE FROM dst");

        assertThatThrownBy(() -> service.save(edit, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.etl.running.extraction");
        guard.release(5L);
    }

    @Test
    void editingPostSqlKeepsTheCheckpointBecauseResumeStillRunsIt() {
        stubConnections(1L, 2L);
        EtlTask existing = existing(5L, "SELECT id FROM src");
        existing.setPostSql("ANALYZE dst");
        when(taskRepository.findById(5L)).thenReturn(Optional.of(existing));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        EtlTask edit = form(1L, 2L);
        edit.setId(5L);
        edit.setSourceSql("SELECT id FROM src");
        edit.setPostSql("ANALYZE dst; ANALYZE dst");
        service.save(edit, AccessGuard.system());

        verify(checkpointStore, never()).clear(5L);
    }

    @Test
    void renamingATaskKeepsTheCheckpoint() {
        stubConnections(1L, 2L);
        EtlTask existing = existing(5L, "SELECT id FROM src");
        when(taskRepository.findById(5L)).thenReturn(Optional.of(existing));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        EtlTask edit = form(1L, 2L);
        edit.setId(5L);
        edit.setSourceSql("SELECT id FROM src");
        edit.setName("renamed");
        service.save(edit, AccessGuard.system());

        verify(checkpointStore, never()).clear(eq(5L));
    }

    @Test
    void renamingATaskWhoseSqlUsesTaskNameClearsTheCheckpoint() {
        stubConnections(1L, 2L);
        EtlTask existing = existing(5L, "SELECT id FROM src WHERE tenant = '${taskName}'");
        when(taskRepository.findById(5L)).thenReturn(Optional.of(existing));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        EtlTask edit = form(1L, 2L);
        edit.setId(5L);
        edit.setSourceSql("SELECT id FROM src WHERE tenant = '${taskName}'");
        edit.setName("renamed");

        service.save(edit, AccessGuard.system());

        verify(checkpointStore).clear(5L);
    }

    /**
     * The runner loaded its SQL and resume key when it started; a save that clears the
     * checkpoint mid-run is then overwritten by the old query's next checkpoint, and the
     * following run can resume from a watermark the new query never produced. Refusing the
     * extraction change is the same stance ProjectService takes for a running project.
     */
    @Test
    void changingTheExtractionOfARunningTaskIsRefused() {
        stubConnections(1L, 2L);
        EtlTask existing = existing(5L, "SELECT id FROM src");
        when(taskRepository.findById(5L)).thenReturn(Optional.of(existing));
        guard.tryAcquire(5L);

        EtlTask edit = form(1L, 2L);
        edit.setId(5L);
        edit.setSourceSql("SELECT id, name FROM src");

        assertThatThrownBy(() -> service.save(edit, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.etl.running.extraction");
        verify(taskRepository, never()).save(any());
        guard.release(5L);
    }

    /** A rename does not touch the copy loop's inputs, so it must not be blocked. */
    @Test
    void renamingARunningTaskIsStillAllowed() {
        stubConnections(1L, 2L);
        EtlTask existing = existing(5L, "SELECT id FROM src");
        when(taskRepository.findById(5L)).thenReturn(Optional.of(existing));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));
        guard.tryAcquire(5L);

        EtlTask edit = form(1L, 2L);
        edit.setId(5L);
        edit.setSourceSql("SELECT id FROM src");
        edit.setName("renamed");

        service.save(edit, AccessGuard.system());

        verify(taskRepository).save(any());
        guard.release(5L);
    }

    /**
     * A run that starts between the isLeased check and the commit would have its lease row
     * dropped by the delete's discard()/clear path, leaving a run writing to a task that no
     * longer exists. The mutation lease is taken BEFORE the check and held until commit, so
     * the run start fails instead of slipping in.
     */
    @Test
    void aRunCannotStartWhileTheDeleteIsInFlight() {
        when(taskRepository.findById(5L)).thenReturn(Optional.of(existing(5L, "SELECT id FROM src")));
        AtomicBoolean startedInFlight = new AtomicBoolean();
        doAnswer(invocation -> {
            startedInFlight.set(guard.tryAcquire(5L));
            return null;
        }).when(taskRepository).deleteById(5L);

        service.delete(5L, AccessGuard.system());

        assertThat(startedInFlight).isFalse();       // 删除全程持有租约
        verify(checkpointStore).clear(5L);
        assertThat(guard.isLeased(5L)).isFalse();    // 事务外:close 即释放
    }

    @Test
    void deletingATaskStillUsedByAWorkflowIsRefused() {
        when(taskRepository.findById(5L)).thenReturn(Optional.of(existing(5L, "SELECT id FROM src")));
        com.qqmu.jync.repository.EtlWorkflowNodeRepository workflowNodes =
                mock(com.qqmu.jync.repository.EtlWorkflowNodeRepository.class);
        when(workflowNodes.findByTaskId(5L))
                .thenReturn(List.of(new com.qqmu.jync.model.EtlWorkflowNode()));
        org.springframework.test.util.ReflectionTestUtils.setField(
                service, "workflowNodes", workflowNodes);

        assertThatThrownBy(() -> service.delete(5L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.etl.workflow.inUse");
        verify(taskRepository, never()).deleteById(5L);
    }

    /** Same window on the extraction edit: the run must not start mid-save. */
    @Test
    void aRunCannotStartWhileTheExtractionEditIsInFlight() {
        stubConnections(1L, 2L);
        when(taskRepository.findById(5L)).thenReturn(Optional.of(existing(5L, "SELECT id FROM src")));
        AtomicBoolean startedInFlight = new AtomicBoolean();
        when(taskRepository.save(any())).thenAnswer(invocation -> {
            startedInFlight.set(guard.tryAcquire(5L));
            return invocation.getArgument(0);
        });

        EtlTask edit = form(1L, 2L);
        edit.setId(5L);
        edit.setSourceSql("SELECT id, name FROM src");
        service.save(edit, AccessGuard.system());

        assertThat(startedInFlight).isFalse();
    }

    @Test
    void submitRefusesATaskThatIsAlreadyRunning() {
        guard.tryAcquire(9L);

        assertThat(service.submit(9L)).isFalse();
        guard.release(9L);
    }

    /**
     * A saturated queue must not leave the guard held — that would make the task look stuck as
     * running forever — and must reach the operator as a message, not a 500 page.
     */
    @Test
    void aRejectedSubmissionReleasesTheGuardAndReportsAFullQueue() {
        EtlTaskService saturated = new EtlTaskService(taskRepository, runRepository, mock(EtlProgressStore.class),
                new EtlRunControl(0), databaseConfigService, runner, checkpointStore, dataSourceManager, guard, task -> {
                    throw new RejectedExecutionException("queue full");
                }, events);

        assertThatThrownBy(() -> saturated.submit(9L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.etl.queue.full");
        assertThat(guard.isRunning(9L)).isFalse();
    }

    @Test
    void executeRecordsASuccessfulRun() {
        EtlTask task = existing(7L, "SELECT id FROM src");
        when(taskRepository.findById(7L)).thenReturn(Optional.of(task));
        stubConnections(1L, 2L);
        when(runner.run(eq(task), any(), any(), any(), any(), any(), any())).thenReturn(EtlRunResult.success(3, 3));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        EtlRunResult result = service.execute(7L);

        assertThat(result.success()).isTrue();
        assertThat(task.getLastRunSuccess()).isTrue();
        assertThat(task.getLastRunResult()).contains("SUCCESS").contains("written=3");
        assertThat(task.getLastRunTime()).isNotNull();
    }

    /**
     * A run that skipped result columns against an existing target stays a success, but the
     * page must not hide the subset it wrote: the labels go into the same last-run summary the
     * list and detail pages show.
     */
    @Test
    void executeSurfacesTheSkippedColumnsInTheRunSummary() {
        EtlTask task = existing(7L, "SELECT id, name FROM src");
        when(taskRepository.findById(7L)).thenReturn(Optional.of(task));
        stubConnections(1L, 2L);
        when(runner.run(eq(task), any(), any(), any(), any(), any(), any()))
                .thenReturn(EtlRunResult.success(1, 1, List.of("name", "updated_at")));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        service.execute(7L);

        assertThat(task.getLastRunResult())
                .contains("SUCCESS")
                .contains("skipped=name,updated_at");
    }

    /**
     * The dashboard's ETL line is drawn from this history, not from the change log: a run writes
     * one row per execution with the rows it put into the target, so the chart can count the
     * runs and sum their volume without guessing which change-log rows were ETL.
     */
    @Test
    void executeKeepsOneHistoryRowForTheTrendChart() {
        EtlTask task = existing(7L, "SELECT id FROM src");
        when(taskRepository.findById(7L)).thenReturn(Optional.of(task));
        stubConnections(1L, 2L);
        when(runner.run(eq(task), any(), any(), any(), any(), any(), any())).thenReturn(EtlRunResult.success(9, 3));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        service.execute(7L);

        ArgumentCaptor<EtlRun> captor = ArgumentCaptor.forClass(EtlRun.class);
        verify(runRepository).save(captor.capture());
        EtlRun run = captor.getValue();
        assertThat(run.getEtlTaskId()).isEqualTo(7L);
        assertThat(run.getSuccess()).isTrue();
        assertThat(run.getAffectedRows()).isEqualTo(3);
        assertThat(run.getRowsRead()).isEqualTo(9L);
        assertThat(run.getStartedAt()).isNotNull();
        assertThat(run.getDurationMs()).isNotNull().isGreaterThanOrEqualTo(0L);
        assertThat(run.getTriggerType()).isEqualTo("MANUAL");
        assertThat(run.getOccurredAt()).isNotNull();
    }

    /** A failed run is activity too — the chart must show the attempt, not a quiet hour. */
    @Test
    void aFailedRunIsRecordedAsWell() {
        EtlTask task = existing(7L, "SELECT id FROM src");
        when(taskRepository.findById(7L)).thenReturn(Optional.of(task));
        stubConnections(1L, 2L);
        when(runner.run(eq(task), any(), any(), any(), any(), any(), any()))
                .thenReturn(EtlRunResult.failure(0, 0, EtlRunResult.Side.TARGET, "denied"));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        service.execute(7L);

        ArgumentCaptor<EtlRun> captor = ArgumentCaptor.forClass(EtlRun.class);
        verify(runRepository).save(captor.capture());
        assertThat(captor.getValue().getSuccess()).isFalse();
        assertThat(captor.getValue().getAffectedRows()).isZero();
    }

    @Test
    void executeRecordsAConfigurationFailureWithoutCallingTheRunner() {
        EtlTask task = existing(7L, "SELECT id FROM src");
        when(taskRepository.findById(7L)).thenReturn(Optional.of(task));
        when(databaseConfigService.findById(1L)).thenReturn(Optional.empty());
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        EtlRunResult result = service.execute(7L);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.PROGRAM);
        assertThat(task.getLastRunSuccess()).isFalse();
        verify(runner, never()).run(any(), any(), any(), any());
    }

    /**
     * A crash the copy loop does not catch (an unreadable task row, a dead driver while opening
     * connections) must still leave a failed last-run and one history row. Logging alone left the
     * task showing its previous successful run as if the trigger had never happened.
     */
    @Test
    void aCrashOutsideTheCopyLoopStillLeavesAFailedRun() {
        EtlTask task = existing(7L, "SELECT id FROM src");
        when(taskRepository.findById(7L)).thenReturn(Optional.of(task));
        stubConnections(1L, 2L);
        when(runner.run(eq(task), any(), any(), any(), any(), any(), any()))
                .thenThrow(new IllegalStateException("driver died"));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        assertThat(service.submit(7L)).isTrue();

        assertThat(task.getLastRunSuccess()).isFalse();
        assertThat(task.getLastRunResult()).contains("FAILED").contains("driver died");
        verify(runRepository).save(any(EtlRun.class));
        assertThat(guard.isRunning(7L)).isFalse();
    }

    // --- helpers ------------------------------------------------------------------------

    private void stubConnections(Long sourceId, Long targetId) {
        DatabaseConfig source = config(sourceId);
        DatabaseConfig target = config(targetId);
        when(databaseConfigService.findById(sourceId)).thenReturn(Optional.of(source));
        if (!sourceId.equals(targetId)) {
            when(databaseConfigService.findById(targetId)).thenReturn(Optional.of(target));
        }
    }

    @Test
    void switchingToKafkaDropsDatabaseOnlyFieldsInsteadOfRejectingThem() {
        when(databaseConfigService.findById(1L)).thenReturn(Optional.of(config(1L)));
        com.qqmu.jync.model.KafkaTarget target = new com.qqmu.jync.model.KafkaTarget();
        target.setId(2L);
        target.setName("events");
        com.qqmu.jync.service.kafka.KafkaTargetService kafkaTargets =
                mock(com.qqmu.jync.service.kafka.KafkaTargetService.class);
        when(kafkaTargets.find(2L)).thenReturn(Optional.of(target));
        org.springframework.test.util.ReflectionTestUtils.setField(
                service, "kafkaTargets", kafkaTargets);
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        EtlTask form = form(1L, 2L);
        form.setTargetKind(com.qqmu.jync.model.EtlTargetKind.KAFKA);
        form.setTargetTable("orders");
        form.setWriteMode(EtlWriteMode.UPSERT);
        form.setUpsertKeyColumns("id");
        form.setPreSql("DELETE FROM dst");
        form.setPostSql("ANALYZE dst");
        form.setResumeKeyColumn("id");
        form.setRangeCondition("dt >= '2026-01-01'");

        service.save(form, AccessGuard.system());

        ArgumentCaptor<EtlTask> saved = ArgumentCaptor.forClass(EtlTask.class);
        verify(taskRepository).save(saved.capture());
        assertThat(saved.getValue().getPreSql()).isNull();
        assertThat(saved.getValue().getPostSql()).isNull();
        assertThat(saved.getValue().getResumeKeyColumn()).isNull();
        assertThat(saved.getValue().getRangeCondition()).isNull();
    }

    private static DatabaseConfig config(Long id) {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(id);
        config.setType(DatabaseType.MYSQL);
        return config;
    }

    private static EtlTask form(Long sourceId, Long targetId) {
        EtlTask task = new EtlTask();
        task.setName("nightly orders");
        task.setSourceDbId(sourceId);
        task.setTargetDbId(targetId);
        task.setSourceSql("SELECT id, name FROM src");
        task.setTargetTable("dst");
        task.setWriteMode(EtlWriteMode.OVERWRITE);
        return task;
    }

    private static EtlTask existing(Long id, String sql) {
        EtlTask task = form(1L, 2L);
        task.setId(id);
        task.setSourceSql(sql);
        return task;
    }

    @Test
    void submitWritesTheQueuedProgressRowBeforeTheWorkerStarts() {
        EtlTask task = existing(7L, "SELECT id FROM src");
        when(taskRepository.findById(7L)).thenReturn(Optional.of(task));
        stubConnections(1L, 2L);
        when(runner.run(eq(task), any(), any(), any(), any(), any(), any()))
                .thenReturn(EtlRunResult.success(1, 1));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));
        EtlProgressStore progress = mock(EtlProgressStore.class);
        EtlTaskService queued = new EtlTaskService(taskRepository, runRepository, progress,
                new EtlRunControl(0), databaseConfigService, runner, checkpointStore,
                dataSourceManager, guard, Runnable::run, events);

        assertThat(queued.submit(7L)).isTrue();

        // The shared row exists before the worker can start, so another node can cancel it.
        verify(progress).queueTask(eq(7L), isNull(), eq(EtlRunTrigger.MANUAL), any(), any());
    }
}
