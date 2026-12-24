package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.test.util.ReflectionTestUtils;

import com.qqmu.jync.config.SyncProperties;

import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlRunTrigger;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.converter.SqlDialectFactory;
import com.qqmu.jync.service.metadata.ConnectionCatalogService;

/**
 * Running a batch means running its members one after another on a single connection pair. A
 * member that is busy or fails must not stop the tables behind it, and the batch always leaves a
 * summary that says what happened.
 */
class EtlBatchRunTest {

    private final EtlBatchRepository batchRepository = mock(EtlBatchRepository.class);
    private final EtlBatchRunRepository batchRunRepository = mock(EtlBatchRunRepository.class);
    private final EtlTaskRepository taskRepository = mock(EtlTaskRepository.class);
    private final DatabaseConfigService databaseConfigService = mock(DatabaseConfigService.class);
    private final EtlTaskService taskService = mock(EtlTaskService.class);
    private final EtlCheckpointStore checkpointStore = mock(EtlCheckpointStore.class);
    private final DataSourceManager dataSourceManager = mock(DataSourceManager.class);
    private final EtlExecutionGuard guard = new EtlExecutionGuard();
    private final ConnectionCatalogService catalogService = mock(ConnectionCatalogService.class);
    private final SqlDialectFactory dialectFactory = mock(SqlDialectFactory.class);
    private final Executor executor = mock(Executor.class);
    private final ApplicationEventPublisher events = mock(ApplicationEventPublisher.class);

    private EtlBatchService service;
    private EtlRunControl runControl;

    @BeforeEach
    void setUp() {
        runControl = new EtlRunControl(0);
        service = new EtlBatchService(batchRepository, batchRunRepository, mock(EtlProgressStore.class), runControl, taskRepository, databaseConfigService,
                taskService, checkpointStore, dataSourceManager, guard, catalogService,
                dialectFactory, executor, events);
    }

    @Test
    void runsMembersInIdOrderSharingOneConnectionProvider() {
        stubBatchAndMembers(List.of(member(1L), member(2L), member(3L)));
        when(taskService.executeWithin(anyLong(), any(), any(), any())).thenReturn(EtlRunResult.success(1, 1));

        service.execute(5L);

        ArgumentCaptor<Long> ids = ArgumentCaptor.forClass(Long.class);
        ArgumentCaptor<EtlConnectionProvider> providers =
                ArgumentCaptor.forClass(EtlConnectionProvider.class);
        verify(taskService, times(3)).executeWithin(ids.capture(), providers.capture(), any(), any());
        assertThat(ids.getAllValues()).containsExactly(1L, 2L, 3L);
        EtlConnectionProvider first = providers.getAllValues().get(0);
        assertThat(providers.getAllValues()).allMatch(provider -> provider == first);
    }

    @Test
    void optedInBatchParallelismRunsMembersConcurrently() throws Exception {
        SyncProperties properties = new SyncProperties();
        properties.getEtl().setBatchParallelism(2);
        ReflectionTestUtils.setField(service, "properties", properties);
        stubBatchAndMembers(List.of(member(1L), member(2L)));
        CountDownLatch bothStarted = new CountDownLatch(2);
        when(taskService.executeWithin(anyLong(), any(), any(), any())).thenAnswer(inv -> {
            bothStarted.countDown();
            return bothStarted.await(5, TimeUnit.SECONDS)
                    ? EtlRunResult.success(1, 1) : EtlRunResult.success(1, 1);
        });

        EtlBatchParallelStats.clear();
        try {
            service.execute(5L);

            verify(taskService, times(2)).executeWithin(anyLong(), any(), any(), any());
            ArgumentCaptor<EtlBatch> saved = ArgumentCaptor.forClass(EtlBatch.class);
            verify(batchRepository).save(saved.capture());
            assertThat(saved.getValue().getLastRunSuccess()).isTrue();
            assertThat(saved.getValue().getLastRunResult())
                    .isEqualTo("SUCCESS members=2 read=2 written=2");
            ArgumentCaptor<EtlBatchRun> history = ArgumentCaptor.forClass(EtlBatchRun.class);
            verify(batchRunRepository).save(history.capture());
            assertThat(history.getValue().getParallelism()).isEqualTo(2);
            EtlBatchParallelStats.Totals totals = EtlBatchParallelStats.totals();
            assertThat(totals.runs()).isEqualTo(1L);
            assertThat(totals.members()).isEqualTo(2L);
            EtlBatchParallelStats.Totals perBatch = EtlBatchParallelStats.snapshot(5L);
            assertThat(perBatch.runs()).isEqualTo(1L);
            assertThat(perBatch.members()).isEqualTo(2L);
            assertThat(EtlBatchParallelStats.parallelismRunCounts())
                    .containsEntry(2, 1L);
        } finally {
            EtlBatchParallelStats.clear();
        }
    }

    @Test
    void batchParallelismOverrideWinsOverTheGlobalDefault() {
        SyncProperties properties = new SyncProperties();
        properties.getEtl().setBatchParallelism(1);
        ReflectionTestUtils.setField(service, "properties", properties);
        EtlBatch concurrent = batch(5L);
        concurrent.setParallelism(2);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(concurrent));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L))
                .thenReturn(List.of(member(1L), member(2L)));
        java.util.concurrent.CountDownLatch bothStarted = new java.util.concurrent.CountDownLatch(2);
        when(taskService.executeWithin(anyLong(), any(), any(), any())).thenAnswer(inv -> {
            bothStarted.countDown();
            return bothStarted.await(5, TimeUnit.SECONDS)
                    ? EtlRunResult.success(1, 1) : EtlRunResult.success(1, 1);
        });

        service.execute(5L);

        verify(taskService, times(2)).executeWithin(anyLong(), any(), any(), any());
        ArgumentCaptor<EtlBatchRun> history = ArgumentCaptor.forClass(EtlBatchRun.class);
        verify(batchRunRepository).save(history.capture());
        assertThat(history.getValue().getParallelism()).isEqualTo(2);
    }

    @Test
    void parallelOneMemberFailureIsIsolatedAndCounted() {
        SyncProperties properties = new SyncProperties();
        properties.getEtl().setBatchParallelism(2);
        ReflectionTestUtils.setField(service, "properties", properties);
        stubBatchAndMembers(List.of(member(1L), member(2L), member(3L)));
        when(taskService.executeWithin(eq(1L), any(), any(), any()))
                .thenThrow(new IllegalStateException("boom"));
        when(taskService.executeWithin(eq(2L), any(), any(), any()))
                .thenReturn(EtlRunResult.success(2, 2));
        when(taskService.executeWithin(eq(3L), any(), any(), any()))
                .thenReturn(EtlRunResult.success(3, 3));

        service.execute(5L);

        verify(taskService).recordFailure(eq(1L), eq("boom"), any(), any());
        verify(taskService).executeWithin(eq(2L), any(), any(), any());
        verify(taskService).executeWithin(eq(3L), any(), any(), any());
        ArgumentCaptor<EtlBatch> saved = ArgumentCaptor.forClass(EtlBatch.class);
        verify(batchRepository).save(saved.capture());
        assertThat(saved.getValue().getLastRunResult())
                .contains("PARTIAL").contains("failed=1").contains("read=5");
    }

    @Test
    void parallelBatchCancelStopsQueuedMembers() throws Exception {
        SyncProperties properties = new SyncProperties();
        properties.getEtl().setBatchParallelism(2);
        ReflectionTestUtils.setField(service, "properties", properties);
        stubBatchAndMembers(List.of(member(1L), member(2L), member(3L)));
        CountDownLatch started = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        when(taskService.executeWithin(anyLong(), any(), any(), any())).thenAnswer(inv -> {
            long id = inv.getArgument(0);
            if (id <= 2L) {
                started.countDown();
                release.await(5, TimeUnit.SECONDS);
            }
            return EtlRunResult.success(1, 1);
        });
        Thread runner = new Thread(() -> service.execute(5L));
        runner.start();
        try {
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(service.cancel(5L)).isTrue();
        } finally {
            release.countDown();
            runner.join(5_000L);
        }
        assertThat(runner.isAlive()).isFalse();
        verify(taskService, times(2)).executeWithin(anyLong(), any(), any(), any());
        verify(taskService, never()).executeWithin(eq(3L), any(), any(), any());
    }

    @Test
    void oneMemberFailureDoesNotStopTheRest() {
        stubBatchAndMembers(List.of(member(1L), member(2L), member(3L)));
        when(taskService.executeWithin(eq(1L), any(), any(), any())).thenThrow(new IllegalStateException("boom"));
        when(taskService.executeWithin(eq(2L), any(), any(), any())).thenReturn(EtlRunResult.success(2, 2));
        when(taskService.executeWithin(eq(3L), any(), any(), any())).thenReturn(EtlRunResult.success(3, 3));

        service.execute(5L);

        verify(taskService).recordFailure(eq(1L), eq("boom"), any(), any());
        verify(taskService).executeWithin(eq(2L), any(), any(), any());
        verify(taskService).executeWithin(eq(3L), any(), any(), any());
    }

    @Test
    void aBusyMemberIsSkippedAndCounted() {
        stubBatchAndMembers(List.of(member(1L), member(2L), member(3L)));
        when(taskService.executeWithin(anyLong(), any(), any(), any())).thenReturn(EtlRunResult.success(1, 1));
        guard.tryAcquire(2L);

        service.execute(5L);

        verify(taskService, never()).executeWithin(eq(2L), any(), any(), any());
        ArgumentCaptor<EtlBatch> saved = ArgumentCaptor.forClass(EtlBatch.class);
        verify(batchRepository).save(saved.capture());
        assertThat(saved.getValue().getLastRunSuccess()).isFalse();
        assertThat(saved.getValue().getLastRunResult()).contains("skipped=1");
    }

    @Test
    void aCleanRunWritesASuccessSummary() {
        stubBatchAndMembers(List.of(member(1L), member(2L)));
        when(taskService.executeWithin(anyLong(), any(), any(), any())).thenReturn(EtlRunResult.success(4, 3));

        service.execute(5L);

        ArgumentCaptor<EtlBatch> saved = ArgumentCaptor.forClass(EtlBatch.class);
        verify(batchRepository).save(saved.capture());
        EtlBatch batch = saved.getValue();
        assertThat(batch.getLastRunSuccess()).isTrue();
        assertThat(batch.getLastRunTime()).isNotNull();
        assertThat(batch.getLastRunResult()).isEqualTo("SUCCESS members=2 read=8 written=6");

        ArgumentCaptor<EtlBatchRun> history = ArgumentCaptor.forClass(EtlBatchRun.class);
        verify(batchRunRepository).save(history.capture());
        EtlBatchRun run = history.getValue();
        assertThat(run.getBatchId()).isEqualTo(5L);
        assertThat(run.getTriggerType()).isEqualTo("MANUAL");
        assertThat(run.getMembers()).isEqualTo(2);
        assertThat(run.getRowsRead()).isEqualTo(8L);
        assertThat(run.getRowsWritten()).isEqualTo(6L);
        assertThat(run.getSuccess()).isTrue();
    }

    /**
     * Canceling one member stops the serial batch, but the batch itself was not canceled
     * through its own handle. It must still be recorded as CANCELED, never SUCCESS with the
     * unrun members silently missing.
     */
    @Test
    void aMemberCanceledInSerialModeMarksTheBatchCanceled() {
        stubBatchAndMembers(List.of(member(1L), member(2L), member(3L)));
        when(taskService.executeWithin(eq(1L), any(), any(), any()))
                .thenReturn(EtlRunResult.canceled(2, 1, "error.etl.cancelled"));

        service.execute(5L);

        verify(taskService, never()).executeWithin(eq(2L), any(), any(), any());
        ArgumentCaptor<EtlBatch> saved = ArgumentCaptor.forClass(EtlBatch.class);
        verify(batchRepository).save(saved.capture());
        assertThat(saved.getValue().getLastRunSuccess()).isFalse();
        assertThat(saved.getValue().getLastRunResult()).startsWith("CANCELED")
                .contains("error.etl.cancelled");
    }

    @Test
    void aScheduledBatchRecordsTheScheduleTrigger() {
        stubBatchAndMembers(List.of(member(1L)));
        when(taskService.executeWithin(anyLong(), any(), any(), any()))
                .thenReturn(EtlRunResult.success(1, 1));

        service.execute(5L, EtlRunTrigger.SCHEDULE);

        ArgumentCaptor<EtlBatchRun> history = ArgumentCaptor.forClass(EtlBatchRun.class);
        verify(batchRunRepository).save(history.capture());
        assertThat(history.getValue().getTriggerType()).isEqualTo("SCHEDULE");
    }

    /**
     * Same reason as a single task: the batch row is loaded before the members run, and a
     * settings edit while they are running bumps its version. The summary must be written to
     * the current row, or the successful run is reported as FAILED by recordCrash.
     */
    @Test
    void theSummaryIsWrittenToTheBatchAsItStandsAfterTheRun() {
        EtlBatch loadedAtStart = batch(5L);
        EtlBatch editedDuringTheRun = batch(5L);
        editedDuringTheRun.setName("renamed while running");
        when(batchRepository.findById(5L))
                .thenReturn(Optional.of(loadedAtStart), Optional.of(editedDuringTheRun));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of());
        when(batchRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        service.execute(5L);

        verify(batchRepository).save(same(editedDuringTheRun));
        assertThat(editedDuringTheRun.getLastRunSuccess()).isTrue();
        assertThat(loadedAtStart.getLastRunSuccess()).isNull();
    }

    @Test
    void aRunWithFailuresWritesAPartialSummary() {
        stubBatchAndMembers(List.of(member(1L), member(2L), member(3L)));
        when(taskService.executeWithin(eq(1L), any(), any(), any())).thenReturn(EtlRunResult.success(5, 4));
        when(taskService.executeWithin(eq(2L), any(), any(), any())).thenThrow(new IllegalStateException("boom"));
        guard.tryAcquire(3L);

        service.execute(5L);

        ArgumentCaptor<EtlBatch> saved = ArgumentCaptor.forClass(EtlBatch.class);
        verify(batchRepository).save(saved.capture());
        EtlBatch batch = saved.getValue();
        assertThat(batch.getLastRunSuccess()).isFalse();
        assertThat(batch.getLastRunResult())
                .isEqualTo("PARTIAL members=3 ok=1 failed=1 skipped=1 read=5 written=4");
    }

    @Test
    void aRunWhereEveryMemberFailsIsFailedNotPartial() {
        stubBatchAndMembers(List.of(member(1L), member(2L)));
        when(taskService.executeWithin(eq(1L), any(), any(), any()))
                .thenThrow(new IllegalStateException("boom"));
        when(taskService.executeWithin(eq(2L), any(), any(), any()))
                .thenThrow(new IllegalStateException("boom"));

        service.execute(5L);

        ArgumentCaptor<EtlBatch> saved = ArgumentCaptor.forClass(EtlBatch.class);
        verify(batchRepository).save(saved.capture());
        assertThat(saved.getValue().getLastRunSuccess()).isFalse();
        assertThat(saved.getValue().getLastRunResult())
                .isEqualTo("FAILED members=2 ok=0 failed=2 skipped=0 read=0 written=0");

        ArgumentCaptor<EtlBatchRun> history = ArgumentCaptor.forClass(EtlBatchRun.class);
        verify(batchRunRepository).save(history.capture());
        assertThat(history.getValue().isAllFailed()).isTrue();
    }

    /**
     * A deleted batch (a stale tab pressing Run) must not be described as "no tables yet";
     * the operator needs to know the batch itself is gone.
     */
    @Test
    void submitOfAMissingBatchReportsNotFound() {
        when(batchRepository.existsById(99L)).thenReturn(false);

        assertThatThrownBy(() -> service.submit(99L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.batch.not.found");
        verifyNoInteractions(executor);
        assertThat(service.isRunning(99L)).isFalse();
    }

    @Test
    void submitRefusesAnEmptyBatchBeforeQueueing() {
        when(batchRepository.existsById(5L)).thenReturn(true);
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of());

        assertThatThrownBy(() -> service.submit(5L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.etl.batch.empty");
        verifyNoInteractions(executor);
        assertThat(service.isRunning(5L)).isFalse();
    }

    @Test
    void submitRefusesWhenTheBatchGuardIsHeld() {
        when(batchRepository.existsById(5L)).thenReturn(true);
        guard.tryAcquire("batch:5");

        assertThat(service.submit(5L)).isFalse();
        verifyNoInteractions(executor);
    }

    @Test
    void queueFullReleasesTheBatchGuard() {
        when(batchRepository.existsById(5L)).thenReturn(true);
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(List.of(member(1L)));
        doThrow(new RejectedExecutionException()).when(executor).execute(any());

        assertThatThrownBy(() -> service.submit(5L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.etl.queue.full");
        assertThat(service.isRunning(5L)).isFalse();
    }

    @Test
    void submitRunsTheBatchAndReleasesTheGuard() {
        doAnswer(invocation -> {
            ((Runnable) invocation.getArgument(0)).run();
            return null;
        }).when(executor).execute(any());
        stubBatchAndMembers(List.of(member(1L)));
        when(taskService.executeWithin(anyLong(), any(), any(), any())).thenReturn(EtlRunResult.success(1, 1));

        assertThat(service.submit(5L)).isTrue();

        verify(taskService).executeWithin(eq(1L), any(), any(), any());
        assertThat(service.isRunning(5L)).isFalse();
    }

    /**
     * A batch-level failure before the member loop (an unreadable member list, a dead pool) must
     * leave a failed summary. Logging only left the batch page showing the previous run's result
     * as if this trigger never happened.
     */
    /**
     * A batch queued behind two busy workers must be cancelable before the worker starts. The
     * run is recorded as canceled and no member is touched.
     */
    @Test
    void aBatchCanceledWhileQueuedLeavesACanceledSummaryAndRunsNoMember() {
        stubBatchAndMembers(List.of(member(1L), member(2L)));
        EtlRunControl.Handle queued = runControl.registerBatch(5L);
        assertThat(service.cancel(5L)).isTrue();

        service.execute(5L, EtlRunTrigger.MANUAL, queued);

        verifyNoInteractions(taskService);
        ArgumentCaptor<EtlBatchRun> saved = ArgumentCaptor.forClass(EtlBatchRun.class);
        verify(batchRunRepository).save(saved.capture());
        assertThat(saved.getValue().getCanceled()).isTrue();
        assertThat(saved.getValue().getOkCount()).isZero();
        assertThat(saved.getValue().getFailedCount()).isZero();
    }

    @Test
    void aCrashOutsideTheMemberLoopLeavesAFailedSummary() {
        doAnswer(invocation -> {
            ((Runnable) invocation.getArgument(0)).run();
            return null;
        }).when(executor).execute(any());
        stubBatchAndMembers(List.of(member(1L)));
        when(batchRepository.existsById(5L)).thenReturn(true);
        // First call is submit's "is there anything to run" check; the second is execute()'s.
        when(taskRepository.findByBatchIdOrderByIdAsc(5L))
                .thenReturn(List.of(member(1L)))
                .thenThrow(new IllegalStateException("metadata unavailable"));

        assertThat(service.submit(5L)).isTrue();

        ArgumentCaptor<EtlBatch> saved = ArgumentCaptor.forClass(EtlBatch.class);
        verify(batchRepository).save(saved.capture());
        assertThat(saved.getValue().getLastRunSuccess()).isFalse();
        assertThat(saved.getValue().getLastRunResult())
                .startsWith("FAILED").contains("metadata unavailable");
        assertThat(saved.getValue().getLastRunTime()).isNotNull();
        ArgumentCaptor<EtlBatchRun> history = ArgumentCaptor.forClass(EtlBatchRun.class);
        verify(batchRunRepository).save(history.capture());
        assertThat(history.getValue().getSuccess()).isFalse();
        assertThat(history.getValue().getTriggerType()).isEqualTo("MANUAL");
        assertThat(service.isRunning(5L)).isFalse();
    }

    @Test
    void parallelFailureShrinksActiveWorkersUntilTheOtherMemberFinishes() throws Exception {
        SyncProperties properties = new SyncProperties();
        properties.getEtl().setBatchParallelism(2);
        ReflectionTestUtils.setField(service, "properties", properties);
        stubBatchAndMembers(List.of(member(1L), member(2L), member(3L)));
        CountDownLatch member2Started = new CountDownLatch(1);
        CountDownLatch releaseMember2 = new CountDownLatch(1);
        CountDownLatch member3Started = new CountDownLatch(1);
        when(taskService.executeWithin(eq(1L), any(), any(), any()))
                .thenThrow(new IllegalStateException("boom"));
        when(taskService.executeWithin(eq(2L), any(), any(), any())).thenAnswer(inv -> {
            member2Started.countDown();
            releaseMember2.await(5, TimeUnit.SECONDS);
            return EtlRunResult.success(1, 1);
        });
        when(taskService.executeWithin(eq(3L), any(), any(), any())).thenAnswer(inv -> {
            member3Started.countDown();
            return EtlRunResult.success(1, 1);
        });
        Thread runner = new Thread(() -> service.execute(5L));
        runner.start();
        try {
            assertThat(member2Started.await(5, TimeUnit.SECONDS)).isTrue();
            // Member 1 failed and halved the gate to 1; member 3 must wait behind member 2.
            assertThat(member3Started.await(300, TimeUnit.MILLISECONDS)).isFalse();
        } finally {
            releaseMember2.countDown();
            runner.join(5_000L);
        }
        assertThat(runner.isAlive()).isFalse();
        assertThat(member3Started.await(2, TimeUnit.SECONDS)).isTrue();
        verify(taskService).recordFailure(eq(1L), eq("boom"), any(), any());
    }

    @Test
    void parallelTimedOutMemberIsIsolatedAndCountedAsFailure() {
        SyncProperties properties = new SyncProperties();
        properties.getEtl().setBatchParallelism(2);
        ReflectionTestUtils.setField(service, "properties", properties);
        stubBatchAndMembers(List.of(member(1L), member(2L)));
        when(taskService.executeWithin(eq(1L), any(), any(), any()))
                .thenReturn(EtlRunResult.failure(3, 2, EtlRunResult.Side.TARGET,
                        "timeout after 30s"));
        when(taskService.executeWithin(eq(2L), any(), any(), any()))
                .thenReturn(EtlRunResult.success(4, 4));

        service.execute(5L);

        ArgumentCaptor<EtlBatchRun> history = ArgumentCaptor.forClass(EtlBatchRun.class);
        verify(batchRunRepository).save(history.capture());
        assertThat(history.getValue().getFailedCount()).isEqualTo(1);
        assertThat(history.getValue().getOkCount()).isEqualTo(1);
        assertThat(history.getValue().getRowsRead()).isEqualTo(7L);
        assertThat(history.getValue().getRowsWritten()).isEqualTo(6L);
    }

    @Test
    void aParallelWorkerCrashIsRecordedAsAFailedMemberNotASuccess() {
        SyncProperties properties = new SyncProperties();
        properties.getEtl().setBatchParallelism(2);
        ReflectionTestUtils.setField(service, "properties", properties);
        stubBatchAndMembers(List.of(member(1L), member(2L)));
        when(taskService.executeWithin(eq(1L), any(), any(), any()))
                .thenThrow(new AssertionError("boom"));
        when(taskService.executeWithin(eq(2L), any(), any(), any()))
                .thenReturn(EtlRunResult.success(1, 1));

        service.execute(5L);

        ArgumentCaptor<EtlBatchRun> history = ArgumentCaptor.forClass(EtlBatchRun.class);
        verify(batchRunRepository).save(history.capture());
        EtlBatchRun saved = history.getValue();
        assertThat(saved.getSuccess()).isFalse();
        assertThat(saved.getFailedCount()).isEqualTo(1);
        assertThat(saved.getOkCount()).isEqualTo(1);
    }

    @Test
    void retryFailedMembersRunsOnlyFailedOrSkippedMembersAndLinksTheSourceRun() throws Exception {
        EtlBatch batch = stubSubmitBatch(List.of(member(1L), member(2L), member(3L)));
        EtlBatchRun source = new EtlBatchRun();
        source.setRunId("run-1");
        source.setBatchId(5L);
        when(batchRunRepository.findById("run-1")).thenReturn(Optional.of(source));
        when(taskService.runsForBatchRun("run-1")).thenReturn(List.of(
                run(1L, true, false, false),
                run(2L, false, false, false),
                run(3L, false, false, true)));
        when(taskService.executeWithin(anyLong(), any(), any(), any()))
                .thenReturn(EtlRunResult.success(1, 1));

        assertThat(service.submitRetryFailed(5L, "run-1")).isTrue();

        ArgumentCaptor<Runnable> queued = ArgumentCaptor.forClass(Runnable.class);
        verify(executor).execute(queued.capture());
        queued.getValue().run();
        verify(taskService, never()).executeWithin(eq(1L), any(), any(), any());
        verify(taskService).executeWithin(eq(2L), any(), any(), any());
        verify(taskService).executeWithin(eq(3L), any(), any(), any());
        ArgumentCaptor<EtlBatchRun> history = ArgumentCaptor.forClass(EtlBatchRun.class);
        verify(batchRunRepository).save(history.capture());
        EtlBatchRun saved = history.getValue();
        assertThat(saved.getTriggerType()).isEqualTo("RETRY");
        assertThat(saved.getRetryOfRunId()).isEqualTo("run-1");
        assertThat(saved.getMembers()).isEqualTo(2);
        assertThat(saved.getOkCount()).isEqualTo(2);
        assertThat(batch).isNotNull();
    }

    @Test
    void retryOfACanceledRunIncludesQueuedMembersThatHaveNoRunRow() throws Exception {
        stubSubmitBatch(List.of(member(1L), member(2L), member(3L)));
        EtlBatchRun source = new EtlBatchRun();
        source.setRunId("run-canceled");
        source.setBatchId(5L);
        source.setCanceled(true);
        source.setSuccess(false);
        when(batchRunRepository.findById("run-canceled")).thenReturn(Optional.of(source));
        when(taskService.runsForBatchRun("run-canceled")).thenReturn(List.of(
                run(1L, true, false, false),
                run(2L, false, true, false)));
        when(taskService.executeWithin(anyLong(), any(), any(), any()))
                .thenReturn(EtlRunResult.success(1, 1));

        assertThat(service.submitRetryFailed(5L, "run-canceled")).isTrue();

        ArgumentCaptor<Runnable> queued = ArgumentCaptor.forClass(Runnable.class);
        verify(executor).execute(queued.capture());
        queued.getValue().run();
        verify(taskService, never()).executeWithin(eq(1L), any(), any(), any());
        verify(taskService).executeWithin(eq(2L), any(), any(), any());
        verify(taskService).executeWithin(eq(3L), any(), any(), any());
        ArgumentCaptor<EtlBatchRun> history = ArgumentCaptor.forClass(EtlBatchRun.class);
        verify(batchRunRepository).save(history.capture());
        assertThat(history.getValue().getMembers()).isEqualTo(2);
        assertThat(history.getValue().getOkCount()).isEqualTo(2);
    }

    @Test
    void retryOfAFailedRunIncludesQueuedMembersThatHaveNoRunRow() throws Exception {
        stubSubmitBatch(List.of(member(1L), member(2L), member(3L)));
        EtlBatchRun source = new EtlBatchRun();
        source.setRunId("run-failed");
        source.setBatchId(5L);
        source.setSuccess(false);
        when(batchRunRepository.findById("run-failed")).thenReturn(Optional.of(source));
        when(taskService.runsForBatchRun("run-failed")).thenReturn(List.of(
                run(1L, true, false, false),
                run(2L, false, false, false)));
        when(taskService.executeWithin(anyLong(), any(), any(), any()))
                .thenReturn(EtlRunResult.success(1, 1));

        assertThat(service.retryableMemberCount(5L, source)).isEqualTo(2);
        assertThat(service.submitRetryFailed(5L, "run-failed")).isTrue();

        ArgumentCaptor<Runnable> queued = ArgumentCaptor.forClass(Runnable.class);
        verify(executor).execute(queued.capture());
        queued.getValue().run();
        verify(taskService, never()).executeWithin(eq(1L), any(), any(), any());
        verify(taskService).executeWithin(eq(2L), any(), any(), any());
        verify(taskService).executeWithin(eq(3L), any(), any(), any());
        ArgumentCaptor<EtlBatchRun> history = ArgumentCaptor.forClass(EtlBatchRun.class);
        verify(batchRunRepository).save(history.capture());
        assertThat(history.getValue().getMembers()).isEqualTo(2);
        assertThat(history.getValue().getOkCount()).isEqualTo(2);
    }

    @Test
    void retryableMemberCountMatchesTheCanceledRetrySelection() {
        stubSubmitBatch(List.of(member(1L), member(2L), member(3L)));
        EtlBatchRun source = new EtlBatchRun();
        source.setRunId("run-canceled");
        source.setBatchId(5L);
        source.setCanceled(true);
        when(taskService.runsForBatchRun("run-canceled"))
                .thenReturn(List.of(run(1L, true, false, false),
                        run(2L, false, true, false)));

        assertThat(service.retryableMemberCount(5L, source)).isEqualTo(2);
        assertThat(service.retryableMemberCount(9L, source)).isZero();
    }

    @Test
    void aBusyMemberSkippedInTheBatchIsRecordedAgainstTheBatchRun() {
        stubBatchAndMembers(List.of(member(1L), member(2L)));
        when(taskService.executeWithin(eq(1L), any(), any(), any()))
                .thenReturn(EtlRunResult.success(1, 1));
        guard.tryAcquire(2L);

        service.execute(5L);

        verify(taskService).recordBatchSkipped(eq(2L), eq("already running"),
                any(), any());
    }

    @Test
    void retryFailedMembersRefusesARunWithNothingToRetryOrAnotherBatchRun() {
        stubSubmitBatch(List.of(member(1L)));
        EtlBatchRun source = new EtlBatchRun();
        source.setRunId("run-ok");
        source.setBatchId(5L);
        when(batchRunRepository.findById("run-ok")).thenReturn(Optional.of(source));
        when(taskService.runsForBatchRun("run-ok"))
                .thenReturn(List.of(run(1L, true, false, false)));

        assertThatThrownBy(() -> service.submitRetryFailed(5L, "run-ok"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.etl.batch.retry.none");
        when(batchRunRepository.findById("other")).thenReturn(Optional.empty());
        assertThatThrownBy(() -> service.submitRetryFailed(5L, "other"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.batch.run.notFound");
        verify(executor, never()).execute(any());
    }

    private EtlBatch stubSubmitBatch(List<EtlTask> members) {
        EtlBatch batch = batch(5L);
        when(batchRepository.existsById(5L)).thenReturn(true);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(members);
        when(taskRepository.findIdsByBatchId(5L)).thenReturn(
                members.stream().map(EtlTask::getId).toList());
        return batch;
    }

    private static EtlRun run(long taskId, boolean success, boolean canceled, boolean skipped) {
        EtlRun run = new EtlRun();
        run.setEtlTaskId(taskId);
        run.setSuccess(success);
        run.setCanceled(canceled);
        run.setSkipped(skipped);
        return run;
    }

    private void stubBatchAndMembers(List<EtlTask> members) {
        when(batchRepository.existsById(5L)).thenReturn(true);
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch(5L)));
        when(taskRepository.findByBatchIdOrderByIdAsc(5L)).thenReturn(members);
        when(batchRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));
    }

    private static EtlBatch batch(Long id) {
        EtlBatch batch = new EtlBatch();
        batch.setId(id);
        batch.setName("nightly");
        batch.setSourceDbId(1L);
        batch.setTargetDbId(2L);
        return batch;
    }

    private static EtlTask member(Long id) {
        EtlTask task = new EtlTask();
        task.setId(id);
        task.setBatchId(5L);
        task.setName("t" + id);
        task.setSourceSql("select * from t" + id);
        task.setTargetTable("t" + id);
        return task;
    }
    @Test
    void aSuccessfulRunPublishesOneBatchCompletionEventWithSummary() {
        stubBatchAndMembers(List.of(member(1L), member(2L)));
        when(taskService.executeWithin(anyLong(), any(), any(), any()))
                .thenReturn(EtlRunResult.success(3, 2), EtlRunResult.success(4, 3));

        service.execute(5L);

        ArgumentCaptor<Object> published = ArgumentCaptor.forClass(Object.class);
        verify(events).publishEvent(published.capture());
        assertThat(published.getValue())
                .isInstanceOf(com.qqmu.jync.service.openapi.OpenApiEvent.class);
        com.qqmu.jync.service.openapi.OpenApiEvent event =
                (com.qqmu.jync.service.openapi.OpenApiEvent) published.getValue();
        assertThat(event.type())
                .isEqualTo(com.qqmu.jync.service.openapi.OpenApiEvent.ETL_BATCH_RUN_FINISHED);
        assertThat(event.entityType()).isEqualTo("etl-batch");
        assertThat(event.entityId()).isEqualTo(5L);
        assertThat(event.success()).isTrue();
        assertThat(event.data())
                .containsEntry("members", 2)
                .containsEntry("ok", 2)
                .containsEntry("failed", 0)
                .containsEntry("skipped", 0)
                .containsEntry("rowsRead", 7L)
                .containsEntry("rowsWritten", 5L)
                .containsEntry("trigger", "MANUAL");
        assertThat(event.data().get("batchRunId")).isNotNull();
    }

}
