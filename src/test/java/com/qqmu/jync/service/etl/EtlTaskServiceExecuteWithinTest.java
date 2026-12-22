package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.ApplicationEventPublisher;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlRunTrigger;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.connection.DataSourceManager;

/**
 * The batch runner needs a task execution entry point that does not open its own connection
 * pool. {@code executeWithin} is that seam: the caller owns the connections, and the run is
 * still recorded exactly like a standalone run.
 */
@ExtendWith(MockitoExtension.class)
class EtlTaskServiceExecuteWithinTest {

    @Mock private EtlTaskRepository taskRepository;
    @Mock private EtlRunRepository runRepository;
    @Mock private DatabaseConfigService databaseConfigService;
    @Mock private EtlRunner runner;
    @Mock private EtlCheckpointStore checkpointStore;
    @Mock private DataSourceManager dataSourceManager;
    @Mock private ApplicationEventPublisher events;

    private EtlTaskService service;
    private EtlRunControl runControl;
    private EtlProgressStore progressStore;

    @BeforeEach
    void setUp() {
        runControl = new EtlRunControl(0);
        progressStore = mock(EtlProgressStore.class);
        service = new EtlTaskService(taskRepository, runRepository, progressStore,
                runControl, databaseConfigService, runner,
                checkpointStore, dataSourceManager, new EtlExecutionGuard(), Runnable::run, events);
    }

    @Test
    void executeWithinRunsOnTheProvidedConnectionsAndRecordsTheRun() {
        EtlTask task = task(7L);
        when(taskRepository.findById(7L)).thenReturn(Optional.of(task));
        stubConnections();
        EtlConnectionProvider connections = mock(EtlConnectionProvider.class);
        when(runner.run(eq(task), any(), any(), same(connections), any(), any(), any()))
                .thenReturn(EtlRunResult.success(2, 2));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        EtlRunResult result = service.executeWithin(7L, connections);

        assertThat(result.success()).isTrue();
        assertThat(task.getLastRunSuccess()).isTrue();
        assertThat(task.getLastRunResult()).contains("SUCCESS").contains("written=2");
        verify(runRepository).save(any());
    }

    /**
     * A run can take minutes. Editing the task meanwhile used to conflict at the final
     * {@code save} (the entity was loaded before the run and never re-read), so a run that
     * copied every row was recorded as a crash instead of a success. Recording must apply the
     * outcome to the row as it stands now, not to the snapshot from before the copy.
     */
    @Test
    void theOutcomeIsRecordedOnTheTaskAsItStandsAfterTheRun() {
        EtlTask loadedAtStart = task(7L);
        EtlTask editedDuringTheRun = task(7L);
        editedDuringTheRun.setName("renamed while running");
        when(taskRepository.findById(7L))
                .thenReturn(Optional.of(loadedAtStart), Optional.of(editedDuringTheRun));
        stubConnections();
        EtlConnectionProvider connections = mock(EtlConnectionProvider.class);
        when(runner.run(eq(loadedAtStart), any(), any(), same(connections), any(), any(), any()))
                .thenReturn(EtlRunResult.success(2, 2));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        service.executeWithin(7L, connections);

        verify(taskRepository).save(same(editedDuringTheRun));
        assertThat(editedDuringTheRun.getLastRunSuccess()).isTrue();
        assertThat(loadedAtStart.getLastRunSuccess()).isNull();
    }

    /**
     * {@code ${runIndex}} must advance once per completed run so the next run reads a window
     * one step further on; a failure must not consume a number, or a retry would skip data.
     */
    @Test
    void aSuccessfulRunAdvancesTheRunIndex() {
        EtlTask task = task(7L);
        task.setRunIndex(4);
        when(taskRepository.findById(7L)).thenReturn(Optional.of(task));
        stubConnections();
        EtlConnectionProvider connections = mock(EtlConnectionProvider.class);
        when(runner.run(eq(task), any(), any(), same(connections), any(), any(), any()))
                .thenReturn(EtlRunResult.success(2, 2));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        service.executeWithin(7L, connections);

        assertThat(task.getRunIndex()).isEqualTo(5);
    }

    @Test
    void aFailedRunKeepsTheRunIndex() {
        EtlTask task = task(7L);
        task.setRunIndex(4);
        when(taskRepository.findById(7L)).thenReturn(Optional.of(task));
        stubConnections();
        EtlConnectionProvider connections = mock(EtlConnectionProvider.class);
        when(runner.run(eq(task), any(), any(), same(connections), any(), any(), any()))
                .thenReturn(EtlRunResult.failure(0, 0, EtlRunResult.Side.SOURCE, "down"));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        service.executeWithin(7L, connections);

        assertThat(task.getRunIndex()).isEqualTo(4);
    }

    /** The counter advances from the row as it stands after the run, like the outcome does. */
    @Test
    void theRunIndexAdvancesOnTheRowAsItStandsAfterTheRun() {
        EtlTask loadedAtStart = task(7L);
        loadedAtStart.setRunIndex(4);
        EtlTask editedDuringTheRun = task(7L);
        editedDuringTheRun.setRunIndex(9);
        when(taskRepository.findById(7L))
                .thenReturn(Optional.of(loadedAtStart), Optional.of(editedDuringTheRun));
        stubConnections();
        EtlConnectionProvider connections = mock(EtlConnectionProvider.class);
        when(runner.run(eq(loadedAtStart), any(), any(), same(connections), any(), any(), any()))
                .thenReturn(EtlRunResult.success(1, 1));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        service.executeWithin(7L, connections);

        assertThat(editedDuringTheRun.getRunIndex()).isEqualTo(10);
        assertThat(loadedAtStart.getRunIndex()).isEqualTo(4);
    }

    @Test
    void executeWithinTurnsAConfigurationFailureIntoAProgramFailure() {
        EtlTask task = task(7L);
        when(taskRepository.findById(7L)).thenReturn(Optional.of(task));
        stubConnections();
        EtlConnectionProvider connections = mock(EtlConnectionProvider.class);
        when(runner.run(eq(task), any(), any(), same(connections), any(), any(), any()))
                .thenThrow(new IllegalArgumentException("bad task"));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        EtlRunResult result = service.executeWithin(7L, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.PROGRAM);
        assertThat(task.getLastRunResult()).contains("bad task");
    }

    @Test
    void executeStillOpensConnectionsOfItsOwn() {
        EtlTask task = task(7L);
        when(taskRepository.findById(7L)).thenReturn(Optional.of(task));
        stubConnections();
        when(runner.run(eq(task), any(), any(), any(), any(), any(), any())).thenReturn(EtlRunResult.success(1, 1));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        service.execute(7L);

        ArgumentCaptor<EtlConnectionProvider> captor =
                ArgumentCaptor.forClass(EtlConnectionProvider.class);
        verify(runner).run(eq(task), any(), any(), captor.capture(), any(), any(), any());
        assertThat(captor.getValue()).isInstanceOf(EtlConnections.class);
    }

    /**
     * A concurrent edit can make the task update fail on @Version. The finished run's history
     * row must still be saved rather than lost with the task conflict.
     */
    @Test
    void aTaskUpdateConflictStillRecordsTheRunHistory() {
        EtlTask task = task(7L);
        when(taskRepository.findById(7L)).thenReturn(Optional.of(task));
        stubConnections();
        EtlConnectionProvider connections = mock(EtlConnectionProvider.class);
        when(runner.run(eq(task), any(), any(), same(connections), any(), any(), any()))
                .thenReturn(EtlRunResult.success(2, 2));
        when(taskRepository.save(any())).thenThrow(new RuntimeException("optimistic lock"));

        service.executeWithin(7L, connections);

        verify(runRepository).save(any());
        verify(taskRepository, org.mockito.Mockito.atLeastOnce()).save(any());
    }

    @Test
    void recordFailureLeavesAFailedRunBehind() {
        EtlTask task = task(7L);
        when(taskRepository.findById(7L)).thenReturn(Optional.of(task));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));

        service.recordFailure(7L, "boom");

        assertThat(task.getLastRunSuccess()).isFalse();
        assertThat(task.getLastRunResult()).contains("FAILED").contains("boom");
        verify(runRepository).save(any());
    }

    /**
     * A run queued behind two busy workers must be cancelable. The handle is registered at
     * submit time, so a cancel that arrives before the worker starts is visible here and the
     * run must not open pools, run pre-SQL or write a progress row just to stop.
     */
    @Test
    void aRunCanceledWhileQueuedDoesNotStartTheCopy() {
        EtlTask task = task(7L);
        when(taskRepository.findById(7L)).thenReturn(Optional.of(task));
        when(taskRepository.save(any())).thenAnswer(invocation -> invocation.getArgument(0));
        EtlRunControl.Handle queued = runControl.registerTask(7L, null);
        EtlConnectionProvider connections = mock(EtlConnectionProvider.class);
        assertThat(runControl.cancelTask(7L)).isTrue();

        EtlRunResult result = service.executeWithin(
                7L, connections, EtlRunTrigger.MANUAL, null, queued);

        assertThat(result.canceled()).isTrue();
        verifyNoInteractions(runner);
        verify(progressStore).finishTask(eq(7L), eq(queued.runToken()));
        verify(progressStore, never()).startTask(any(), any(), any(), any(), any(), any());
        assertThat(task.getLastRunResult()).contains("CANCELED");
    }

    private void stubConnections() {
        DatabaseConfig source = config(1L);
        DatabaseConfig target = config(2L);
        when(databaseConfigService.findById(1L)).thenReturn(Optional.of(source));
        when(databaseConfigService.findById(2L)).thenReturn(Optional.of(target));
    }

    private static DatabaseConfig config(Long id) {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(id);
        config.setType(DatabaseType.MYSQL);
        return config;
    }

    private static EtlTask task(Long id) {
        EtlTask task = new EtlTask();
        task.setId(id);
        task.setName("nightly orders");
        task.setSourceDbId(1L);
        task.setTargetDbId(2L);
        task.setSourceSql("SELECT id FROM src");
        task.setTargetTable("dst");
        task.setWriteMode(EtlWriteMode.OVERWRITE);
        return task;
    }
}
