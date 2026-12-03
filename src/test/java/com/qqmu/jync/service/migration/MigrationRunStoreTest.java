package com.qqmu.jync.service.migration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import org.springframework.orm.ObjectOptimisticLockingFailureException;

import com.qqmu.jync.model.MigrationRun;
import com.qqmu.jync.service.migration.MigrationRunResult.IndexResult;
import com.qqmu.jync.model.MigrationRunIndex;
import com.qqmu.jync.model.MigrationRunStatus;
import com.qqmu.jync.model.MigrationRunTrigger;
import com.qqmu.jync.model.MigrationTask;
import com.qqmu.jync.repository.MigrationRunIndexRepository;
import com.qqmu.jync.repository.MigrationRunRepository;
import com.qqmu.jync.repository.MigrationTaskRepository;

@ExtendWith(MockitoExtension.class)
class MigrationRunStoreTest {

    @Mock private MigrationRunRepository runRepository;
    @Mock private MigrationRunIndexRepository runIndexRepository;
    @Mock private MigrationTaskRepository taskRepository;

    private MigrationRunStore store;
    private MigrationNodeId nodeId;

    @BeforeEach
    void setUp() {
        nodeId = new MigrationNodeId("node-under-test");
        store = new MigrationRunStore(runRepository, runIndexRepository, taskRepository, nodeId);
    }

    @Test
    void startWritesARunningRowWithItsTrigger() {
        when(runRepository.save(any(MigrationRun.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        MigrationRun run = store.start(9L, MigrationRunTrigger.SCHEDULE);

        assertThat(run.getMigrationTaskId()).isEqualTo(9L);
        assertThat(run.getStatus()).isEqualTo(MigrationRunStatus.RUNNING);
        assertThat(run.getTriggerType()).isEqualTo(MigrationRunTrigger.SCHEDULE);
        assertThat(run.getStartedAt()).isNotNull();
        // The owner is what lets another node's recovery leave a live run alone.
        assertThat(run.getRunNode()).isEqualTo(nodeId.id());
    }

    @Test
    void finishPersistsEveryPerIndexResult() {
        MigrationRun run = running(100L, 9L);
        MigrationTask task = task(9L);
        when(runRepository.findById(100L)).thenReturn(Optional.of(run));
        when(taskRepository.findById(9L)).thenReturn(Optional.of(task));

        MigrationRunResult result = new MigrationRunResult(false, false, 2, 1, 1, 10, 8,
                null, List.of(
                new IndexResult("a", "a", MigrationRunResult.Status.SUCCESS, 6, 6, null),
                new IndexResult("b", "b", MigrationRunResult.Status.FAILED, 4, 2, "boom")));
        store.finish(100L, 9L, result);

        ArgumentCaptor<MigrationRunIndex> captor = ArgumentCaptor.forClass(MigrationRunIndex.class);
        verify(runIndexRepository, times(2)).save(captor.capture());
        assertThat(captor.getAllValues()).extracting(MigrationRunIndex::getSourceIndex)
                .containsExactly("a", "b");
        assertThat(captor.getAllValues()).extracting(MigrationRunIndex::getStatus)
                .containsExactly("SUCCESS", "FAILED");
        verify(runIndexRepository).deleteByRunId(100L);
    }

    @Test
    void finishWritesTheOutcomeCountsAndTheTaskSummary() {
        MigrationRun run = running(100L, 9L);
        MigrationTask task = task(9L);
        when(runRepository.findById(100L)).thenReturn(Optional.of(run));
        when(taskRepository.findById(9L)).thenReturn(Optional.of(task));

        MigrationRunResult result = new MigrationRunResult(true, false, 2, 2, 0, 10, 10,
                null, List.of());
        store.finish(100L, 9L, result);

        assertThat(run.getStatus()).isEqualTo(MigrationRunStatus.SUCCESS);
        assertThat(run.getFinishedAt()).isNotNull();
        assertThat(run.getIndicesTotal()).isEqualTo(2);
        assertThat(run.getDocumentsRead()).isEqualTo(10);
        assertThat(run.getDocumentsWritten()).isEqualTo(10);
        assertThat(task.getLastRunSuccess()).isTrue();
        assertThat(task.getLastRunResult()).contains("SUCCESS");
        verify(runRepository).save(run);
        verify(taskRepository).save(task);
    }

    @Test
    void aCancelledResultIsStoredAsCancelled() {
        MigrationRun run = running(100L, 9L);
        when(runRepository.findById(100L)).thenReturn(Optional.of(run));

        store.finish(100L, 9L, new MigrationRunResult(false, true, 1, 0, 0, 3, 2,
                "cancelled", List.of()));

        assertThat(run.getStatus()).isEqualTo(MigrationRunStatus.CANCELLED);
        assertThat(run.getDocumentsRead()).isEqualTo(3);
        assertThat(run.getDocumentsWritten()).isEqualTo(2);
    }

    @Test
    void aFailedResultIsStoredAsFailedWithItsMessage() {
        MigrationRun run = running(100L, 9L);
        when(runRepository.findById(100L)).thenReturn(Optional.of(run));

        store.finish(100L, 9L, new MigrationRunResult(false, false, 1, 0, 1, 4, 0,
                "orders: boom", List.of()));

        assertThat(run.getStatus()).isEqualTo(MigrationRunStatus.FAILED);
        assertThat(run.getMessage()).isEqualTo("orders: boom");
    }

    @Test
    void aConcurrentTaskEditIsRetriedWithAFreshRow() {
        MigrationRun run = running(100L, 9L);
        MigrationTask stale = task(9L);
        MigrationTask fresh = task(9L);
        when(runRepository.findById(100L)).thenReturn(Optional.of(run));
        when(taskRepository.findById(9L))
                .thenReturn(Optional.of(stale), Optional.of(fresh));
        when(taskRepository.save(stale))
                .thenThrow(new ObjectOptimisticLockingFailureException(MigrationTask.class, 9L));

        store.finish(100L, 9L, new MigrationRunResult(true, false, 1, 1, 0, 2, 2,
                null, List.of()));

        assertThat(run.getStatus()).isEqualTo(MigrationRunStatus.SUCCESS);
        verify(taskRepository, times(2)).save(any(MigrationTask.class));
        assertThat(fresh.getLastRunSuccess()).isTrue();
        assertThat(fresh.getLastRunResult()).contains("SUCCESS");
    }

    @Test
    void aTaskThatKeepsConflictingDoesNotTurnASuccessfulRunIntoAFailure() {
        MigrationRun run = running(100L, 9L);
        when(runRepository.findById(100L)).thenReturn(Optional.of(run));
        when(taskRepository.findById(9L)).thenReturn(Optional.of(task(9L)));
        when(taskRepository.save(any(MigrationTask.class)))
                .thenThrow(new ObjectOptimisticLockingFailureException(MigrationTask.class, 9L));

        // The run row is already committed as SUCCESS; the outer crash handler must not see an
        // exception here, or it would rewrite this completed migration as FAILED and drop the
        // counters. Losing only the list badge is the accepted trade-off.
        store.finish(100L, 9L, new MigrationRunResult(true, false, 1, 1, 0, 2, 2,
                null, List.of()));

        assertThat(run.getStatus()).isEqualTo(MigrationRunStatus.SUCCESS);
        assertThat(run.getDocumentsWritten()).isEqualTo(2);
        verify(runRepository).save(run);
    }

    @Test
    void aTaskDeletedDuringTheRunStillKeepsItsRunHistory() {
        MigrationRun run = running(100L, 9L);
        when(runRepository.findById(100L)).thenReturn(Optional.of(run));
        when(taskRepository.findById(9L)).thenReturn(Optional.empty());

        store.finish(100L, 9L, MigrationRunResult.empty());

        assertThat(run.getStatus()).isEqualTo(MigrationRunStatus.SUCCESS);
        verify(runRepository).save(run);
        verify(taskRepository, never()).save(any(MigrationTask.class));
    }

    @Test
    void progressUpdatesARunningRowButNeverAResurrectedFinishedOne() {
        MigrationRun running = running(100L, 9L);
        MigrationRun finished = running(101L, 9L);
        finished.setStatus(MigrationRunStatus.SUCCESS);
        when(runRepository.findById(100L)).thenReturn(Optional.of(running));
        when(runRepository.findById(101L)).thenReturn(Optional.of(finished));

        store.progress(100L, "orders", 5, 4);
        store.progress(101L, "orders", 99, 99);

        assertThat(running.getCurrentIndex()).isEqualTo("orders");
        assertThat(running.getDocumentsRead()).isEqualTo(5);
        assertThat(running.getDocumentsWritten()).isEqualTo(4);
        verify(runRepository).save(running);
        verify(runRepository, never()).save(finished);
    }

    @Test
    void failRecordsACrashAsAFailedRun() {
        MigrationRun run = running(100L, 9L);
        when(runRepository.findById(100L)).thenReturn(Optional.of(run));

        store.fail(100L, 9L, "crashed outside the engine: boom",
                "crashed outside the engine");

        assertThat(run.getStatus()).isEqualTo(MigrationRunStatus.FAILED);
        assertThat(run.getMessage()).contains("crashed outside the engine");
        assertThat(run.getFinishedAt()).isNotNull();
    }

    @Test
    void failNeverRewritesARunThatAlreadyReachedItsTerminalState() {
        // finish() writes the run row before the task summary. If that summary write throws a
        // non-optimistic exception, the executor's crash handler calls fail() — which must not
        // turn the committed SUCCESS/CANCELLED row (or the badge) back into a crash.
        MigrationRun run = running(100L, 9L);
        run.setStatus(MigrationRunStatus.SUCCESS);
        run.setDocumentsRead(10);
        run.setDocumentsWritten(10);
        when(runRepository.findById(100L)).thenReturn(Optional.of(run));

        store.fail(100L, 9L, "crashed outside the engine: boom",
                "crashed outside the engine");

        assertThat(run.getStatus()).isEqualTo(MigrationRunStatus.SUCCESS);
        assertThat(run.getMessage()).isNull();
        verify(runRepository, never()).save(run);
        verify(taskRepository, never()).save(any(MigrationTask.class));
    }

    @Test
    void failKeepsTheLatestSummaryFreeOfAMessageKey() {
        MigrationRun run = running(100L, 9L);
        MigrationTask task = task(9L);
        when(runRepository.findById(100L)).thenReturn(Optional.of(run));
        when(taskRepository.findById(9L)).thenReturn(Optional.of(task));

        store.fail(100L, 9L, "error.migration.queue.full", "queue full");

        // The run row keeps the key so the history can render it in the viewer's language;
        // the task summary is plain text shown in the list badge, so a key here would leak
        // "error.migration.queue.full" into the UI (and into the title tooltip).
        assertThat(run.getMessage()).isEqualTo("error.migration.queue.full");
        assertThat(task.getLastRunResult()).isEqualTo("FAILED queue full");
        assertThat(task.getLastRunSuccess()).isFalse();
    }

    private static MigrationRun running(long id, long taskId) {
        MigrationRun run = new MigrationRun();
        run.setId(id);
        run.setMigrationTaskId(taskId);
        run.setStatus(MigrationRunStatus.RUNNING);
        run.setTriggerType(MigrationRunTrigger.MANUAL);
        run.setStartedAt(Instant.now());
        return run;
    }

    private static MigrationTask task(long id) {
        MigrationTask task = new MigrationTask();
        task.setId(id);
        return task;
    }

    @Test
    void finishWithAMissingRunRowDoesNotThrow() {
        when(runRepository.findById(100L)).thenReturn(Optional.empty());

        store.finish(100L, 9L, MigrationRunResult.empty());

        verify(runRepository, never()).save(any(MigrationRun.class));
    }

    @Test
    void startPersistsWhateverTheRepositoryAssigns() {
        when(runRepository.save(any(MigrationRun.class))).thenAnswer(invocation -> {
            MigrationRun run = invocation.getArgument(0);
            run.setId(100L);
            return run;
        });

        MigrationRun run = store.start(9L, MigrationRunTrigger.MANUAL);

        ArgumentCaptor<MigrationRun> captor = ArgumentCaptor.forClass(MigrationRun.class);
        verify(runRepository).save(captor.capture());
        assertThat(captor.getValue().getId()).isEqualTo(100L);
        assertThat(run.getId()).isEqualTo(100L);
    }
}
