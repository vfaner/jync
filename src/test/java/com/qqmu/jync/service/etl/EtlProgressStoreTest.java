package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.model.EtlProgress;
import com.qqmu.jync.model.EtlRunTrigger;
import com.qqmu.jync.repository.EtlProgressRepository;

class EtlProgressStoreTest {

    private final EtlProgressRepository repository = mock(EtlProgressRepository.class);
    private final EtlProgressStore store = new EtlProgressStore(repository);

    @Test
    void startTaskPersistsTheLiveScopeAndZeroCounters() {
        store.startTask(7L, 5L, EtlRunTrigger.SCHEDULE, "run-1", Instant.now(), "token");

        ArgumentCaptor<EtlProgress> captor = ArgumentCaptor.forClass(EtlProgress.class);
        verify(repository).save(captor.capture());
        EtlProgress progress = captor.getValue();
        assertThat(progress.getProgressKey()).isEqualTo("task:7");
        assertThat(progress.getTaskId()).isEqualTo(7L);
        assertThat(progress.getBatchId()).isEqualTo(5L);
        assertThat(progress.getBatchRunId()).isEqualTo("run-1");
        assertThat(progress.getTriggerType()).isEqualTo("SCHEDULE");
        assertThat(progress.getRowsRead()).isZero();
        assertThat(progress.getRowsWritten()).isZero();
    }

    @Test
    void updateTaskKeepsTheCountersAndHeartbeat() {
        EtlProgress progress = new EtlProgress();
        progress.setProgressKey("task:7");
        progress.setTaskId(7L);
        progress.setStartedAt(Instant.now().minusSeconds(5));
        progress.setHeartbeatAt(Instant.now().minusSeconds(5));
        when(repository.findById("task:7")).thenReturn(Optional.of(progress));

        store.updateTask(7L, 10L, 9L);

        verify(repository).updateTaskCounters(eq("task:7"), eq(10L), eq(9L), any());
        verify(repository, never()).save(progress);
    }

    @Test
    void finishTaskDeletesTheLiveRow() {
        store.finishTask(7L);

        verify(repository).deleteById("task:7");
    }

    /**
     * A worker that lost its lease can finish after a new owner wrote its progress row. Its
     * finish must be a no-op then, or cross-node cancel loses the row it targets.
     */
    @Test
    void finishTaskWithTokenDeletesOnlyItsOwnRow() {
        store.finishTask(7L, "token-a");
        store.finishBatch(5L, "token-b");

        verify(repository).deleteByKeyAndToken("task:7", "token-a");
        verify(repository).deleteByKeyAndToken("batch:5", "token-b");
        verify(repository, never()).deleteById(any());
    }

    @Test
    void activeRowsComeFromTheHeartbeatWindow() {
        Instant since = Instant.now().minusSeconds(60);
        when(repository.findByHeartbeatAtAfterOrderByStartedAtAsc(any()))
                .thenReturn(List.of(new EtlProgress()));
        assertThat(store.activeSince(since)).hasSize(1);
    }

    @Test
    void aDelayedTaskCancelDoesNotCancelTheNextRun() {
        EtlProgress old = progress("task:7", "old-token", null);
        EtlProgress newer = progress("task:7", "new-token", null);
        when(repository.findById("task:7"))
                .thenReturn(Optional.of(old), Optional.of(newer));
        when(repository.requestCancelTaskForToken(eq("task:7"), eq("old-token"), any(),
                eq("error.etl.cancelled"))).thenReturn(0);

        assertThat(store.requestCancelTask(7L, null)).isFalse();

        verify(repository).requestCancelTaskForToken(eq("task:7"), eq("old-token"), any(),
                eq("error.etl.cancelled"));
        verify(repository, never()).requestCancelTask(eq("task:7"), any(), any());
        assertThat(newer.getCancelRequestedAt()).isNull();
    }

    @Test
    void aSecondCancelClickOnTheSameRunIsStillAccepted() {
        EtlProgress row = progress("task:7", "token", Instant.now());
        when(repository.findById("task:7")).thenReturn(Optional.of(row));
        when(repository.requestCancelTaskForToken(eq("task:7"), eq("token"), any(), any()))
                .thenReturn(0);

        assertThat(store.requestCancelTask(7L, "error.etl.cancelled")).isTrue();
    }

    @Test
    void aDelayedBatchCancelDoesNotTouchANewerBatchRun() {
        EtlProgress old = progress("batch:5", "old-token", null);
        old.setBatchRunId("run-old");
        EtlProgress newer = progress("batch:5", "new-token", null);
        newer.setBatchRunId("run-new");
        when(repository.findById("batch:5"))
                .thenReturn(Optional.of(old), Optional.of(newer));
        when(repository.requestCancelBatchForToken(eq("batch:5"), eq("old-token"), any(),
                eq("error.etl.cancelled"))).thenReturn(0);

        assertThat(store.requestCancelBatch(5L, null)).isFalse();

        verify(repository, never()).requestCancelMembersForBatchRun(any(), any(), any(), any());
    }

    @Test
    void batchCancelFlagsOnlyMembersOfItsOwnRun() {
        EtlProgress batch = progress("batch:5", "token", null);
        batch.setBatchRunId("run-1");
        when(repository.findById("batch:5")).thenReturn(Optional.of(batch));
        when(repository.requestCancelBatchForToken(eq("batch:5"), eq("token"), any(),
                eq("error.etl.cancelled"))).thenReturn(1);

        assertThat(store.requestCancelBatch(5L, null)).isTrue();

        verify(repository).requestCancelMembersForBatchRun(eq(5L), eq("run-1"), any(),
                eq("error.etl.cancelled"));
    }

    @Test
    void taskCancelStateIsScopedToTheRunToken() {
        EtlProgress task = progress("task:7", "token", Instant.now());
        when(repository.findById("task:7")).thenReturn(Optional.of(task));

        assertThat(store.isTaskCancelRequested(7L, "token")).isTrue();
        assertThat(store.isTaskCancelRequested(7L, "new-token")).isFalse();
    }

    @Test
    void batchCancelStateIsScopedToTheRunId() {
        EtlProgress batch = progress("batch:5", "token", Instant.now());
        batch.setBatchRunId("run-1");
        when(repository.findById("batch:5")).thenReturn(Optional.of(batch));

        assertThat(store.isBatchCancelRequested(5L, "run-1")).isTrue();
        assertThat(store.isBatchCancelRequested(5L, "run-2")).isFalse();
    }

    @Test
    void startingARunDoesNotDeleteStaleCrashRowsBeforeRecoveryCanRecordThem() {
        EtlProgress stale = progress("task:9", "old-token", null);
        stale.setHeartbeatAt(Instant.now().minus(EtlProgressStore.STALE_AFTER).minusSeconds(30));
        when(repository.findByHeartbeatAtBefore(any())).thenReturn(List.of(stale));

        store.startTask(7L, null, EtlRunTrigger.SCHEDULE, "run-1", Instant.now(), "token");
        store.startBatch(5L, EtlRunTrigger.SCHEDULE, 1, Instant.now(), "token", "run-2");

        verify(repository, never()).deleteByKeyAndToken(any(), any());
        verify(repository, never()).deleteById(any());
        verify(repository, never()).deleteByHeartbeatAtBefore(any());
    }

    private static EtlProgress progress(String key, String token, Instant cancelAt) {
        EtlProgress progress = new EtlProgress();
        progress.setProgressKey(key);
        progress.setRunToken(token);
        progress.setCancelRequestedAt(cancelAt);
        progress.setStartedAt(Instant.now());
        progress.setHeartbeatAt(Instant.now());
        return progress;
    }
}
