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
}
