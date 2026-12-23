package com.qqmu.jync.service.etl;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.EtlProgress;
import com.qqmu.jync.model.EtlRunTrigger;
import com.qqmu.jync.repository.EtlProgressRepository;

class EtlRunRecoveryTest {

    private final EtlProgressRepository repository = mock(EtlProgressRepository.class);
    private final EtlTaskService tasks = mock(EtlTaskService.class);
    private final EtlBatchService batches = mock(EtlBatchService.class);
    private final EtlRunRecovery recovery = new EtlRunRecovery(repository, tasks, batches);

    @Test
    void staleTaskProgressIsRecordedAsFailure() {
        EtlProgress progress = progress("task:1", 1L, null, EtlRunTrigger.SCHEDULE,
                Instant.now().minus(Duration.ofMinutes(10)));
        when(repository.findAll()).thenReturn(List.of(progress));
        when(repository.claimStaleWithToken(eq("task:1"), eq("token-1"), any(), any()))
                .thenReturn(1);
        when(tasks.recordFailure(eq(1L), eq("error.etl.run.interruptedByRestart"),
                eq(EtlRunTrigger.SCHEDULE), isNull())).thenReturn(true);

        recovery.recover();

        verify(tasks).recordFailure(eq(1L), eq("error.etl.run.interruptedByRestart"),
                eq(EtlRunTrigger.SCHEDULE), isNull());
        verify(repository).deleteByKeyAndToken("task:1", "token-1");
    }

    @Test
    void staleBatchProgressRecordsBatchCrash() {
        EtlProgress progress = progress("batch:9", null, 9L, EtlRunTrigger.MANUAL,
                Instant.now().minus(Duration.ofMinutes(5)));
        when(repository.findAll()).thenReturn(List.of(progress));
        when(repository.claimStaleWithToken(eq("batch:9"), eq("token-1"), any(), any()))
                .thenReturn(1);
        when(batches.recordCrash(eq(9L), eq("error.etl.run.interruptedByRestart"),
                eq(EtlRunTrigger.MANUAL), isNull())).thenReturn(true);

        recovery.recover();

        verify(batches).recordCrash(eq(9L), eq("error.etl.run.interruptedByRestart"),
                eq(EtlRunTrigger.MANUAL), isNull());
        verify(repository).deleteByKeyAndToken("batch:9", "token-1");
    }

    /**
     * The killed process assigned a run id to its member progress rows but never persisted
     * the EtlBatchRun row; the recovered run must adopt that id, or every member's history
     * links to a phantom run.
     */
    @Test
    void recoveredBatchRunAdoptsTheInterruptedRunId() {
        EtlProgress aggregate = progress("batch:9", null, 9L, EtlRunTrigger.MANUAL,
                Instant.now().minus(Duration.ofMinutes(5)));
        EtlProgress member = progress("task:2", 2L, 9L, EtlRunTrigger.MANUAL,
                Instant.now().minus(Duration.ofMinutes(5)));
        member.setBatchRunId("run-9");
        when(repository.findAll()).thenReturn(List.of(aggregate, member));
        when(repository.claimStaleWithToken(any(), any(), any(), any())).thenReturn(1);
        when(batches.recordCrash(eq(9L), eq("error.etl.run.interruptedByRestart"),
                eq(EtlRunTrigger.MANUAL), eq("run-9"))).thenReturn(true);
        when(tasks.recordFailure(eq(2L), eq("error.etl.run.interruptedByRestart"),
                eq(EtlRunTrigger.MANUAL), eq("run-9"))).thenReturn(true);

        recovery.recover();

        verify(batches).recordCrash(eq(9L), eq("error.etl.run.interruptedByRestart"),
                eq(EtlRunTrigger.MANUAL), eq("run-9"));
        verify(tasks).recordFailure(eq(2L), eq("error.etl.run.interruptedByRestart"),
                eq(EtlRunTrigger.MANUAL), eq("run-9"));
    }

    @Test
    void batchMemberProgressKeepsItsBatchRunId() {
        EtlProgress progress = progress("task:2", 2L, 9L, EtlRunTrigger.SCHEDULE,
                Instant.now().minus(Duration.ofMinutes(5)));
        progress.setBatchRunId("run-9");
        when(repository.findAll()).thenReturn(List.of(progress));
        when(repository.claimStaleWithToken(eq("task:2"), eq("token-1"), any(), any()))
                .thenReturn(1);
        when(tasks.recordFailure(eq(2L), eq("error.etl.run.interruptedByRestart"),
                eq(EtlRunTrigger.SCHEDULE), eq("run-9"))).thenReturn(true);

        recovery.recover();

        verify(tasks).recordFailure(eq(2L), eq("error.etl.run.interruptedByRestart"),
                eq(EtlRunTrigger.SCHEDULE), eq("run-9"));
    }

    /**
     * On a multi-instance deployment another node may already have started a new run of the
     * same batch; its fresh progress rows carry a different run id and must not be adopted
     * as the crashed run's id (that would collide with the live run).
     */
    @Test
    void aNewRunStartedByAnotherNodeIsNotAdoptedAsTheCrashedRunId() {
        EtlProgress aggregate = progress("batch:9", null, 9L, EtlRunTrigger.MANUAL,
                Instant.now().minus(Duration.ofMinutes(5)));
        EtlProgress staleMember = progress("task:2", 2L, 9L, EtlRunTrigger.MANUAL,
                Instant.now().minus(Duration.ofMinutes(5)));
        staleMember.setBatchRunId("run-old");
        EtlProgress freshMember = progress("task:3", 3L, 9L, EtlRunTrigger.MANUAL,
                Instant.now());
        freshMember.setBatchRunId("run-new");
        when(repository.findAll()).thenReturn(List.of(aggregate, staleMember, freshMember));
        when(repository.claimStaleWithToken(any(), any(), any(), any())).thenReturn(1);
        when(batches.recordCrash(eq(9L), eq("error.etl.run.interruptedByRestart"),
                eq(EtlRunTrigger.MANUAL), eq("run-old"))).thenReturn(true);
        when(tasks.recordFailure(eq(2L), eq("error.etl.run.interruptedByRestart"),
                eq(EtlRunTrigger.MANUAL), eq("run-old"))).thenReturn(true);

        recovery.recover();

        verify(batches).recordCrash(eq(9L), eq("error.etl.run.interruptedByRestart"),
                eq(EtlRunTrigger.MANUAL), eq("run-old"));
        verify(tasks).recordFailure(eq(2L), eq("error.etl.run.interruptedByRestart"),
                eq(EtlRunTrigger.MANUAL), eq("run-old"));
        verify(tasks, never()).recordFailure(eq(3L), any(), any(), any());
    }

    @Test
    void freshProgressFromAnotherNodeIsLeftAlone() {
        EtlProgress progress = progress("task:3", 3L, null, EtlRunTrigger.SCHEDULE,
                Instant.now().minusSeconds(5));
        when(repository.findAll()).thenReturn(List.of(progress));

        recovery.recover();

        verify(tasks, never()).recordFailure(any(), any(), any(), any());
        verify(repository, never()).deleteById(any());
        verify(repository, never()).deleteByKeyAndToken(any(), any());
    }

    @Test
    void aRowReplacedByANewRunIsNotRecoveredOrDeleted() {
        EtlProgress stale = progress("task:1", 1L, null, EtlRunTrigger.SCHEDULE,
                Instant.now().minus(Duration.ofMinutes(10)));
        when(repository.findAll()).thenReturn(List.of(stale));
        when(repository.claimStaleWithToken(eq("task:1"), eq("token-1"), any(), any()))
                .thenReturn(0);

        recovery.recover();

        verify(tasks, never()).recordFailure(any(), any(), any(), any());
        verify(repository, never()).deleteById(any());
        verify(repository, never()).deleteByKeyAndToken(any(), any());
    }

    @Test
    void aFailedCrashRecordingKeepsTheProgressRowForTheNextSweep() {
        EtlProgress progress = progress("task:1", 1L, null, EtlRunTrigger.SCHEDULE,
                Instant.now().minus(Duration.ofMinutes(10)));
        when(repository.findAll()).thenReturn(List.of(progress));
        when(repository.claimStaleWithToken(eq("task:1"), eq("token-1"), any(), any()))
                .thenReturn(1);
        when(tasks.recordFailure(eq(1L), eq("error.etl.run.interruptedByRestart"),
                eq(EtlRunTrigger.SCHEDULE), isNull())).thenReturn(false);

        recovery.recover();

        verify(tasks).recordFailure(eq(1L), eq("error.etl.run.interruptedByRestart"),
                eq(EtlRunTrigger.SCHEDULE), isNull());
        verify(repository, never()).deleteByKeyAndToken(any(), any());
        verify(repository, never()).deleteById(any());
    }

    private static EtlProgress progress(String key, Long taskId, Long batchId,
                                        EtlRunTrigger trigger, Instant heartbeat) {
        EtlProgress progress = new EtlProgress();
        progress.setProgressKey(key);
        progress.setTaskId(taskId);
        progress.setBatchId(batchId);
        progress.setTriggerType(trigger.name());
        progress.setHeartbeatAt(heartbeat);
        progress.setRunToken("token-1");
        return progress;
    }
}
