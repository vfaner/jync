package com.qqmu.jync.repository;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;

import com.qqmu.jync.model.EtlProgress;

@DataJpaTest
class EtlProgressRepositoryTest {

    @Autowired
    private EtlProgressRepository repository;

    @Test
    void narrowUpdatesDoNotNeedACancelColumnRewrite() {
        EtlProgress task = new EtlProgress();
        task.setProgressKey("task:7");
        task.setTaskId(7L);
        task.setStartedAt(Instant.now());
        task.setHeartbeatAt(Instant.now());
        task.setRowsRead(0L);
        task.setRowsWritten(0L);
        repository.save(task);

        EtlProgress batch = new EtlProgress();
        batch.setProgressKey("batch:5");
        batch.setBatchId(5L);
        batch.setStartedAt(Instant.now());
        batch.setHeartbeatAt(Instant.now());
        batch.setBaseRowsRead(4L);
        batch.setBaseRowsWritten(3L);
        batch.setRowsRead(4L);
        batch.setRowsWritten(3L);
        repository.save(batch);
        repository.flush();

        Instant now = Instant.now();
        assertThat(repository.updateTaskCounters("task:7", 10, 9, now)).isEqualTo(1);
        assertThat(repository.updateBatchCurrent("batch:5", 7L, 10, 9, now)).isEqualTo(1);
        assertThat(repository.requestCancelTask("task:7", now, "error.etl.cancelled")).isEqualTo(1);

        EtlProgress storedTask = repository.findById("task:7").orElseThrow();
        assertThat(storedTask.getRowsRead()).isEqualTo(10L);
        assertThat(storedTask.getRowsWritten()).isEqualTo(9L);
        assertThat(storedTask.getCancelRequestedAt()).isNotNull();
        EtlProgress storedBatch = repository.findById("batch:5").orElseThrow();
        assertThat(storedBatch.getRowsRead()).isEqualTo(14L);
        assertThat(storedBatch.getRowsWritten()).isEqualTo(12L);
    }

    @Test
    void parallelBatchProgressNeverRegresses() {
        EtlProgress batch = new EtlProgress();
        batch.setProgressKey("batch:6");
        batch.setBatchId(6L);
        batch.setStartedAt(Instant.now());
        batch.setHeartbeatAt(Instant.now());
        batch.setCompletedMembers(2);
        batch.setBaseRowsRead(20L);
        batch.setBaseRowsWritten(18L);
        batch.setRowsRead(20L);
        batch.setRowsWritten(18L);
        repository.saveAndFlush(batch);
        Instant now = Instant.now();

        // An older worker finishing late must not lower completed members or row totals.
        assertThat(repository.updateBatchBase("batch:6", 8L, 1, 10, 9, now)).isEqualTo(1);
        EtlProgress stored = repository.findById("batch:6").orElseThrow();
        assertThat(stored.getCompletedMembers()).isEqualTo(2);
        assertThat(stored.getBaseRowsRead()).isEqualTo(20L);
        assertThat(stored.getRowsRead()).isEqualTo(20L);

        // A member progress tick can raise the in-flight total but never lower it.
        assertThat(repository.updateBatchCurrent("batch:6", 9L, 3, 2, now)).isEqualTo(1);
        assertThat(repository.updateBatchCurrent("batch:6", 8L, 1, 1, now)).isEqualTo(1);
        stored = repository.findById("batch:6").orElseThrow();
        assertThat(stored.getRowsRead()).isEqualTo(23L);
        assertThat(stored.getRowsWritten()).isEqualTo(20L);
    }

    @Test
    void tokenScopedDeleteLeavesANewerOwnersRowAlone() {
        EtlProgress progress = new EtlProgress();
        progress.setProgressKey("task:7");
        progress.setTaskId(7L);
        progress.setRunToken("new-owner");
        progress.setStartedAt(Instant.now());
        progress.setHeartbeatAt(Instant.now());
        progress.setRowsRead(0L);
        progress.setRowsWritten(0L);
        repository.saveAndFlush(progress);

        assertThat(repository.deleteByKeyAndToken("task:7", "stale-owner")).isZero();
        assertThat(repository.existsById("task:7")).isTrue();

        assertThat(repository.deleteByKeyAndToken("task:7", "new-owner")).isEqualTo(1);
        assertThat(repository.existsById("task:7")).isFalse();
    }

    @Test
    void tokenScopedCancellationQueriesOnlyTouchTheMatchingRun() {
        Instant now = Instant.now();
        EtlProgress task = new EtlProgress();
        task.setProgressKey("task:7");
        task.setTaskId(7L);
        task.setRunToken("token-a");
        task.setStartedAt(now);
        task.setHeartbeatAt(now);
        task.setRowsRead(0L);
        task.setRowsWritten(0L);
        repository.save(task);

        EtlProgress batch = new EtlProgress();
        batch.setProgressKey("batch:5");
        batch.setBatchId(5L);
        batch.setRunToken("batch-token");
        batch.setBatchRunId("run-1");
        batch.setStartedAt(now);
        batch.setHeartbeatAt(now);
        batch.setRowsRead(0L);
        batch.setRowsWritten(0L);
        repository.save(batch);

        EtlProgress member = new EtlProgress();
        member.setProgressKey("task:8");
        member.setTaskId(8L);
        member.setBatchId(5L);
        member.setBatchRunId("run-1");
        member.setRunToken("member-token");
        member.setStartedAt(now);
        member.setHeartbeatAt(now);
        member.setRowsRead(0L);
        member.setRowsWritten(0L);
        repository.save(member);
        repository.flush();

        assertThat(repository.requestCancelTaskForToken("task:7", "other-token", now,
                "error.etl.cancelled")).isZero();
        assertThat(repository.requestCancelTaskForToken("task:7", "token-a", now,
                "error.etl.cancelled")).isEqualTo(1);
        assertThat(repository.requestCancelBatchForToken("batch:5", "other-token", now,
                "error.etl.cancelled")).isZero();
        assertThat(repository.requestCancelBatchForToken("batch:5", "batch-token", now,
                "error.etl.cancelled")).isEqualTo(1);
        assertThat(repository.requestCancelMembersForBatchRun(5L, "run-1", now,
                "error.etl.cancelled")).isEqualTo(1);
        assertThat(repository.requestCancelMembersForBatchRun(5L, "run-2", now,
                "error.etl.cancelled")).isZero();

        assertThat(repository.findById("task:7").orElseThrow().getCancelRequestedAt())
                .isNotNull();
        assertThat(repository.findById("batch:5").orElseThrow().getCancelRequestedAt())
                .isNotNull();
        assertThat(repository.findById("task:8").orElseThrow().getCancelRequestedAt())
                .isNotNull();
    }
}
