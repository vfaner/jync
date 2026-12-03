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
}
