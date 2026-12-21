package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import com.qqmu.jync.repository.EtlProgressRepository;
import com.qqmu.jync.model.EtlProgress;
import java.time.Instant;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.mock;

class EtlRunControlTest {

    @Test
    void cancellingATaskMarksItsHandle() {
        EtlRunControl control = new EtlRunControl(0);
        EtlRunControl.Handle handle = control.registerTask(7L, 5L);

        assertThat(control.cancelTask(7L)).isTrue();
        assertThat(handle.isCancelled()).isTrue();
        assertThat(handle.cancelReason()).isEqualTo("error.etl.cancelled");
        assertThat(control.cancelTask(99L)).isFalse();
    }

    @Test
    void aSharedCancelRequestStopsTheMatchingRun() {
        EtlProgressRepository repository = mock(EtlProgressRepository.class);
        EtlRunControl control = new EtlRunControl(repository, 0);
        EtlRunControl.Handle handle = control.registerTask(7L, null);
        EtlProgress progress = new EtlProgress();
        progress.setProgressKey("task:7");
        progress.setRunToken(handle.runToken());
        progress.setCancelRequestedAt(Instant.now());
        progress.setCancelReason("error.etl.cancelled");
        when(repository.findAllById(java.util.List.of("task:7"))).thenReturn(java.util.List.of(progress));

        control.observeSharedCancellations();

        assertThat(handle.isCancelled()).isTrue();
    }

    @Test
    void aSharedCancelRequestForAnOlderTokenIsIgnored() {
        EtlProgressRepository repository = mock(EtlProgressRepository.class);
        EtlRunControl control = new EtlRunControl(repository, 0);
        EtlRunControl.Handle handle = control.registerTask(7L, null);
        EtlProgress progress = new EtlProgress();
        progress.setProgressKey("task:7");
        progress.setRunToken("older-token");
        progress.setCancelRequestedAt(Instant.now());
        when(repository.findAllById(java.util.List.of("task:7"))).thenReturn(java.util.List.of(progress));

        control.observeSharedCancellations();

        assertThat(handle.isCancelled()).isFalse();
    }

    @Test
    void cancellingABatchAlsoStopsItsMemberHandles() {
        EtlRunControl control = new EtlRunControl(0);
        EtlRunControl.Handle batch = control.registerBatch(5L);
        EtlRunControl.Handle member = control.registerTask(7L, 5L);
        EtlRunControl.Handle standalone = control.registerTask(9L, null);

        assertThat(control.cancelBatch(5L)).isTrue();
        assertThat(batch.isCancelled()).isTrue();
        assertThat(member.isCancelled()).isTrue();
        assertThat(standalone.isCancelled()).isFalse();
    }

    @Test
    void aSharedBatchCancelStopsAMemberWhoseOwnRowWasWrittenAfterTheRequest() {
        EtlProgressRepository repository = mock(EtlProgressRepository.class);
        EtlRunControl control = new EtlRunControl(repository, 0);
        EtlRunControl.Handle member = control.registerTask(7L, 5L);

        EtlProgress taskRow = new EtlProgress();
        taskRow.setProgressKey("task:7");
        taskRow.setBatchId(5L);
        taskRow.setBatchRunId("run-1");
        taskRow.setRunToken(member.runToken());
        EtlProgress batchRow = new EtlProgress();
        batchRow.setProgressKey("batch:5");
        batchRow.setBatchId(5L);
        batchRow.setBatchRunId("run-1");
        batchRow.setRunToken("batch-token");
        batchRow.setCancelRequestedAt(Instant.now());
        batchRow.setCancelReason("error.etl.cancelled");
        when(repository.findAllById(any())).thenReturn(java.util.List.of(taskRow, batchRow));

        control.observeSharedCancellations();

        assertThat(member.isCancelled()).isTrue();
    }

    @Test
    void aSharedBatchCancelForAnotherRunDoesNotStopTheOldMember() {
        EtlProgressRepository repository = mock(EtlProgressRepository.class);
        EtlRunControl control = new EtlRunControl(repository, 0);
        EtlRunControl.Handle member = control.registerTask(7L, 5L);

        EtlProgress taskRow = new EtlProgress();
        taskRow.setProgressKey("task:7");
        taskRow.setBatchId(5L);
        taskRow.setBatchRunId("run-1");
        taskRow.setRunToken(member.runToken());
        EtlProgress batchRow = new EtlProgress();
        batchRow.setProgressKey("batch:5");
        batchRow.setBatchId(5L);
        batchRow.setBatchRunId("run-2");
        batchRow.setRunToken("new-batch-token");
        batchRow.setCancelRequestedAt(Instant.now());
        when(repository.findAllById(any())).thenReturn(java.util.List.of(taskRow, batchRow));

        control.observeSharedCancellations();

        assertThat(member.isCancelled()).isFalse();
    }
}
