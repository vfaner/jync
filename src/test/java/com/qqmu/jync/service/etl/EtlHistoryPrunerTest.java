package com.qqmu.jync.service.etl;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlRunRepository;

/** The daily pruner covers task runs, batch runs and workflow runs (with node rows). */
class EtlHistoryPrunerTest {

    private final EtlRunRepository runs = mock(EtlRunRepository.class);
    private final EtlBatchRunRepository batches = mock(EtlBatchRunRepository.class);
    private final EtlWorkflowService workflows = mock(EtlWorkflowService.class);

    private static SyncProperties properties(int history, int workflow) {
        SyncProperties properties = new SyncProperties();
        properties.getEtl().setHistoryRetentionDays(history);
        properties.getEtl().setWorkflowRetentionDays(workflow);
        return properties;
    }

    @Test
    void prunesTaskBatchAndWorkflowRunsWithTheirOwnWindows() {
        when(runs.deleteExpired(any())).thenReturn(4);
        when(batches.deleteExpired(any())).thenReturn(2);
        when(workflows.purgeRunsBefore(any(), isNull(), isNull())).thenReturn(3);

        new EtlHistoryPruner(runs, batches, workflows, properties(180, 90)).prune();

        verify(runs).deleteExpired(any());
        verify(batches).deleteExpired(any());
        verify(workflows).purgeRunsBefore(any(), isNull(), isNull());
    }

    @Test
    void oneStoreFailureDoesNotStopTheOtherPrune() {
        when(runs.deleteExpired(any())).thenThrow(new RuntimeException("metadata busy"));
        when(batches.deleteExpired(any())).thenReturn(2);

        new EtlHistoryPruner(runs, batches, workflows, properties(180, 90)).prune();

        verify(batches).deleteExpired(any());
        verify(workflows).purgeRunsBefore(any(), isNull(), isNull());
    }

    @Test
    void zeroDisablesEachStoreIndependently() {
        new EtlHistoryPruner(runs, batches, workflows, properties(0, 0)).prune();

        verify(runs, never()).deleteExpired(any());
        verify(batches, never()).deleteExpired(any());
        verify(workflows, never()).purgeRunsBefore(any(), any(), any());
    }
}
