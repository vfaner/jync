package com.qqmu.jync.service.migration;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.Test;

/** The daily pruner bounds migration run history; 0 disables it. */
class MigrationHistoryPrunerTest {

    private final MigrationRunStore store = mock(MigrationRunStore.class);

    @Test
    void prunesRunsOlderThanTheWindow() {
        new MigrationHistoryPruner(store, 90).prune();

        verify(store).purgeBefore(any(), isNull());
    }

    @Test
    void zeroDisablesThePruner() {
        new MigrationHistoryPruner(store, 0).prune();

        verify(store, never()).purgeBefore(any(), any());
    }
}
