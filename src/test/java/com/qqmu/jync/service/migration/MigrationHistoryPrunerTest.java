package com.qqmu.jync.service.migration;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;

/** The daily pruner bounds migration run history; 0 disables it. */
class MigrationHistoryPrunerTest {

    private final MigrationRunStore store = mock(MigrationRunStore.class);

    private static SyncProperties properties(int days) {
        SyncProperties properties = new SyncProperties();
        properties.getMigration().setHistoryRetentionDays(days);
        return properties;
    }

    @Test
    void prunesRunsOlderThanTheWindow() {
        new MigrationHistoryPruner(store, properties(90)).prune();

        verify(store).purgeBefore(any(), isNull());
    }

    @Test
    void zeroDisablesThePruner() {
        new MigrationHistoryPruner(store, properties(0)).prune();

        verify(store, never()).purgeBefore(any(), any());
    }
}
