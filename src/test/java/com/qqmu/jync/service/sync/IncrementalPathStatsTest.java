package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.DatabaseType;

class IncrementalPathStatsTest {

    @BeforeEach
    @AfterEach
    void clear() {
        IncrementalPathStats.clear();
    }

    @Test
    void recordsLatestIncrementalPathAndReason() {
        IncrementalPathStats.record(1L, "orders", IncrementalPathStats.Path.STAGING_BULK, null);
        IncrementalPathStats.record(2L, "docs", IncrementalPathStats.Path.DIRECT_BATCH,
                IncrementalPathStats.Reason.TARGET_NOT_ENABLED);
        assertThat(IncrementalPathStats.pathCounts())
                .containsEntry(IncrementalPathStats.Path.STAGING_BULK.code(), 1L)
                .containsEntry(IncrementalPathStats.Path.DIRECT_BATCH.code(), 1L);
        assertThat(IncrementalPathStats.reasonCounts())
                .containsEntry(IncrementalPathStats.Reason.TARGET_NOT_ENABLED.code(), 1L);

        IncrementalPathStats.record(1L, "orders", IncrementalPathStats.Path.SAME_INSTANCE_SERVER,
                null);
        assertThat(IncrementalPathStats.snapshot(1L).get("ORDERS").path())
                .isEqualTo(IncrementalPathStats.Path.SAME_INSTANCE_SERVER);
        assertThat(IncrementalPathStats.pathCounts())
                .containsEntry(IncrementalPathStats.Path.SAME_INSTANCE_SERVER.code(), 1L)
                .doesNotContainKey(IncrementalPathStats.Path.STAGING_BULK.code());
        IncrementalPathStats.evictProject(1L);
        assertThat(IncrementalPathStats.snapshot(1L)).isEmpty();
    }

    @Test
    void perTargetThresholdsOverrideGlobalAndTargetTypes() {
        SyncProperties properties = new SyncProperties();
        assertThat(properties.incrementalBulkMinRowsFor(DatabaseType.DM)).isEqualTo(1_000);
        assertThat(properties.incrementalBulkMinRowsFor(DatabaseType.POSTGRESQL)).isZero();

        properties.getIncrementalBulkMinRowsByTarget().put("POSTGRESQL", 5_000);
        properties.getIncrementalBulkMinRowsByTarget().put("ORACLE", 0);
        assertThat(properties.incrementalBulkMinRowsFor(DatabaseType.POSTGRESQL)).isEqualTo(5_000);
        assertThat(properties.incrementalBulkMinRowsFor(DatabaseType.ORACLE)).isZero();
        assertThat(properties.incrementalBulkMinRowsFor(DatabaseType.DM)).isEqualTo(1_000);

        assertThat(properties.incrementalParallelMinRowsFor(DatabaseType.POSTGRESQL)).isZero();
        properties.setIncrementalParallelMinRows(10_000);
        assertThat(properties.incrementalParallelMinRowsFor(DatabaseType.POSTGRESQL))
                .isEqualTo(10_000);
        properties.getIncrementalParallelMinRowsByTarget().put("POSTGRESQL", 50_000);
        properties.getIncrementalParallelMinRowsByTarget().put("MYSQL", 0);
        assertThat(properties.incrementalParallelMinRowsFor(DatabaseType.POSTGRESQL))
                .isEqualTo(50_000);
        assertThat(properties.incrementalParallelMinRowsFor(DatabaseType.MYSQL)).isZero();
        assertThat(properties.incrementalParallelMinRowsFor(DatabaseType.ORACLE))
                .isEqualTo(10_000);
    }

    @Test
    void accumulatesPathTotalsAndKeepsLatestOutcome() {
        IncrementalPathStats.record(1L, "orders",
                IncrementalPathStats.Path.PARALLEL_BATCH, null, 120L, 80L, 2_000_000_000L);
        IncrementalPathStats.record(1L, "orders",
                IncrementalPathStats.Path.PARALLEL_BATCH, null, 30L, 10L, 500_000_000L);
        IncrementalPathStats.record(2L, "docs", IncrementalPathStats.Path.DIRECT_BATCH,
                IncrementalPathStats.Reason.BELOW_THRESHOLD, 5L, 5L, 100_000_000L);

        IncrementalPathStats.Decision latest =
                IncrementalPathStats.snapshot(1L).get("ORDERS");
        assertThat(latest.rowsRead()).isEqualTo(30L);
        assertThat(latest.rowsChanged()).isEqualTo(10L);
        assertThat(latest.durationNanos()).isEqualTo(500_000_000L);
        assertThat(IncrementalPathStats.pathTotals())
                .containsEntry(IncrementalPathStats.Path.PARALLEL_BATCH.code(),
                        new IncrementalPathStats.PathTotals(2L, 150L, 90L, 2_500_000_000L))
                .containsEntry(IncrementalPathStats.Path.DIRECT_BATCH.code(),
                        new IncrementalPathStats.PathTotals(1L, 5L, 5L, 100_000_000L));
        IncrementalPathStats.clear();
        assertThat(IncrementalPathStats.pathTotals()).isEmpty();
        assertThat(IncrementalPathStats.copyPhaseTotals()).isEmpty();
    }

    @Test
    void recordsParallelFallbackAndBackoffCounters() {
        IncrementalPathStats.recordParallelFallback();
        IncrementalPathStats.recordParallelBlocked();
        IncrementalPathStats.recordParallelBlocked();
        assertThat(IncrementalPathStats.parallelFallbackCount()).isEqualTo(1L);
        assertThat(IncrementalPathStats.parallelBlockedCount()).isEqualTo(2L);
        IncrementalPathStats.clear();
        assertThat(IncrementalPathStats.parallelFallbackCount()).isZero();
        assertThat(IncrementalPathStats.parallelBlockedCount()).isZero();
    }

    @Test
    void suggestsParallelThresholdOnlyWhenDisabledAndWindowsAreLarge() {
        IncrementalPathStats.record(7L, "orders", IncrementalPathStats.Path.COPY_PASSTHROUGH,
                null, 30_000L, 30_000L, 1_000_000L);
        IncrementalPathStats.record(7L, "small", IncrementalPathStats.Path.COPY_PASSTHROUGH,
                null, 2_000L, 2_000L, 1_000_000L);
        assertThat(IncrementalPathStats.recentWindowRows(7L)).containsExactly(30_000L, 2_000L);
        IncrementalPathStats.ThresholdSuggestion suggestion =
                IncrementalPathStats.parallelThresholdSuggestion(7L, 0);
        assertThat(suggestion).isNotNull();
        assertThat(suggestion.observedRows()).isEqualTo(30_000L);
        assertThat(suggestion.suggestedMinRows()).isEqualTo(15_000);
        assertThat(IncrementalPathStats.parallelThresholdSuggestion(7L, 15_000)).isNull();

        IncrementalPathStats.record(8L, "orders", IncrementalPathStats.Path.COPY_PASSTHROUGH,
                null, 19_999L, 19_999L, 1_000_000L);
        assertThat(IncrementalPathStats.parallelThresholdSuggestion(8L, 0)).isNull();
        assertThat(IncrementalPathStats.parallelThresholdSuggestion(null, 0)).isNull();
    }

    @Test
    void accumulatesParallelCopyPhaseTimings() {
        IncrementalPathStats.recordCopyPhase("setup", 1_000_000L);
        IncrementalPathStats.recordCopyPhase("copy", 5_000_000L);
        IncrementalPathStats.recordCopyPhase("merge", 2_000_000L);
        IncrementalPathStats.recordCopyPhase("copy", 3_000_000L);
        assertThat(IncrementalPathStats.copyPhaseTotals())
                .containsEntry("setup", new IncrementalPathStats.PhaseTotals(1L, 1_000_000L))
                .containsEntry("copy", new IncrementalPathStats.PhaseTotals(2L, 8_000_000L))
                .containsEntry("merge", new IncrementalPathStats.PhaseTotals(1L, 2_000_000L));
    }
}
