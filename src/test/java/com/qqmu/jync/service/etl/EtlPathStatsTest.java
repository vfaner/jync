package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;

class EtlPathStatsTest {

    @BeforeEach
    @AfterEach
    void clear() {
        EtlPathStats.clear();
    }

    @Test
    void recordsLatestPathAndCumulativeTotals() {
        EtlPathStats.record(7L, EtlPathStats.Path.PG_COPY, null, 10L, 10L, 1_000_000_000L);
        EtlPathStats.record(8L, EtlPathStats.Path.BATCH_INSERT,
                EtlPathStats.Reason.FALLBACK, 5L, 4L, 500_000_000L);

        assertThat(EtlPathStats.snapshot(7L).path()).isEqualTo(EtlPathStats.Path.PG_COPY);
        assertThat(EtlPathStats.snapshot(8L).reason())
                .isEqualTo(EtlPathStats.Reason.FALLBACK);
        assertThat(EtlPathStats.pathCounts())
                .containsEntry("pg-copy", 1L)
                .containsEntry("batch-insert", 1L);
        assertThat(EtlPathStats.reasonCounts()).containsEntry("FALLBACK", 1L);
        assertThat(EtlPathStats.pathTotals().get("pg-copy"))
                .isEqualTo(new EtlPathStats.PathTotals(1L, 10L, 10L, 1_000_000_000L));
        assertThat(EtlPathStats.reasonTotals()).containsEntry("FALLBACK", 1L);

        EtlPathStats.record(7L, EtlPathStats.Path.PG_COPY, null, 20L, 20L, 2_000_000_000L);
        assertThat(EtlPathStats.pathTotals().get("pg-copy"))
                .isEqualTo(new EtlPathStats.PathTotals(2L, 30L, 30L, 3_000_000_000L));
        EtlPathStats.evictTask(7L);
        assertThat(EtlPathStats.snapshot(7L)).isNull();
    }

    @Test
    void batchParallelismDefaultsToOneAndClamps() {
        SyncProperties properties = new SyncProperties();
        assertThat(properties.getEtl().getBatchParallelism()).isEqualTo(1);
        properties.getEtl().setBatchParallelism(4);
        assertThat(properties.getEtl().getBatchParallelism()).isEqualTo(4);
        properties.getEtl().setBatchParallelism(99);
        assertThat(properties.getEtl().getBatchParallelism()).isEqualTo(8);
        properties.getEtl().setBatchParallelism(0);
        assertThat(properties.getEtl().getBatchParallelism()).isEqualTo(1);
    }

    @Test
    void selectionSupportsFallbackReplacement() {
        EtlPathStats.Selection selection = new EtlPathStats.Selection();
        selection.select(EtlPathStats.Path.PG_COPY, null);
        assertThat(selection.path()).isEqualTo(EtlPathStats.Path.PG_COPY);
        selection.fallback(EtlPathStats.Path.BATCH_INSERT, EtlPathStats.Reason.FALLBACK);
        assertThat(selection.path()).isEqualTo(EtlPathStats.Path.BATCH_INSERT);
        assertThat(selection.reason()).isEqualTo(EtlPathStats.Reason.FALLBACK);
    }
}
