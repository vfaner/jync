package com.qqmu.jync.repository;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;

import com.qqmu.jync.dto.ChunkCheckpointTableRow;
import com.qqmu.jync.model.ChunkCheckpoint;

/**
 * The status panel's per-table aggregation must be evaluated by the database: the panel is
 * polled every few seconds, and loading one row per committed chunk was the dominant
 * metadata-store read on a wide project. Sum/max semantics (and the keyless marker filter)
 * live in the query now, so they are pinned here rather than on mocks.
 */
@DataJpaTest
class ChunkCheckpointSummaryTest {

    @Autowired private ChunkCheckpointRepository repository;

    @Test
    void sumsKeyedChunksAndRangesAndKeepsTheKeylessOffsetAsAMaximum() {
        repository.saveAll(List.of(
                checkpoint(7L, "ORDERS", 0, 0, 30, ChunkCheckpoint.STATUS_CHUNK),
                checkpoint(7L, "ORDERS", 0, 1, 20, ChunkCheckpoint.STATUS_CHUNK),
                checkpoint(7L, "ORDERS", 0, 2, 0, ChunkCheckpoint.STATUS_RANGE_DONE),
                checkpoint(7L, "EVENTS", 0, -1, 0, ChunkCheckpoint.STATUS_KEYLESS_CHUNK),
                checkpoint(7L, "EVENTS", 0, 0, 100, ChunkCheckpoint.STATUS_KEYLESS_CHUNK),
                checkpoint(7L, "EVENTS", 1, 1, 200, ChunkCheckpoint.STATUS_KEYLESS_CHUNK),
                // Another project's row must not leak into the summary.
                checkpoint(8L, "ORDERS", 0, 0, 999, ChunkCheckpoint.STATUS_CHUNK)));

        List<ChunkCheckpointTableRow> rows = repository.findTableSummariesByProjectId(
                7L, ChunkCheckpoint.STATUS_CHUNK, ChunkCheckpoint.STATUS_RANGE_DONE,
                ChunkCheckpoint.STATUS_KEYLESS_CHUNK);

        assertThat(rows).extracting(ChunkCheckpointTableRow::tableName)
                .containsExactlyInAnyOrder("ORDERS", "EVENTS");
        ChunkCheckpointTableRow orders = rows.stream()
                .filter(row -> row.tableName().equals("ORDERS")).findFirst().orElseThrow();
        assertThat(orders.chunks()).isEqualTo(2L);
        assertThat(orders.rangesDone()).isEqualTo(1L);
        assertThat(orders.keyedRows()).isEqualTo(50L);
        assertThat(orders.keylessRows()).isZero();
        assertThat(orders.maxRangeIndex()).isZero();
        assertThat(orders.lastUpdatedAt()).isNotNull();

        ChunkCheckpointTableRow events = rows.stream()
                .filter(row -> row.tableName().equals("EVENTS")).findFirst().orElseThrow();
        // The negative index is the keyless walk's pre-first-page marker: it is not a chunk.
        assertThat(events.chunks()).isEqualTo(2L);
        assertThat(events.rangesDone()).isZero();
        assertThat(events.keyedRows()).isZero();
        // A keyless walk stores the cumulative offset, so the newest row is the total.
        assertThat(events.keylessRows()).isEqualTo(200);
        assertThat(events.maxRangeIndex()).isEqualTo(1);
    }

    private static ChunkCheckpoint checkpoint(Long projectId, String table, int range,
                                              int chunk, int rows, String status) {
        return new ChunkCheckpoint(projectId, table, range, chunk, null, rows, status);
    }
}
