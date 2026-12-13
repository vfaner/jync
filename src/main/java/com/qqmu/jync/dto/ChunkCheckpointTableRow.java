package com.qqmu.jync.dto;

import java.time.Instant;

/**
 * One table's chunk checkpoints summed in the database.
 *
 * <p>The status panel polls every few seconds while a full load runs, and a large table can
 * leave thousands of checkpoint rows (one per committed chunk). Loading them all to add up
 * four numbers was the dominant metadata-store read on a wide project; the aggregation now
 * happens in SQL and the poll transfers one row per table.
 *
 * <p>{@code chunks}/{@code rangesDone}/{@code keyedRows} are sums, {@code keylessRows} is a
 * maximum (a keyless walk stores the cumulative offset, not the page size), and
 * {@code maxRangeIndex} feeds the "parallel" badge.
 */
public record ChunkCheckpointTableRow(String tableName, Long chunks, Long rangesDone,
                                      Long keyedRows, Integer keylessRows,
                                      Instant lastUpdatedAt, Integer maxRangeIndex) {
}
