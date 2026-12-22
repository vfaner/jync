package com.qqmu.jync.model;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

import lombok.Getter;
import lombok.Setter;

/**
 * One finished execution of an ETL batch.
 *
 * <p>{@link EtlRun} keeps one row per member task; this row is the batch-level history the
 * batch detail and change-log views need (start/end, member counts and aggregate rows). The id is
 * generated when the batch starts and copied to every member run, so the two views join even
 * when a member fails before the batch summary is written.
 */
@Entity
@Table(name = "etl_batch_run", indexes = {
        @Index(name = "idx_etl_batch_run_batch_time", columnList = "batch_id, started_at"),
        @Index(name = "idx_etl_batch_run_time", columnList = "started_at"),
        @Index(name = "idx_etl_batch_run_finished", columnList = "finished_at")
})
@Getter
@Setter
public class EtlBatchRun {

    /** Generated at start; also stored on each member's {@link EtlRun#getBatchRunId()}. */
    @Id
    @Column(name = "run_id", nullable = false, length = 64)
    private String runId;

    @Column(name = "batch_id", nullable = false)
    private Long batchId;

    @Column(name = "started_at", nullable = false)
    private Instant startedAt;

    @Column(name = "finished_at", nullable = false)
    private Instant finishedAt;

    @Column(name = "duration_ms", nullable = false)
    private Long durationMs;

    @Column(name = "trigger_type", nullable = false, length = 16)
    private String triggerType;

    /** False when at least one member failed or was skipped. */
    @Column(nullable = false)
    private Boolean success = true;

    /** True when the operator or the configured run-timeout stopped the batch. */
    @Column(nullable = false)
    private Boolean canceled = false;

    /** True when the trigger could not start because the batch was busy or the queue was full. */
    @Column(nullable = false)
    private Boolean skipped = false;

    @Column(name = "skip_reason", length = 256)
    private String skipReason;

    @Column(nullable = false)
    private Integer members;

    @Column(name = "ok_count", nullable = false)
    private Integer okCount;

    @Column(name = "failed_count", nullable = false)
    private Integer failedCount;

    @Column(name = "skipped_count", nullable = false)
    private Integer skippedCount;

    @Column(name = "rows_read", nullable = false)
    private Long rowsRead;

    @Column(name = "rows_written", nullable = false)
    private Long rowsWritten;

    /** Member worker count used by this run (1 when sequential). */
    @Column(name = "parallelism")
    private Integer parallelism;

    /** When this was a retry, the run whose failed/skipped members were selected. */
    @Column(name = "retry_of_run_id", length = 64)
    private String retryOfRunId;

    /**
     * No member succeeded. The run is a failure, not a partial success; the list and history
     * badges use this so an all-failed batch never reads as "partial".
     */
    public boolean isAllFailed() {
        return !Boolean.TRUE.equals(skipped)
                && !Boolean.TRUE.equals(canceled)
                && !Boolean.TRUE.equals(success)
                && (okCount == null || okCount == 0)
                && ((failedCount != null && failedCount > 0)
                    || (skippedCount != null && skippedCount > 0));
    }
}
