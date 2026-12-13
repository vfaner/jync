package com.qqmu.jync.model;

import java.time.Duration;
import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

import lombok.Getter;
import lombok.Setter;

/**
 * Live progress of one ETL execution, kept apart from the finished-run history.
 *
 * <p>Keys are {@code task:<id>} for a standalone task or a running batch member, and
 * {@code batch:<id>} for a batch aggregate. A row exists only while the run is live; finishing
 * deletes it. The heartbeat lets the monitor hide rows left behind by a killed node without
 * waiting for a separate cleanup job.
 */
@Entity
@Table(name = "etl_progress", indexes = {
        @Index(name = "idx_etl_progress_heartbeat", columnList = "heartbeat_at")
})
@Getter
@Setter
public class EtlProgress {

    @Id
    @Column(name = "progress_key", nullable = false, length = 64)
    private String progressKey;

    @Column(name = "task_id")
    private Long taskId;

    @Column(name = "batch_id")
    private Long batchId;

    @Column(name = "batch_run_id", length = 64)
    private String batchRunId;

    /** Identifies this execution; a cancellation row for an older token is ignored. */
    @Column(name = "run_token", length = 64)
    private String runToken;

    @Column(name = "cancel_requested_at")
    private Instant cancelRequestedAt;

    @Column(name = "cancel_reason", length = 64)
    private String cancelReason;

    @Column(name = "trigger_type", length = 16)
    private String triggerType;

    @Column(name = "started_at", nullable = false)
    private Instant startedAt;

    @Column(name = "heartbeat_at", nullable = false)
    private Instant heartbeatAt;

    @Column(name = "phase", length = 32)
    private String phase;

    @Column(name = "rows_read", nullable = false)
    private Long rowsRead = 0L;

    @Column(name = "rows_written", nullable = false)
    private Long rowsWritten = 0L;

    /** Batch rows: the member currently executing. */
    @Column(name = "current_task_id")
    private Long currentTaskId;

    @Column(name = "total_members")
    private Integer totalMembers;

    @Column(name = "completed_members")
    private Integer completedMembers;

    /** Batch aggregate rows from members already finished, before the current member. */
    @Column(name = "base_rows_read")
    private Long baseRowsRead = 0L;

    @Column(name = "base_rows_written")
    private Long baseRowsWritten = 0L;

    /** Elapsed wall clock for the live card; not persisted. */
    public long getElapsedMillis() {
        return Math.max(0L, Duration.between(startedAt, Instant.now()).toMillis());
    }

    public double getRowsPerSecond() {
        long elapsed = getElapsedMillis();
        return elapsed == 0L ? 0.0 : rowsWritten * 1000.0 / elapsed;
    }
}
