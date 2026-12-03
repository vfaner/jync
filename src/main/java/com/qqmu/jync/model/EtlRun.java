package com.qqmu.jync.model;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

import lombok.Getter;
import lombok.Setter;

/**
 * One finished ETL run.
 *
 * <p>ETL tasks are not projects, so their runs cannot live in {@code change_log}, whose
 * {@code project_id} is mandatory. The run history is its own table — created by
 * {@code ddl-auto=update} on upgrade — and the dashboard's ETL line is drawn from it: the count
 * of runs and the rows they wrote per hour. {@link EtlTask} keeps only the latest outcome.
 */
@Entity
@Table(name = "etl_run", indexes = {
        @Index(name = "idx_etl_run_time", columnList = "occurred_at"),
        @Index(name = "idx_etl_run_task_time", columnList = "etl_task_id, occurred_at"),
        @Index(name = "idx_etl_run_batch", columnList = "batch_run_id")
})
@Getter
@Setter
public class EtlRun {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** Nullable on purpose: deleting a task must not delete the history it left behind. */
    @Column(name = "etl_task_id")
    private Long etlTaskId;

    @Column(name = "affected_rows")
    private Integer affectedRows;

    /** Rows the extraction returned, including rows later skipped by the target. */
    @Column(name = "rows_read")
    private Long rowsRead;

    /** False when the run failed; the chart still counts it — an attempt is activity. */
    @Column(nullable = false)
    private Boolean success = true;

    /** True when the operator or the configured run-timeout stopped this run. */
    @Column(name = "canceled")
    private Boolean canceled = false;

    /** True when the trigger could not start because the task was busy or the queue was full. */
    @Column(name = "skipped")
    private Boolean skipped = false;

    @Column(name = "skip_reason", length = 256)
    private String skipReason;

    /** When the run started. Null for history rows written before this field existed. */
    @Column(name = "started_at")
    private Instant startedAt;

    /** Wall-clock duration; null for history rows written before this field existed. */
    @Column(name = "duration_ms")
    private Long durationMs;

    /** Manual run or cron firing. Null for history rows written before this field existed. */
    @Column(name = "trigger_type", length = 16)
    private String triggerType;

    /**
     * Groups the member runs of one batch execution. Null for standalone tasks and for rows
     * written before batch history existed.
     */
    @Column(name = "batch_run_id", length = 64)
    private String batchRunId;

    /** Completion time; the dashboard's 24-hour series keeps using this column. */
    @Column(name = "occurred_at", nullable = false)
    private Instant occurredAt;
}
