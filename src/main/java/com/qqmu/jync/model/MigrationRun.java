package com.qqmu.jync.model;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

import org.hibernate.annotations.JdbcType;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import lombok.Getter;
import lombok.Setter;

import com.qqmu.jync.model.type.LongTextJdbcType;

/**
 * One dedicated-migration attempt.
 *
 * <p>Kept after its task is deleted, like {@link EtlRun}: the history is evidence of what was
 * copied. A run left {@code RUNNING} by a crash is marked {@code INTERRUPTED} at startup.
 */
@Entity
@Table(name = "migration_run", indexes = {
        @Index(name = "idx_migration_run_task_time",
                columnList = "migration_task_id, started_at"),
        // The daily retention pruner deletes by started_at alone; the composite index
        // above cannot serve that predicate (leftmost-prefix rule), so without this one
        // the prune degrades into a full table scan as the history grows.
        @Index(name = "idx_migration_run_time", columnList = "started_at")
})
@Getter
@Setter
public class MigrationRun {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** Nullable on purpose: deleting a task must not delete the history it left behind. */
    @Column(name = "migration_task_id")
    private Long migrationTaskId;

    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(nullable = false, length = 16)
    private MigrationRunStatus status;

    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(name = "trigger_type", nullable = false, length = 16)
    private MigrationRunTrigger triggerType;

    /**
     * The JVM instance that started this run. Startup recovery marks a RUNNING row
     * INTERRUPTED only when it belongs to this node (or predates the column, so it cannot
     * belong to anyone): another node's live run must not be rewritten as failed.
     */
    @Column(name = "run_node", length = 64)
    private String runNode;

    @Column(name = "started_at", nullable = false)
    private Instant startedAt;

    @Column(name = "finished_at")
    private Instant finishedAt;

    @Column(name = "indices_total", nullable = false)
    private int indicesTotal;

    @Column(name = "indices_succeeded", nullable = false)
    private int indicesSucceeded;

    @Column(name = "indices_failed", nullable = false)
    private int indicesFailed;

    @Column(name = "documents_read", nullable = false)
    private long documentsRead;

    @Column(name = "documents_written", nullable = false)
    private long documentsWritten;

    @Column(name = "current_index", length = 255)
    private String currentIndex;

    @JdbcType(LongTextJdbcType.class)
    @Column(length = Integer.MAX_VALUE)
    private String message;
}
