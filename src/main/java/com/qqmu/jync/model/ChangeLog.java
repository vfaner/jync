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
import com.qqmu.jync.util.DurationFormat;

/** An audit record of one change applied to the target database. */
@Entity
@Table(name = "change_log", indexes = {
        @Index(name = "idx_changelog_project", columnList = "project_id"),
        @Index(name = "idx_changelog_time", columnList = "occurred_at"),
        // AI 摘要的 24 小时窗口按 success 分组计数；没有这个复合索引时窗口内每行都要
        // 回表判断 success，高吞吐 CDC 下成本可观。ddl-auto=update 对新库自动建。
        @Index(name = "idx_changelog_success_time", columnList = "success, occurred_at"),
        // 项目性能页每 10s 按 project_id 等值 + occurred_at 范围聚合；复合索引让两者一起走索引，
        // 避免 H2 在「扫该项目全部历史」与「扫时间窗内所有项目」之间二选一。ddl-auto=update 自动建。
        @Index(name = "idx_changelog_project_time", columnList = "project_id, occurred_at"),
        // Startup backfill looks for rows with a resolution status but no details hash; without
        // this the boot scan walks the whole retained history (180 days).
        @Index(name = "idx_changelog_resolution_hash",
                columnList = "resolution_status, details_hash")
})
@Getter
@Setter
public class ChangeLog {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "project_id", nullable = false)
    private Long projectId;

    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(name = "object_type", nullable = false, length = 32)
    private ObjectType objectType;

    @Column(name = "object_name", length = 256)
    private String objectName;

    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(name = "change_type", nullable = false, length = 16)
    private ChangeType changeType;

    @Column(name = "affected_rows")
    private Integer affectedRows;

    @JdbcType(LongTextJdbcType.class)
    @Column(length = Integer.MAX_VALUE)
    private String details;

    /**
     * SHA-256 of {@link #details} on the rows that carry a skipped-DDL task; null elsewhere.
     *
     * <p>The DDL-task queries must match a statement, but {@code details} is a large text
     * column and comparing it is expensive and not portable across stores. Releases before 2.6
     * stored it as a PostgreSQL {@code oid} large object, where {@code = ?} compared object ids
     * and {@code like} did not even compile; stores upgraded by 2.6 are converted to
     * {@code text} by {@code PostgresLobMigration}. A hash is a plain {@code varchar}, so the
     * identity predicate is the same SQL on every metadata store. Maintained by
     * {@code SyncStateWriter#recordSkippedDdl}; rows written before the column existed are
     * filled by {@code ChangeLogDdlHashBackfill} at startup.
     */
    @Column(name = "details_hash", length = 64)
    private String detailsHash;

    /** True when the change was applied successfully. */
    @Column(nullable = false)
    private Boolean success = true;

    @Column(name = "duration_ms")
    private Long durationMs;

    @Column(name = "occurred_at", nullable = false)
    private Instant occurredAt;

    // ── DDL 待办任务 ────────────────────────────────────────────────────────────
    // A skipped CDC DDL is not just an audit line: it opens a task an administrator must
    // close (execute the DDL on the target, then replay the gap). These columns stay null
    // on every ordinary audit row, so history and the retention pruner are unaffected.

    public static final String RESOLUTION_PENDING = "PENDING";
    public static final String RESOLUTION_PROCESSED = "PROCESSED";
    public static final String RESOLUTION_FAILED = "FAILED";

    /** Null for ordinary rows; {@link #RESOLUTION_PENDING} until both steps are done. */
    @Column(name = "resolution_status", length = 16)
    private String resolutionStatus;

    @Column(name = "ddl_executed")
    private Boolean ddlExecuted;

    @Column(name = "replay_done")
    private Boolean replayDone;

    /** Editable statement for the target; pre-filled with the source DDL. */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "target_ddl_sql", length = Integer.MAX_VALUE)
    private String targetDdlSql;

    /** Bounds of the window in which the new column's values were not replicated. */
    @Column(name = "gap_start_file", length = 128)
    private String gapStartFile;
    @Column(name = "gap_start_pos")
    private Long gapStartPos;
    @Column(name = "gap_end_file", length = 128)
    private String gapEndFile;
    @Column(name = "gap_end_pos")
    private Long gapEndPos;

    /** Tables touched during the gap, used by the table-scoped replay. */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "affected_tables", length = Integer.MAX_VALUE)
    private String affectedTables;

    @Column(name = "handled_by", length = 128)
    private String handledBy;
    @Column(name = "handled_at")
    private Instant handledAt;
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "error_detail", length = Integer.MAX_VALUE)
    private String errorDetail;

    /**
     * The duration as a human label for the change-log table ({@code 99550 ms} → {@code 1m 39s}).
     * Hibernate maps this entity by field, so this getter adds no column.
     */
    public String getDurationLabel() {
        return durationMs == null ? null : DurationFormat.format(durationMs);
    }

    public static ChangeLog of(Long projectId, ObjectType objectType, String objectName,
                              ChangeType changeType, String details) {
        ChangeLog log = new ChangeLog();
        log.projectId = projectId;
        log.objectType = objectType;
        log.objectName = objectName;
        log.changeType = changeType;
        log.details = details;
        log.occurredAt = Instant.now();
        return log;
    }
}
