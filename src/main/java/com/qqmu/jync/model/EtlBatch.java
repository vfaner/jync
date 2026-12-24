package com.qqmu.jync.model;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import org.hibernate.annotations.JdbcType;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import lombok.Getter;
import lombok.Setter;

import com.qqmu.jync.model.type.LongTextJdbcType;

/**
 * A group of ETL tasks that share one source connection, one target connection and one cron.
 *
 * <p>Each member keeps its own extraction SQL, target table, write mode, resume key and
 * checkpoint; the batch exists so a database with fifty tables needs one schedule and one pair
 * of connection pools instead of fifty of each. Members run inside one executor slot, either
 * sequentially (parallelism 1) or with bounded member parallelism (2..8).
 */
@Entity
@Table(name = "etl_batch")
@Getter
@Setter
public class EtlBatch {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, length = 128)
    private String name;

    @Column(length = 512)
    private String description;

    @Column(name = "source_db_id", nullable = false)
    private Long sourceDbId;

    /**
     * The target id in the namespace selected by {@link #targetKind}: a database connection id
     * for JDBC, a Kafka target id for KAFKA.
     */
    @Column(name = "target_db_id", nullable = false)
    private Long targetDbId;

    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(name = "target_kind", length = 16)
    private EtlTargetKind targetKind = EtlTargetKind.JDBC;

    /** Null (old rows) means JDBC. */
    public EtlTargetKind getTargetKindOrDefault() {
        return targetKind == null ? EtlTargetKind.JDBC : targetKind;
    }

    /** Cron for the whole group; members carry no schedule of their own. */
    @Column(name = "cron_expression", length = 128)
    private String cronExpression;

    @Column(nullable = false)
    private Boolean enabled = false;

    /** Default for members created from the table list; each member may override it. */
    @Column(name = "timeout_seconds")
    private Integer timeoutSeconds;

    /**
     * Per-batch member worker override: null follows the global
     * {@code sync.etl.batch-parallelism}, 1 keeps sequential order, 2..8 runs members in
     * parallel. Clamped to 1..8 at execution and validated on save.
     */
    @Column(name = "parallelism")
    private Integer parallelism;

    @Column(name = "last_run_time")
    private Instant lastRunTime;

    @Column(name = "last_run_success")
    private Boolean lastRunSuccess;

    @JdbcType(LongTextJdbcType.class)
    @Column(name = "last_run_result", length = Integer.MAX_VALUE)
    private String lastRunResult;

    /**
     * The account that created this resource; {@code null} for rows written before v2.4.0.
     * Never bound from a form — see {@link com.qqmu.jync.service.auth.AccessGuard}.
     */
    @Column(name = "owner_username", length = 64)
    private String ownerUsername;

    @Column(name = "created_at")
    private Instant createdAt;

    @Column(name = "updated_at")
    private Instant updatedAt;

    @Version
    @Column(name = "opt_version")
    private Long optVersion;

    @PrePersist
    void onCreate() {
        Instant now = Instant.now();
        this.createdAt = now;
        this.updatedAt = now;
        if (this.enabled == null) {
            this.enabled = false;
        }
        if (this.targetKind == null) {
            this.targetKind = EtlTargetKind.JDBC;
        }
    }

    @PreUpdate
    void onUpdate() {
        this.updatedAt = Instant.now();
    }
}
