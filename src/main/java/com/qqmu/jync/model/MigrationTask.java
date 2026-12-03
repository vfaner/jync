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
 * One dedicated-migration job: a source connection, a target connection and type-specific
 * options. It runs manually or on its own cron, never through the real-time scheduler or ETL.
 */
@Entity
@Table(name = "migration_task")
@Getter
@Setter
public class MigrationTask {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, length = 128)
    private String name;

    @Column(length = 512)
    private String description;

    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(nullable = false, length = 32)
    private MigrationType type;

    @Column(name = "source_connection_id", nullable = false)
    private Long sourceConnectionId;

    @Column(name = "target_connection_id", nullable = false)
    private Long targetConnectionId;

    /** The handler owns this shape; the generic module only stores and displays it. */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "options_json", nullable = false, length = Integer.MAX_VALUE)
    private String optionsJson;

    /** Optional cron expression; blank means manual-only. */
    @Column(name = "cron_expression", length = 128)
    private String cronExpression;

    @Column(nullable = false)
    private Boolean enabled = false;

    /** Per-run wall-clock limit in seconds; null or 0 means no limit. */
    @Column(name = "timeout_seconds")
    private Integer timeoutSeconds;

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
    }

    @PreUpdate
    void onUpdate() {
        this.updatedAt = Instant.now();
    }
}
