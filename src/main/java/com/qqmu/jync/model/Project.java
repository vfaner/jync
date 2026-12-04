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

import org.hibernate.annotations.JdbcType;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import lombok.Getter;
import lombok.Setter;

import com.qqmu.jync.model.type.LongTextJdbcType;

/** A source-to-target synchronization project. */
@Entity
@Table(name = "project")
@Getter
@Setter
public class Project {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, length = 128)
    private String name;

    @Column(length = 512)
    private String description;

    @Column(name = "source_db_id")
    private Long sourceDbId;

    /**
     * Null on every row written before Kafka sources existed; those are JDBC. Read through
     * {@link #getSourceKindOrDefault()} so a legacy row never reaches a null branch.
     */
    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(name = "source_kind", length = 16)
    private SyncSourceKind sourceKind;

    /** Set only when {@link #sourceKind} is {@code KAFKA}; the broker/security config. */
    @Column(name = "source_kafka_id")
    private Long sourceKafkaId;

    @Column(name = "target_db_id")
    private Long targetDbId;

    /**
     * Null on every row written before Redis targets existed; those are JDBC. New rows are
     * written with an explicit value, and the startup backfill fills the old ones in.
     */
    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(name = "target_kind", length = 16)
    private SyncTargetKind targetKind;

    /** Set only when {@link #targetKind} is {@code REDIS}. */
    @Column(name = "target_redis_id")
    private Long targetRedisId;

    /** Set only when {@link #targetKind} is {@code KAFKA}. */
    @Column(name = "target_kafka_id")
    private Long targetKafkaId;

    /** Serialized {@link com.qqmu.jync.dto.SyncConfig}. */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "sync_config", length = Integer.MAX_VALUE)
    private String syncConfig;

    /** True when the Quartz job for this project should be scheduled. */
    @Column(nullable = false)
    private Boolean enabled = false;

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

    /**
     * The kind to branch on. Null means the row predates Redis targets, which is JDBC; every
     * reader must go through this instead of {@link #getTargetKind()} so a legacy row never
     * reaches a null-check that turns into a {@code NullPointerException} or, worse, an
     * accidental Redis branch.
     */
    public SyncTargetKind getTargetKindOrDefault() {
        return targetKind == null ? SyncTargetKind.JDBC : targetKind;
    }

    /** Null (old rows) means JDBC. */
    public SyncSourceKind getSourceKindOrDefault() {
        return sourceKind == null ? SyncSourceKind.JDBC : sourceKind;
    }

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
