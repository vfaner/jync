package com.qqmu.jync.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;

import org.hibernate.annotations.JdbcType;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import lombok.Getter;
import lombok.Setter;

import com.qqmu.jync.model.type.LongTextJdbcType;

/**
 * Last-known definition of a source object, serialized as JSON.
 *
 * <p>Structural change detection diffs the live source metadata against these rows.
 * Because the snapshot is durable, structural changes that happened while the tool was
 * down are discovered on the next run rather than lost.
 */
@Entity
@Table(name = "metadata_snapshot",
        uniqueConstraints = @UniqueConstraint(name = "uk_snapshot_object",
                columnNames = {"project_id", "object_type", "object_name"}),
        indexes = @Index(name = "idx_snapshot_project", columnList = "project_id"))
@Getter
@Setter
public class MetadataSnapshot {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "project_id", nullable = false)
    private Long projectId;

    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(name = "object_type", nullable = false, length = 32)
    private ObjectType objectType;

    @Column(name = "object_name", nullable = false, length = 256)
    private String objectName;

    @JdbcType(LongTextJdbcType.class)
    @Column(name = "snapshot_json", length = Integer.MAX_VALUE)
    private String snapshotJson;

    /** Hash of {@link #snapshotJson}, compared first to avoid parsing unchanged objects. */
    @Column(name = "content_hash", length = 64)
    private String contentHash;
}
