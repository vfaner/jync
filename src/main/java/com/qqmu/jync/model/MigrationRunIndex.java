package com.qqmu.jync.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

import org.hibernate.annotations.JdbcType;

import com.qqmu.jync.model.type.LongTextJdbcType;

import lombok.Getter;
import lombok.Setter;

/**
 * One index/collection result inside a dedicated-migration run.
 *
 * <p>The run row keeps aggregate counters; this table is the durable per-index evidence the
 * history page needs (which index failed, how many documents it moved and why).
 */
@Entity
@Table(name = "migration_run_index", indexes = {
        @Index(name = "idx_migration_run_index_run", columnList = "run_id")
})
@Getter
@Setter
public class MigrationRunIndex {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "run_id", nullable = false)
    private Long runId;

    @Column(name = "source_index", nullable = false, length = 255)
    private String sourceIndex;

    @Column(name = "target_index", length = 255)
    private String targetIndex;

    @Column(nullable = false, length = 16)
    private String status;

    @Column(name = "documents_read", nullable = false)
    private long documentsRead;

    @Column(name = "documents_written", nullable = false)
    private long documentsWritten;

    @JdbcType(LongTextJdbcType.class)
    @Column(length = Integer.MAX_VALUE)
    private String message;
}
