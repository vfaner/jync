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
import jakarta.persistence.UniqueConstraint;
import jakarta.persistence.Version;

import org.hibernate.annotations.JdbcType;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import lombok.Getter;
import lombok.Setter;

import com.qqmu.jync.model.type.LongTextJdbcType;

/**
 * Per-object incremental sync cursor — the durable state that makes restart-safe
 * resumption possible.
 *
 * <p>The cursor is advanced <em>only after</em> the corresponding rows have been
 * committed to the target database. If the tool dies in the window between the target
 * commit and the cursor update, the next run re-reads the same window and replays it;
 * because all data writes are idempotent upserts, the replay is harmless. This gives
 * at-least-once delivery with effectively-once results, which is what is achievable
 * without an XA transaction manager spanning two heterogeneous databases.
 *
 * @see com.qqmu.jync.service.sync.SyncEngine
 */
@Entity
@Table(name = "sync_progress",
        uniqueConstraints = @UniqueConstraint(name = "uk_progress_object",
                columnNames = {"project_id", "object_type", "object_name"}),
        indexes = @Index(name = "idx_progress_project", columnList = "project_id"))
@Getter
@Setter
public class SyncProgress {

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

    /**
     * High-watermark of the last successfully synchronized window: a timestamp in
     * ISO-8601, a numeric id, or a log offset depending on the strategy in use.
     * {@code null} means nothing has been synchronized yet, i.e. the next run is a
     * full initial load.
     */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "last_sync_value", length = Integer.MAX_VALUE)
    private String lastSyncValue;

    /** Column the cursor is read from, resolved once and cached here. */
    @Column(name = "cursor_column", length = 128)
    private String cursorColumn;

    /** Strategy that produced {@link #lastSyncValue}: TIMESTAMP, ROW_SCN, IDENTITY, FULL_COMPARE or NONE. */
    @Column(name = "cursor_strategy", length = 32)
    private String cursorStrategy;

    /**
     * Whether the initial full load of this table ran through the checkpointed keyset-chunked
     * path (true) or the single streamed read of a PK-less table (false — such a load cannot
     * resume, and the UI says so). {@code null} while no initial load has completed or when
     * chunking is switched off.
     */
    @Column(name = "resumable_load")
    private Boolean resumableLoad;
    /**
     * Why the last full load cannot resume mid-table: {@code KEYLESS} (no primary key),
     * {@code SMALL_TABLE} (single-pass fast path) or {@code STREAMED} (chunking off/unapplied).
     * Nullable and lenient: rows written before the column existed simply show the generic
     * hint, so this is auto-added to existing stores as a nullable column.
     */
    @jakarta.persistence.Column(name = "resume_unsupported_reason", length = 32)
    private String resumeUnsupportedReason;

    /** True once the initial full load for this object has completed. */
    @Column(name = "initial_load_done")
    private Boolean initialLoadDone = false;

    /**
     * True when the last completed full load could not establish a cursor — the cursor
     * column held no non-NULL value, or the source table was empty. Unlike a cleared
     * cursor (an operator asking for a reload, where {@code initialLoadDone} stays set),
     * this state must NOT re-run the full load on every poll: doing so re-upserts the whole
     * table forever, and for a keyless table is refused every cycle once the target holds
     * rows. Cleared by {@code clearCursor} so a manual reset still reloads.
     */
    @Column(name = "full_load_without_cursor")
    private Boolean fullLoadWithoutCursor = false;

    /**
     * Statistics-only estimate of the source table's row count, captured when a full load
     * starts. Null means the product had no usable statistics; the UI shows no percentage
     * rather than running COUNT(*) from a polling endpoint.
     */
    @Column(name = "full_load_total_rows")
    private Long fullLoadTotalRows;

    /** When the last successful initial/full load completed, even when it moved no rows. */
    @Column(name = "full_load_completed_at")
    private Instant fullLoadCompletedAt;

    @Column(name = "rows_synced_total")
    private Long rowsSyncedTotal = 0L;

    @Column(name = "last_sync_time")
    private Instant lastSyncTime;

    @Version
    @Column(name = "opt_version")
    private Long optVersion;
}
