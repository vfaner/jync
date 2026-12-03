package com.qqmu.jync.model;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import jakarta.persistence.Version;

import org.hibernate.annotations.JdbcType;

import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import com.qqmu.jync.model.type.LongTextJdbcType;

/**
 * Intra-table resume point of a chunked initial full load.
 *
 * <p>A full load of a huge table used to be one table-long streamed read: a crash halfway
 * through meant re-reading the whole table on the next cycle, because progress was only
 * recorded once the table completed ({@link SyncProgress#getInitialLoadDone()}). With keyset
 * chunking each completed chunk persists the primary-key values of its last row here, so a
 * restarted load skips every chunk already committed and resumes at the next boundary. The
 * replayed partial chunk is harmless because all data writes are idempotent upserts.
 *
 * <p>A load is split into <em>ranges</em>: one range (index 0) when sequential, or one range
 * per parallel worker, each covering a disjoint slice of the primary-key span. Ranges complete
 * independently and out of order; a range that finishes writes a {@link #STATUS_RANGE_DONE}
 * row so a resumed load skips it entirely.
 *
 * <p>Rows are deleted once the table's load finishes; they only ever describe an in-flight
 * load.
 */
@Entity
@Table(name = "chunk_checkpoint",
        uniqueConstraints = @UniqueConstraint(name = "uk_chunk_checkpoint",
                columnNames = {"project_id", "table_name", "range_index", "chunk_index"}),
        indexes = @Index(name = "idx_chunk_checkpoint_table",
                columnList = "project_id, table_name"))
@Getter
@Setter
@NoArgsConstructor
public class ChunkCheckpoint {

    /** A completed chunk: {@code lastPkJson} holds the keyset boundary to resume after. */
    public static final String STATUS_CHUNK = "CHUNK";

    /** The whole range is committed; a resumed load skips it without reading anything. */
    public static final String STATUS_RANGE_DONE = "RANGE_DONE";

    /**
     * One committed page of a keyless table's OFFSET walk. There is no key boundary to store:
     * {@code rowsCopied} is the cumulative offset, and a restarted load derives its real resume
     * point from the target's row count instead — the checkpoint can lag the target by one page
     * when the process dies between a page's commit and this row's write.
     */
    public static final String STATUS_KEYLESS_CHUNK = "KEYLESS_CHUNK";

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "project_id", nullable = false)
    private Long projectId;

    @Column(name = "table_name", nullable = false, length = 256)
    private String tableName;

    /** Which slice of the key span this row belongs to; 0 for sequential loads. */
    @Column(name = "range_index", nullable = false)
    private Integer rangeIndex = 0;

    /**
     * Zero-based position of the chunk inside its range; resume continues at max+1.
     * {@code -1} is not a chunk: it marks a keyless walk that has started but not yet
     * committed its first page (see {@link #STATUS_KEYLESS_CHUNK}), so a crash there is not
     * mistaken for a target filled by someone else.
     */
    @Column(name = "chunk_index", nullable = false)
    private Integer chunkIndex;

    /**
     * Keyset boundary of this completed chunk: the primary-key values of its last row,
     * serialized as a JSON array so composite keys survive intact. Null on
     * {@link #STATUS_RANGE_DONE} rows.
     */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "last_pk_json", length = Integer.MAX_VALUE)
    private String lastPkJson;

    @Column(name = "rows_copied")
    private Integer rowsCopied = 0;

    /**
     * Inclusive lower bound of the parallel range this row belongs to ({@code lo} of
     * {@code (lo, hi]}). Null on sequential loads and on sampled ranges, whose bounds are
     * key tuples instead. A resumed parallel load re-splits the key
     * span with the current parallelism, so a saved range index alone does not identify the
     * slice it covered; when these bounds no longer match the recomputed range the
     * checkpoints are discarded and the table is reloaded instead of skipping rows.
     */
    @Column(name = "range_lower")
    private Long rangeLower;

    /** Inclusive upper bound of the parallel range; null on sequential loads. */
    @Column(name = "range_upper")
    private Long rangeUpper;

    /**
     * Lower bound of a {@link #rangeLower}/{@link #rangeUpper}-incompatible range — one whose
     * key is not a single integral column (a text/UUID key, or a composite key without an
     * integral leading column). The value is the boundary key tuple as JSON, so it round-trips
     * whatever type the key has; null means the range is unbounded below.
     */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "range_lower_key", length = Integer.MAX_VALUE)
    private String rangeLowerKey;

    /** Upper bound of the same sampled range as JSON; null means unbounded above. */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "range_upper_key", length = Integer.MAX_VALUE)
    private String rangeUpperKey;

    /**
     * The high-watermark the attempt that wrote this row captured when it started.
     *
     * <p>The prefix below a resume boundary was copied from that attempt's view of the source;
     * a row there that changed during the interruption was never re-read. The resumed load
     * therefore has to end at the <em>oldest</em> stored watermark, not at its own, or the next
     * incremental window starts after the change and never delivers it. Null on rows written
     * by a version that did not record it — those fall back to the current watermark.
     */
    @Column(name = "watermark", length = 512)
    private String watermark;

    /** {@link #STATUS_CHUNK}, {@link #STATUS_RANGE_DONE} or {@link #STATUS_KEYLESS_CHUNK}. */
    @Column(name = "status", nullable = false, length = 16)
    private String status = STATUS_CHUNK;

    @Column(name = "updated_at")
    private Instant updatedAt = Instant.now();

    @Version
    @Column(name = "opt_version")
    private Long optVersion;

    public ChunkCheckpoint(Long projectId, String tableName, int rangeIndex, int chunkIndex,
                           String lastPkJson, int rowsCopied, String status) {
        this(projectId, tableName, rangeIndex, chunkIndex, lastPkJson, rowsCopied, status,
                null, null);
    }

    /** Parallel-range form: carries the {@code (rangeLower, rangeUpper]} slice it covered. */
    public ChunkCheckpoint(Long projectId, String tableName, int rangeIndex, int chunkIndex,
                           String lastPkJson, int rowsCopied, String status,
                           Long rangeLower, Long rangeUpper) {
        this(projectId, tableName, rangeIndex, chunkIndex, lastPkJson, rowsCopied, status,
                rangeLower, rangeUpper, null, null);
    }

    /**
     * Sampled-range form: the slice bounds are key tuples (JSON), for keys the numeric
     * columns cannot express. {@code rangeLower}/{@code rangeUpper} stay null in this form.
     */
    public ChunkCheckpoint(Long projectId, String tableName, int rangeIndex, int chunkIndex,
                           String lastPkJson, int rowsCopied, String status,
                           Long rangeLower, Long rangeUpper,
                           String rangeLowerKey, String rangeUpperKey) {
        this.projectId = projectId;
        this.tableName = tableName;
        this.rangeIndex = rangeIndex;
        this.chunkIndex = chunkIndex;
        this.lastPkJson = lastPkJson;
        this.rowsCopied = rowsCopied;
        this.status = status;
        this.rangeLower = rangeLower;
        this.rangeUpper = rangeUpper;
        this.rangeLowerKey = rangeLowerKey;
        this.rangeUpperKey = rangeUpperKey;
        this.updatedAt = Instant.now();
    }
}
