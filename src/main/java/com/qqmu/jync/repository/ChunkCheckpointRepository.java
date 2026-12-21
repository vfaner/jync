package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.dto.ChunkCheckpointTableRow;
import com.qqmu.jync.model.ChunkCheckpoint;

@Transactional(readOnly = true)
public interface ChunkCheckpointRepository extends JpaRepository<ChunkCheckpoint, Long> {

    /**
     * Every resume point of one table's in-flight load, across all ranges; the caller picks
     * each range's newest row (max {@code chunkIndex}) to decide where — or whether — to
     * continue.
     */
    List<ChunkCheckpoint> findByProjectIdAndTableName(Long projectId, String tableName);

    /** Every in-flight load of the project, for the detail page's progress panel. */
    List<ChunkCheckpoint> findByProjectId(Long projectId);

    /**
     * Status panel, aggregated in the database: one row per table instead of one per
     * committed chunk. The negative chunk index of a keyless walk's pre-first-page marker is
     * filtered out (it commits no rows and must not advance the panel).
     */
    @Query("select new com.qqmu.jync.dto.ChunkCheckpointTableRow(c.tableName, "
            + "sum(case when c.status = :rangeDone then 0L else 1L end), "
            + "sum(case when c.status = :rangeDone then 1L else 0L end), "
            + "sum(case when c.status = :chunk then coalesce(c.rowsCopied, 0) else 0 end), "
            + "max(case when c.status = :keyless then coalesce(c.rowsCopied, 0) else 0 end), "
            + "max(c.updatedAt), max(coalesce(c.rangeIndex, 0))) "
            + "from ChunkCheckpoint c "
            + "where c.projectId = :projectId "
            + "and (c.chunkIndex is null or c.chunkIndex >= 0) "
            + "group by c.tableName")
    List<ChunkCheckpointTableRow> findTableSummariesByProjectId(
            @Param("projectId") Long projectId,
            @Param("chunk") String chunk,
            @Param("rangeDone") String rangeDone,
            @Param("keyless") String keyless);

    @Transactional
    void deleteByProjectIdAndTableName(Long projectId, String tableName);

    /** Drops one table's resume points regardless of the stored spelling's case. */
    @Transactional
    @Modifying
    @Query("delete from ChunkCheckpoint c where c.projectId = :projectId "
            + "and lower(c.tableName) = lower(:tableName)")
    int deleteByProjectIdAndTableNameIgnoreCase(@Param("projectId") Long projectId,
                                                @Param("tableName") String tableName);

    /**
     * Drops one parallel range's resume rows. Used when the range is about to be reloaded
     * from its start: leaving the old {@code (rangeIndex, chunkIndex)} rows behind makes the
     * next checkpoint INSERT collide on the unique key, or (without it) lets a stale later
     * chunk seed a resume that skips rows.
     */
    @Transactional
    void deleteByProjectIdAndTableNameAndRangeIndex(Long projectId, String tableName,
                                                    Integer rangeIndex);

    /**
     * Drops every resume point of the project. Used when the project's endpoints change:
     * checkpoints describe chunk ranges of the OLD source and must not seed a load from
     * the new one.
     */
    @Transactional
    void deleteByProjectId(Long projectId);
}
