package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.dto.ChunkCheckpointStatusRow;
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

    /** Status-panel projection: no resume LOBs. */
    @Query("select new com.qqmu.jync.dto.ChunkCheckpointStatusRow(c.tableName, c.rangeIndex, "
            + "c.chunkIndex, c.rowsCopied, c.status, c.updatedAt) from ChunkCheckpoint c "
            + "where c.projectId = :projectId")
    List<ChunkCheckpointStatusRow> findStatusRowsByProjectId(@Param("projectId") Long projectId);

    @Transactional
    void deleteByProjectIdAndTableName(Long projectId, String tableName);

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
