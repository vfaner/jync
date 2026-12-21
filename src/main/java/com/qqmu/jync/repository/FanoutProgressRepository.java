package com.qqmu.jync.repository;

import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.FanoutProgress;
import com.qqmu.jync.model.ObjectType;

@Transactional(readOnly = true)
public interface FanoutProgressRepository extends JpaRepository<FanoutProgress, Long> {

    Optional<FanoutProgress> findByProjectIdAndTargetDbIdAndObjectTypeAndObjectName(
            Long projectId, Long targetDbId, ObjectType objectType, String objectName);

    List<FanoutProgress> findByProjectIdAndTargetDbId(Long projectId, Long targetDbId);

    List<FanoutProgress> findByProjectId(Long projectId);

    @Transactional
    void deleteByProjectIdAndTargetDbId(Long projectId, Long targetDbId);

    /** Drops one table's per-target projection progress when the table is removed. */
    @Transactional
    @Modifying
    @Query("delete from FanoutProgress p where p.projectId = :projectId "
            + "and lower(p.objectName) = lower(:objectName)")
    int deleteByProjectIdAndObjectNameIgnoreCase(@Param("projectId") Long projectId,
                                                 @Param("objectName") String objectName);

    @Transactional
    void deleteByProjectId(Long projectId);
}
