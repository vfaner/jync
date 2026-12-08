package com.qqmu.jync.repository;

import java.util.Collection;
import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlWorkflowNodeRun;

@Transactional(readOnly = true)
public interface EtlWorkflowNodeRunRepository extends JpaRepository<EtlWorkflowNodeRun, Long> {

    List<EtlWorkflowNodeRun> findByRunIdOrderByIdAsc(Long runId);

    @Transactional
    void deleteByRunId(Long runId);

    /**
     * Bulk delete for the change-log date purge; the workflow run rows are removed in the
     * same transaction so a node row never outlives its run. A non-empty id list only.
     */
    @Transactional
    @Modifying
    @Query("delete from EtlWorkflowNodeRun n where n.runId in :runIds")
    int deleteByRunIdIn(@Param("runIds") Collection<Long> runIds);
}
