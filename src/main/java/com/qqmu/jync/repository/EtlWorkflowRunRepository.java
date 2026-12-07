package com.qqmu.jync.repository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlWorkflowRun;
import com.qqmu.jync.model.EtlWorkflowRunStatus;

@Transactional(readOnly = true)
public interface EtlWorkflowRunRepository extends JpaRepository<EtlWorkflowRun, Long> {

    List<EtlWorkflowRun> findByWorkflowIdOrderByIdDesc(Long workflowId, Pageable pageable);

    Optional<EtlWorkflowRun> findFirstByWorkflowIdOrderByIdDesc(Long workflowId);

    Optional<EtlWorkflowRun> findFirstByWorkflowIdAndStatusOrderByIdDesc(
            Long workflowId, EtlWorkflowRunStatus status);

    List<EtlWorkflowRun> findByStatus(EtlWorkflowRunStatus status);

    long countByWorkflowIdAndStatus(Long workflowId, EtlWorkflowRunStatus status);

    /**
     * Records a cancel request where the coordinator can see it, whichever node it runs on.
     * Only a RUNNING row is touched; a stale page posting an old run must stay a no-op.
     */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update EtlWorkflowRun r set r.cancelRequestedAt = :at "
            + "where r.id = :runId and r.status = :running and r.cancelRequestedAt is null")
    int requestCancel(@Param("runId") Long runId, @Param("running") EtlWorkflowRunStatus running,
                      @Param("at") Instant at);

    /** Lightweight flag read for the coordinator loop; no entity load per iteration. */
    boolean existsByIdAndCancelRequestedAtIsNotNull(Long runId);
}
