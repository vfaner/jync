package com.qqmu.jync.repository;

import java.util.List;
import java.util.Optional;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlWorkflowRun;
import com.qqmu.jync.model.EtlWorkflowRunStatus;

@Transactional(readOnly = true)
public interface EtlWorkflowRunRepository extends JpaRepository<EtlWorkflowRun, Long> {

    List<EtlWorkflowRun> findByWorkflowIdOrderByIdDesc(Long workflowId, Pageable pageable);

    Optional<EtlWorkflowRun> findFirstByWorkflowIdOrderByIdDesc(Long workflowId);

    List<EtlWorkflowRun> findByStatus(EtlWorkflowRunStatus status);

    long countByWorkflowIdAndStatus(Long workflowId, EtlWorkflowRunStatus status);
}
