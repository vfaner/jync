package com.qqmu.jync.repository;

import java.util.Collection;
import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlWorkflowEdge;

@Transactional(readOnly = true)
public interface EtlWorkflowEdgeRepository extends JpaRepository<EtlWorkflowEdge, Long> {

    List<EtlWorkflowEdge> findByWorkflowIdOrderByIdAsc(Long workflowId);

    /** All edges of several workflows in one query, ordered for deterministic export. */
    List<EtlWorkflowEdge> findByWorkflowIdInOrderByWorkflowIdAscIdAsc(
            Collection<Long> workflowIds);

    @Transactional

    void deleteByWorkflowId(Long workflowId);
}
