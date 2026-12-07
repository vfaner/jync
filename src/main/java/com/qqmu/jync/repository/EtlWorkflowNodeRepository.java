package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlWorkflowNode;

@Transactional(readOnly = true)
public interface EtlWorkflowNodeRepository extends JpaRepository<EtlWorkflowNode, Long> {

    List<EtlWorkflowNode> findByWorkflowIdOrderByIdAsc(Long workflowId);

    @Transactional

    void deleteByWorkflowId(Long workflowId);

    List<EtlWorkflowNode> findByTaskId(Long taskId);

    long countByWorkflowId(Long workflowId);
}
