package com.qqmu.jync.repository;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlWorkflowNodeRun;

@Transactional(readOnly = true)
public interface EtlWorkflowNodeRunRepository extends JpaRepository<EtlWorkflowNodeRun, Long> {

    List<EtlWorkflowNodeRun> findByRunIdOrderByIdAsc(Long runId);

    @Transactional

    void deleteByRunId(Long runId);
}
