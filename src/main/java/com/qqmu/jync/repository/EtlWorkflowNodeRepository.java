package com.qqmu.jync.repository;

import java.util.Collection;
import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.EtlWorkflowNode;

@Transactional(readOnly = true)
public interface EtlWorkflowNodeRepository extends JpaRepository<EtlWorkflowNode, Long> {

    List<EtlWorkflowNode> findByWorkflowIdOrderByIdAsc(Long workflowId);

    /** All nodes of several workflows in one query, ordered for deterministic export. */
    List<EtlWorkflowNode> findByWorkflowIdInOrderByWorkflowIdAscIdAsc(
            Collection<Long> workflowIds);

    @Transactional

    void deleteByWorkflowId(Long workflowId);

    List<EtlWorkflowNode> findByTaskId(Long taskId);

    /** SCRIPT workflow nodes that run on a database connection. */
    List<EtlWorkflowNode> findByScriptConnectionId(Long scriptConnectionId);

    long countByWorkflowId(Long workflowId);

    /** The "N nodes" badges for a workflow list, in one grouped query. */
    interface WorkflowNodeCount {
        Long getWorkflowId();

        long getTotal();
    }

    @Query("select n.workflowId as workflowId, count(n) as total from EtlWorkflowNode n "
            + "where n.workflowId in :workflowIds group by n.workflowId")
    List<WorkflowNodeCount> countByWorkflowIds(
            @Param("workflowIds") Collection<Long> workflowIds);
}
