package com.qqmu.jync.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import lombok.Getter;
import lombok.Setter;

/**
 * A dependency with an outcome gate: {@code SUCCESS} (the default) starts the target only after
 * the source succeeded, {@code FAILURE} powers compensation/notification branches, and
 * {@code ALWAYS} runs after either outcome.
 */
@Entity
@Table(name = "etl_workflow_edge", indexes = {
        @Index(name = "idx_etl_workflow_edge_workflow", columnList = "workflow_id, id")
})
@Getter
@Setter
public class EtlWorkflowEdge {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "workflow_id", nullable = false)
    private Long workflowId;

    @Column(name = "from_node_id", nullable = false)
    private Long fromNodeId;

    @Column(name = "to_node_id", nullable = false)
    private Long toNodeId;

    /** Null on rows created before 2.7.0; {@link #conditionOrDefault()} treats it as SUCCESS. */
    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(name = "edge_condition", length = 16)
    private EtlWorkflowEdgeCondition condition;

    public EtlWorkflowEdgeCondition conditionOrDefault() {
        return condition == null ? EtlWorkflowEdgeCondition.SUCCESS : condition;
    }
}
