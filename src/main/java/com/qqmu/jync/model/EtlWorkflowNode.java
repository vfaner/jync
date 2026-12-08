package com.qqmu.jync.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import lombok.Getter;
import lombok.Setter;

/** One DAG node: a reference to an ETL task plus its canvas position. */
@Entity
@Table(name = "etl_workflow_node")
@Getter
@Setter
public class EtlWorkflowNode {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "workflow_id", nullable = false)
    private Long workflowId;

    @Column(name = "task_id", nullable = false)
    private Long taskId;

    /** Canvas coordinates of the editor; the engine ignores them. */
    @Column(name = "pos_x")
    private Integer posX;

    @Column(name = "pos_y")
    private Integer posY;

    /**
     * Retries after the first failed attempt (0..10, clamped when saved). Old rows carry
     * null, which the engine reads as 0.
     */
    @Column(name = "retry_count")
    private Integer retryCount = 0;
}
