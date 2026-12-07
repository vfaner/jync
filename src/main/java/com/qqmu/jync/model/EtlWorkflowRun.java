package com.qqmu.jync.model;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import lombok.Getter;
import lombok.Setter;

/** One execution of a workflow DAG; the node states live in {@link EtlWorkflowNodeRun}. */
@Entity
@Table(name = "etl_workflow_run")
@Getter
@Setter
public class EtlWorkflowRun {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "workflow_id", nullable = false)
    private Long workflowId;

    /** MANUAL or SCHEDULE; a plain string like {@code EtlRun.triggerType}. */
    @Column(name = "trigger_type", length = 16)
    private String triggerType;

    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(name = "status", length = 16)
    private EtlWorkflowRunStatus status = EtlWorkflowRunStatus.RUNNING;

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "finished_at")
    private Instant finishedAt;

    /**
     * Cross-node cancel marker. The coordinator may run on a different instance than the
     * page that received the click, so the request has to live in the metadata store, not
     * only in the receiving JVM.
     */
    @Column(name = "cancel_requested_at")
    private Instant cancelRequestedAt;
}
