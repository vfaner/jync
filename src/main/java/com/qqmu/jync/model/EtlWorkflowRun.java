package com.qqmu.jync.model;

import java.time.Instant;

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

/** One execution of a workflow DAG; the node states live in {@link EtlWorkflowNodeRun}. */
@Entity
@Table(name = "etl_workflow_run", indexes = {
        // 详情页按工作流取最近运行、变更日志按工作流+时间筛选、崩溃清扫按状态扫描
        @Index(name = "idx_etl_workflow_run_workflow", columnList = "workflow_id, id"),
        // Date-ranged trend queries filter one workflow and order/scan by start time.
        @Index(name = "idx_etl_workflow_run_workflow_started",
                columnList = "workflow_id, started_at"),
        @Index(name = "idx_etl_workflow_run_started", columnList = "started_at"),
        @Index(name = "idx_etl_workflow_run_status", columnList = "status")
})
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

    /** Null on legacy rows; display/API readers use this default instead of dereferencing null. */
    public EtlWorkflowRunStatus getStatusOrDefault() {
        return status == null ? EtlWorkflowRunStatus.RUNNING : status;
    }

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
