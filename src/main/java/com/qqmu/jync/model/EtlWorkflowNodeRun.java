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

/**
 * The state of one node in one workflow run.
 *
 * <p>{@code errorMessage} carries the node's failure reason so the monitor can show it without
 * opening the task's run history; {@code etlRunId} links into that history for the full log.
 */
@Entity
@Table(name = "etl_workflow_node_run", indexes = {
        // 监控卡每 5 秒按 run_id 读一次节点行；没有索引时是一次全表扫描。
        @Index(name = "idx_etl_workflow_node_run_run", columnList = "run_id, id")
})
@Getter
@Setter
public class EtlWorkflowNodeRun {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "run_id", nullable = false)
    private Long runId;

    @Column(name = "node_id", nullable = false)
    private Long nodeId;

    @Column(name = "task_id", nullable = false)
    private Long taskId;

    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(name = "status", length = 16)
    private EtlWorkflowNodeStatus status = EtlWorkflowNodeStatus.WAITING;

    /** Null on legacy rows; display/API readers use this default instead of dereferencing null. */
    public EtlWorkflowNodeStatus getStatusOrDefault() {
        return status == null ? EtlWorkflowNodeStatus.WAITING : status;
    }

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "finished_at")
    private Instant finishedAt;

    @Column(name = "error_message", length = 2000)
    private String errorMessage;

    /**
     * Outcome of a built-in node, as an i18n key with a comma-joined argument tail (the same
     * convention {@code errorMessage} uses for {@code key:suffix}). Currently only SCRIPT
     * nodes write it: {@code wf.node.script.result:<updateCount>,<elapsedMs>}, a negative
     * count meaning the driver reported none (DDL or a SELECT).
     */
    @Column(name = "detail", length = 200)
    private String detail;

    @Column(name = "etl_run_id")
    private Long etlRunId;

    /** Built-in node output variables as a small JSON object, e.g. {"value":"42"}. */
    @Column(name = "output_vars", length = 4000)
    private String outputVars;

    /**
     * Fingerprint of the built-in node's execution-definition at the time it ran. Resume and
     * rerun reuse a previous SUCCESS only when the definition is unchanged, so editing a
     * SCRIPT/HTTP/CONDITION node (which keeps its node id across saves) re-executes it.
     * Null for TASK nodes and for rows written before this column existed.
     */
    @Column(name = "definition_hash", length = 64)
    private String definitionHash;
}
