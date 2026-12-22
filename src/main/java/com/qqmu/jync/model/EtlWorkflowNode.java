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

import org.hibernate.annotations.JdbcType;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import lombok.Getter;
import lombok.Setter;

import com.qqmu.jync.model.type.LongTextJdbcType;

/**
 * One DAG node: an ETL task, a condition, a script or a notification, plus its canvas
 * position.
 *
 * <p>{@code task_id} stays NOT NULL because the table predates node kinds and metadata
 * upgrades only add columns: non-task nodes store {@code 0} there. Every read path checks
 * {@link #kindOrDefault()} first, so the placeholder is never resolved as a task.
 */
@Entity
@Table(name = "etl_workflow_node", indexes = {
        // Loading a graph, deleting a saved graph and the monitor all filter by workflow.
        @Index(name = "idx_etl_workflow_node_workflow", columnList = "workflow_id, id")
})
@Getter
@Setter
public class EtlWorkflowNode {

    /** Sentinel stored in {@code task_id} for built-in nodes. */
    public static final long NO_TASK = 0L;

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "workflow_id", nullable = false)
    private Long workflowId;

    /** Null on rows written before node kinds; reads as {@link EtlWorkflowNodeKind#TASK}. */
    @Enumerated(EnumType.STRING)
    @JdbcTypeCode(SqlTypes.VARCHAR)
    @Column(name = "node_kind", length = 16)
    private EtlWorkflowNodeKind kind = EtlWorkflowNodeKind.TASK;

    @Column(name = "task_id", nullable = false)
    private Long taskId;

    /** Optional per-node display name; null falls back to the task name / kind label. */
    @Column(name = "node_name", length = 64)
    private String nodeName;

    /** CONDITION: a numeric predicate such as {@code rowsWritten > 0}. */
    @Column(name = "condition_expr", length = 500)
    private String conditionExpr;

    /** SCRIPT: the connection the statement runs on. */
    @Column(name = "script_connection_id")
    private Long scriptConnectionId;

    /** QUERY: variable name receiving the first column of the first returned row. */
    @Column(name = "query_output_name", length = 64)
    private String queryOutputName;

    /** WAIT/WAIT_UNTIL: delay or poll interval in seconds (1..86400). */
    @Column(name = "delay_seconds")
    private Integer delaySeconds;

    /** WAIT_UNTIL: maximum total wait time in seconds (1..86400). */
    @Column(name = "timeout_seconds")
    private Integer timeoutSeconds;

    /** SCRIPT/QUERY: one SQL statement (the driver's multi-statement support still applies). */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "script_sql", length = Integer.MAX_VALUE)
    private String scriptSql;

    /** HTTP: request method (POST/PUT/PATCH/DELETE/GET). */
    @Column(name = "http_method", length = 10)
    private String httpMethod;

    /** HTTP: optional comma-separated exact success statuses; blank means any 2xx. */
    @Column(name = "http_expect_status", length = 64)
    private String httpExpectStatus;

    /** HTTP: optional output variable name and JSON dotted path to extract from the response. */
    @Column(name = "http_extract_name", length = 64)
    private String httpExtractName;

    @Column(name = "http_extract_path", length = 256)
    private String httpExtractPath;

    /** HTTP: optional JSON path assertion and its expected string value. */
    @Column(name = "http_assert_path", length = 256)
    private String httpAssertPath;

    @Column(name = "http_assert_value", length = 512)
    private String httpAssertValue;

    /** NOTIFY: AUTO (own webhook generic / global channel format), GENERIC or product format. */
    @Column(name = "notify_format", length = 16)
    private String notifyFormat;

    /** NOTIFY: WEBHOOK (default) or EMAIL. */
    @Column(name = "notify_channel", length = 16)
    private String notifyChannel;

    /** When true the node is skipped and treated as success (useful for temporary bypass). */
    @Column(name = "bypassed")
    private Boolean bypassed = false;

    /** HTTP: target URL; {@code ${workflow}}, {@code ${run}} and {@code ${status}} expand. */
    @Column(name = "http_url", length = 2048)
    private String httpUrl;

    /**
     * HTTP: optional request headers (ciphertext, e.g. Authorization tokens). Never rendered
     * back into the editor and never exported.
     */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "http_headers_enc", length = Integer.MAX_VALUE)
    private String httpHeadersEnc;

    /** HTTP: request body (JSON/text); template variables expand like notify messages. */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "http_body", length = Integer.MAX_VALUE)
    private String httpBody;

    /** SET_VAR: variable name (same identifier rules as a query output variable). */
    @Column(name = "var_name", length = 64)
    private String varName;

    /** SET_VAR: value template; supports workflow/run/status/var.* placeholders. */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "var_value", length = Integer.MAX_VALUE)
    private String varValue;

    /** NOTIFY: message text; {@code ${workflow}}, {@code ${run}} and {@code ${status}} expand. */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "notify_message", length = Integer.MAX_VALUE)
    private String notifyMessage;

    /**
     * NOTIFY: optional per-node webhook, ciphertext (see {@code CryptoUtil}). Never rendered
     * back into the editor and never exported; null falls back to the alerting settings'
     * channel. A URL is a credential, so it travels like the alert webhook does.
     */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "notify_webhook_url_enc", length = Integer.MAX_VALUE)
    private String notifyWebhookUrlEnc;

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

    public boolean bypassedOrDefault() {
        return Boolean.TRUE.equals(bypassed);
    }

    public EtlWorkflowNodeKind kindOrDefault() {
        return kind == null ? EtlWorkflowNodeKind.TASK : kind;
    }

    /** Null on pre-kind rows, which are always TASK. */
    public boolean isTask() {
        return kindOrDefault() == EtlWorkflowNodeKind.TASK;
    }
}
