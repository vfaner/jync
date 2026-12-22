package com.qqmu.jync.dto;

import java.util.ArrayList;
import java.util.List;

import lombok.Getter;
import lombok.Setter;

/**
 * The canvas editor's save payload, also the shape of the JSON export/import.
 *
 * <p>Nodes carry a form-local {@code key} because a brand-new node has no id yet; edges refer
 * to those keys. Exported JSON replaces task ids with task names so a workflow moves between
 * instances the same way the CSV templates do.
 */
@Getter
@Setter
public class EtlWorkflowForm {

    private Long id;
    private String name;
    private String description;
    private String cronExpression;
    private boolean enabled;
    /** SKIP (default) or QUEUE scheduled firings while a run is active. */
    private String concurrencyPolicy;
    /**
     * Editor option: move the schedule ownership to the workflow by clearing the member
     * tasks' own cron expressions. A task enabled without a cron is invalid, so those tasks
     * are also marked disabled; manual runs remain unaffected.
     */
    private boolean clearNodeSchedules;
    private List<Node> nodes = new ArrayList<>();
    private List<Edge> edges = new ArrayList<>();

    @Getter
    @Setter
    public static class Node {
        private String key;
        /**
         * Optional per-node display name (max 64 chars); blank falls back to the linked
         * task name for TASK nodes or the localized kind label for built-in nodes.
         */
        private String name;
        /** TASK only; built-in nodes leave it null and the service stores the sentinel. */
        private Long taskId;
        private Integer x;
        private Integer y;
        /** Retries after the first failure (0..10); clamped by the service on save. */
        private Integer retry;
        /** TASK (default) or a built-in kind: CONDITION, SET_VAR, SCRIPT, QUERY, WAIT, WAIT_UNTIL, HTTP or NOTIFY. */
        private String kind;
        /** CONDITION expression, e.g. {@code rowsWritten > 0}. */
        private String conditionExpr;
        /** SCRIPT/QUERY target connection. */
        private Long scriptConnectionId;
        /** SCRIPT/QUERY statement. */
        private String scriptSql;
        /** QUERY output variable name (default value). */
        private String queryOutputName;
        /** WAIT/WAIT_UNTIL delay or poll interval in seconds. */
        private Integer delaySeconds;
        /** WAIT_UNTIL total timeout in seconds. */
        private Integer timeoutSeconds;
        /** SET_VAR variable name and template value. */
        private String variableName;
        private String variableValue;
        /** Skip node execution and treat it as success. */
        private Boolean bypassed;
        /** HTTP node: request method. */
        private String httpMethod;
        /** HTTP node: target URL. */
        private String httpUrl;
        /** HTTP node: request headers text; null keeps stored, blank clears. */
        private String httpHeaders;
        /** HTTP node: request body template. */
        private String httpBody;
        /** HTTP node: optional exact success statuses, e.g. 200,201. */
        private String httpExpectStatus;
        /** HTTP node: optional variable name and JSON path to extract from the response. */
        private String httpExtractName;
        private String httpExtractPath;
        /** HTTP node: optional JSON path assertion and expected value. */
        private String httpAssertPath;
        private String httpAssertValue;
        /** NOTIFY node: AUTO / GENERIC / WE_COM / DING_TALK / FEISHU. */
        private String notifyFormat;
        /** NOTIFY node: WEBHOOK (default) or EMAIL. */
        private String notifyChannel;
        /** NOTIFY message; supports ${workflow}, ${run}, ${status}. */
        private String notifyMessage;
        /**
         * NOTIFY webhook override. Tri-state, because saving replaces node rows wholesale
         * and the stored URL is never sent back to the browser: null keeps the stored one
         * (matched by node key), blank clears it, any other value is validated and encrypted.
         */
        private String notifyWebhookUrl;
    }

    @Getter
    @Setter
    public static class Edge {
        private String from;
        private String to;
        /** SUCCESS (default), FAILURE or ALWAYS; normalized by the service. */
        private String condition;
    }
}
