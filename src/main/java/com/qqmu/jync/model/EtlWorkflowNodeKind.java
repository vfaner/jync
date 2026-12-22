package com.qqmu.jync.model;

import java.util.Locale;

/**
 * What a workflow node executes.
 *
 * <p>{@link #TASK} is the original kind: a reference to an ETL task. The others are built-in
 * actions that make the DAG usable without creating throw-away ETL tasks: a numeric condition
 * routes the failure/success branches, a script runs SQL on a chosen connection, a
 * query/wait-until node reads or polls a database, a set-variable node expands a template value
 * for downstream nodes, a wait delays without holding a worker, an HTTP node calls a configured
 * API, and a notify posts a message to the configured alert webhook.
 *
 * <p>Rows written before node kinds existed carry null, read as {@link #TASK}. Imported JSON
 * with an unknown spelling also falls back to TASK rather than failing the whole workflow.
 */
public enum EtlWorkflowNodeKind {

    TASK,
    CONDITION,
    SCRIPT,
    QUERY,
    HTTP,
    WAIT,
    WAIT_UNTIL,
    SET_VAR,
    NOTIFY;

    public static EtlWorkflowNodeKind parse(String value) {
        if (value == null || value.isBlank()) {
            return TASK;
        }
        try {
            return valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            return TASK;
        }
    }

    /**
     * Like {@link #parse}, but rejects an unknown non-blank spelling instead of silently
     * turning it into TASK (which would fail later with a misleading "task missing" error).
     */
    public static EtlWorkflowNodeKind parseStrict(String value) {
        if (value == null || value.isBlank()) {
            return TASK;
        }
        try {
            return valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "error.etl.workflow.node.kind:" + value.trim());
        }
    }
}
