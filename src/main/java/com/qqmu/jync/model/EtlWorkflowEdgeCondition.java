package com.qqmu.jync.model;

/**
 * When an edge may be traversed.
 *
 * <p>{@code SUCCESS} is the ordinary dependency (the successor runs only after the predecessor
 * succeeded). {@code FAILURE} is the compensation/notification branch: it runs only when the
 * predecessor actually failed. {@code ALWAYS} runs after either outcome and is the way to join
 * branches whose predecessors may end differently.
 */
public enum EtlWorkflowEdgeCondition {
    SUCCESS,
    FAILURE,
    ALWAYS;

    /** Missing values are the pre-2.7.0 behavior: a plain success dependency. */
    public static EtlWorkflowEdgeCondition parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return SUCCESS;
        }
        try {
            return valueOf(raw.trim().toUpperCase(java.util.Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("error.etl.workflow.edge.condition");
        }
    }
}
