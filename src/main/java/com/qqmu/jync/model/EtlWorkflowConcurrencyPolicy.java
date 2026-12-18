package com.qqmu.jync.model;

import java.util.Locale;

/** What a scheduled trigger does when the same workflow already has a RUNNING run. */
public enum EtlWorkflowConcurrencyPolicy {
    /** Skip this firing (historical behavior). */
    SKIP,
    /** Remember one pending firing and start it when the current run releases the lease. */
    QUEUE;

    public static EtlWorkflowConcurrencyPolicy parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return SKIP;
        }
        try {
            return valueOf(raw.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("error.etl.workflow.concurrency.invalid");
        }
    }
}
