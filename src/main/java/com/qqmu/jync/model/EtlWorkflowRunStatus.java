package com.qqmu.jync.model;

/** Terminal-aware state of one workflow run. */
public enum EtlWorkflowRunStatus {
    RUNNING,
    /** Every node succeeded. */
    SUCCESS,
    /** At least one node failed; independent branches still ran to their own outcome. */
    FAILED,
    CANCELED
}
