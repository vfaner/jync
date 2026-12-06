package com.qqmu.jync.model;

/** State of one node inside a workflow run, exactly what the monitor badges show. */
public enum EtlWorkflowNodeStatus {
    /** Dependencies not done yet. */
    WAITING,
    RUNNING,
    SUCCESS,
    FAILED,
    /** A dependency failed (or the run was canceled) before this node could start. */
    SKIPPED
}
