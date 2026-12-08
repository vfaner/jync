package com.qqmu.jync.model;

/** State of one node inside a workflow run, exactly what the monitor badges show. */
public enum EtlWorkflowNodeStatus {
    /** Monitor-only: no run selected, the node has no state yet. Never persisted. */
    NONE,
    /** Dependencies not done yet. */
    WAITING,
    RUNNING,
    SUCCESS,
    FAILED,
    /**
     * An incoming edge's condition was not met (typically an upstream failure on a SUCCESS
     * edge, or a FAILURE branch that was not taken). Distinct from {@link #SKIPPED}, which is
     * a cancel/interrupt before the node could start.
     */
    BLOCKED,
    /**
     * A CONDITION node whose expression evaluated to false. The run itself is not a failure:
     * the false branch (a FAILURE edge) is exactly the intended routing, so {@code finish()}
     * must not turn this into a FAILED run.
     */
    CONDITION_FALSE,
    /** The run was canceled (or interrupted by a restart) before this node could start. */
    SKIPPED;

    /** No further execution will change this node; successor gates can be evaluated. */
    public boolean isTerminal() {
        return this != NONE && this != WAITING && this != RUNNING;
    }
}
