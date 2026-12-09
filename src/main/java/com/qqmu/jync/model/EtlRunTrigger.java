package com.qqmu.jync.model;

/** Who asked for an ETL run. */
public enum EtlRunTrigger {
    MANUAL,
    SCHEDULE,
    /** A node of an ETL workflow DAG. */
    WORKFLOW,
    /**
     * Startup catch-up for a cron firing missed while the instance was down (at most one,
     * mirroring the sync scheduler's fire-and-proceed misfire policy).
     */
    MISFIRE
}
