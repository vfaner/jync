package com.qqmu.jync.model;

/** Who asked for an ETL run. */
public enum EtlRunTrigger {
    MANUAL,
    SCHEDULE,
    /** A node of an ETL workflow DAG. */
    WORKFLOW
}
