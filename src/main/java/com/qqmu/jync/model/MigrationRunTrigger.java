package com.qqmu.jync.model;

/** Who asked for a dedicated-migration run. */
public enum MigrationRunTrigger {
    MANUAL,
    SCHEDULE,
    /** Startup catch-up for a cron firing missed while the instance was down. */
    MISFIRE
}
