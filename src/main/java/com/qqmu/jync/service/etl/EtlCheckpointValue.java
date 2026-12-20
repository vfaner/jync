package com.qqmu.jync.service.etl;

/**
 * The last committed resume-key value of an ETL run.
 *
 * @param jdbcType the {@link java.sql.Types} constant reported for the key column, used to
 *                 bind it back into the continuation query with the right Java type
 * @param value    the value rendered as text; see {@link EtlRunner} for the supported types
 */
public record EtlCheckpointValue(int jdbcType, String value) {

    /**
     * A marker written when a range refresh finished but clearing its last-key checkpoint
     * failed. It is not a bindable JDBC type: loading it means "the previous generation
     * completed, start the next range refresh from scratch" instead of resuming past the
     * last key and skipping source updates inside the range.
     */
    public static final int COMPLETED = Integer.MIN_VALUE;
    /** Non-empty so databases that treat '' as NULL (Oracle) can still store the marker. */
    public static final String COMPLETED_VALUE = "completed";

    public boolean isCompleted() {
        return jdbcType == COMPLETED;
    }
}
