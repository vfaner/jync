package com.qqmu.jync.model;

/**
 * The faults an administrator can ask to be told about.
 *
 * <p>Every category maps to a check the alert evaluator can answer from state the application
 * already keeps; nothing here changes how a sync, CDC stream or ETL task runs.
 */
public enum AlertCategory {

    /** The same table failed in several consecutive polling cycles. */
    SYNC_FAILURE("alert.category.syncFailure"),

    /** A polling cycle has made no progress for the stuck threshold. */
    POLL_STUCK("alert.category.pollStuck"),

    /** An enabled polling project has no registered schedule and is not running. */
    PROJECT_NOT_RUNNING("alert.category.projectNotRunning"),

    /** A CDC consumer is parked after a fatal failure, or has been disconnected for a while. */
    CDC_STOPPED("alert.category.cdcStopped"),

    /**
     * A live CDC consumer is connected but the applied position or event timestamp is
     * materially behind. Unlike {@link #CDC_STOPPED}, the stream is moving (or trying to).
     */
    CDC_LAG("alert.category.cdcLag"),

    /** The row-count audit found the target short of rows and started a repair. */
    DATA_DRIFT("alert.category.dataDrift"),

    /** A configured connection failed several consecutive health probes. */
    DB_UNHEALTHY("alert.category.dbUnhealthy"),

    /**
     * The volume holding the metadata store / spill directory is nearly full. Answerable
     * from {@code SystemMetrics}; a full disk silently stops every writer on the node.
     */
    DISK_PRESSURE("alert.category.diskPressure"),

    /** A PostgreSQL logical slot is holding back more WAL than the configured ceiling. */
    PG_SLOT_BACKLOG("alert.category.pgSlotBacklog"),

    /**
     * A DDL statement was seen in a CDC stream and skipped. The target's structure is now
     * behind the source's, so the next row carrying a new column can fail the whole stream.
     * Announced as an event: nothing "recovers" until an operator aligns the two schemas.
     */
    DDL_SKIPPED("alert.category.ddlSkipped"),

    /**
     * A CDC stream found its target table gone and rebuilt and reloaded that one table. This is
     * the automatic repair polling has always performed, now also available to CDC — and an
     * operator must hear about it: a target that lost a table is an incident even when nothing
     * stopped syncing.
     */
    CDC_TARGET_REPAIRED("alert.category.cdcTargetRepaired"),

    /** An ETL task's latest run failed. */
    ETL_FAILURE("alert.category.etlFailure"),

    /** A dedicated migration task's latest run failed. */
    MIGRATION_FAILURE("alert.category.migrationFailure"),

    /** An enabled scheduled migration task has not succeeded within the stale window. */
    MIGRATION_NOT_RUNNING("alert.category.migrationNotRunning"),

    /** An ETL task or batch exceeded the configured run-timeout and was canceled. */
    ETL_TIMEOUT("alert.category.etlTimeout"),

    /** An enabled scheduled ETL task/batch has not succeeded within the stale window. */
    ETL_NOT_RUNNING("alert.category.etlNotRunning"),

    /** A batch finished with failed or skipped members. */
    ETL_PARTIAL("alert.category.etlPartial"),

    /** A scheduled ETL workflow's latest run finished FAILED. */
    WORKFLOW_FAILURE("alert.category.workflowFailure"),

    /** An enabled scheduled ETL workflow has not run within the stale window. */
    WORKFLOW_NOT_RUNNING("alert.category.workflowNotRunning"),

    /**
     * A running CDC project's source no longer satisfies the prerequisites its engine was
     * probed for (binlog format/row image, wal_level, ARCHIVELOG, supplemental logging,
     * capture enabled, …). The stream usually parks only later — at the next rotation,
     * purge or restart — so the drift is worth hearing about while it is still cheap to fix.
     */
    CDC_PREREQ_DRIFT("alert.category.cdcPrereqDrift");

    private final String messageKey;

    AlertCategory(String messageKey) {
        this.messageKey = messageKey;
    }

    /** i18n key of the category's display name. */
    public String messageKey() {
        return messageKey;
    }

    /**
     * Whether this category describes a condition that ends, or a single event.
     *
     * <p>A condition is notified once when it starts, repeated after the cooldown, and answered
     * with a recovery message when it disappears. An event (a detected drift or a skipped DDL)
     * has no recovery: the repair it triggers either works or shows up as a sync failure of its
     * own, and the count only ever grows until the consumer restarts.
     */
    public boolean isEvent() {
        return this == DATA_DRIFT || this == DDL_SKIPPED || this == CDC_TARGET_REPAIRED;
    }

    /** Comma-separated form used by the settings row. */
    public static String toCsv(Iterable<AlertCategory> categories) {
        StringBuilder csv = new StringBuilder();
        for (AlertCategory category : categories) {
            if (csv.length() > 0) {
                csv.append(',');
            }
            csv.append(category.name());
        }
        return csv.toString();
    }
}
