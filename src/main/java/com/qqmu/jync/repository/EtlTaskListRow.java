package com.qqmu.jync.repository;

import java.time.Instant;

import com.qqmu.jync.model.EtlTargetKind;
import com.qqmu.jync.model.EtlWriteMode;

/**
 * The fields the ETL list and its member table actually render.
 *
 * <p>{@link com.qqmu.jync.model.EtlTask} also maps the extraction SQL, variables, pre/post SQL
 * and other long text. The list refreshes in place every few seconds while a run is active, so
 * selecting whole entities would transfer those bodies on every poll for rows that only show
 * a name, route, schedule and last-run badge.
 */
public record EtlTaskListRow(Long id, String name, String description, Long batchId,
                             Long sourceDbId, Long targetDbId, EtlTargetKind targetKind,
                             String targetTable, EtlWriteMode writeMode, String cronExpression, Boolean enabled,
                             Instant lastRunTime, Boolean lastRunSuccess, String lastRunResult,
                             String ownerUsername, Boolean draftFlag) {

    /** Backwards-compatible constructor for standalone rows (never drafts). */
    public EtlTaskListRow(Long id, String name, String description, Long batchId,
                          Long sourceDbId, Long targetDbId, EtlTargetKind targetKind,
                          String targetTable, EtlWriteMode writeMode, String cronExpression,
                          Boolean enabled, Instant lastRunTime, Boolean lastRunSuccess,
                          String lastRunResult, String ownerUsername) {
        this(id, name, description, batchId, sourceDbId, targetDbId, targetKind, targetTable,
                writeMode, cronExpression, enabled, lastRunTime, lastRunSuccess, lastRunResult,
                ownerUsername, null);
    }

    /** Nullable column on rows written before Kafka targets existed. */
    public EtlTargetKind getTargetKindOrDefault() {
        return targetKind == null ? EtlTargetKind.JDBC : targetKind;
    }

    /** Nullable on legacy rows; templates must never call the enum name unguarded. */
    public EtlWriteMode getWriteModeOrDefault() {
        return writeMode == null ? EtlWriteMode.OVERWRITE : writeMode;
    }

    /** Persisted draft verdict from the member projection; standalone rows are never drafts. */
    public boolean isDraft() {
        return Boolean.TRUE.equals(draftFlag)
                || targetTable == null || targetTable.isBlank();
    }
}
