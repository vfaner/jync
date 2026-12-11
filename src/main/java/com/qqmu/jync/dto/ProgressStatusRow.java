package com.qqmu.jync.dto;

import java.time.Instant;

/**
 * Lean projection of {@code sync_progress} for the table-status page.
 *
 * <p>Deliberately excludes {@code last_sync_value}: it is large text and the status endpoint is
 * polled every five seconds while a project runs. Loading the full entity for hundreds of
 * tables pulled every cursor value out of the metadata database to render no cursor text at
 * all.
 */
public record ProgressStatusRow(String objectName, Boolean initialLoadDone,
                                Long rowsSyncedTotal, Instant lastSyncTime,
                                String cursorStrategy, String cursorColumn,
                                Boolean resumableLoad, Boolean fullLoadWithoutCursor,
                                Long fullLoadTotalRows, Instant fullLoadCompletedAt,
                                Boolean cursorPresent, String resumeUnsupportedReason) {

    /** Compatibility constructor for callers/tests that do not carry the estimate. */
    public ProgressStatusRow(String objectName, Boolean initialLoadDone,
                             Long rowsSyncedTotal, Instant lastSyncTime,
                             String cursorStrategy, String cursorColumn,
                             Boolean resumableLoad, Boolean fullLoadWithoutCursor) {
        this(objectName, initialLoadDone, rowsSyncedTotal, lastSyncTime,
                cursorStrategy, cursorColumn, resumableLoad, fullLoadWithoutCursor, null,
                null, null, null);
    }

    /** Compatibility constructor for callers/tests that do not carry the reason. */
    public ProgressStatusRow(String objectName, Boolean initialLoadDone,
                             Long rowsSyncedTotal, Instant lastSyncTime,
                             String cursorStrategy, String cursorColumn,
                             Boolean resumableLoad, Boolean fullLoadWithoutCursor,
                             Long fullLoadTotalRows, Instant fullLoadCompletedAt,
                             Boolean cursorPresent) {
        this(objectName, initialLoadDone, rowsSyncedTotal, lastSyncTime,
                cursorStrategy, cursorColumn, resumableLoad, fullLoadWithoutCursor,
                fullLoadTotalRows, fullLoadCompletedAt, cursorPresent, null);
    }

    /** Compatibility constructor for callers/tests that do not carry the cursor flag. */
    public ProgressStatusRow(String objectName, Boolean initialLoadDone,
                             Long rowsSyncedTotal, Instant lastSyncTime,
                             String cursorStrategy, String cursorColumn,
                             Boolean resumableLoad, Boolean fullLoadWithoutCursor,
                             Long fullLoadTotalRows, Instant fullLoadCompletedAt) {
        this(objectName, initialLoadDone, rowsSyncedTotal, lastSyncTime,
                cursorStrategy, cursorColumn, resumableLoad, fullLoadWithoutCursor,
                fullLoadTotalRows, fullLoadCompletedAt, null, null);
    }
}
