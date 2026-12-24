package com.qqmu.jync.repository;

import java.time.Instant;

import com.qqmu.jync.model.EtlWriteMode;

/**
 * Lightweight batch-member row for the detail/edit pages (including the 2.5-second live
 * fragment). Deliberately excludes the long SQL/variables/pre/post bodies; the persisted
 * {@code draft_flag} carries the draft verdict without touching the CLOB/TEXT at all.
 */
public record EtlBatchMemberRow(Long id, String name, String targetTable, EtlWriteMode writeMode,
                                Instant lastRunTime, Boolean lastRunSuccess, String lastRunResult,
                                Boolean draftFlag) {

    public Long getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public String getTargetTable() {
        return targetTable;
    }

    public EtlWriteMode getWriteModeOrDefault() {
        return writeMode == null ? EtlWriteMode.OVERWRITE : writeMode;
    }

    public boolean isDraft() {
        return Boolean.TRUE.equals(draftFlag)
                || targetTable == null || targetTable.isBlank();
    }
}
