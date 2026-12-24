package com.qqmu.jync.repository;

import java.time.Instant;

import com.qqmu.jync.model.EtlWriteMode;

/**
 * Lightweight batch-member row for the detail/edit pages (including the 2.5-second live
 * fragment). Deliberately excludes the long SQL/variables/pre/post bodies; only the first
 * character of the SQL is selected to detect a blank draft without loading the CLOB/TEXT.
 */
public record EtlBatchMemberRow(Long id, String name, String targetTable, EtlWriteMode writeMode,
                                Instant lastRunTime, Boolean lastRunSuccess, String lastRunResult,
                                String sourceSqlHead) {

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
        return sourceSqlHead == null || sourceSqlHead.isBlank()
                || targetTable == null || targetTable.isBlank();
    }
}
