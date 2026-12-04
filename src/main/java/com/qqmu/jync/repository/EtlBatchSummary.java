package com.qqmu.jync.repository;

/** Aggregate of ETL batch runs in a time window; boxed for JPQL constructor expression. */
public record EtlBatchSummary(Long count, Long success, Long rowsWritten) {
}
