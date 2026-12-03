package com.qqmu.jync.repository;

/** Aggregate of ETL task runs in a time window; boxed for JPQL constructor expression. */
public record EtlRunSummary(Long count, Long success, Long rowsWritten) {
}
