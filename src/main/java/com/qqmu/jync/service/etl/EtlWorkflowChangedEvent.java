package com.qqmu.jync.service.etl;

/** Published after commit so the ETL scheduler converges the workflow's cron trigger. */
public record EtlWorkflowChangedEvent(Long workflowId, boolean deleted) {
}
