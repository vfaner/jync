package com.qqmu.jync.service.openapi;

import java.util.Map;

/**
 * A run-lifecycle fact pushed to subscribed webhooks.
 *
 * <p>Published on the engine threads and dispatched asynchronously; losing an event (receiver
 * down after retries) is by design reconcilable through the read APIs.
 */
public record OpenApiEvent(String type, String entityType, Long entityId, Long runId,
                           Boolean success, Map<String, Object> data) {

    public static final String PROJECT_RUN_FINISHED = "project.run.finished";
    public static final String ETL_RUN_FINISHED = "etl.run.finished";
    public static final String ETL_BATCH_RUN_FINISHED = "etl.batch.run.finished";
    public static final String WORKFLOW_RUN_FINISHED = "workflow.run.finished";
    public static final String BASELINE_DONE = "project.baseline.done";
    public static final String MIGRATION_RUN_FINISHED = "migration.run.finished";
}
