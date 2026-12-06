package com.qqmu.jync.service.openapi;

import java.util.List;

/**
 * The single source of truth for the Open API surface: the docs page, the downloadable
 * OpenAPI document and (manually) the controller stay in sync through this list.
 */
public final class OpenApiCatalog {

    public record Endpoint(String method, String path, String scope, String summaryKey) {
    }

    public static final List<Endpoint> ENDPOINTS = List.of(
            new Endpoint("GET", "/open-api/v1/projects", "read", "openapi.doc.projects"),
            new Endpoint("GET", "/open-api/v1/projects/{id}", "read", "openapi.doc.project"),
            new Endpoint("GET", "/open-api/v1/etl/tasks", "read", "openapi.doc.etlTasks"),
            new Endpoint("GET", "/open-api/v1/etl/tasks/{id}", "read", "openapi.doc.etlTask"),
            new Endpoint("GET", "/open-api/v1/etl/tasks/{id}/runs", "read", "openapi.doc.etlRuns"),
            new Endpoint("GET", "/open-api/v1/etl/batches", "read", "openapi.doc.batches"),
            new Endpoint("GET", "/open-api/v1/etl/batches/{id}/runs", "read",
                    "openapi.doc.batchRuns"),
            new Endpoint("GET", "/open-api/v1/workflows", "read", "openapi.doc.workflows"),
            new Endpoint("GET", "/open-api/v1/workflows/{id}", "read", "openapi.doc.workflow"),
            new Endpoint("GET", "/open-api/v1/workflows/{id}/runs", "read",
                    "openapi.doc.workflowRuns"),
            new Endpoint("GET", "/open-api/v1/workflows/runs/{runId}", "read",
                    "openapi.doc.workflowRun"),
            new Endpoint("GET", "/open-api/v1/connections", "read", "openapi.doc.connections"),
            new Endpoint("GET", "/open-api/v1/mq-targets", "read", "openapi.doc.mqTargets"),
            new Endpoint("POST", "/open-api/v1/projects/{id}/start", "run",
                    "openapi.doc.projectStart"),
            new Endpoint("POST", "/open-api/v1/projects/{id}/stop", "run",
                    "openapi.doc.projectStop"),
            new Endpoint("POST", "/open-api/v1/projects/{id}/sync-now", "run",
                    "openapi.doc.projectSyncNow"),
            new Endpoint("POST", "/open-api/v1/etl/tasks/{id}/run", "run",
                    "openapi.doc.etlRun"),
            new Endpoint("POST", "/open-api/v1/etl/tasks/{id}/cancel", "run",
                    "openapi.doc.etlCancel"),
            new Endpoint("POST", "/open-api/v1/etl/batches/{id}/run", "run",
                    "openapi.doc.batchRun"),
            new Endpoint("POST", "/open-api/v1/workflows/{id}/run", "run",
                    "openapi.doc.workflowRunStart"),
            new Endpoint("POST", "/open-api/v1/workflows/runs/{runId}/cancel", "run",
                    "openapi.doc.workflowRunCancel"),
            new Endpoint("POST", "/open-api/v1/projects", "write", "openapi.doc.projectCreate"),
            new Endpoint("POST", "/open-api/v1/etl/tasks", "write", "openapi.doc.etlCreate"),
            new Endpoint("POST", "/open-api/v1/workflows", "write",
                    "openapi.doc.workflowCreate"));

    public static final List<String> WEBHOOK_EVENTS = List.of(
            OpenApiEvent.PROJECT_RUN_FINISHED,
            OpenApiEvent.ETL_RUN_FINISHED,
            OpenApiEvent.WORKFLOW_RUN_FINISHED,
            OpenApiEvent.BASELINE_DONE);

    private OpenApiCatalog() {
    }
}
