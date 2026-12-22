package com.qqmu.jync.service.openapi;

import java.util.List;

/**
 * The single source of truth for the Open API surface: the docs page, the downloadable
 * OpenAPI document and (manually) the controller stay in sync through this list.
 */
public final class OpenApiCatalog {

    /**
     * One declared parameter, mirrored into openapi.json and the docs page's debug modal.
     * Path parameters are always required; query parameters all have server defaults.
     */
    public record Param(String name, String in, String type, boolean required,
                        String defaultValue) {
        static Param path(String name) {
            return new Param(name, "path", "integer", true, null);
        }

        static Param query(String name, String type, String defaultValue) {
            return new Param(name, "query", type, false, defaultValue);
        }
    }

    /** One request-body field of a creation endpoint, mirrored into the spec's schema. */
    public record BodyField(String name, String type, boolean required) {
        static BodyField str(String name) {
            return new BodyField(name, "string", false);
        }

        static BodyField strRequired(String name) {
            return new BodyField(name, "string", true);
        }
    }

    public record Endpoint(String method, String path, String scope, String summaryKey,
                           List<Param> parameters, String bodyHintKey,
                           List<BodyField> bodyFields) {
        Endpoint(String method, String path, String scope, String summaryKey) {
            this(method, path, scope, summaryKey, List.of(), null, List.of());
        }

        Endpoint(String method, String path, String scope, String summaryKey,
                 List<Param> parameters) {
            this(method, path, scope, summaryKey, parameters, null, List.of());
        }

        public Endpoint(String method, String path, String scope, String summaryKey,
                        List<Param> parameters, String bodyHintKey,
                        List<BodyField> bodyFields) {
            this.method = method;
            this.path = path;
            this.scope = scope;
            this.summaryKey = summaryKey;
            this.parameters = parameters;
            this.bodyHintKey = bodyHintKey;
            this.bodyFields = bodyFields;
        }
    }

    public static final List<Endpoint> ENDPOINTS = List.of(
            new Endpoint("GET", "/open-api/v1/projects", "read", "openapi.doc.projects",
                    List.of(Param.query("page", "integer", "0"),
                            Param.query("size", "integer", "50"),
                            Param.query("q", "string", null))),
            new Endpoint("GET", "/open-api/v1/projects/{id}", "read", "openapi.doc.project",
                    List.of(Param.path("id"))),
            new Endpoint("GET", "/open-api/v1/etl/tasks", "read", "openapi.doc.etlTasks",
                    List.of(Param.query("page", "integer", "0"),
                            Param.query("size", "integer", "50"),
                            Param.query("q", "string", null))),
            new Endpoint("GET", "/open-api/v1/etl/tasks/{id}", "read", "openapi.doc.etlTask",
                    List.of(Param.path("id"))),
            new Endpoint("GET", "/open-api/v1/etl/tasks/{id}/runs", "read", "openapi.doc.etlRuns",
                    List.of(Param.path("id"), Param.query("limit", "integer", "20"))),
            new Endpoint("GET", "/open-api/v1/etl/batches", "read", "openapi.doc.batches"),
            new Endpoint("GET", "/open-api/v1/etl/batches/{id}/runs", "read",
                    "openapi.doc.batchRuns",
                    List.of(Param.path("id"), Param.query("limit", "integer", "20"))),
            new Endpoint("GET", "/open-api/v1/workflows", "read", "openapi.doc.workflows"),
            new Endpoint("GET", "/open-api/v1/workflows/{id}", "read", "openapi.doc.workflow",
                    List.of(Param.path("id"))),
            new Endpoint("GET", "/open-api/v1/workflows/{id}/runs", "read",
                    "openapi.doc.workflowRuns",
                    List.of(Param.path("id"), Param.query("limit", "integer", "20"))),
            new Endpoint("GET", "/open-api/v1/workflows/runs/{runId}", "read",
                    "openapi.doc.workflowRun", List.of(Param.path("runId"))),
            new Endpoint("GET", "/open-api/v1/connections", "read", "openapi.doc.connections"),
            new Endpoint("GET", "/open-api/v1/mq-targets", "read", "openapi.doc.mqTargets"),
            new Endpoint("POST", "/open-api/v1/projects/{id}/start", "run",
                    "openapi.doc.projectStart", List.of(Param.path("id"))),
            new Endpoint("POST", "/open-api/v1/projects/{id}/stop", "run",
                    "openapi.doc.projectStop", List.of(Param.path("id"))),
            new Endpoint("POST", "/open-api/v1/projects/{id}/sync-now", "run",
                    "openapi.doc.projectSyncNow", List.of(Param.path("id"))),
            new Endpoint("POST", "/open-api/v1/etl/tasks/{id}/run", "run",
                    "openapi.doc.etlRun", List.of(Param.path("id"))),
            new Endpoint("POST", "/open-api/v1/etl/tasks/{id}/cancel", "run",
                    "openapi.doc.etlCancel", List.of(Param.path("id"))),
            new Endpoint("POST", "/open-api/v1/etl/batches/{id}/run", "run",
                    "openapi.doc.batchRun", List.of(Param.path("id"))),
            new Endpoint("POST", "/open-api/v1/workflows/{id}/run", "run",
                    "openapi.doc.workflowRunStart", List.of(Param.path("id"))),
            new Endpoint("POST", "/open-api/v1/workflows/runs/{runId}/cancel", "run",
                    "openapi.doc.workflowRunCancel", List.of(Param.path("runId"))),
            new Endpoint("POST", "/open-api/v1/projects", "write", "openapi.doc.projectCreate",
                    List.of(), "openapi.body.projectCreate",
                    List.of(BodyField.strRequired("name"), BodyField.strRequired("sourceKind"),
                            BodyField.strRequired("targetKind"),
                            BodyField.str("sourceConnection"), BodyField.str("targetConnection"),
                            BodyField.str("captureStrategy"), BodyField.str("tables"),
                            BodyField.str("views"), BodyField.str("cronExpression"),
                            new BodyField("enabled", "boolean", false),
                            BodyField.str("description"))),
            new Endpoint("POST", "/open-api/v1/etl/tasks", "write", "openapi.doc.etlCreate",
                    List.of(), "openapi.body.etlCreate",
                    List.of(BodyField.strRequired("name"),
                            BodyField.strRequired("sourceConnection"),
                            BodyField.strRequired("target"), BodyField.str("targetKind"),
                            BodyField.str("sourceSql"), BodyField.str("writeMode"),
                            BodyField.str("cronExpression"),
                            new BodyField("enabled", "boolean", false),
                            BodyField.str("description"))),
            new Endpoint("POST", "/open-api/v1/workflows", "write",
                    "openapi.doc.workflowCreate", List.of(), "openapi.body.workflowCreate",
                    List.of(BodyField.strRequired("name"), BodyField.str("description"),
                            BodyField.str("cronExpression"),
                            new BodyField("enabled", "boolean", false),
                            new BodyField("nodes", "array", true),
                            new BodyField("edges", "array", false))));

    public static final List<String> WEBHOOK_EVENTS = List.of(
            OpenApiEvent.PROJECT_RUN_FINISHED,
            OpenApiEvent.ETL_RUN_FINISHED,
            OpenApiEvent.ETL_BATCH_RUN_FINISHED,
            OpenApiEvent.WORKFLOW_RUN_FINISHED,
            OpenApiEvent.BASELINE_DONE,
            OpenApiEvent.MIGRATION_RUN_FINISHED);

    private OpenApiCatalog() {
    }
}
