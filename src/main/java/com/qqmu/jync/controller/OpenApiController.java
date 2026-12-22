package com.qqmu.jync.controller;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.data.domain.PageRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.qqmu.jync.dto.EtlWorkflowForm;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowNodeRun;
import com.qqmu.jync.model.EtlWorkflowRun;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.EtlWorkflowNodeRunRepository;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.auth.OpenApiAuthFilter;
import com.qqmu.jync.service.bulk.BulkEtlCsvService;
import com.qqmu.jync.service.bulk.BulkProjectCsvService;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.etl.EtlBatchService;
import com.qqmu.jync.service.etl.EtlTaskService;
import com.qqmu.jync.service.etl.EtlWorkflowRunner;
import com.qqmu.jync.service.etl.EtlWorkflowService;
import com.qqmu.jync.service.kafka.KafkaTargetService;

import tools.jackson.databind.ObjectMapper;

/**
 * The machine-to-machine surface: bearer-token callers can read run state, trigger runs and
 * create tasks without a browser session.
 *
 * <p>Every answer is JSON with stable field names; failures carry the same i18n keys the UI
 * shows, so one integration can render them. Authorization is two-layered: the read listings
 * mirror the UI list pages (every signed-in role sees all rows; ownership is displayed, not
 * filtered), while ownership gates every mutation and trigger, and the token's scopes decide
 * <em>which verbs</em> — {@code read} for GET, {@code run} for triggers, {@code write} for
 * creation.
 */
@RestController
@RequestMapping(value = "/open-api/v1", produces = MediaType.APPLICATION_JSON_VALUE)
public class OpenApiController {

    private final ProjectService projects;
    private final EtlTaskService etlTasks;
    private final EtlTaskRepository etlTaskRepository;
    private final EtlRunRepository etlRuns;
    private final EtlBatchRepository batches;
    private final EtlBatchRunRepository batchRuns;
    private final EtlWorkflowService workflows;
    private final EtlWorkflowRunner workflowRunner;
    private final EtlWorkflowNodeRunRepository workflowNodeRuns;
    private final DatabaseConfigService connections;
    private final KafkaTargetService mqTargets;
    private final CdcConsumerManager cdcConsumers;
    private final CdcPositionStore positions;
    private final BulkProjectCsvService projectBuilder;
    private final BulkEtlCsvService etlBuilder;
    private final EtlBatchService batchService;
    private final ObjectMapper objectMapper;
    /** Optional so the controller's unit tests keep their constructor (absent = FULL). */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.settings.ConnectionDetailsPolicy connectionDetails;
    /** Optional so unit tests keep the constructor; OpenAPI workflow writes are audited. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.AdminAuditService audit;

    public OpenApiController(ProjectService projects, EtlTaskService etlTasks,
                             EtlTaskRepository etlTaskRepository, EtlRunRepository etlRuns,
                             EtlBatchRepository batches, EtlBatchRunRepository batchRuns,
                             EtlWorkflowService workflows, EtlWorkflowRunner workflowRunner,
                             EtlWorkflowNodeRunRepository workflowNodeRuns,
                             DatabaseConfigService connections, KafkaTargetService mqTargets,
                             CdcConsumerManager cdcConsumers, CdcPositionStore positions,
                             BulkProjectCsvService projectBuilder, BulkEtlCsvService etlBuilder,
                             EtlBatchService batchService, ObjectMapper objectMapper) {
        this.projects = projects;
        this.etlTasks = etlTasks;
        this.etlTaskRepository = etlTaskRepository;
        this.etlRuns = etlRuns;
        this.batches = batches;
        this.batchRuns = batchRuns;
        this.workflows = workflows;
        this.workflowRunner = workflowRunner;
        this.workflowNodeRuns = workflowNodeRuns;
        this.connections = connections;
        this.mqTargets = mqTargets;
        this.cdcConsumers = cdcConsumers;
        this.positions = positions;
        this.projectBuilder = projectBuilder;
        this.etlBuilder = etlBuilder;
        this.batchService = batchService;
        this.objectMapper = objectMapper;
    }

    /** 404 body shape; thrown instead of returning empty so callers can tell apart. */
    static final class NotFound extends RuntimeException {
        NotFound(String what) {
            super("error.openapi.notFound:" + what);
        }
    }

    // ── read ────────────────────────────────────────────────

    @GetMapping("/projects")
    public String listProjects(@RequestParam(defaultValue = "0") int page,
                               @RequestParam(defaultValue = "50") int size,
                               @RequestParam(required = false) String q) {
        require("read");
        int capped = Math.min(Math.max(size, 1), 200);
        int pageIndex = Math.max(page, 0);
        String query = q == null || q.trim().isEmpty()
                ? null : q.trim().toLowerCase(java.util.Locale.ROOT);
        // Filter and paginate in SQL: loading every project view (and its sync_config LOB on
        // the old entity path) for one 200-row page is unbounded on a large installation.
        long total = projects.countProjectViews(query);
        List<com.qqmu.jync.repository.ProjectRepository.ProjectView> rows =
                projects.searchProjectViews(query,
                        org.springframework.data.domain.PageRequest.of(pageIndex, capped));
        Map<Long, SyncTask> tasks = projects.findTasks(
                rows.stream().map(com.qqmu.jync.repository.ProjectRepository.ProjectView::getId)
                        .toList());
        List<Map<String, Object>> items = new ArrayList<>();
        for (var project : rows) {
            SyncTask task = tasks.get(project.getId());
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("id", project.getId());
            item.put("name", project.getName());
            item.put("description", project.getDescription());
            item.put("sourceKind", (project.getSourceKind() == null
                    ? com.qqmu.jync.model.SyncSourceKind.JDBC : project.getSourceKind()).name());
            item.put("targetKind", (project.getTargetKind() == null
                    ? com.qqmu.jync.model.SyncTargetKind.JDBC : project.getTargetKind()).name());
            item.put("enabled", Boolean.TRUE.equals(project.getEnabled()));
            item.put("running", isRunning(project, task));
            item.put("lastSync", task == null || task.getLastSyncTime() == null
                    ? null : task.getLastSyncTime().toString());
            item.put("lastResult", task == null ? null : task.getLastSyncResult());
            items.add(item);
        }
        return json(Map.of("page", pageIndex, "size", capped, "total", total, "items", items));
    }

    /** Same rule as {@link com.qqmu.jync.service.ProjectService#isRunning}, using the task row
     *  already loaded for this page instead of one SELECT per project. */
    private static boolean isRunning(
            com.qqmu.jync.repository.ProjectRepository.ProjectView project, SyncTask task) {
        if (Boolean.TRUE.equals(project.getEnabled())) {
            return true;
        }
        if (task == null || task.getLockOwner() == null) {
            return false;
        }
        return task.getLockExpiresAt() == null
                || task.getLockExpiresAt().isAfter(java.time.Instant.now());
    }

    @GetMapping("/projects/{id}")
    public String project(@PathVariable Long id) {
        require("read");
        Project project = projects.findById(id).orElseThrow(() -> new NotFound("project"));
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("id", project.getId());
        out.put("name", project.getName());
        out.put("description", project.getDescription());
        out.put("sourceKind", project.getSourceKindOrDefault().name());
        out.put("targetKind", project.getTargetKindOrDefault().name());
        out.put("enabled", Boolean.TRUE.equals(project.getEnabled()));
        out.put("running", projects.isRunning(project));
        var config = projects.loadConfig(project);
        Map<String, Object> configView = new LinkedHashMap<>();
        configView.put("captureStrategy", config.getCaptureStrategyOrDefault().name());
        configView.put("cronExpression", config.getCronExpression());
        configView.put("tables", config.getTables());
        out.put("config", configView);
        SyncTask task = projects.findTask(id).orElse(null);
        if (task != null) {
            Map<String, Object> taskView = new LinkedHashMap<>();
            taskView.put("status", task.getStatus() == null ? null : task.getStatus().name());
            taskView.put("lastSync", task.getLastSyncTime() == null
                    ? null : task.getLastSyncTime().toString());
            taskView.put("lastResult", task.getLastSyncResult());
            out.put("task", taskView);
        }
        CdcPosition position = positions.find(id).orElse(null);
        if (position != null) {
            Map<String, Object> positionView = new LinkedHashMap<>();
            positionView.put("updatedAt", position.getUpdatedAt() == null
                    ? null : position.getUpdatedAt().toString());
            positionView.put("baselineDone", Boolean.TRUE.equals(position.isBaselineDone()));
            out.put("position", positionView);
        }
        var stats = cdcConsumers.statsFor(id);
        if (stats != null) {
            out.put("cdc", stats.snapshot());
        }
        return json(out);
    }

    @GetMapping("/etl/tasks")
    public String listEtlTasks(@RequestParam(defaultValue = "0") int page,
                               @RequestParam(defaultValue = "50") int size,
                               @RequestParam(required = false) String q) {
        require("read");
        int capped = Math.min(Math.max(size, 1), 200);
        int pageIndex = Math.max(page, 0);
        var rows = etlTaskRepository.searchStandalone(q, "ALL", List.of(),
                PageRequest.of(pageIndex, capped));
        List<Map<String, Object>> items = new ArrayList<>();
        for (var row : rows) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("id", row.id());
            item.put("name", row.name());
            item.put("targetKind", row.getTargetKindOrDefault().name());
            item.put("targetTable", row.targetTable());
            item.put("writeMode", row.getWriteModeOrDefault().name());
            item.put("cronExpression", row.cronExpression());
            item.put("enabled", Boolean.TRUE.equals(row.enabled()));
            item.put("lastRun", row.lastRunTime() == null ? null : row.lastRunTime().toString());
            item.put("lastRunSuccess", row.lastRunSuccess());
            items.add(item);
        }
        long total = etlTaskRepository.countStandalone(q, "ALL", List.of());
        return json(Map.of("page", pageIndex, "size", capped, "total", total, "items", items));
    }

    @GetMapping("/etl/tasks/{id}")
    public String etlTask(@PathVariable Long id) {
        require("read");
        EtlTask task = etlTaskRepository.findById(id).orElseThrow(() -> new NotFound("etl-task"));
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("id", task.getId());
        out.put("name", task.getName());
        out.put("description", task.getDescription());
        out.put("targetKind", task.getTargetKindOrDefault().name());
        out.put("targetTable", task.getTargetTable());
        out.put("writeMode", task.getWriteModeOrDefault().name());
        out.put("cronExpression", task.getCronExpression());
        out.put("enabled", Boolean.TRUE.equals(task.getEnabled()));
        out.put("running", etlTasks.isRunning(id));
        return json(out);
    }

    @GetMapping("/etl/tasks/{id}/runs")
    public String etlTaskRuns(@PathVariable Long id,
                              @RequestParam(defaultValue = "20") int limit) {
        require("read");
        if (!etlTaskRepository.existsById(id)) {
            throw new NotFound("etl-task");
        }
        return json(Map.of("items", runViews(etlRuns.search(id, null,
                PageRequest.of(0, Math.min(Math.max(limit, 1), 100))))));
    }

    @GetMapping("/etl/batches")
    public String listBatches() {
        require("read");
        List<Map<String, Object>> items = new ArrayList<>();
        for (EtlBatch batch : batches.findAll()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("id", batch.getId());
            item.put("name", batch.getName());
            item.put("targetKind", batch.getTargetKindOrDefault().name());
            item.put("cronExpression", batch.getCronExpression());
            item.put("enabled", Boolean.TRUE.equals(batch.getEnabled()));
            items.add(item);
        }
        return json(Map.of("items", items));
    }

    @GetMapping("/etl/batches/{id}/runs")
    public String batchRuns(@PathVariable Long id,
                            @RequestParam(defaultValue = "20") int limit) {
        require("read");
        EtlBatch batch = batches.findById(id).orElseThrow(() -> new NotFound("batch"));
        List<Map<String, Object>> items = new ArrayList<>();
        for (EtlBatchRun run : batchRuns.search(id, null,
                PageRequest.of(0, Math.min(Math.max(limit, 1), 100)))) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("runId", run.getRunId());
            item.put("success", run.getSuccess());
            item.put("members", run.getMembers());
            item.put("okCount", run.getOkCount());
            item.put("failedCount", run.getFailedCount());
            item.put("startedAt", run.getStartedAt() == null
                    ? null : run.getStartedAt().toString());
            item.put("finishedAt", run.getFinishedAt() == null
                    ? null : run.getFinishedAt().toString());
            items.add(item);
        }
        return json(Map.of("items", items));
    }

    @GetMapping("/workflows")
    public String listWorkflows() {
        require("read");
        List<Map<String, Object>> items = new ArrayList<>();
        List<EtlWorkflow> all = workflows.findAll();
        java.util.List<Long> workflowIds = all.stream().map(EtlWorkflow::getId).toList();
        java.util.Set<Long> runningIds = workflowRunner.runningWorkflowIds(workflowIds);
        // One grouped query for the whole page instead of one latest-run query per row.
        java.util.Map<Long, com.qqmu.jync.model.EtlWorkflowRun> lastRuns =
                workflows.latestRuns(workflowIds);
        for (EtlWorkflow workflow : all) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("id", workflow.getId());
            item.put("name", workflow.getName());
            item.put("description", workflow.getDescription());
            item.put("cronExpression", workflow.getCronExpression());
            item.put("enabled", Boolean.TRUE.equals(workflow.getEnabled()));
            item.put("running", runningIds.contains(workflow.getId()));
            com.qqmu.jync.model.EtlWorkflowRun lastRun = lastRuns.get(workflow.getId());
            if (lastRun != null) {
                item.put("lastRun", runView(lastRun));
            }
            items.add(item);
        }
        return json(Map.of("items", items));
    }

    @GetMapping("/workflows/{id}")
    public String workflow(@PathVariable Long id) {
        require("read");
        EtlWorkflow workflow = workflows.findById(id)
                .orElseThrow(() -> new NotFound("workflow"));
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("id", workflow.getId());
        out.put("name", workflow.getName());
        out.put("description", workflow.getDescription());
        out.put("cronExpression", workflow.getCronExpression());
        out.put("enabled", Boolean.TRUE.equals(workflow.getEnabled()));
        out.put("running", workflowRunner.isRunning(id));
        List<Map<String, Object>> nodes = new ArrayList<>();
        for (var node : workflows.nodesOf(id)) {
            nodes.add(Map.of("id", node.getId(), "taskId", node.getTaskId(),
                    "x", node.getPosX() == null ? 0 : node.getPosX(),
                    "y", node.getPosY() == null ? 0 : node.getPosY()));
        }
        out.put("nodes", nodes);
        List<Map<String, Object>> edges = new ArrayList<>();
        for (var edge : workflows.edgesOf(id)) {
            edges.add(Map.of("from", edge.getFromNodeId(), "to", edge.getToNodeId(),
                    "condition", edge.conditionOrDefault().name()));
        }
        out.put("edges", edges);
        return json(out);
    }

    @GetMapping("/workflows/{id}/runs")
    public String workflowRuns(@PathVariable Long id,
                               @RequestParam(defaultValue = "20") int limit) {
        require("read");
        EtlWorkflow workflow = workflows.findById(id)
                .orElseThrow(() -> new NotFound("workflow"));
        List<Map<String, Object>> items = new ArrayList<>();
        for (EtlWorkflowRun run : workflows.runsOf(id,
                Math.min(Math.max(limit, 1), 100))) {
            items.add(runView(run));
        }
        return json(Map.of("items", items));
    }

    @GetMapping("/workflows/runs/{runId}")
    public String workflowRun(@PathVariable Long runId) {
        require("read");
        EtlWorkflowRun run = workflowRunner.runOf(runId)
                .orElseThrow(() -> new NotFound("workflow-run"));
        Map<String, Object> out = runView(run);
        List<Map<String, Object>> nodes = new ArrayList<>();
        for (EtlWorkflowNodeRun nodeRun : workflowNodeRuns
                .findByRunIdOrderByIdAsc(runId)) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("nodeId", nodeRun.getNodeId());
            item.put("taskId", nodeRun.getTaskId());
            item.put("status", nodeRun.getStatusOrDefault().name());
            item.put("error", nodeRun.getErrorMessage());
            item.put("startedAt", nodeRun.getStartedAt() == null
                    ? null : nodeRun.getStartedAt().toString());
            item.put("finishedAt", nodeRun.getFinishedAt() == null
                    ? null : nodeRun.getFinishedAt().toString());
            item.put("etlRunId", nodeRun.getEtlRunId());
            nodes.add(item);
        }
        out.put("nodes", nodes);
        return json(out);
    }

    @GetMapping("/connections")
    public String listConnections() {
        require("read");
        List<Map<String, Object>> items = new ArrayList<>();
        for (var config : connections.findAll()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("id", config.getId());
            item.put("name", config.getName());
            item.put("type", config.getType().name());
            item.put("role", config.getRole() == null ? null : config.getRole().name());
            // 安全加固开启后与页面同口径脱敏：接口消费方拿到的也是部分遮蔽的地址。
            boolean masked = connectionDetails != null
                    && connectionDetails.maskedFor(AccessGuard.current().role());
            item.put("host", masked
                    ? com.qqmu.jync.util.ConnectionMask.host(config.getHost())
                    : config.getHost());
            item.put("port", masked
                    ? (config.getPort() == null ? null : "****") : config.getPort());
            item.put("databaseName", config.getDatabaseName());
            items.add(item);
        }
        return json(Map.of("items", items));
    }

    @GetMapping("/mq-targets")
    public String listMqTargets() {
        require("read");
        List<Map<String, Object>> items = new ArrayList<>();
        for (var target : mqTargets.findAll()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("id", target.getId());
            item.put("name", target.getName());
            item.put("mqType", target.getMqTypeOrDefault().name());
            boolean masked = connectionDetails != null
                    && connectionDetails.maskedFor(AccessGuard.current().role());
            item.put("bootstrapServers", masked
                    ? com.qqmu.jync.util.ConnectionMask.bootstrapServers(
                            target.getBootstrapServers())
                    : target.getBootstrapServers());
            item.put("topicTemplate", target.getTopicTemplate());
            items.add(item);
        }
        return json(Map.of("items", items));
    }

    // ── run ─────────────────────────────────────────────────

    @PostMapping("/projects/{id}/start")
    public String startProject(@PathVariable Long id) {
        require("run");
        projects.start(id, AccessGuard.current());
        return json(Map.of("ok", true));
    }

    @PostMapping("/projects/{id}/stop")
    public String stopProject(@PathVariable Long id) {
        require("run");
        projects.stop(id, AccessGuard.current());
        return json(Map.of("ok", true));
    }

    @PostMapping("/projects/{id}/sync-now")
    public String syncNow(@PathVariable Long id) {
        require("run");
        var outcome = projects.syncNow(id, AccessGuard.current());
        return json(Map.of("ok", true, "outcome", String.valueOf(outcome)));
    }

    @PostMapping("/etl/tasks/{id}/run")
    public String runEtlTask(@PathVariable Long id) {
        require("run");
        etlTasks.requireEditable(id, AccessGuard.current());
        boolean queued = etlTasks.submit(id);
        return json(Map.of("ok", queued, "queued", queued));
    }

    @PostMapping("/etl/tasks/{id}/cancel")
    public String cancelEtlTask(@PathVariable Long id) {
        require("run");
        etlTasks.requireEditable(id, AccessGuard.current());
        return json(Map.of("ok", etlTasks.cancel(id)));
    }

    @PostMapping("/etl/batches/{id}/run")
    public String runBatch(@PathVariable Long id) {
        require("run");
        etlBatchEditable(id);
        boolean queued = batchServiceSubmit(id);
        return json(Map.of("ok", queued, "queued", queued));
    }

    @PostMapping("/workflows/{id}/run")
    public String runWorkflow(@PathVariable Long id) {
        require("run");
        EtlWorkflow workflow = workflows.findById(id)
                .orElseThrow(() -> new NotFound("workflow"));
        AccessGuard.current().requireEditable(workflow.getOwnerUsername());
        EtlWorkflowRun run = workflowRunner.start(workflow, "MANUAL");
        if (audit != null) {
            audit.record(com.qqmu.jync.model.AuditAction.ETL_WORKFLOW_RUN,
                    com.qqmu.jync.service.audit.AuditDetail.of(
                            "audit.detail.etlWorkflowRun", workflow.getName(),
                            String.valueOf(run.getId())));
        }
        return json(Map.of("ok", true, "runId", run.getId()));
    }

    @PostMapping("/workflows/runs/{runId}/cancel")
    public String cancelWorkflowRun(@PathVariable Long runId) {
        require("run");
        EtlWorkflowRun run = workflowRunner.runOf(runId)
                .orElseThrow(() -> new NotFound("workflow-run"));
        AccessGuard.current().requireEditable(workflowOwner(run.getWorkflowId()));
        workflowRunner.cancel(runId);
        if (audit != null) {
            String name = workflows.findById(run.getWorkflowId())
                    .map(EtlWorkflow::getName)
                    .orElse(String.valueOf(run.getWorkflowId()));
            audit.record(com.qqmu.jync.model.AuditAction.ETL_WORKFLOW_CANCEL,
                    com.qqmu.jync.service.audit.AuditDetail.of(
                            "audit.detail.etlWorkflowCancel", name,
                            String.valueOf(runId)));
        }
        return json(Map.of("ok", true));
    }

    // ── write ───────────────────────────────────────────────

    @PostMapping("/projects")
    public String createProject(@RequestBody Map<String, Object> body) {
        require("write");
        boolean runRequested = Boolean.parseBoolean(String.valueOf(body.get("enabled")))
                || "true".equalsIgnoreCase(String.valueOf(body.get("start")));
        if (runRequested) {
            // Creating an enabled project starts its sync loop: that is a run action, not a
            // write action. A write-only token must not cause data movement.
            require("run");
        }
        Project project = projectBuilder.buildFromFields(stringify(body));
        // Create + start in one transaction: a refused start must not leave the row behind.
        Project saved = runRequested
                ? projects.createAndStart(project, AccessGuard.current())
                : projects.save(project, AccessGuard.current());
        return json(Map.of("id", saved.getId()));
    }

    @PostMapping("/etl/tasks")
    public String createEtlTask(@RequestBody Map<String, Object> body) {
        require("write");
        boolean runRequested = "true".equalsIgnoreCase(String.valueOf(body.get("enabled")));
        if (runRequested) {
            // Enabling schedules future runs; same rule as starting a project.
            require("run");
        }
        EtlTask task = etlBuilder.buildFromFields(stringify(body));
        EtlTask saved = runRequested
                ? etlTasks.createAndEnable(task, AccessGuard.current())
                : etlTasks.save(task, AccessGuard.current());
        return json(Map.of("id", saved.getId()));
    }

    @PostMapping("/workflows")
    public String createWorkflow(@RequestBody EtlWorkflowForm form) {
        require("write");
        if (form.getId() != null) {
            // The canvas DTO carries an id; accepting it would silently replace that workflow
            // instead of creating one, and the caller would get the old id back as "created".
            throw new IllegalArgumentException("error.openapi.workflow.idNotAllowed");
        }
        if (form.isEnabled() && form.getCronExpression() != null
                && !form.getCronExpression().isBlank()) {
            // An enabled cron schedules DAG runs; creation alone is not enough permission.
            require("run");
        }
        EtlWorkflow saved = workflows.save(form, AccessGuard.current());
        if (audit != null) {
            audit.record(com.qqmu.jync.model.AuditAction.ETL_WORKFLOW_SAVE,
                    EtlWorkflowController.saveDetail("@created", saved.getName(),
                            EtlWorkflowController.kindCounts(form.getNodes())));
        }
        return json(Map.of("id", saved.getId()));
    }

    // ── plumbing ────────────────────────────────────────────

    private String workflowOwner(Long workflowId) {
        return workflows.findById(workflowId).map(EtlWorkflow::getOwnerUsername)
                .orElse(null);
    }

    private void etlBatchEditable(Long id) {
        batchService.requireEditable(id, AccessGuard.current());
    }

    private boolean batchServiceSubmit(Long id) {
        return batchService.submit(id);
    }

    private List<Map<String, Object>> runViews(List<EtlRun> runs) {
        List<Map<String, Object>> items = new ArrayList<>();
        for (EtlRun run : runs) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("id", run.getId());
            item.put("success", run.getSuccess());
            item.put("skipped", run.getSkipped());
            item.put("trigger", run.getTriggerType());
            item.put("rowsRead", run.getRowsRead());
            item.put("rowsWritten", run.getAffectedRows());
            item.put("canceled", run.getCanceled());
            item.put("skipReason", run.getSkipReason());
            item.put("durationMs", run.getDurationMs());
            item.put("startedAt", run.getStartedAt() == null
                    ? null : run.getStartedAt().toString());
            item.put("occurredAt", run.getOccurredAt() == null
                    ? null : run.getOccurredAt().toString());
            items.add(item);
        }
        return items;
    }

    private Map<String, Object> runView(EtlWorkflowRun run) {
        Map<String, Object> item = new LinkedHashMap<>();
        item.put("id", run.getId());
        item.put("workflowId", run.getWorkflowId());
        item.put("trigger", run.getTriggerType());
        item.put("status", run.getStatusOrDefault().name());
        item.put("startedAt", run.getStartedAt() == null
                ? null : run.getStartedAt().toString());
        item.put("finishedAt", run.getFinishedAt() == null
                ? null : run.getFinishedAt().toString());
        return item;
    }

    private static Map<String, String> stringify(Map<String, Object> body) {
        Map<String, String> row = new LinkedHashMap<>();
        body.forEach((key, value) -> row.put(key, textOf(value)));
        return row;
    }

    /** Lists become the semicolon-separated cell the CSV-shaped builders split on. */
    private static String textOf(Object value) {
        if (value == null) {
            return "";
        }
        if (value instanceof List<?> list) {
            StringBuilder sb = new StringBuilder();
            for (Object item : list) {
                if (sb.length() > 0) {
                    sb.append(';');
                }
                sb.append(item);
            }
            return sb.toString();
        }
        return String.valueOf(value);
    }

    private static void require(String scope) {
        var auth = SecurityContextHolder.getContext().getAuthentication();
        if (auth == null) {
            throw new AccessDeniedException(AccessGuard.DENIED_KEY);
        }
        for (GrantedAuthority authority : auth.getAuthorities()) {
            if ((OpenApiAuthFilter.SCOPE_PREFIX + scope).equals(authority.getAuthority())) {
                return;
            }
        }
        throw new AccessDeniedException("error.openapi.scope:" + scope);
    }

    private String json(Object value) {
        return objectMapper.writeValueAsString(value);
    }

    @ExceptionHandler(NotFound.class)
    public ResponseEntity<String> notFound(NotFound e) {
        return error(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<String> badRequest(IllegalArgumentException e) {
        return error(HttpStatus.BAD_REQUEST, e.getMessage());
    }

    /** One JSON writer for every error body: hand-concatenating messages broke on quotes. */
    private ResponseEntity<String> error(HttpStatus status, String message) {
        return ResponseEntity.status(status)
                .contentType(MediaType.APPLICATION_JSON)
                .body(json(Map.of("error", message == null ? "error.openapi.failed" : message)));
    }

    @ExceptionHandler(IllegalStateException.class)
    public ResponseEntity<String> conflict(IllegalStateException e) {
        return error(HttpStatus.CONFLICT, e.getMessage());
    }

    @ExceptionHandler(AccessDeniedException.class)
    public ResponseEntity<String> denied(AccessDeniedException e) {
        return error(HttpStatus.FORBIDDEN, e.getMessage());
    }
}
