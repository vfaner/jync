package com.qqmu.jync.controller;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.HashSet;
import java.util.Set;

import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.context.MessageSource;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import com.qqmu.jync.dto.EtlWorkflowForm;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowEdge;
import com.qqmu.jync.model.EtlWorkflowEdgeCondition;
import com.qqmu.jync.model.EtlWorkflowNode;
import com.qqmu.jync.model.EtlWorkflowNodeRun;
import com.qqmu.jync.model.EtlWorkflowNodeStatus;
import com.qqmu.jync.model.EtlWorkflowRun;
import com.qqmu.jync.model.EtlWorkflowRunStatus;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.etl.EtlTrendChart;
import com.qqmu.jync.service.etl.WorkflowRunTrend;
import com.qqmu.jync.service.etl.EtlWorkflowRunner;

import tools.jackson.databind.ObjectMapper;
import com.qqmu.jync.service.etl.EtlWorkflowService;

import lombok.extern.slf4j.Slf4j;

/**
 * The DAG layer over ETL tasks: list, canvas editor, runs monitor, JSON exchange.
 *
 * <p>The editor saves one JSON document (nodes with canvas positions plus edges), so the
 * canvas never fights form binding; every other action is an ordinary POST like the rest of
 * the ETL pages.
 */
@Controller
@RequestMapping("/etl/workflows")
@Slf4j
public class EtlWorkflowController {

    /** Monitor DAG card size; keep in sync with the editor's NODE_W and the CSS height. */
    private static final int MONITOR_NODE_W = 190;
    private static final int MONITOR_NODE_H = 58;

    private final EtlWorkflowService service;
    private final EtlWorkflowRunner runner;
    private final EtlTaskRepository tasks;
    private final ObjectMapper objectMapper;
    private final MessageSource messages;
    private final com.qqmu.jync.service.AdminAuditService audit;

    /** Optional for unit tests; the editor's SCRIPT palette reads it when present. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.DatabaseConfigService databaseConfigs;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.etl.WorkflowFeatureSwitches featureSwitches;

    /** Optional for unit tests; used by the editor's HTTP test-request endpoint. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.etl.EtlWorkflowNodeActions nodeActions;

    public EtlWorkflowController(EtlWorkflowService service, EtlWorkflowRunner runner,
                                 EtlTaskRepository tasks, ObjectMapper objectMapper,
                                 MessageSource messages,
                                 com.qqmu.jync.service.AdminAuditService audit) {
        this.service = service;
        this.runner = runner;
        this.tasks = tasks;
        this.objectMapper = objectMapper;
        this.messages = messages;
        this.audit = audit;
    }

    @GetMapping
    public String list(Model model) {
        List<EtlWorkflow> workflows = service.findAll();
        // Two grouped queries for the whole page instead of two per row.
        List<Long> workflowIds = workflows.stream().map(EtlWorkflow::getId).toList();
        Map<Long, EtlWorkflowRun> lastRuns = service.latestRuns(workflowIds);
        Map<Long, Long> counts = service.nodeCounts(workflowIds);
        Map<Long, Integer> nodeCounts = new HashMap<>();
        for (Long workflowId : workflowIds) {
            nodeCounts.put(workflowId, Math.toIntExact(counts.getOrDefault(workflowId, 0L)));
        }
        model.addAttribute("workflows", workflows);
        model.addAttribute("lastRuns", lastRuns);
        model.addAttribute("nodeCounts", nodeCounts);
        model.addAttribute("runningIds", runner.runningWorkflowIds(
                workflows.stream().map(EtlWorkflow::getId).toList()));
        return "etl-workflows";
    }

    @GetMapping("/new")
    public String editor(Model model) {
        model.addAttribute("workflow", null);
        model.addAttribute("graphJson", "{\"nodes\":[],\"edges\":[]}");
        addPalette(model);
        return "etl-workflow-editor";
    }

    @GetMapping("/{id}/edit")
    public String edit(@PathVariable Long id, Model model, RedirectAttributes flash) {
        EtlWorkflow workflow = service.findById(id).orElse(null);
        if (workflow == null) {
            flash.addFlashAttribute("error", "error.etl.workflow.not.found");
            return "redirect:/etl/workflows";
        }
        AccessGuard.current().requireEditable(workflow.getOwnerUsername());
        List<EtlWorkflowNode> nodeList = service.nodesOf(id);
        List<EtlWorkflowEdge> edgeList = service.edgesOf(id);
        Map<Long, String> keys = new HashMap<>();
        // Editor load reads task names and schedules for every node; one IN query instead of
        // one findById per node (a 200-node canvas otherwise costs 200 round trips).
        Map<Long, EtlTask> taskById = new HashMap<>();
        Set<Long> taskNodeIds = new HashSet<>();
        for (EtlWorkflowNode node : nodeList) {
            if (node.isTask() && node.getTaskId() != null) {
                taskNodeIds.add(node.getTaskId());
            }
        }
        if (!taskNodeIds.isEmpty()) {
            for (EtlTaskRepository.NameOption option
                    : tasks.findNameOptionsByIdIn(new ArrayList<>(taskNodeIds))) {
                EtlTask task = new EtlTask();
                task.setId(option.getId());
                task.setName(option.getName());
                taskById.put(option.getId(), task);
            }
        }
        List<Map<String, Object>> nodeJson = new ArrayList<>();
        for (EtlWorkflowNode node : nodeList) {
            String key = "n" + node.getId();
            keys.put(node.getId(), key);
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("key", key);
            entry.put("kind", node.kindOrDefault().name());
            entry.put("name", node.getNodeName());
            entry.put("taskId", node.getTaskId());
            entry.put("x", node.getPosX());
            entry.put("y", node.getPosY());
            entry.put("retry", node.getRetryCount() == null ? 0 : node.getRetryCount());
            EtlTask linked = node.isTask() ? taskById.get(node.getTaskId()) : null;
            entry.put("scheduled", linked != null && hasOwnSchedule(linked));
            entry.put("conditionExpr", node.getConditionExpr());
            entry.put("scriptConnectionId", node.getScriptConnectionId());
            entry.put("scriptSql", node.getScriptSql());
            entry.put("queryOutputName", node.getQueryOutputName());
            entry.put("delaySeconds", node.getDelaySeconds());
            entry.put("timeoutSeconds", node.getTimeoutSeconds());
            entry.put("bypassed", node.bypassedOrDefault());
            entry.put("httpMethod", node.getHttpMethod());
            entry.put("httpUrl", node.getHttpUrl());
            entry.put("httpBody", node.getHttpBody());
            entry.put("httpExpectStatus", node.getHttpExpectStatus());
            entry.put("httpExtractName", node.getHttpExtractName());
            entry.put("httpExtractPath", node.getHttpExtractPath());
            entry.put("httpAssertPath", node.getHttpAssertPath());
            entry.put("httpAssertValue", node.getHttpAssertValue());
            entry.put("variableName", node.getVarName());
            entry.put("variableValue", node.getVarValue());
            entry.put("httpHeadersSet", node.getHttpHeadersEnc() != null);
            entry.put("notifyMessage", node.getNotifyMessage());
            entry.put("notifyFormat", node.getNotifyFormat());
            entry.put("notifyChannel", node.getNotifyChannel());
            // The URL itself is a credential and stays server-side; the editor only learns
            // that one exists, so it can offer "clear" instead of an editable value.
            entry.put("notifyWebhookSet", node.getNotifyWebhookUrlEnc() != null);
            nodeJson.add(entry);
        }
        List<Map<String, String>> edgeJson = new ArrayList<>();
        for (EtlWorkflowEdge edge : edgeList) {
            Map<String, String> pair = new LinkedHashMap<>();
            pair.put("from", keys.get(edge.getFromNodeId()));
            pair.put("to", keys.get(edge.getToNodeId()));
            pair.put("condition", edge.conditionOrDefault().name());
            edgeJson.add(pair);
        }
        Map<String, Object> graph = new LinkedHashMap<>();
        graph.put("nodes", nodeJson);
        graph.put("edges", edgeJson);
        model.addAttribute("workflow", workflow);
        model.addAttribute("graphJson", toJson(graph));
        addPalette(model);
        return "etl-workflow-editor";
    }

    /** The canvas posts the whole graph as JSON; validation failures come back as one key. */
    @PostMapping("/save")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> save(@RequestBody EtlWorkflowForm form) {
        boolean isNew = form.getId() == null;
        try {
            EtlWorkflow saved = service.save(form, AccessGuard.current());
            // A SCRIPT node is arbitrary SQL on a saved connection; the trail records the
            // node-kind shape (who changed what kind of node), never the SQL text itself —
            // same rule as the assistant's confirmed actions.
            audit.record(com.qqmu.jync.model.AuditAction.ETL_WORKFLOW_SAVE,
                    saveDetail(isNew ? "@created" : "@updated", saved.getName(),
                            kindCounts(form.getNodes())));
            return ResponseEntity.ok(Map.of("id", saved.getId()));
        } catch (IllegalArgumentException | IllegalStateException e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(Map.of("error", localized(e.getMessage())));
        }
    }

    /** Assembles the save-detail args: marker, name, then the node-kind counts. */
    static String saveDetail(String marker, String name, String[] counts) {
        String[] args = new String[counts.length + 2];
        args[0] = marker;
        args[1] = name;
        System.arraycopy(counts, 0, args, 2, counts.length);
        return com.qqmu.jync.service.audit.AuditDetail.of("audit.detail.etlWorkflowSave", args);
    }

    /** "total,task,condition,script,query,http,wait,notify" for the save audit detail. */
    static String[] kindCounts(List<EtlWorkflowForm.Node> nodes) {
        List<com.qqmu.jync.model.EtlWorkflowNodeKind> kinds = new ArrayList<>();
        if (nodes != null) {
            for (EtlWorkflowForm.Node node : nodes) {
                kinds.add(com.qqmu.jync.model.EtlWorkflowNodeKind.parse(node.getKind()));
            }
        }
        return countKinds(kinds);
    }

    /** Same shape as {@link #kindCounts} for the import path, which saves entities. */
    static String[] kindCountsOf(List<EtlWorkflowNode> nodes) {
        List<com.qqmu.jync.model.EtlWorkflowNodeKind> kinds = new ArrayList<>();
        if (nodes != null) {
            for (EtlWorkflowNode node : nodes) {
                kinds.add(node.kindOrDefault());
            }
        }
        return countKinds(kinds);
    }

    private static String[] countKinds(List<com.qqmu.jync.model.EtlWorkflowNodeKind> kinds) {
        int task = 0;
        int condition = 0;
        int script = 0;
        int query = 0;
        int http = 0;
        int wait = 0;
        int notify = 0;
        int variable = 0;
        for (com.qqmu.jync.model.EtlWorkflowNodeKind kind : kinds) {
            switch (kind) {
                case TASK -> task++;
                case CONDITION -> condition++;
                case SCRIPT -> script++;
                case QUERY -> query++;
                case HTTP -> http++;
                // WAIT_UNTIL shares the wait slot in the audit summary so its nodes are
                // included in the total instead of silently disappearing from the count.
                case WAIT, WAIT_UNTIL -> wait++;
                case SET_VAR -> variable++;
                case NOTIFY -> notify++;
            }
        }
        return counts(task, condition, script, query, http, wait, notify, variable);
    }

    private static String[] counts(int task, int condition, int script, int query, int http,
                                   int wait, int notify, int variable) {
        int total = task + condition + script + query + http + wait + notify + variable;
        return new String[]{String.valueOf(total), String.valueOf(task),
                String.valueOf(condition), String.valueOf(script), String.valueOf(query),
                String.valueOf(http), String.valueOf(wait), String.valueOf(notify),
                String.valueOf(variable)};
    }

    @PostMapping("/{id}/delete")
    public String delete(@PathVariable Long id, RedirectAttributes flash) {
        String name = service.findById(id).map(EtlWorkflow::getName).orElse(null);
        try {
            service.delete(id, AccessGuard.current());
            audit.record(com.qqmu.jync.model.AuditAction.ETL_WORKFLOW_DELETE,
                    com.qqmu.jync.service.audit.AuditDetail.of(
                            "audit.detail.etlWorkflowDelete",
                            name == null ? String.valueOf(id) : name));
            flash.addFlashAttribute("message", "msg.etl.workflow.deleted");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/etl/workflows";
    }

    @PostMapping("/{id}/duplicate")
    public String duplicate(@PathVariable Long id, RedirectAttributes flash) {
        try {
            EtlWorkflow copy = service.duplicate(id, AccessGuard.current());
            audit.record(com.qqmu.jync.model.AuditAction.ETL_WORKFLOW_SAVE,
                    saveDetail("@duplicated", copy.getName(),
                            kindCountsOf(service.nodesOf(copy.getId()))));
            flash.addFlashAttribute("message", "msg.etl.workflow.cloned");
            return "redirect:/etl/workflows/" + copy.getId() + "/edit";
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
            return "redirect:/etl/workflows";
        }
    }

    @PostMapping("/{id}/toggle")
    public String toggle(@PathVariable Long id,
                         @org.springframework.web.bind.annotation.RequestParam boolean enabled,
                         RedirectAttributes flash) {
        try {
            EtlWorkflow workflow = service.setEnabled(id, enabled, AccessGuard.current());
            flash.addFlashAttribute("message",
                    enabled ? "msg.etl.workflow.enabled" : "msg.etl.workflow.disabled");
            return "redirect:/etl/workflows/" + workflow.getId();
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
            return "redirect:/etl/workflows";
        }
    }

    @PostMapping("/{id}/runs/{runId}/rerun-node/{nodeRunId}")
    public String rerunNode(@PathVariable Long id, @PathVariable Long runId,
                            @PathVariable Long nodeRunId, RedirectAttributes flash) {
        EtlWorkflow workflow = service.findById(id).orElse(null);
        if (workflow == null) {
            flash.addFlashAttribute("error", "error.etl.workflow.not.found");
            return "redirect:/etl/workflows";
        }
        AccessGuard.current().requireEditable(workflow.getOwnerUsername());
        try {
            EtlWorkflowRun run = runner.rerunFrom(workflow, runId, nodeRunId);
            audit.record(com.qqmu.jync.model.AuditAction.ETL_WORKFLOW_RUN,
                    com.qqmu.jync.service.audit.AuditDetail.of(
                            "audit.detail.etlWorkflowRerun", workflow.getName(),
                            String.valueOf(runId), String.valueOf(run.getId())));
            flash.addFlashAttribute("message", "msg.etl.workflow.resumed");
            return "redirect:/etl/workflows/" + id + "?run=" + run.getId();
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
            return "redirect:/etl/workflows/" + id + "?run=" + runId;
        }
    }

    /** Validates a condition expression for the editor's live hint (no save side effects). */
    @PostMapping("/condition-check")
    @org.springframework.web.bind.annotation.ResponseBody
    public Map<String, Object> conditionCheck(@RequestBody Map<String, String> body) {
        String expr = body == null ? null : body.get("expr");
        if (expr != null && expr.length() > 500) {
            return Map.of("ok", false,
                    "error", localized("error.etl.workflow.condition.tooLong"));
        }
        try {
            com.qqmu.jync.service.etl.WorkflowCondition.validate(expr);
            return Map.of("ok", true);
        } catch (IllegalArgumentException e) {
            return Map.of("ok", false, "error", localized(e.getMessage()));
        } catch (RuntimeException e) {
            return Map.of("ok", false, "error", localized("error.etl.workflow.condition.invalid"));
        }
    }

    /** Sends the editor's current HTTP node fields as a test request; never runs ETL work. */
    @PostMapping("/http-test")
    @org.springframework.web.bind.annotation.ResponseBody
    public ResponseEntity<Map<String, Object>> httpTest(@RequestBody EtlWorkflowForm.Node node) {
        if (!AccessGuard.current().canWrite()) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN)
                    .body(Map.of("ok", false, "error", localized("error.forbidden")));
        }
        if (nodeActions == null) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(Map.of("ok", false,
                            "error", localized("error.etl.workflow.nodeActions.unavailable")));
        }
        try {
            com.qqmu.jync.model.EtlWorkflowNode entity =
                    new com.qqmu.jync.model.EtlWorkflowNode();
            entity.setHttpMethod(node.getHttpMethod());
            entity.setHttpUrl(node.getHttpUrl());
            entity.setHttpBody(node.getHttpBody());
            entity.setHttpExpectStatus(node.getHttpExpectStatus());
            entity.setHttpExtractName(node.getHttpExtractName());
            entity.setHttpExtractPath(node.getHttpExtractPath());
            entity.setHttpAssertPath(node.getHttpAssertPath());
            entity.setHttpAssertValue(node.getHttpAssertValue());
            com.qqmu.jync.service.etl.EtlWorkflowNodeActions.HttpResult result =
                    nodeActions.runHttpTest(entity, node.getHttpHeaders());
            return ResponseEntity.ok(Map.of("ok", true, "status", result.statusCode(),
                    "elapsedMs", result.elapsedMs(), "outputVars", result.outputVars()));
        } catch (IllegalArgumentException | IllegalStateException e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(Map.of("ok", false, "error", localized(e.getMessage())));
        } catch (RuntimeException e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(Map.of("ok", false, "error", e.getMessage() == null
                            ? e.getClass().getSimpleName() : e.getMessage()));
        }
    }

    @PostMapping("/{id}/run")
    public String run(@PathVariable Long id, RedirectAttributes flash) {
        EtlWorkflow workflow = service.findById(id).orElse(null);
        if (workflow == null) {
            flash.addFlashAttribute("error", "error.etl.workflow.not.found");
            return "redirect:/etl/workflows";
        }
        AccessGuard.current().requireEditable(workflow.getOwnerUsername());
        try {
            EtlWorkflowRun run = runner.start(workflow, "MANUAL");
            // Only hand-started runs land here; a scheduled fire goes through the runner
            // directly and is attributable through the run row's trigger type.
            audit.record(com.qqmu.jync.model.AuditAction.ETL_WORKFLOW_RUN,
                    com.qqmu.jync.service.audit.AuditDetail.of(
                            "audit.detail.etlWorkflowRun", workflow.getName(),
                            String.valueOf(run.getId())));
            flash.addFlashAttribute("message", "msg.etl.workflow.started");
            return "redirect:/etl/workflows/" + id + "?run=" + run.getId();
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
            return "redirect:/etl/workflows/" + id;
        }
    }

    /**
     * Continues a FAILED/CANCELED run: succeeded nodes are reused, the rest re-executes.
     * Same ownership rule and audit trail as a manual run.
     */
    @PostMapping("/{id}/resume/{runId}")
    public String resume(@PathVariable Long id, @PathVariable Long runId,
                         RedirectAttributes flash) {
        EtlWorkflow workflow = service.findById(id).orElse(null);
        if (workflow == null) {
            flash.addFlashAttribute("error", "error.etl.workflow.not.found");
            return "redirect:/etl/workflows";
        }
        AccessGuard.current().requireEditable(workflow.getOwnerUsername());
        try {
            EtlWorkflowRun run = runner.resume(workflow, runId);
            audit.record(com.qqmu.jync.model.AuditAction.ETL_WORKFLOW_RUN,
                    com.qqmu.jync.service.audit.AuditDetail.of(
                            "audit.detail.etlWorkflowResume", workflow.getName(),
                            String.valueOf(runId), String.valueOf(run.getId())));
            flash.addFlashAttribute("message", "msg.etl.workflow.resumed");
            return "redirect:/etl/workflows/" + id + "?run=" + run.getId();
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
            return "redirect:/etl/workflows/" + id + "?run=" + runId;
        }
    }

    @PostMapping("/runs/{runId}/cancel")
    public String cancel(@PathVariable Long runId, RedirectAttributes flash) {
        EtlWorkflowRun run = runner.runOf(runId).orElse(null);
        if (run == null) {
            flash.addFlashAttribute("error", "error.etl.workflow.run.notFound");
            return "redirect:/etl/workflows";
        }
        EtlWorkflow workflow = service.findById(run.getWorkflowId()).orElse(null);
        if (workflow == null) {
            // A run without its workflow must not be cancelable by whoever knows the id:
            // the ownership check would silently skip and cancel() would still run.
            flash.addFlashAttribute("error", "error.etl.workflow.not.found");
            return "redirect:/etl/workflows";
        }
        AccessGuard.current().requireEditable(workflow.getOwnerUsername());
        runner.cancel(runId);
        audit.record(com.qqmu.jync.model.AuditAction.ETL_WORKFLOW_CANCEL,
                com.qqmu.jync.service.audit.AuditDetail.of(
                        "audit.detail.etlWorkflowCancel", workflow.getName(),
                        String.valueOf(runId)));
        flash.addFlashAttribute("message", "msg.etl.workflow.canceling");
        return "redirect:/etl/workflows/" + run.getWorkflowId() + "?run=" + runId;
    }

    @GetMapping("/{id}")
    public String detail(@PathVariable Long id,
                         @RequestParam(required = false) Long run,
                         @RequestParam(defaultValue = "20") String range,
                         Model model, RedirectAttributes flash) {
        EtlWorkflow workflow = service.findById(id).orElse(null);
        if (workflow == null) {
            flash.addFlashAttribute("error", "error.etl.workflow.not.found");
            return "redirect:/etl/workflows";
        }
        // The table keeps the newest five like the ETL task page (the rest lives in the
        // change log); the trend chart below reads the window the range selector asks for.
        // The two loads are separate on purpose: filtering the table by the trend window
        // emptied it whenever an idle workflow's last run fell outside the range.
        Instant trendSince = EtlTrendChart.since(range);
        int recentLimit = trendLimit(range);
        List<EtlWorkflowRun> recentRuns = service.runsOf(id, trendSince, recentLimit);
        // With the default range there is no trend cutoff: the unfiltered query already
        // returns every row the five-row table needs, so do not run it twice.
        List<EtlWorkflowRun> runs = trendSince == null
                ? recentRuns.subList(0, Math.min(5, recentRuns.size()))
                : service.runsOf(id, (Instant) null, 5);
        boolean trendTruncated = trendSince != null && recentRuns.size() >= recentLimit;
        EtlWorkflowRun selected;
        if (run == null) {
            selected = runs.isEmpty() ? null : runs.get(0);
        } else {
            // Fetch by id rather than substituting the newest run: an older bookmarked run
            // must not render different nodes under its URL.
            selected = runner.runOf(run)
                    .filter(candidate -> candidate.getWorkflowId().equals(id))
                    .orElse(null);
            if (selected == null) {
                flash.addFlashAttribute("error", "error.etl.workflow.run.notFound");
                return "redirect:/etl/workflows/" + id;
            }
        }
        boolean running = runner.isRunning(id);
        model.addAttribute("workflow", workflow);
        model.addAttribute("runs", runs);
        model.addAttribute("runTotal", service.countRuns(id));
        model.addAttribute("selectedRun", selected);
        model.addAttribute("range", range);
        model.addAttribute("wfId", id);
        // Idle pages watch for a scheduled run appearing; a pinned ?run= historical view
        // must not jump away when a new run starts.
        model.addAttribute("wfPinnedRun", run != null);
        model.addAttribute("wfLatestRunId", runs.isEmpty() ? null : runs.get(0).getId());
        // The trend card only polls while the workflow runs; the fragment drops the URL
        // when the run finishes, which is what stops the loop.
        model.addAttribute("trendRefresh", running);
        model.addAttribute("wfTrendRun", run != null && selected != null ? selected.getId() : null);
        model.addAttribute("wfTrendTruncated", trendTruncated);
        addTrend(model, recentRuns, trendSince, range);
        addMonitor(model, id, selected);
        model.addAttribute("running", running);
        model.addAttribute("activeRun", service.activeRun(id).orElse(null));
        return "etl-workflow-detail";
    }

    /** Bypassed/reused/canceled rows keep their storage enum; the monitor shows what happened. */
    private static String monitorDisplayStatus(EtlWorkflowNodeRun row) {
        EtlWorkflowNodeStatus status = row.getStatusOrDefault();
        if (status == EtlWorkflowNodeStatus.SUCCESS) {
            String detail = row.getDetail();
            if ("wf.node.bypassed".equals(detail)) {
                return "BYPASSED";
            }
            if (detail != null && detail.startsWith("wf.node.reused:")) {
                return "REUSED";
            }
        }
        if (status == EtlWorkflowNodeStatus.FAILED
                || status == EtlWorkflowNodeStatus.SKIPPED) {
            String error = row.getErrorMessage();
            if ("error.etl.cancelled".equals(error)
                    || "error.etl.workflow.canceled".equals(error)) {
                return "CANCELED";
            }
        }
        return status.name();
    }

    /** Icon ids from static/vendor/icons.svg for each node status (RUNNING uses a CSS spinner). */
    private static String statusIcon(String status) {
        return switch (status) {
            case "SUCCESS" -> "check-circle-fill";
            case "FAILED" -> "x-circle-fill";
            case "RUNNING" -> "arrow-repeat";
            case "CONDITION_FALSE" -> "exclamation-triangle-fill";
            case "BLOCKED" -> "info-circle";
            case "SKIPPED", "BYPASSED" -> "pause-fill";
            case "CANCELED" -> "x-lg";
            case "REUSED" -> "arrow-repeat";
            case "WAITING" -> "hourglass";
            default -> "clock";
        };
    }

    private static Map<String, String> statusIcons() {
        Map<String, String> icons = new LinkedHashMap<>();
        for (EtlWorkflowNodeStatus status : EtlWorkflowNodeStatus.values()) {
            icons.put(status.name(), statusIcon(status.name()));
        }
        icons.put("BYPASSED", statusIcon("BYPASSED"));
        icons.put("REUSED", statusIcon("REUSED"));
        icons.put("CANCELED", statusIcon("CANCELED"));
        return icons;
    }

    /** Lightweight poll for the detail page while no selected run is live. */
    @GetMapping("/{id}/run-state")
    @ResponseBody
    public Map<String, Object> runState(@PathVariable Long id) {
        Map<String, Object> out = new LinkedHashMap<>();
        if (service.findById(id).isEmpty()) {
            out.put("found", false);
            return out;
        }
        List<EtlWorkflowRun> latest = service.runsOf(id, 1);
        EtlWorkflowRun newest = latest.isEmpty() ? null : latest.get(0);
        out.put("found", true);
        out.put("running", runner.isRunning(id));
        out.put("latestRunId", newest == null ? null : newest.getId());
        out.put("status", newest == null || newest.getStatus() == null
                ? null : newest.getStatus().name());
        return out;
    }

    /** The monitor card's 5-second fragment, same swap pattern as the CDC card. */
    @GetMapping("/runs/{runId}/card")
    public String runCard(@PathVariable Long runId, Model model) {
        EtlWorkflowRun run = runner.runOf(runId).orElse(null);
        if (run == null) {
            model.addAttribute("selectedRun", null);
            model.addAttribute("nodeRuns", List.of());
            model.addAttribute("taskNames", Map.of());
            model.addAttribute("nodeErrors", Map.of());
            model.addAttribute("nodeDetails", Map.of());
            model.addAttribute("nodeRunStatuses", Map.of());
            model.addAttribute("nodeRunNames", Map.of());
            model.addAttribute("wfNodeRerunAllowed", false);
            model.addAttribute("wfStatusIcons", statusIcons());
            model.addAttribute("monitorRefreshedAt", Instant.now());
            emptyMonitorGraph(model);
            return "etl-workflow-monitor :: card";
        }
        model.addAttribute("selectedRun", run);
        addMonitor(model, run.getWorkflowId(), run);
        return "etl-workflow-monitor :: card";
    }

    /**
     * The trend card's 5-second fragment. Unlike the monitor card it is keyed by workflow,
     * not by a selected run; it keeps polling only while the workflow is running.
     */
    @GetMapping("/{id}/trend-card")
    public String trendCard(@PathVariable Long id,
                            @RequestParam(defaultValue = "20") String range,
                            @RequestParam(required = false) Long run,
                            Model model) {
        EtlWorkflow workflow = service.findById(id).orElse(null);
        model.addAttribute("wfId", id);
        model.addAttribute("range", range);
        model.addAttribute("wfTrendRun", run);
        model.addAttribute("trendRefresh", workflow != null && runner.isRunning(id));
        if (workflow == null) {
            model.addAttribute("wfTrendCount", 0);
            model.addAttribute("wfTrendTruncated", false);
        } else {
            Instant since = EtlTrendChart.since(range);
            int limit = trendLimit(range);
            List<EtlWorkflowRun> recentRuns = service.runsOf(id, since, limit);
            model.addAttribute("wfTrendTruncated", since != null && recentRuns.size() >= limit);
            addTrend(model, recentRuns, since, range);
        }
        return "etl-workflow-trend :: card";
    }

    /**
     * "20" is the bounded last-20 window. A date range loads enough rows to cover the window
     * at common schedules (an hourly workflow is 168/720/2160 rows over 7/30/90 days) while
     * keeping the running 5-second refresh bounded; a schedule faster than the cap truncates
     * its oldest buckets, which the chart renders as a gap rather than a fake zero.
     */
    private static int trendLimit(String range) {
        return switch (range) {
            case "7d" -> 1_000;
            case "30d" -> 2_500;
            case "90d" -> 5_000;
            default -> 20;
        };
    }

    /** 7 days is one point per 6 hours; longer windows use one point per day. */
    private static long bucketMillis(String range) {
        return "7d".equals(range) ? Duration.ofHours(6).toMillis()
                : Duration.ofDays(1).toMillis();
    }

    @GetMapping("/{id}/export")
    public ResponseEntity<?> export(@PathVariable Long id) {
        // The JSON carries script SQL and node settings in plain text. Two gates, same as the
        // editor: the role must be able to write at all (a viewer could otherwise fetch the
        // URL directly), and the caller must own — or be allowed to edit — this workflow
        // (otherwise any operator could read another owner's script SQL by guessing an id).
        if (!AccessGuard.current().canWrite()) {
            throw new org.springframework.security.access.AccessDeniedException("error.forbidden");
        }
        EtlWorkflow workflow = service.findById(id).orElse(null);
        if (workflow == null) {
            return ResponseEntity.notFound().build();
        }
        AccessGuard.current().requireEditable(workflow.getOwnerUsername());
        String json = service.exportJson(id);
        String filename = "jync-workflow-" + id + ".json";
        return ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_DISPOSITION, ContentDisposition.attachment()
                        .filename(filename, StandardCharsets.UTF_8).build().toString())
                .contentType(MediaType.APPLICATION_JSON)
                .body(json.getBytes(StandardCharsets.UTF_8));
    }

    @PostMapping("/import")
    public String importJson(@RequestParam("file") MultipartFile file,
                             RedirectAttributes flash) {
        if (!AccessGuard.current().canWrite()) {
            throw new org.springframework.security.access.AccessDeniedException("error.forbidden");
        }
        try {
            EtlWorkflow saved = service.importJson(
                    new String(file.getBytes(), StandardCharsets.UTF_8), AccessGuard.current());
            audit.record(com.qqmu.jync.model.AuditAction.ETL_WORKFLOW_SAVE,
                    saveDetail("@imported", saved.getName(),
                            kindCountsOf(service.nodesOf(saved.getId()))));
            flash.addFlashAttribute("message", "msg.etl.workflow.imported");
            return "redirect:/etl/workflows/" + saved.getId() + "/edit";
        } catch (IOException | IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage() == null
                    ? "error.etl.workflow.json.invalid" : e.getMessage());
            return "redirect:/etl/workflows";
        }
    }

    private void addMonitor(Model model, Long workflowId, EtlWorkflowRun run) {
        model.addAttribute("wfStatusIcons", statusIcons());
        model.addAttribute("monitorRefreshedAt", Instant.now());
        // The cached graph snapshot already carries the task names; only ask the database
        // when a run row references a task the snapshot no longer knows (renamed/deleted
        // after it was cached). Otherwise every 5-second card refresh costs one more query.
        // Read it once and pass it to the DAG builder instead of looking it up twice.
        EtlWorkflowService.GraphSnapshot snapshot =
                workflowId == null ? null : service.graph(workflowId);
        if (run == null) {
            model.addAttribute("nodeRuns", List.of());
            model.addAttribute("taskNames", Map.of());
            model.addAttribute("nodeErrors", Map.of());
            model.addAttribute("nodeDetails", Map.of());
            model.addAttribute("nodeRunStatuses", Map.of());
            model.addAttribute("nodeRunNames", Map.of());
            model.addAttribute("wfNodeRerunAllowed", false);
            addMonitorGraph(model, null, List.of(), Map.of(), snapshot);
            return;
        }
        List<EtlWorkflowNodeRun> nodeRuns = service.nodeRunsOf(run.getId());
        Map<Long, String> taskNames = new HashMap<>();
        if (snapshot != null) {
            taskNames.putAll(snapshot.taskNames());
        }
        boolean missingTaskName = false;
        for (EtlWorkflowNodeRun nodeRun : nodeRuns) {
            if (nodeRun.getTaskId() != null && nodeRun.getTaskId() > 0
                    && !taskNames.containsKey(nodeRun.getTaskId())) {
                missingTaskName = true;
                break;
            }
        }
        if (missingTaskName) {
            taskNames.putAll(runner.nodeTaskNames(run.getId()));
        }
        model.addAttribute("nodeRuns", nodeRuns);
        model.addAttribute("taskNames", taskNames);
        // Built-in nodes have no task name; the table shows their localized kind instead of
        // "#0". Resolved here rather than in the template to keep the nested message
        // expression out of SpringEL.
        Map<Long, String> nodeRunNames = new HashMap<>();
        if (snapshot != null) {
            Map<Long, EtlWorkflowNode> byId = new HashMap<>();
            for (EtlWorkflowNode node : snapshot.nodes()) {
                byId.put(node.getId(), node);
            }
            for (EtlWorkflowNodeRun nodeRun : nodeRuns) {
                EtlWorkflowNode node = byId.get(nodeRun.getNodeId());
                if (node == null) {
                    continue;
                }
                if (node.getNodeName() != null && !node.getNodeName().isBlank()) {
                    nodeRunNames.put(nodeRun.getId(), node.getNodeName());
                } else if (!node.isTask()) {
                    nodeRunNames.put(nodeRun.getId(), messages.getMessage("wf.kind."
                                    + node.kindOrDefault().name(),
                            null, LocaleContextHolder.getLocale()));
                }
            }
        }
        model.addAttribute("nodeRunNames", nodeRunNames);
        model.addAttribute("wfMonitorId", workflowId);
        boolean canRerun = false;
        try {
            // Reuse the cached graph's workflow row; polling the monitor every 5s must not
            // add another metadata read for the rerun permission check.
            EtlWorkflow monitorWorkflow = workflowId == null ? null
                    : (snapshot != null ? snapshot.workflow()
                            : service.findById(workflowId).orElse(null));
            canRerun = monitorWorkflow != null
                    && AccessGuard.current().canWrite()
                    && AccessGuard.current().canEdit(monitorWorkflow.getOwnerUsername())
                    && run != null && run.getStatus() != EtlWorkflowRunStatus.RUNNING
                    && !runner.isRunning(workflowId);
        } catch (RuntimeException ignored) {
            // A fragment refresh without an authenticated context simply hides the action.
        }
        model.addAttribute("wfNodeRerunAllowed", canRerun);
        Map<Long, String> nodeErrors = new HashMap<>();
        Map<Long, String> nodeDetails = new HashMap<>();
        Map<Long, String> nodeRunStatuses = new HashMap<>();
        for (EtlWorkflowNodeRun nodeRun : nodeRuns) {
            nodeRunStatuses.put(nodeRun.getId(), monitorDisplayStatus(nodeRun));
            if (nodeRun.getErrorMessage() != null) {
                nodeErrors.put(nodeRun.getId(), localized(nodeRun.getErrorMessage()));
            } else if (nodeRun.getDetail() != null || nodeRun.getOutputVars() != null) {
                // A successful built-in node's outcome (rows affected, elapsed, extracted
                // variables); the reason column shows it where an error would otherwise sit.
                String detail = nodeRun.getDetail() == null ? null
                        : localizedDetail(nodeRun.getDetail());
                String vars = outputVarsSummary(nodeRun.getOutputVars());
                if (vars != null) {
                    detail = detail == null ? vars : detail + " · " + vars;
                }
                if (detail != null) {
                    nodeDetails.put(nodeRun.getId(), detail);
                }
            }
        }
        model.addAttribute("nodeErrors", nodeErrors);
        model.addAttribute("nodeDetails", nodeDetails);
        model.addAttribute("nodeRunStatuses", nodeRunStatuses);
        addMonitorGraph(model, run, nodeRuns, taskNames, snapshot);
    }

    /**
     * Per-run trend for the bounded "last 20" window. A date range buckets instead: one point
     * per run would either truncate the older part of the window or draw thousands of points.
     * A running run contributes no point: the line breaks rather than pretending it finished
     * in zero milliseconds. Canceled runs are excluded from the success rate but still show
     * their duration.
     */
    private static void addTrend(Model model, List<EtlWorkflowRun> newestFirst,
                                 Instant since, String range) {
        if (since != null) {
            WorkflowRunTrend.View view = WorkflowRunTrend.bucketed(newestFirst, since,
                    Instant.now(), bucketMillis(range));
            addTrend(model, view.durations(), view.failures(), view.outcomes(),
                    view.allDurations(), view.from(), view.to(), newestFirst.size());
            return;
        }
        List<EtlWorkflowRun> chronological = new ArrayList<>(newestFirst);
        Collections.reverse(chronological);
        List<Long> durations = new ArrayList<>(chronological.size());
        List<Long> failures = new ArrayList<>(chronological.size());
        List<Boolean> outcomes = new ArrayList<>(chronological.size());
        List<Long> allDurations = new ArrayList<>(chronological.size());
        for (EtlWorkflowRun run : chronological) {
            Long duration = null;
            if (run.getStartedAt() != null && run.getFinishedAt() != null) {
                duration = Math.max(0L,
                        Duration.between(run.getStartedAt(), run.getFinishedAt()).toMillis());
            }
            durations.add(duration);
            EtlWorkflowRunStatus status = run.getStatus();
            if (status == EtlWorkflowRunStatus.SUCCESS) {
                failures.add(0L);
                outcomes.add(Boolean.TRUE);
                if (duration != null) {
                    allDurations.add(duration);
                }
            } else if (status == EtlWorkflowRunStatus.FAILED) {
                failures.add(100L);
                outcomes.add(Boolean.FALSE);
                if (duration != null) {
                    allDurations.add(duration);
                }
            } else {
                // RUNNING has no outcome yet; CANCELED is not a failure of the workflow.
                failures.add(null);
                outcomes.add(null);
            }
        }
        addTrend(model, durations, failures, outcomes, allDurations,
                newestFirst.isEmpty() ? null
                        : newestFirst.get(newestFirst.size() - 1).getStartedAt(),
                newestFirst.isEmpty() ? null : newestFirst.get(0).getStartedAt(),
                chronological.size());
    }

    private static void addTrend(Model model, List<Long> durations, List<Long> failures,
                                 List<Boolean> outcomes, List<Long> allDurations,
                                 Instant from, Instant to, int count) {
        model.addAttribute("wfTrendCount", count);
        model.addAttribute("wfTrendDurationPoints", EtlTrendChart.points(durations));
        model.addAttribute("wfTrendDurationArea", EtlTrendChart.area(durations));
        model.addAttribute("wfTrendDurationMax", EtlTrendChart.max(durations));
        model.addAttribute("wfTrendFailurePoints", EtlTrendChart.points(failures, 100));
        model.addAttribute("wfTrendFailureArea", EtlTrendChart.area(failures, 100));
        model.addAttribute("wfTrendSummary", EtlTrendChart.summary(outcomes, allDurations));
        model.addAttribute("wfTrendFrom", from);
        model.addAttribute("wfTrendTo", to);
    }

    private void emptyMonitorGraph(Model model) {
        model.addAttribute("monitorNodes", List.of());
        model.addAttribute("monitorEdges", List.of());
        model.addAttribute("monitorWidth", 640);
        model.addAttribute("monitorHeight", 360);
    }

    /**
     * Read-only DAG for the monitor card: the canvas coordinates stored by the editor, the
     * committed edges and each node's run status. Rendered server-side so the card's 5-second
     * innerHTML swap needs no JavaScript re-initialization.
     */
    private void addMonitorGraph(Model model, EtlWorkflowRun run,
                                 List<EtlWorkflowNodeRun> nodeRuns,
                                 Map<Long, String> taskNames,
                                 EtlWorkflowService.GraphSnapshot snapshot) {
        // Cached snapshot passed by addMonitor: the 5-second refresh reuses the
        // definition/nodes/edges/names and only re-reads the live node run rows.
        if (snapshot == null || snapshot.nodes().isEmpty()) {
            emptyMonitorGraph(model);
            return;
        }
        List<EtlWorkflowNode> nodeList = snapshot.nodes();
        List<EtlWorkflowEdge> edgeList = snapshot.edges();

        // Positions come from the editor. A graph that was imported without coordinates
        // (all 0/0) is laid out as a grid so the cards do not pile up in one spot.
        boolean positioned = nodeList.stream().anyMatch(n -> n.getPosX() != null
                && n.getPosY() != null && (n.getPosX() != 0 || n.getPosY() != 0));
        Map<Long, int[]> positions = new HashMap<>();
        int index = 0;
        for (EtlWorkflowNode node : nodeList) {
            int x;
            int y;
            if (positioned) {
                x = node.getPosX() == null ? 0 : node.getPosX();
                y = node.getPosY() == null ? 0 : node.getPosY();
            } else {
                x = 40 + (index % 4) * 240;
                y = 40 + (index / 4) * 110;
            }
            positions.put(node.getId(), new int[] {x, y});
            index++;
        }
        if (positioned && !positions.isEmpty()) {
            int minX = Integer.MAX_VALUE;
            int minY = Integer.MAX_VALUE;
            for (int[] position : positions.values()) {
                minX = Math.min(minX, position[0]);
                minY = Math.min(minY, position[1]);
            }
            // Negative / zero coordinates from dragging a node above-left of the editor
            // origin are valid canvas positions, but the monitor uses a normal scrollable
            // div that cannot scroll to negative offsets. Shift the view to keep a margin.
            int shiftX = minX < 40 ? 40 - minX : 0;
            int shiftY = minY < 40 ? 40 - minY : 0;
            if (shiftX != 0 || shiftY != 0) {
                for (int[] position : positions.values()) {
                    position[0] += shiftX;
                    position[1] += shiftY;
                }
            }
        }

        // Keyed by TASK, not by node row: tasks are unique inside one run, so the task id
        // is the stable key even for legacy runs whose node ids were replaced by a re-save.
        // Built-in nodes match by node id (the save path now keeps ids for surviving keys).
        Map<Long, EtlWorkflowNodeRun> runByTask = new HashMap<>();
        Map<Long, EtlWorkflowNodeRun> runByNode = new HashMap<>();
        for (EtlWorkflowNodeRun nodeRun : nodeRuns) {
            if (nodeRun.getTaskId() != null && nodeRun.getTaskId() > 0) {
                runByTask.put(nodeRun.getTaskId(), nodeRun);
            } else {
                runByNode.put(nodeRun.getNodeId(), nodeRun);
            }
        }
        boolean ran = run != null;
        boolean running = ran && run.getStatusOrDefault() == EtlWorkflowRunStatus.RUNNING;

        // Names come from the cached definition snapshot; the run-based map is a fallback
        // for tasks deleted after the snapshot was taken.
        Map<Long, String> names = snapshot.taskNames();

        List<Map<String, Object>> monitorNodes = new ArrayList<>();
        Map<Long, String> displayStatusByNodeId = new HashMap<>();
        int width = 640;
        // Compact baseline: the canvas is as tall as the graph needs, not a fixed 360px box
        // that leaves a strip of empty background under a one-row workflow. The CSS caps the
        // visible height at 420px and scrolls longer graphs.
        int height = 160;
        for (EtlWorkflowNode node : nodeList) {
            int[] position = positions.get(node.getId());
            EtlWorkflowNodeRun row = node.isTask()
                    ? runByTask.get(node.getTaskId())
                    : runByNode.get(node.getId());
            String status;
            if (row != null) {
                status = monitorDisplayStatus(row);
            } else {
                // A node added after this finished run has no row: show "not run", not the
                // "waiting" that would suggest the finished run is still about to execute it.
                status = running ? EtlWorkflowNodeStatus.WAITING.name()
                        : EtlWorkflowNodeStatus.NONE.name();
            }
            displayStatusByNodeId.put(node.getId(), status);
            String fallbackName = node.isTask()
                    ? names.getOrDefault(node.getTaskId(),
                            taskNames.getOrDefault(node.getTaskId(),
                                    "#" + node.getTaskId()))
                    : messages.getMessage("wf.kind." + node.kindOrDefault().name(),
                            null, LocaleContextHolder.getLocale());
            String customName = node.getNodeName() != null && !node.getNodeName().isBlank()
                    ? node.getNodeName() : null;
            Map<String, Object> view = new LinkedHashMap<>();
            view.put("key", "n" + node.getId());
            view.put("name", customName != null ? customName : fallbackName);
            view.put("title", customName != null
                    ? customName + " · " + fallbackName : fallbackName);
            view.put("x", position[0]);
            view.put("y", position[1]);
            view.put("status", status);
            view.put("statusKey", "wf.nodeStatus." + status);
            view.put("icon", statusIcon(status));
            monitorNodes.add(view);
            width = Math.max(width, position[0] + MONITOR_NODE_W + 40);
            height = Math.max(height, position[1] + MONITOR_NODE_H + 40);
        }

        List<Map<String, Object>> monitorEdges = new ArrayList<>();
        for (EtlWorkflowEdge edge : edgeList) {
            int[] from = positions.get(edge.getFromNodeId());
            int[] to = positions.get(edge.getToNodeId());
            if (from == null || to == null) {
                continue;
            }
            int x1 = from[0] + MONITOR_NODE_W;
            int y1 = from[1] + MONITOR_NODE_H / 2;
            int x2 = to[0];
            int y2 = to[1] + MONITOR_NODE_H / 2;
            int dx = Math.max(40, Math.abs(x2 - x1) / 2);
            EtlWorkflowEdgeCondition condition = edge.conditionOrDefault();
            Map<String, Object> view = new LinkedHashMap<>();
            view.put("d", "M " + x1 + " " + y1 + " C " + (x1 + dx) + " " + y1 + ", "
                    + (x2 - dx) + " " + y2 + ", " + x2 + " " + y2);
            view.put("condition", condition.name());
            view.put("taken", ran && edgeTaken(displayStatusByNodeId.get(edge.getFromNodeId()),
                    condition));
            // Present even for SUCCESS: SpringEL resolves a missing map key as an error,
            // not null, and the template asks for it on every edge.
            view.put("labelKey", null);
            view.put("labelX", 0.0);
            view.put("labelY", 0.0);
            if (condition != EtlWorkflowEdgeCondition.SUCCESS) {
                view.put("labelKey",
                        "wf.edge." + condition.name().toLowerCase(Locale.ROOT));
                view.put("labelX", (x1 + x2) / 2.0);
                view.put("labelY", (y1 + y2) / 2.0 - 7);
            }
            monitorEdges.add(view);
        }

        model.addAttribute("monitorNodes", monitorNodes);
        model.addAttribute("monitorEdges", monitorEdges);
        model.addAttribute("monitorWidth", width);
        model.addAttribute("monitorHeight", height);
    }

    /** Whether the run followed an edge out of its source, using the same branch rules. */
    static boolean edgeTaken(String sourceStatus, EtlWorkflowEdgeCondition condition) {
        if (sourceStatus == null) {
            return false;
        }
        String status = "BYPASSED".equals(sourceStatus) || "REUSED".equals(sourceStatus)
                ? "SUCCESS" : sourceStatus;
        return switch (condition) {
            case SUCCESS -> "SUCCESS".equals(status);
            case FAILURE -> "FAILED".equals(status) || "CONDITION_FALSE".equals(status);
            // The runner treats an ALWAYS edge as satisfied by any terminal predecessor,
            // including a BLOCKED one (that is how "always" branches after an unmet gate
            // run). Cancel/skip end the run, so those never lead to a successor.
            case ALWAYS -> "SUCCESS".equals(status) || "FAILED".equals(status)
                    || "CONDITION_FALSE".equals(status) || "BLOCKED".equals(status);
        };
    }

    /** The editor palette: every standalone task the caller may reference. */
    private void addPalette(Model model) {
        List<Map<String, Object>> palette = new ArrayList<>();
        for (EtlTaskRepository.PaletteOption task : tasks.findPaletteOptions()) {
            if (!AccessGuard.current().canEdit(task.getOwnerUsername())) {
                continue;
            }
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("id", task.getId());
            entry.put("name", task.getName());
            entry.put("kind", (task.getTargetKind() == null
                    ? com.qqmu.jync.model.EtlTargetKind.JDBC : task.getTargetKind()).name());
            entry.put("scheduled", Boolean.TRUE.equals(task.getEnabled())
                    && task.getCronExpression() != null
                    && !task.getCronExpression().isBlank());
            entry.put("sourceDbId", task.getSourceDbId());
            palette.add(entry);
        }
        model.addAttribute("palette", palette);

        // SCRIPT nodes run on a saved connection; the editor offers the ones the caller can
        // edit, with the same ownership rule as task references. Grouped by role so the
        // searchable picker can show source and target connections separately.
        List<Map<String, Object>> sourceConnections = new ArrayList<>();
        List<Map<String, Object>> targetConnections = new ArrayList<>();
        if (databaseConfigs != null) {
            List<com.qqmu.jync.repository.DatabaseConfigRepository.PaletteOption> configs =
                    new ArrayList<>(databaseConfigs.paletteOptions());
            configs.sort(java.util.Comparator.comparing(
                    com.qqmu.jync.repository.DatabaseConfigRepository.PaletteOption::getName,
                    java.util.Comparator.nullsLast(String.CASE_INSENSITIVE_ORDER)));
            for (com.qqmu.jync.repository.DatabaseConfigRepository.PaletteOption config
                    : configs) {
                if (!AccessGuard.current().canEdit(config.getOwnerUsername())) {
                    continue;
                }
                com.qqmu.jync.model.DatabaseType effective = paletteEffectiveType(config);
                // A native Mongo source has no JDBC connection for a SCRIPT node.
                if (effective == com.qqmu.jync.model.DatabaseType.MONGODB_NATIVE) {
                    continue;
                }
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("id", config.getId());
                entry.put("name", config.getName());
                entry.put("type", effective.name());
                if (config.getRole() == com.qqmu.jync.model.ConnectionRole.SOURCE) {
                    sourceConnections.add(entry);
                } else {
                    targetConnections.add(entry);
                }
            }
        }
        model.addAttribute("scriptSourceConnections", sourceConnections);
        model.addAttribute("scriptTargetConnections", targetConnections);
        boolean httpEnabled = featureSwitches == null || featureSwitches.httpEnabled();
        boolean scriptEnabled = featureSwitches == null || featureSwitches.scriptEnabled();
        model.addAttribute("workflowHttpEnabled", httpEnabled);
        model.addAttribute("workflowScriptEnabled", scriptEnabled);
        if (!scriptEnabled) {
            model.addAttribute("scriptSourceConnections", List.of());
            model.addAttribute("scriptTargetConnections", List.of());
        }
    }

    /** Validation messages travel as i18n keys with an optional ":detail" suffix. */
    /** Compact display of built-in node output variables for the monitor reason column. */
    private String outputVarsSummary(String json) {
        if (json == null || json.isBlank()) {
            return null;
        }
        try {
            tools.jackson.databind.JsonNode node = objectMapper.readTree(json);
            if (node == null || !node.isObject()) {
                return null;
            }
            StringBuilder out = new StringBuilder();
            int count = 0;
            for (var entry : node.properties()) {
                if (count >= 6) {
                    out.append("…");
                    break;
                }
                if (count > 0) {
                    out.append(", ");
                }
                tools.jackson.databind.JsonNode value = entry.getValue();
                String text = value == null || value.isNull() ? ""
                        : (value.isString() ? value.asString("") : value.toString());
                if (text.length() > 60) {
                    text = text.substring(0, 60) + "…";
                }
                out.append(entry.getKey()).append('=').append(text);
                count++;
            }
            return out.length() == 0 ? null : out.toString();
        } catch (RuntimeException e) {
            return null;
        }
    }

    private String localized(String key) {
        if (key == null) {
            return "error.etl.workflow.invalid";
        }
        int colon = key.indexOf(':');
        String head = colon > 0 ? key.substring(0, colon) : key;
        String suffix = colon > 0 ? key.substring(colon + 1) : "";
        String text = messages.getMessage(head, null, head, LocaleContextHolder.getLocale());
        if (suffix.isEmpty()) {
            return text;
        }
        if (text.contains("{0}")) {
            return messages.getMessage(head, new Object[]{suffix}, text,
                    LocaleContextHolder.getLocale());
        }
        return text + ": " + suffix;
    }

    /**
     * A node detail is an i18n key with a comma-joined argument tail (script/HTTP/wait/
     * query/poll/reuse outcomes); an unparseable tail falls back to the generic
     * key:suffix shape so the monitor can never render an exception instead of a row.
     */
    private String localizedDetail(String detail) {
        String prefix = "wf.node.script.result:";
        if (detail.startsWith(prefix)) {
            String[] parts = detail.substring(prefix.length()).split(",", 2);
            try {
                long count = Long.parseLong(parts[0]);
                long elapsed = Long.parseLong(parts[1]);
                String messageKey = count < 0
                        ? "wf.node.script.resultNoCount" : "wf.node.script.result";
                Object[] args = count < 0
                        ? new Object[]{elapsed} : new Object[]{count, elapsed};
                return messages.getMessage(messageKey, args,
                        LocaleContextHolder.getLocale());
            } catch (RuntimeException ignored) {
                // Fall through to the generic rendering below.
            }
        }
        String httpPrefix = "wf.node.http.result:";
        if (detail.startsWith(httpPrefix)) {
            String[] parts = detail.substring(httpPrefix.length()).split(",", 2);
            try {
                long status = Long.parseLong(parts[0]);
                long elapsed = Long.parseLong(parts[1]);
                return messages.getMessage("wf.node.http.result",
                        new Object[]{status, elapsed}, LocaleContextHolder.getLocale());
            } catch (RuntimeException ignored) {
                // Fall through to the generic rendering below.
            }
        }
        String waitPrefix = "wf.node.wait.result:";
        if (detail.startsWith(waitPrefix)) {
            try {
                long seconds = Long.parseLong(detail.substring(waitPrefix.length()));
                return messages.getMessage("wf.node.wait.result", new Object[]{seconds},
                        LocaleContextHolder.getLocale());
            } catch (RuntimeException ignored) {
                // Fall through to the generic rendering below.
            }
        }
        if ("wf.node.bypassed".equals(detail)) {
            return messages.getMessage("wf.node.bypassed", null,
                    LocaleContextHolder.getLocale());
        }
        String pollPrefix = "wf.node.poll.result:";
        if (detail.startsWith(pollPrefix)) {
            String[] parts = detail.substring(pollPrefix.length()).split(",", 2);
            try {
                long attempts = Long.parseLong(parts[0]);
                long elapsed = Long.parseLong(parts[1]);
                return messages.getMessage("wf.node.poll.result",
                        new Object[]{attempts, elapsed}, LocaleContextHolder.getLocale());
            } catch (RuntimeException ignored) {
                // Fall through to the generic rendering below.
            }
        }
        String queryPrefix = "wf.node.query.result:";
        if (detail.startsWith(queryPrefix)) {
            String[] parts = detail.substring(queryPrefix.length()).split(",", 2);
            try {
                long elapsed = Long.parseLong(parts[0]);
                String preview = parts.length > 1 ? parts[1] : "";
                return messages.getMessage("wf.node.query.result",
                        new Object[]{elapsed, preview}, LocaleContextHolder.getLocale());
            } catch (RuntimeException ignored) {
                // Fall through to the generic rendering below.
            }
        }
        String varPrefix = "wf.node.var.result:";
        if (detail.startsWith(varPrefix)) {
            String name = detail.substring(varPrefix.length());
            return messages.getMessage("wf.node.var.result", new Object[]{name},
                    LocaleContextHolder.getLocale());
        }
        String reusedPrefix = "wf.node.reused:";
        if (detail.startsWith(reusedPrefix)) {
            try {
                long fromRunId = Long.parseLong(detail.substring(reusedPrefix.length()));
                return messages.getMessage("wf.node.reused", new Object[]{fromRunId},
                        LocaleContextHolder.getLocale());
            } catch (RuntimeException ignored) {
                // Fall through to the generic rendering below.
            }
        }
        return localized(detail);
    }

    /** Same rule the scheduler uses: an enabled task with a cron fires on its own. */
    private static boolean hasOwnSchedule(com.qqmu.jync.model.EtlTask task) {
        return Boolean.TRUE.equals(task.getEnabled())
                && task.getCronExpression() != null && !task.getCronExpression().isBlank();
    }

    private static com.qqmu.jync.model.DatabaseType paletteEffectiveType(
            com.qqmu.jync.repository.DatabaseConfigRepository.PaletteOption config) {
        com.qqmu.jync.model.DatabaseType type = config.getType();
        if (type != com.qqmu.jync.model.DatabaseType.CUSTOM) {
            return type == null ? com.qqmu.jync.model.DatabaseType.CUSTOM : type;
        }
        com.qqmu.jync.model.DatabaseType representative =
                com.qqmu.jync.model.DatabaseType.representativeOf(
                        config.getDialectFamily() == null
                                ? com.qqmu.jync.model.DatabaseType.DialectFamily.GENERIC
                                : config.getDialectFamily());
        return representative == null ? com.qqmu.jync.model.DatabaseType.CUSTOM : representative;
    }

    private String toJson(Map<String, Object> value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (RuntimeException e) {
            return "{\"nodes\":[],\"edges\":[]}";
        }
    }
}
