package com.qqmu.jync.controller;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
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
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.service.auth.AccessGuard;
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

    public EtlWorkflowController(EtlWorkflowService service, EtlWorkflowRunner runner,
                                 EtlTaskRepository tasks, ObjectMapper objectMapper,
                                 MessageSource messages) {
        this.service = service;
        this.runner = runner;
        this.tasks = tasks;
        this.objectMapper = objectMapper;
        this.messages = messages;
    }

    @GetMapping
    public String list(Model model) {
        List<EtlWorkflow> workflows = service.findAll();
        Map<Long, EtlWorkflowRun> lastRuns = new HashMap<>();
        Map<Long, Integer> nodeCounts = new HashMap<>();
        for (EtlWorkflow workflow : workflows) {
            service.latestRun(workflow.getId()).ifPresent(run ->
                    lastRuns.put(workflow.getId(), run));
            nodeCounts.put(workflow.getId(), Math.toIntExact(
                    service.nodeCount(workflow.getId())));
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
        List<Map<String, Object>> nodeJson = new ArrayList<>();
        for (EtlWorkflowNode node : nodeList) {
            String key = "n" + node.getId();
            keys.put(node.getId(), key);
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("key", key);
            entry.put("taskId", node.getTaskId());
            entry.put("x", node.getPosX());
            entry.put("y", node.getPosY());
            entry.put("scheduled", tasks.findById(node.getTaskId())
                    .map(EtlWorkflowController::hasOwnSchedule).orElse(false));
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
        try {
            EtlWorkflow saved = service.save(form, AccessGuard.current());
            return ResponseEntity.ok(Map.of("id", saved.getId()));
        } catch (IllegalArgumentException | IllegalStateException e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(Map.of("error", localized(e.getMessage())));
        }
    }

    @PostMapping("/{id}/delete")
    public String delete(@PathVariable Long id, RedirectAttributes flash) {
        try {
            service.delete(id, AccessGuard.current());
            flash.addFlashAttribute("message", "msg.etl.workflow.deleted");
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/etl/workflows";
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
            flash.addFlashAttribute("message", "msg.etl.workflow.started");
            return "redirect:/etl/workflows/" + id + "?run=" + run.getId();
        } catch (IllegalArgumentException | IllegalStateException e) {
            flash.addFlashAttribute("error", e.getMessage());
            return "redirect:/etl/workflows/" + id;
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
        flash.addFlashAttribute("message", "msg.etl.workflow.canceling");
        return "redirect:/etl/workflows/" + run.getWorkflowId() + "?run=" + runId;
    }

    @GetMapping("/{id}")
    public String detail(@PathVariable Long id,
                         @RequestParam(required = false) Long run,
                         Model model, RedirectAttributes flash) {
        EtlWorkflow workflow = service.findById(id).orElse(null);
        if (workflow == null) {
            flash.addFlashAttribute("error", "error.etl.workflow.not.found");
            return "redirect:/etl/workflows";
        }
        // Newest five only, like the ETL task page: the rest lives in the change log.
        List<EtlWorkflowRun> runs = service.runsOf(id, 5);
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
        model.addAttribute("workflow", workflow);
        model.addAttribute("runs", runs);
        model.addAttribute("runTotal", service.countRuns(id));
        model.addAttribute("selectedRun", selected);
        addMonitor(model, id, selected);
        model.addAttribute("running", runner.isRunning(id));
        model.addAttribute("activeRun", service.activeRun(id).orElse(null));
        return "etl-workflow-detail";
    }

    /** The monitor card's 5-second fragment, same swap pattern as the CDC card. */
    @GetMapping("/runs/{runId}/card")
    public String runCard(@PathVariable Long runId, Model model) {
        EtlWorkflowRun run = runner.runOf(runId).orElse(null);
        if (run == null) {
            return "etl-workflow-monitor :: card";
        }
        model.addAttribute("selectedRun", run);
        addMonitor(model, run.getWorkflowId(), run);
        return "etl-workflow-monitor :: card";
    }

    @GetMapping("/{id}/export")
    public ResponseEntity<byte[]> export(@PathVariable Long id) {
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
            flash.addFlashAttribute("message", "msg.etl.workflow.imported");
            return "redirect:/etl/workflows/" + saved.getId() + "/edit";
        } catch (IOException | IllegalArgumentException e) {
            flash.addFlashAttribute("error", e.getMessage() == null
                    ? "error.etl.workflow.json.invalid" : e.getMessage());
            return "redirect:/etl/workflows";
        }
    }

    private void addMonitor(Model model, Long workflowId, EtlWorkflowRun run) {
        if (run == null) {
            model.addAttribute("nodeRuns", List.of());
            model.addAttribute("taskNames", Map.of());
            model.addAttribute("nodeErrors", Map.of());
            addMonitorGraph(model, workflowId, null, List.of(), Map.of());
            return;
        }
        List<EtlWorkflowNodeRun> nodeRuns = service.nodeRunsOf(run.getId());
        Map<Long, String> taskNames = runner.nodeTaskNames(run.getId());
        model.addAttribute("nodeRuns", nodeRuns);
        model.addAttribute("taskNames", taskNames);
        Map<Long, String> nodeErrors = new HashMap<>();
        for (EtlWorkflowNodeRun nodeRun : nodeRuns) {
            if (nodeRun.getErrorMessage() != null) {
                nodeErrors.put(nodeRun.getId(), localized(nodeRun.getErrorMessage()));
            }
        }
        model.addAttribute("nodeErrors", nodeErrors);
        addMonitorGraph(model, run == null ? null : run.getWorkflowId(), run, nodeRuns, taskNames);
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
    private void addMonitorGraph(Model model, Long workflowId, EtlWorkflowRun run,
                                 List<EtlWorkflowNodeRun> nodeRuns,
                                 Map<Long, String> taskNames) {
        EtlWorkflow workflow = service.findById(workflowId).orElse(null);
        if (workflow == null) {
            emptyMonitorGraph(model);
            return;
        }
        List<EtlWorkflowNode> nodeList = service.nodesOf(workflow.getId());
        List<EtlWorkflowEdge> edgeList = service.edgesOf(workflow.getId());
        if (nodeList.isEmpty()) {
            emptyMonitorGraph(model);
            return;
        }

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

        // Keyed by TASK, not by node row: saving replaces the node rows (new ids), so an
        // older run's node rows carry node ids that no longer exist and would colour every
        // card "waiting". Tasks are unique inside one run, so the task id is the stable key.
        Map<Long, EtlWorkflowNodeStatus> statusByTask = new HashMap<>();
        for (EtlWorkflowNodeRun nodeRun : nodeRuns) {
            statusByTask.put(nodeRun.getTaskId(), nodeRun.getStatus() == null
                    ? EtlWorkflowNodeStatus.WAITING : nodeRun.getStatus());
        }
        boolean ran = run != null;

        // Names come from the definition, not from the run: the structural graph (no run
        // selected yet) has no node rows to read them from.
        Set<Long> taskIds = new HashSet<>();
        for (EtlWorkflowNode node : nodeList) {
            if (node.getTaskId() != null) {
                taskIds.add(node.getTaskId());
            }
        }
        Map<Long, String> names = new HashMap<>();
        for (EtlTask task : tasks.findAllById(taskIds)) {
            names.put(task.getId(), task.getName());
        }

        List<Map<String, Object>> monitorNodes = new ArrayList<>();
        int width = 640;
        // Compact baseline: the canvas is as tall as the graph needs, not a fixed 360px box
        // that leaves a strip of empty background under a one-row workflow. The CSS caps the
        // visible height at 420px and scrolls longer graphs.
        int height = 160;
        for (EtlWorkflowNode node : nodeList) {
            int[] position = positions.get(node.getId());
            EtlWorkflowNodeStatus status = statusByTask.get(node.getTaskId());
            if (status == null) {
                status = ran ? EtlWorkflowNodeStatus.WAITING : EtlWorkflowNodeStatus.NONE;
            }
            Map<String, Object> view = new LinkedHashMap<>();
            view.put("key", "n" + node.getId());
            view.put("name", names.getOrDefault(node.getTaskId(),
                    taskNames.getOrDefault(node.getTaskId(), "#" + node.getTaskId())));
            view.put("x", position[0]);
            view.put("y", position[1]);
            view.put("status", status.name());
            view.put("statusKey", "wf.nodeStatus." + status.name());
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

    /** The editor palette: every standalone task the caller may reference. */
    private void addPalette(Model model) {
        List<Map<String, Object>> palette = new ArrayList<>();
        for (EtlTask task : tasks.findAllByOrderByIdDesc()) {
            if (task.getBatchId() != null) {
                continue;
            }
            if (!AccessGuard.current().canEdit(task.getOwnerUsername())) {
                continue;
            }
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("id", task.getId());
            entry.put("name", task.getName());
            entry.put("kind", task.getTargetKindOrDefault().name());
            entry.put("scheduled", hasOwnSchedule(task));
            palette.add(entry);
        }
        model.addAttribute("palette", palette);
    }

    /** Validation messages travel as i18n keys with an optional ":detail" suffix. */
    private String localized(String key) {
        if (key == null) {
            return "error.etl.workflow.invalid";
        }
        int colon = key.indexOf(':');
        String head = colon > 0 ? key.substring(0, colon) : key;
        String suffix = colon > 0 ? key.substring(colon + 1) : "";
        String text = messages.getMessage(head, null, head, LocaleContextHolder.getLocale());
        return suffix.isEmpty() ? text : text + ": " + suffix;
    }

    /** Same rule the scheduler uses: an enabled task with a cron fires on its own. */
    private static boolean hasOwnSchedule(com.qqmu.jync.model.EtlTask task) {
        return Boolean.TRUE.equals(task.getEnabled())
                && task.getCronExpression() != null && !task.getCronExpression().isBlank();
    }

    private String toJson(Map<String, Object> value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (RuntimeException e) {
            return "{\"nodes\":[],\"edges\":[]}";
        }
    }
}
