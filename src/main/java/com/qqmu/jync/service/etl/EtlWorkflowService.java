package com.qqmu.jync.service.etl;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.dto.EtlWorkflowForm;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowEdge;
import com.qqmu.jync.model.EtlWorkflowNode;
import com.qqmu.jync.model.EtlWorkflowNodeRun;
import com.qqmu.jync.model.EtlWorkflowRun;
import com.qqmu.jync.model.EtlWorkflowRunStatus;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.EtlWorkflowEdgeRepository;
import com.qqmu.jync.repository.EtlWorkflowNodeRepository;
import com.qqmu.jync.repository.EtlWorkflowNodeRunRepository;
import com.qqmu.jync.repository.EtlWorkflowRepository;
import com.qqmu.jync.repository.EtlWorkflowRunRepository;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.auth.Ownership;

import tools.jackson.databind.ObjectMapper;

/**
 * CRUD, DAG validation and JSON exchange for ETL workflows.
 *
 * <p>A workflow only orchestrates: the nodes reference existing tasks, so extraction SQL,
 * targets and checkpoints stay where the precheck and run history already live. Saving
 * replaces the node and edge sets wholesale — the canvas always submits the whole graph, and
 * a node id that disappeared from the payload is a deletion, not an oversight.
 */
@Service
public class EtlWorkflowService {

    public static final int MAX_NODES = 200;

    private final EtlWorkflowRepository workflows;
    private final EtlWorkflowNodeRepository nodes;
    private final EtlWorkflowEdgeRepository edges;
    private final EtlWorkflowRunRepository runs;
    private final EtlWorkflowNodeRunRepository nodeRuns;
    private final EtlTaskRepository tasks;
    private final ObjectMapper objectMapper;
    private final ApplicationEventPublisher events;

    public EtlWorkflowService(EtlWorkflowRepository workflows, EtlWorkflowNodeRepository nodes,
                              EtlWorkflowEdgeRepository edges, EtlWorkflowRunRepository runs,
                              EtlWorkflowNodeRunRepository nodeRuns, EtlTaskRepository tasks,
                              ObjectMapper objectMapper, ApplicationEventPublisher events) {
        this.workflows = workflows;
        this.nodes = nodes;
        this.edges = edges;
        this.runs = runs;
        this.nodeRuns = nodeRuns;
        this.tasks = tasks;
        this.objectMapper = objectMapper;
        this.events = events;
    }

    public List<EtlWorkflow> findAll() {
        return workflows.findAllByOrderByNameAsc();
    }

    public Optional<EtlWorkflow> findById(Long id) {
        return workflows.findById(id);
    }

    public List<EtlWorkflowNode> nodesOf(Long workflowId) {
        return nodes.findByWorkflowIdOrderByIdAsc(workflowId);
    }

    public List<EtlWorkflowEdge> edgesOf(Long workflowId) {
        return edges.findByWorkflowIdOrderByIdAsc(workflowId);
    }

    public Optional<EtlWorkflowRun> latestRun(Long workflowId) {
        return runs.findFirstByWorkflowIdOrderByIdDesc(workflowId);
    }

    public List<EtlWorkflowRun> runsOf(Long workflowId, int limit) {
        return runs.findByWorkflowIdOrderByIdDesc(workflowId,
                org.springframework.data.domain.PageRequest.of(0, limit));
    }

    public List<EtlWorkflowNodeRun> nodeRunsOf(Long runId) {
        return nodeRuns.findByRunIdOrderByIdAsc(runId);
    }

    public boolean hasRunningRun(Long workflowId) {
        return runs.countByWorkflowIdAndStatus(workflowId,
                EtlWorkflowRunStatus.RUNNING) > 0;
    }

    @Transactional
    public EtlWorkflow save(EtlWorkflowForm form, AccessGuard actor) {
        validate(form, actor);
        EtlWorkflow workflow = form.getId() == null
                ? new EtlWorkflow() : workflows.findById(form.getId())
                .orElseThrow(() -> new IllegalArgumentException("error.etl.workflow.not.found"));
        if (form.getId() != null) {
            actor.requireEditable(workflow.getOwnerUsername());
            if (hasRunningRun(workflow.getId())) {
                throw new IllegalStateException("error.etl.workflow.running");
            }
        } else {
            workflow.setOwnerUsername(actor.username());
        }
        workflow.setName(form.getName().trim());
        workflow.setDescription(blankToNull(form.getDescription()));
        workflow.setCronExpression(blankToNull(form.getCronExpression()));
        workflow.setEnabled(form.isEnabled());
        EtlWorkflow saved = workflows.save(workflow);

        nodes.deleteByWorkflowId(saved.getId());
        edges.deleteByWorkflowId(saved.getId());
        Map<String, Long> nodeIds = new HashMap<>();
        for (EtlWorkflowForm.Node node : form.getNodes()) {
            EtlWorkflowNode entity = new EtlWorkflowNode();
            entity.setWorkflowId(saved.getId());
            entity.setTaskId(node.getTaskId());
            entity.setPosX(node.getX());
            entity.setPosY(node.getY());
            nodeIds.put(node.getKey(), nodes.save(entity).getId());
        }
        for (EtlWorkflowForm.Edge edge : form.getEdges()) {
            EtlWorkflowEdge entity = new EtlWorkflowEdge();
            entity.setWorkflowId(saved.getId());
            entity.setFromNodeId(nodeIds.get(edge.getFrom()));
            entity.setToNodeId(nodeIds.get(edge.getTo()));
            edges.save(entity);
        }
        if (form.isClearNodeSchedules()) {
            // The workflow owns the schedule from now on: a member task keeping its own cron
            // would fire interleaved runs that move the shared watermark ahead of the DAG.
            for (EtlWorkflowForm.Node node : form.getNodes()) {
                tasks.findById(node.getTaskId()).ifPresent(task -> {
                    if (task.getCronExpression() != null && !task.getCronExpression().isBlank()) {
                        task.setCronExpression(null);
                        tasks.save(task);
                        events.publishEvent(new EtlTaskChangedEvent(task.getId(), false));
                    }
                });
            }
        }
        events.publishEvent(new EtlWorkflowChangedEvent(saved.getId(), false));
        return saved;
    }

    @Transactional
    public void delete(Long id, AccessGuard actor) {
        EtlWorkflow workflow = workflows.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.workflow.not.found"));
        actor.requireEditable(workflow.getOwnerUsername());
        if (hasRunningRun(id)) {
            throw new IllegalStateException("error.etl.workflow.running");
        }
        // Page until empty: a workflow with more history than one page must not leave
        // orphan run rows behind.
        while (true) {
            List<EtlWorkflowRun> batch = runs.findByWorkflowIdOrderByIdDesc(id,
                    org.springframework.data.domain.PageRequest.of(0, 200));
            if (batch.isEmpty()) {
                break;
            }
            for (EtlWorkflowRun run : batch) {
                nodeRuns.deleteByRunId(run.getId());
                runs.delete(run);
            }
        }
        nodes.deleteByWorkflowId(id);
        edges.deleteByWorkflowId(id);
        workflows.delete(workflow);
        events.publishEvent(new EtlWorkflowChangedEvent(id, true));
    }

    /** The graph as portable JSON: tasks by name, edges by node key. */
    public String exportJson(Long id) {
        EtlWorkflow workflow = workflows.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.workflow.not.found"));
        List<EtlWorkflowNode> nodeList = nodesOf(id);
        Map<Long, String> keys = new HashMap<>();
        List<Map<String, Object>> nodeJson = new ArrayList<>();
        for (int i = 0; i < nodeList.size(); i++) {
            EtlWorkflowNode node = nodeList.get(i);
            String key = "n" + (i + 1);
            keys.put(node.getId(), key);
            String taskName = tasks.findById(node.getTaskId()).map(EtlTask::getName)
                    .orElseGet(() -> "task-" + node.getTaskId());
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("key", key);
            entry.put("task", taskName);
            entry.put("x", node.getPosX());
            entry.put("y", node.getPosY());
            nodeJson.add(entry);
        }
        List<List<String>> edgeJson = new ArrayList<>();
        for (EtlWorkflowEdge edge : edgesOf(id)) {
            edgeJson.add(List.of(keys.get(edge.getFromNodeId()),
                    keys.get(edge.getToNodeId())));
        }
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("version", 1);
        root.put("name", workflow.getName());
        root.put("description", workflow.getDescription());
        root.put("cronExpression", workflow.getCronExpression());
        root.put("nodes", nodeJson);
        root.put("edges", edgeJson);
        return objectMapper.writeValueAsString(root);
    }

    @Transactional
    public EtlWorkflow importJson(String json, AccessGuard actor) {
        Map<String, Object> root;
        try {
            @SuppressWarnings("unchecked")
            Map<String, Object> parsed = objectMapper.readValue(json, Map.class);
            root = parsed;
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("error.etl.workflow.json.invalid");
        }
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName(text(root.get("name")));
        form.setDescription(text(root.get("description")));
        form.setCronExpression(text(root.get("cronExpression")));
        Object nodeValue = root.get("nodes");
        if (!(nodeValue instanceof List<?> nodeList)) {
            throw new IllegalArgumentException("error.etl.workflow.json.invalid");
        }
        for (Object entry : nodeList) {
            if (!(entry instanceof Map<?, ?> nodeMap)) {
                throw new IllegalArgumentException("error.etl.workflow.json.invalid");
            }
            String taskName = text(nodeMap.get("task"));
            EtlTask task = tasks.findByName(taskName)
                    .orElseThrow(() -> new IllegalArgumentException(
                            "error.etl.workflow.taskMissing:" + taskName));
            EtlWorkflowForm.Node node = new EtlWorkflowForm.Node();
            node.setKey(text(nodeMap.get("key")));
            node.setTaskId(task.getId());
            node.setX(integer(nodeMap.get("x")));
            node.setY(integer(nodeMap.get("y")));
            form.getNodes().add(node);
        }
        Object edgeValue = root.get("edges");
        if (edgeValue instanceof List<?> edgeList) {
            for (Object entry : edgeList) {
                if (!(entry instanceof List<?> pair) || pair.size() != 2) {
                    throw new IllegalArgumentException("error.etl.workflow.json.invalid");
                }
                EtlWorkflowForm.Edge edge = new EtlWorkflowForm.Edge();
                edge.setFrom(text(pair.get(0)));
                edge.setTo(text(pair.get(1)));
                form.getEdges().add(edge);
            }
        }
        return save(form, actor);
    }

    private void validate(EtlWorkflowForm form, AccessGuard actor) {
        if (form.getName() == null || form.getName().isBlank()) {
            throw new IllegalArgumentException("error.etl.workflow.name.required");
        }
        if (form.getName().trim().length() > 128) {
            throw new IllegalArgumentException("error.etl.workflow.name.too.long");
        }
        workflows.findByName(form.getName().trim()).ifPresent(found -> {
            if (!found.getId().equals(form.getId())) {
                throw new IllegalArgumentException("error.etl.workflow.name.duplicate");
            }
        });
        if (form.getDescription() != null && form.getDescription().trim().length() > 512) {
            throw new IllegalArgumentException("error.etl.workflow.description.too.long");
        }
        if (form.getCronExpression() != null && !form.getCronExpression().isBlank()) {
            try {
                CronExpression.parse(form.getCronExpression().trim());
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("error.etl.cron.invalid");
            }
        }
        if (form.getNodes() == null || form.getNodes().isEmpty()) {
            throw new IllegalArgumentException("error.etl.workflow.nodes.required");
        }
        if (form.getNodes().size() > MAX_NODES) {
            throw new IllegalArgumentException("error.etl.workflow.tooManyNodes");
        }
        Set<String> keys = new HashSet<>();
        Set<Long> taskIds = new HashSet<>();
        for (EtlWorkflowForm.Node node : form.getNodes()) {
            if (node.getKey() == null || node.getKey().isBlank()
                    || !keys.add(node.getKey())) {
                throw new IllegalArgumentException("error.etl.workflow.node.key");
            }
            if (node.getTaskId() == null || !taskIds.add(node.getTaskId())) {
                throw new IllegalArgumentException("error.etl.workflow.node.duplicate");
            }
            EtlTask task = tasks.findById(node.getTaskId())
                    .orElseThrow(() -> new IllegalArgumentException(
                            "error.etl.workflow.taskMissing:" + node.getTaskId()));
            if (task.getBatchId() != null) {
                // A member's schedule and connection pair belong to its batch; running it as
                // a workflow node would fight the batch trigger for the same task.
                throw new IllegalArgumentException(
                        "error.etl.workflow.memberTask:" + task.getName());
            }
            Ownership.requireReferenceable(task.getOwnerUsername(), task.getName(), actor);
        }
        Set<String> edgeKeys = new HashSet<>();
        Map<String, List<String>> adjacency = new HashMap<>();
        Map<String, Integer> inDegree = new HashMap<>();
        for (String key : keys) {
            adjacency.put(key, new ArrayList<>());
            inDegree.put(key, 0);
        }
        for (EtlWorkflowForm.Edge edge : form.getEdges()) {
            if (edge.getFrom() == null || edge.getTo() == null
                    || !keys.contains(edge.getFrom()) || !keys.contains(edge.getTo())) {
                throw new IllegalArgumentException("error.etl.workflow.edge.unknown");
            }
            if (edge.getFrom().equals(edge.getTo())) {
                throw new IllegalArgumentException("error.etl.workflow.edge.self");
            }
            if (!edgeKeys.add(edge.getFrom() + "->" + edge.getTo())) {
                throw new IllegalArgumentException("error.etl.workflow.edge.duplicate");
            }
            adjacency.get(edge.getFrom()).add(edge.getTo());
            inDegree.merge(edge.getTo(), 1, Integer::sum);
        }
        // Kahn: anything left with an unsatisfied predecessor is on or behind a cycle.
        List<String> queue = new ArrayList<>();
        inDegree.forEach((key, degree) -> {
            if (degree == 0) {
                queue.add(key);
            }
        });
        int visited = 0;
        for (int i = 0; i < queue.size(); i++) {
            String key = queue.get(i);
            visited++;
            for (String next : adjacency.get(key)) {
                if (inDegree.merge(next, -1, Integer::sum) == 0) {
                    queue.add(next);
                }
            }
        }
        if (visited != keys.size()) {
            throw new IllegalArgumentException("error.etl.workflow.cycle");
        }
    }

    private static String text(Object value) {
        return value == null ? null : String.valueOf(value);
    }

    private static Integer integer(Object value) {
        if (value instanceof Number number) {
            return number.intValue();
        }
        try {
            return value == null || String.valueOf(value).isBlank()
                    ? null : Integer.valueOf(String.valueOf(value).trim());
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

}
