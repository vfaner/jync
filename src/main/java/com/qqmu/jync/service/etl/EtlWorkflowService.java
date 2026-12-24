package com.qqmu.jync.service.etl;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.scheduling.support.CronExpression;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.dto.EtlWorkflowForm;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowConcurrencyPolicy;
import com.qqmu.jync.model.EtlWorkflowEdge;
import com.qqmu.jync.model.EtlWorkflowEdgeCondition;
import com.qqmu.jync.model.EtlWorkflowNode;
import com.qqmu.jync.model.EtlWorkflowNodeKind;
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
 * replaces the edge set and updates the nodes in place for the canvas keys still present —
 * a node id that disappeared from the payload is a deletion, not an oversight.
 */
@Service
public class EtlWorkflowService {

    public static final int MAX_NODES = 200;

    /** Maximum length of a node's optional custom display name (matches node_name). */
    public static final int MAX_NODE_NAME = 64;

    /**
     * Normalizes an optional node display name: trims, collapses runs of whitespace into
     * one space, treats blank as "not set" (canvas falls back to the task/kind label).
     * Throws the localized-to-be error key when longer than {@link #MAX_NODE_NAME}.
     */
    public static String normalizeNodeName(String raw) {
        if (raw == null) {
            return null;
        }
        String name = raw.trim().replaceAll("\\s+", " ");
        if (name.isEmpty()) {
            return null;
        }
        if (name.length() > MAX_NODE_NAME) {
            throw new IllegalArgumentException("error.etl.workflow.nodeName.tooLong");
        }
        return name;
    }

    private final EtlWorkflowRepository workflows;
    private final EtlWorkflowNodeRepository nodes;
    private final EtlWorkflowEdgeRepository edges;
    private final EtlWorkflowRunRepository runs;
    private final EtlWorkflowNodeRunRepository nodeRuns;
    private final EtlTaskRepository tasks;
    private final ObjectMapper objectMapper;
    private final ApplicationEventPublisher events;
    /** Nullable for unit tests; production wires the shared guard. */
    private final EtlExecutionGuard guard;

    /** Optional so unit tests can build the service without the connection stack. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.DatabaseConfigService databaseConfigs;

    /** Optional so unit tests keep building the service directly; the history purge then
     *  deletes page by page without wrapping each page in a transaction. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private org.springframework.transaction.PlatformTransactionManager transactionManager;

    /** Detaches a pre-lease snapshot so the in-lease reload really queries the database. */
    @jakarta.persistence.PersistenceContext
    private jakarta.persistence.EntityManager entityManager;

    /** Optional for unit tests; production wires the global ETL workflow switches. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private WorkflowFeatureSwitches featureSwitches;

    /** Optional for unit tests; production wires both for the NOTIFY webhook override. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.util.CryptoUtil crypto;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.alert.AlertConfigService alertConfigs;

    /** Optional so unit tests keep building the service directly; the save-time SCRIPT
     *  ownership check then runs as the workflow owner, exactly like the runner does. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.AppUserRepository users;

    /**
     * Structure snapshot (definition + node/edge rows + task names) for the workflow monitor.
     * The 5-second card refresh only needs the live node rows; the structure changes on save /
     * delete / task rename, events that evict this cache. The TTL bounds staleness on another
     * cluster node, whose local events do not fire here.
     */
    private static final long GRAPH_CACHE_TTL_MS = 60_000L;
    private final ConcurrentMap<Long, CachedGraph> graphCache = new ConcurrentHashMap<>();

    public record GraphSnapshot(EtlWorkflow workflow, List<EtlWorkflowNode> nodes,
                                List<EtlWorkflowEdge> edges, Map<Long, String> taskNames) {
    }

    private record CachedGraph(GraphSnapshot snapshot, long loadedAt) {
    }

    public EtlWorkflowService(EtlWorkflowRepository workflows, EtlWorkflowNodeRepository nodes,
                              EtlWorkflowEdgeRepository edges, EtlWorkflowRunRepository runs,
                              EtlWorkflowNodeRunRepository nodeRuns, EtlTaskRepository tasks,
                              ObjectMapper objectMapper, ApplicationEventPublisher events,
                              EtlExecutionGuard guard) {
        this.workflows = workflows;
        this.nodes = nodes;
        this.edges = edges;
        this.runs = runs;
        this.nodeRuns = nodeRuns;
        this.tasks = tasks;
        this.objectMapper = objectMapper;
        this.events = events;
        this.guard = guard;
    }

    public List<EtlWorkflow> findAll() {
        return workflows.findAllByOrderByNameAsc();
    }

    public Optional<EtlWorkflow> findById(Long id) {
        return workflows.findById(id);
    }

    /** Reloads a workflow bypassing a first-level-cache copy loaded before the edit lease. */
    private EtlWorkflow reloadWorkflow(Long id) {
        if (entityManager != null) {
            try {
                EtlWorkflow cached = entityManager.find(EtlWorkflow.class, id);
                if (cached != null) {
                    entityManager.detach(cached);
                }
            } catch (RuntimeException ignored) {
                // Concurrent delete: the repository lookup below reports not-found.
            }
        }
        return workflows.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.workflow.not.found"));
    }

    public List<EtlWorkflowNode> nodesOf(Long workflowId) {
        return nodes.findByWorkflowIdOrderByIdAsc(workflowId);
    }

    /** Latest run of each workflow, for the list pages: one grouped query, not 2N. */
    public Map<Long, EtlWorkflowRun> latestRuns(Collection<Long> workflowIds) {
        if (workflowIds == null || workflowIds.isEmpty()) {
            return Map.of();
        }
        Map<Long, EtlWorkflowRun> latest = new HashMap<>();
        for (EtlWorkflowRun run : runs.findLatestByWorkflowIds(workflowIds)) {
            latest.put(run.getWorkflowId(), run);
        }
        return latest;
    }

    /** Node counts of the given workflows, in one grouped query. */
    public Map<Long, Long> nodeCounts(Collection<Long> workflowIds) {
        if (workflowIds == null || workflowIds.isEmpty()) {
            return Map.of();
        }
        Map<Long, Long> counts = new HashMap<>();
        for (EtlWorkflowNodeRepository.WorkflowNodeCount row
                : nodes.countByWorkflowIds(workflowIds)) {
            counts.put(row.getWorkflowId(), row.getTotal());
        }
        return counts;
    }

    /**
     * The monitor's structure snapshot. Cache hits avoid re-reading the definition, nodes,
     * edges and task names on every 5-second refresh; only the node run rows stay live.
     */
    public GraphSnapshot graph(Long workflowId) {
        long now = System.currentTimeMillis();
        CachedGraph cached = graphCache.get(workflowId);
        if (cached != null && now - cached.loadedAt() < GRAPH_CACHE_TTL_MS) {
            return cached.snapshot();
        }
        EtlWorkflow workflow = workflows.findById(workflowId).orElse(null);
        if (workflow == null) {
            graphCache.remove(workflowId);
            return null;
        }
        List<EtlWorkflowNode> nodeList = nodesOf(workflowId);
        List<EtlWorkflowEdge> edgeList = edgesOf(workflowId);
        Set<Long> taskIds = new HashSet<>();
        for (EtlWorkflowNode node : nodeList) {
            if (node.getTaskId() != null && node.getTaskId() > 0) {
                taskIds.add(node.getTaskId());
            }
        }
        Map<Long, String> taskNames = new HashMap<>();
        if (!taskIds.isEmpty()) {
            for (EtlTaskRepository.NameOption option
                    : tasks.findNameOptionsByIdIn(new ArrayList<>(taskIds))) {
                taskNames.put(option.getId(), option.getName());
            }
        }
        GraphSnapshot snapshot = new GraphSnapshot(workflow, List.copyOf(nodeList),
                List.copyOf(edgeList), Map.copyOf(taskNames));
        graphCache.put(workflowId, new CachedGraph(snapshot, now));
        return snapshot;
    }

    /** A saved/deleted workflow must not leave a stale structure in the monitor. */
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = true)
    public void onWorkflowChanged(EtlWorkflowChangedEvent event) {
        if (event.workflowId() != null) {
            graphCache.remove(event.workflowId());
        }
    }

    /** A renamed task changes the labels on the monitor's nodes; structure is cheap to reload. */
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = true)
    public void onTaskChanged(EtlTaskChangedEvent event) {
        graphCache.clear();
    }

    /** The run currently executing, if any (the cancel action targets this one, not history). */
    public Optional<EtlWorkflowRun> activeRun(Long workflowId) {
        return runs.findFirstByWorkflowIdAndStatusOrderByIdDesc(workflowId,
                EtlWorkflowRunStatus.RUNNING);
    }

    public List<EtlWorkflowEdge> edgesOf(Long workflowId) {
        return edges.findByWorkflowIdOrderByIdAsc(workflowId);
    }

    public List<EtlWorkflowRun> runsOf(Long workflowId, int limit) {
        return runs.findByWorkflowIdOrderByIdDesc(workflowId,
                org.springframework.data.domain.PageRequest.of(0, limit));
    }

    /** Newest runs since a date; null {@code since} means the bounded "last N" window. */
    public List<EtlWorkflowRun> runsOf(Long workflowId, java.time.Instant since, int limit) {
        if (since == null) {
            return runsOf(workflowId, limit);
        }
        return runs.findByWorkflowIdAndStartedAtGreaterThanEqualOrderByIdDesc(
                workflowId, since, org.springframework.data.domain.PageRequest.of(0, limit));
    }

    public List<EtlWorkflowNodeRun> nodeRunsOf(Long runId) {
        return nodeRuns.findByRunIdOrderByIdAsc(runId);
    }

    public boolean hasRunningRun(Long workflowId) {
        return runs.countByWorkflowIdAndStatus(workflowId,
                EtlWorkflowRunStatus.RUNNING) > 0;
    }

    /** Total runs of one workflow; the detail page shows only the newest five. */
    public long countRuns(Long workflowId) {
        return runs.countByWorkflowId(workflowId);
    }

    /**
     * Change-log date purge: removes expired workflow runs together with their node rows.
     * RUNNING rows are protected (a live coordinator still owns its row).
     *
     * <p>Each page of 500 runs is deleted in its OWN transaction: one transaction for the
     * whole sweep would hold row locks and grow the undo log over hundreds of thousands of
     * rows on a busy deployment, blocking new runs and coordinator updates until it commits.
     * A crash between pages leaves older rows for the next daily sweep — the purge is
     * idempotent, so nothing is lost.
     *
     * @param workflowIds {@code null} = every workflow; an empty list removes nothing
     */
    public int purgeRunsBefore(java.time.Instant cutoff, List<Long> workflowIds,
                               EtlWorkflowRunStatus status) {
        if (status == EtlWorkflowRunStatus.RUNNING
                || (workflowIds != null && workflowIds.isEmpty())) {
            return 0;
        }
        int removed = 0;
        for (int page = 0; page < 1000; page++) {
            List<EtlWorkflowRun> expired = workflowIds == null
                    ? runs.findExpired(cutoff, EtlWorkflowRunStatus.RUNNING, status,
                            org.springframework.data.domain.PageRequest.of(0, 500))
                    : runs.findExpiredByIds(cutoff, EtlWorkflowRunStatus.RUNNING, workflowIds,
                            status, org.springframework.data.domain.PageRequest.of(0, 500));
            if (expired.isEmpty()) {
                break;
            }
            List<Long> runIds = expired.stream().map(EtlWorkflowRun::getId).toList();
            deletePage(runIds);
            removed += runIds.size();
        }
        return removed;
    }

    /** One page's node rows and run rows, atomically when a transaction manager is wired. */
    private void deletePage(List<Long> runIds) {
        Runnable deletes = () -> {
            nodeRuns.deleteByRunIdIn(runIds);
            runs.deleteAllById(runIds);
        };
        if (transactionManager != null) {
            new org.springframework.transaction.support.TransactionTemplate(transactionManager)
                    .executeWithoutResult(status -> deletes.run());
        } else {
            deletes.run();
        }
    }

    @Transactional
    public EtlWorkflow save(EtlWorkflowForm form, AccessGuard actor) {
        if (form.getEdges() == null) {
            // A JSON body with "edges": null is an empty graph, not a 500 from the validator.
            form.setEdges(new ArrayList<>());
        }
        EtlWorkflow workflow = form.getId() == null
                ? new EtlWorkflow() : workflows.findById(form.getId())
                .orElseThrow(() -> new IllegalArgumentException("error.etl.workflow.not.found"));
        if (form.getId() == null) {
            workflow.setOwnerUsername(actor.username());
        } else {
            actor.requireEditable(workflow.getOwnerUsername());
        }
        // Validate against the identity the runner re-checks as (the workflow owner), not
        // the editing actor: an admin editing another user's workflow must not bind a
        // connection that owner's scheduled runs will always refuse.
        validate(form, actor, workflow.getOwnerUsername());
        EtlExecutionGuard.MutationLease editLease = null;
        if (form.getId() != null) {
            // Hold a separate mutation lease across the whole replacement: a start racing
            // this save must be refused without making the workflow look running to the
            // list page or scheduler. The lease is released by afterCompletion.
            editLease = acquireEditLease(workflow.getId());
        }
        try {
            if (form.getId() != null) {
                // Reload inside the lease: a concurrent delete may have removed the row
                // after the initial read, and saving this stale snapshot would resurrect it.
                workflow = reloadWorkflow(workflow.getId());
                actor.requireEditable(workflow.getOwnerUsername());
            }
        workflow.setName(form.getName().trim());
        workflow.setDescription(blankToNull(form.getDescription()));
        workflow.setCronExpression(blankToNull(form.getCronExpression()));
        workflow.setEnabled(form.isEnabled());
        EtlWorkflowConcurrencyPolicy policy =
                EtlWorkflowConcurrencyPolicy.parse(form.getConcurrencyPolicy());
        workflow.setConcurrencyPolicy(policy);
        if (!form.isEnabled() || policy != EtlWorkflowConcurrencyPolicy.QUEUE) {
            workflow.setQueuedAt(null);
            workflow.setQueuedTrigger(null);
        }
        EtlWorkflow saved = workflows.save(workflow);

        // A NOTIFY node's webhook is stored encrypted and never sent to the browser, so the
        // editor answers null ("keep") for untouched fields. Snapshot what the replaced rows
        // held, keyed by the editor's "n<id>" node key, before deleting them.
        Map<String, String> keptWebhooks = new HashMap<>();
        Map<String, String> keptHttpHeaders = new HashMap<>();
        // Keep the row id of every node the editor still references: run history
        // (etl_workflow_node_run.node_id) and resume/rerun matching depend on built-in
        // nodes keeping their identity across a re-save. Only base ids are reused; keys
        // like "n<timestamp>_<seq>" are fresh nodes.
        Map<Long, EtlWorkflowNode> reusable = new LinkedHashMap<>();
        for (EtlWorkflowNode old : nodes.findByWorkflowIdOrderByIdAsc(saved.getId())) {
            if (old.getId() != null) {
                reusable.put(old.getId(), old);
            }
            if (old.getNotifyWebhookUrlEnc() != null) {
                keptWebhooks.put("n" + old.getId(), old.getNotifyWebhookUrlEnc());
            }
            if (old.getHttpHeadersEnc() != null) {
                keptHttpHeaders.put("n" + old.getId(), old.getHttpHeadersEnc());
            }
        }
        edges.deleteByWorkflowId(saved.getId());
        Map<String, Long> nodeIds = new HashMap<>();
        for (EtlWorkflowForm.Node node : form.getNodes()) {
            EtlWorkflowNodeKind kind = EtlWorkflowNodeKind.parse(node.getKind());
            Long reuseId = existingNodeIdFromKey(node.getKey());
            EtlWorkflowNode entity = reuseId == null ? null : reusable.remove(reuseId);
            if (entity == null) {
                entity = new EtlWorkflowNode();
            }
            entity.setWorkflowId(saved.getId());
            entity.setKind(kind);
            entity.setNodeName(normalizeNodeName(node.getName()));
            // task_id predates node kinds and stays NOT NULL, so built-in nodes store the
            // documented sentinel; every read path branches on kind before touching it.
            entity.setTaskId(kind == EtlWorkflowNodeKind.TASK
                    ? node.getTaskId() : EtlWorkflowNode.NO_TASK);
            entity.setPosX(node.getX());
            entity.setPosY(node.getY());
            // CONDITION/WAIT/WAIT_UNTIL are not retried by the runner; store 0 so the UI and
            // exported JSON do not advertise a retry budget that has no effect.
            boolean fixedRetry = kind == EtlWorkflowNodeKind.CONDITION
                    || kind == EtlWorkflowNodeKind.WAIT
                    || kind == EtlWorkflowNodeKind.WAIT_UNTIL
                    || kind == EtlWorkflowNodeKind.SET_VAR;
            entity.setRetryCount(fixedRetry ? 0 : normalizeRetry(node.getRetry()));
            entity.setConditionExpr(kind == EtlWorkflowNodeKind.CONDITION
                    || kind == EtlWorkflowNodeKind.WAIT_UNTIL
                    ? blankToNull(node.getConditionExpr()) : null);
            boolean sqlNode = kind == EtlWorkflowNodeKind.SCRIPT
                    || kind == EtlWorkflowNodeKind.QUERY
                    || kind == EtlWorkflowNodeKind.WAIT_UNTIL;
            entity.setScriptConnectionId(sqlNode ? node.getScriptConnectionId() : null);
            entity.setScriptSql(sqlNode ? blankToNull(node.getScriptSql()) : null);
            entity.setQueryOutputName(kind == EtlWorkflowNodeKind.QUERY
                    ? normalizeQueryOutputName(node.getQueryOutputName()) : null);
            entity.setDelaySeconds(
                    kind == EtlWorkflowNodeKind.WAIT || kind == EtlWorkflowNodeKind.WAIT_UNTIL
                            ? normalizeDelaySeconds(node.getDelaySeconds()) : null);
            entity.setTimeoutSeconds(kind == EtlWorkflowNodeKind.WAIT_UNTIL
                    ? normalizeTimeoutSeconds(node.getTimeoutSeconds()) : null);
            entity.setNotifyMessage(kind == EtlWorkflowNodeKind.NOTIFY
                    ? blankToNull(node.getNotifyMessage()) : null);
            entity.setNotifyFormat(kind == EtlWorkflowNodeKind.NOTIFY
                    ? normalizeNotifyFormat(node.getNotifyFormat()) : null);
            entity.setNotifyChannel(kind == EtlWorkflowNodeKind.NOTIFY
                    ? normalizeNotifyChannel(node.getNotifyChannel()) : null);
            entity.setBypassed(Boolean.TRUE.equals(node.getBypassed()));
            entity.setVarName(kind == EtlWorkflowNodeKind.SET_VAR
                    ? normalizeVariableName(node.getVariableName()) : null);
            entity.setVarValue(kind == EtlWorkflowNodeKind.SET_VAR
                    ? normalizeVariableValue(node.getVariableValue()) : null);
            entity.setNotifyWebhookUrlEnc(kind == EtlWorkflowNodeKind.NOTIFY
                    ? notifyWebhookEnc(node, keptWebhooks) : null);
            entity.setHttpMethod(kind == EtlWorkflowNodeKind.HTTP
                    ? normalizeHttpMethod(node.getHttpMethod()) : null);
            entity.setHttpUrl(kind == EtlWorkflowNodeKind.HTTP
                    ? blankToNull(node.getHttpUrl()) : null);
            entity.setHttpHeadersEnc(kind == EtlWorkflowNodeKind.HTTP
                    ? httpHeadersEnc(node, keptHttpHeaders) : null);
            entity.setHttpBody(kind == EtlWorkflowNodeKind.HTTP
                    ? blankToNull(node.getHttpBody()) : null);
            boolean http = kind == EtlWorkflowNodeKind.HTTP;
            entity.setHttpExpectStatus(http ? blankToNull(node.getHttpExpectStatus()) : null);
            entity.setHttpExtractName(http ? blankToNull(node.getHttpExtractName()) : null);
            entity.setHttpExtractPath(http ? blankToNull(node.getHttpExtractPath()) : null);
            entity.setHttpAssertPath(http ? blankToNull(node.getHttpAssertPath()) : null);
            entity.setHttpAssertValue(http ? blankToNull(node.getHttpAssertValue()) : null);
            nodeIds.put(node.getKey(), nodes.save(entity).getId());
        }
        if (!reusable.isEmpty()) {
            nodes.deleteAll(reusable.values());
        }
        for (EtlWorkflowForm.Edge edge : form.getEdges()) {
            EtlWorkflowEdge entity = new EtlWorkflowEdge();
            entity.setWorkflowId(saved.getId());
            entity.setFromNodeId(nodeIds.get(edge.getFrom()));
            entity.setToNodeId(nodeIds.get(edge.getTo()));
            entity.setCondition(EtlWorkflowEdgeCondition.parse(edge.getCondition()));
            edges.save(entity);
        }
        if (form.isClearNodeSchedules()) {
            // The workflow owns the schedule from now on: a member task keeping its own cron
            // would fire interleaved runs that move the shared watermark ahead of the DAG.
            for (EtlWorkflowForm.Node node : form.getNodes()) {
                if (EtlWorkflowNodeKind.parse(node.getKind())
                        != EtlWorkflowNodeKind.TASK) {
                    continue;
                }
                tasks.findById(node.getTaskId()).ifPresent(task -> {
                    if (task.getCronExpression() != null && !task.getCronExpression().isBlank()) {
                        task.setCronExpression(null);
                        // Enabled without a cron is an invalid task row (the editor refuses
                        // to save it); the workflow now owns the schedule, so mark the task
                        // stopped as well.
                        task.setEnabled(false);
                        tasks.save(task);
                        events.publishEvent(new EtlTaskChangedEvent(task.getId(), false));
                    }
                });
            }
        }
        events.publishEvent(new EtlWorkflowChangedEvent(saved.getId(), false));
        return saved;
        } finally {
            if (editLease != null) {
                editLease.close();
            }
        }
    }

    /**
     * Takes the edit lease and verifies no run owns the workflow. Both keys stay held until
     * the surrounding transaction completes. Throws {@code error.etl.workflow.running} on
     * contention instead of letting a save/delete race a starting or running DAG.
     */
    private EtlExecutionGuard.MutationLease acquireEditLease(Long workflowId) {
        if (guard == null) {
            if (hasRunningRun(workflowId)) {
                throw new IllegalStateException("error.etl.workflow.running");
            }
            return null;
        }
        EtlExecutionGuard.MutationLease lease =
                guard.lockForMutation(EtlWorkflowRunner.editKey(workflowId));
        if (!lease.acquired()
                || guard.isLeased(EtlWorkflowRunner.workflowKey(workflowId))
                || hasRunningRun(workflowId)) {
            lease.close();
            throw new IllegalStateException("error.etl.workflow.running");
        }
        return lease;
    }

    @Transactional
    public void delete(Long id, AccessGuard actor) {
        EtlWorkflow workflow = workflows.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.workflow.not.found"));
        actor.requireEditable(workflow.getOwnerUsername());
        // Serialize with the runner's start: a run starting after the count check would have
        // its rows deleted (or the coordinator could run with an empty node/edge set).
        EtlExecutionGuard.MutationLease editLease = acquireEditLease(id);
        try {
            workflow = reloadWorkflow(id);
            actor.requireEditable(workflow.getOwnerUsername());
            // Page until empty: a workflow with more history than one page must not leave
            // orphan run rows behind.
            while (true) {
                List<EtlWorkflowRun> batch = runs.findByWorkflowIdOrderByIdDesc(id,
                        org.springframework.data.domain.PageRequest.of(0, 200));
                if (batch.isEmpty()) {
                    break;
                }
                // 每页两条批量语句，避免历史上千条运行时逐行 delete 的 O(N) 往返
                List<Long> runIds = batch.stream().map(EtlWorkflowRun::getId).toList();
                nodeRuns.deleteByRunIdIn(runIds);
                runs.deleteByIdIn(runIds);
            }
            nodes.deleteByWorkflowId(id);
            edges.deleteByWorkflowId(id);
            workflows.delete(workflow);
            events.publishEvent(new EtlWorkflowChangedEvent(id, true));
        } finally {
            if (editLease != null) {
                editLease.close();
            }
        }
    }

    /** The graph as portable JSON: tasks by name, edges by node key. */
    public String exportJson(Long id) {
        EtlWorkflow workflow = workflows.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.workflow.not.found"));
        List<EtlWorkflowNode> nodeList = nodesOf(id);
        // One IN query for every task node; export is occasional but a 200-node graph would
        // otherwise issue 200 findById calls.
        Set<Long> taskNodeIds = new HashSet<>();
        for (EtlWorkflowNode node : nodeList) {
            if (node.isTask() && node.getTaskId() != null) {
                taskNodeIds.add(node.getTaskId());
            }
        }
        Map<Long, String> taskNames = new HashMap<>();
        if (!taskNodeIds.isEmpty()) {
            for (EtlTaskRepository.NameOption option
                    : tasks.findNameOptionsByIdIn(new ArrayList<>(taskNodeIds))) {
                taskNames.put(option.getId(), option.getName());
            }
        }
        Map<Long, String> keys = new HashMap<>();
        List<Map<String, Object>> nodeJson = new ArrayList<>();
        for (int i = 0; i < nodeList.size(); i++) {
            EtlWorkflowNode node = nodeList.get(i);
            String key = "n" + (i + 1);
            keys.put(node.getId(), key);
            EtlWorkflowNodeKind kind = node.kindOrDefault();
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("key", key);
            entry.put("kind", kind.name());
            if (node.getNodeName() != null && !node.getNodeName().isBlank()) {
                entry.put("name", node.getNodeName());
            }
            if (kind == EtlWorkflowNodeKind.TASK) {
                entry.put("task", taskNames.getOrDefault(node.getTaskId(),
                        "task-" + node.getTaskId()));
            } else if (kind == EtlWorkflowNodeKind.CONDITION) {
                entry.put("conditionExpr", node.getConditionExpr());
            } else if (kind == EtlWorkflowNodeKind.SCRIPT
                    || kind == EtlWorkflowNodeKind.QUERY
                    || kind == EtlWorkflowNodeKind.WAIT_UNTIL) {
                entry.put("scriptConnectionId", node.getScriptConnectionId());
                // Ids are per-deployment: a workflow exported from one instance and imported
                // into another must resolve its script connection by name, exactly like TASK
                // nodes resolve theirs. The id stays for same-instance round trips.
                if (databaseConfigs != null && node.getScriptConnectionId() != null) {
                    databaseConfigs.findById(node.getScriptConnectionId())
                            .ifPresent(config -> entry.put("scriptConnection",
                                    config.getName()));
                }
                entry.put("scriptSql", node.getScriptSql());
                if (kind == EtlWorkflowNodeKind.QUERY) {
                    entry.put("queryOutputName", node.getQueryOutputName());
                }
                if (kind == EtlWorkflowNodeKind.WAIT_UNTIL) {
                    entry.put("conditionExpr", node.getConditionExpr());
                    entry.put("delaySeconds", node.getDelaySeconds());
                    entry.put("timeoutSeconds", node.getTimeoutSeconds());
                }
            } else if (kind == EtlWorkflowNodeKind.WAIT) {
                entry.put("delaySeconds", node.getDelaySeconds());
            } else if (kind == EtlWorkflowNodeKind.SET_VAR) {
                entry.put("variableName", node.getVarName());
                entry.put("variableValue", node.getVarValue());
            } else if (kind == EtlWorkflowNodeKind.HTTP) {
                entry.put("httpMethod", normalizeHttpMethod(node.getHttpMethod()));
                entry.put("httpUrl", node.getHttpUrl());
                entry.put("httpBody", node.getHttpBody());
                if (node.getHttpExpectStatus() != null) {
                    entry.put("httpExpectStatus", node.getHttpExpectStatus());
                }
                if (node.getHttpExtractName() != null) {
                    entry.put("httpExtractName", node.getHttpExtractName());
                    entry.put("httpExtractPath", node.getHttpExtractPath());
                }
                if (node.getHttpAssertPath() != null) {
                    entry.put("httpAssertPath", node.getHttpAssertPath());
                    entry.put("httpAssertValue", node.getHttpAssertValue());
                }
            } else {
                entry.put("notifyMessage", node.getNotifyMessage());
                if (node.getNotifyFormat() != null) {
                    entry.put("notifyFormat", node.getNotifyFormat());
                }
                if (node.getNotifyChannel() != null) {
                    entry.put("notifyChannel", node.getNotifyChannel());
                }
            }
            if (node.bypassedOrDefault()) {
                entry.put("bypassed", true);
            }
            entry.put("x", node.getPosX());
            entry.put("y", node.getPosY());
            entry.put("retry", node.getRetryCount() == null ? 0 : node.getRetryCount());
            nodeJson.add(entry);
        }
        List<Map<String, Object>> edgeJson = new ArrayList<>();
        for (EtlWorkflowEdge edge : edgesOf(id)) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("from", keys.get(edge.getFromNodeId()));
            item.put("to", keys.get(edge.getToNodeId()));
            item.put("condition", edge.conditionOrDefault().name());
            edgeJson.add(item);
        }
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("version", 1);
        root.put("name", workflow.getName());
        root.put("description", workflow.getDescription());
        root.put("cronExpression", workflow.getCronExpression());
        root.put("concurrencyPolicy", workflow.concurrencyPolicyOrDefault().name());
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
        if (root == null) {
            // A JSON document containing the literal `null` parses to a null map; reject it
            // with the same localized invalid-JSON error instead of throwing an NPE below.
            throw new IllegalArgumentException("error.etl.workflow.json.invalid");
        }
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName(text(root.get("name")));
        form.setDescription(text(root.get("description")));
        form.setCronExpression(text(root.get("cronExpression")));
        form.setConcurrencyPolicy(text(root.get("concurrencyPolicy")));
        Object nodeValue = root.get("nodes");
        if (!(nodeValue instanceof List<?> nodeList)) {
            throw new IllegalArgumentException("error.etl.workflow.json.invalid");
        }
        for (Object entry : nodeList) {
            if (!(entry instanceof Map<?, ?> nodeMap)) {
                throw new IllegalArgumentException("error.etl.workflow.json.invalid");
            }
            EtlWorkflowNodeKind kind = EtlWorkflowNodeKind.parseStrict(
                    text(nodeMap.get("kind")));
            EtlWorkflowForm.Node node = new EtlWorkflowForm.Node();
            node.setKind(kind.name());
            node.setKey(text(nodeMap.get("key")));
            node.setName(text(nodeMap.get("name")));
            node.setX(integer(nodeMap.get("x")));
            node.setY(integer(nodeMap.get("y")));
            node.setRetry(integer(nodeMap.get("retry")));
            node.setConditionExpr(text(nodeMap.get("conditionExpr")));
            if (kind == EtlWorkflowNodeKind.SCRIPT || kind == EtlWorkflowNodeKind.QUERY
                    || kind == EtlWorkflowNodeKind.WAIT_UNTIL) {
                // Resolve only the portable name: a raw id belongs to the exporting
                // deployment and could bind an unrelated local connection. Older exports
                // without a name require the operator to re-select the connection.
                String connectionName = text(nodeMap.get("scriptConnection"));
                if (connectionName != null && !connectionName.isBlank()
                        && databaseConfigs != null) {
                    List<com.qqmu.jync.model.DatabaseConfig> named =
                            databaseConfigs.findAll().stream()
                                    .filter(c -> connectionName.equals(c.getName()))
                                    .toList();
                    List<com.qqmu.jync.model.DatabaseConfig> referenceable = named.stream()
                            .filter(c -> actor.canEdit(c.getOwnerUsername()))
                            .toList();
                    if (referenceable.size() == 1) {
                        node.setScriptConnectionId(referenceable.get(0).getId());
                    } else if (referenceable.isEmpty()) {
                        throw new IllegalArgumentException(named.isEmpty()
                                ? "error.etl.workflow.script.connectionMissing:"
                                        + connectionName
                                : "error.ownership.reference:" + connectionName);
                    } else {
                        throw new IllegalArgumentException(
                                "error.etl.workflow.script.connectionAmbiguous:"
                                        + connectionName);
                    }
                }
            }
            node.setScriptSql(text(nodeMap.get("scriptSql")));
            node.setQueryOutputName(text(nodeMap.get("queryOutputName")));
            node.setDelaySeconds(integer(nodeMap.get("delaySeconds")));
            node.setTimeoutSeconds(integer(nodeMap.get("timeoutSeconds")));
            node.setBypassed(Boolean.TRUE.equals(nodeMap.get("bypassed"))
                    || "true".equalsIgnoreCase(String.valueOf(nodeMap.get("bypassed"))));
            node.setVariableName(text(nodeMap.get("variableName")));
            node.setVariableValue(text(nodeMap.get("variableValue")));
            node.setHttpMethod(text(nodeMap.get("httpMethod")));
            node.setHttpUrl(text(nodeMap.get("httpUrl")));
            node.setHttpBody(text(nodeMap.get("httpBody")));
            node.setHttpExpectStatus(text(nodeMap.get("httpExpectStatus")));
            node.setHttpExtractName(text(nodeMap.get("httpExtractName")));
            node.setHttpExtractPath(text(nodeMap.get("httpExtractPath")));
            node.setHttpAssertPath(text(nodeMap.get("httpAssertPath")));
            node.setHttpAssertValue(text(nodeMap.get("httpAssertValue")));
            node.setNotifyMessage(text(nodeMap.get("notifyMessage")));
            node.setNotifyFormat(text(nodeMap.get("notifyFormat")));
            node.setNotifyChannel(text(nodeMap.get("notifyChannel")));
            if (kind == EtlWorkflowNodeKind.TASK) {
                String taskName = text(nodeMap.get("task"));
                // Names are not unique metadata keys. Resolve against the tasks this actor
                // may reference, and refuse an ambiguous match instead of binding to a
                // stranger's task (or letting the single-result query throw on two rows).
                List<EtlTask> named = taskName == null || taskName.isBlank()
                        ? List.of() : tasks.findAllByName(taskName);
                List<EtlTask> referenceable = named.stream()
                        .filter(candidate -> actor.canEdit(candidate.getOwnerUsername()))
                        .toList();
                // Batch members can never be workflow nodes; ignoring them here avoids a
                // false "ambiguous name" when a standalone task and a member share a name.
                List<EtlTask> usable = referenceable.stream()
                        .filter(candidate -> candidate.getBatchId() == null)
                        .toList();
                if (usable.isEmpty()) {
                    if (referenceable.isEmpty()) {
                        throw new IllegalArgumentException(named.isEmpty()
                                ? "error.etl.workflow.taskMissing:" + taskName
                                : "error.ownership.reference:" + taskName);
                    }
                    // Only batch members matched: bind one so validate() reports memberTask.
                    usable = referenceable;
                }
                if (usable.size() > 1) {
                    throw new IllegalArgumentException(
                            "error.etl.workflow.taskAmbiguous:" + taskName);
                }
                node.setTaskId(usable.get(0).getId());
            }
            form.getNodes().add(node);
        }
        Object edgeValue = root.get("edges");
        if (edgeValue != null && !(edgeValue instanceof List<?>)) {
            throw new IllegalArgumentException("error.etl.workflow.json.invalid");
        }
        if (edgeValue instanceof List<?> edgeList) {
            for (Object entry : edgeList) {
                EtlWorkflowForm.Edge edge = new EtlWorkflowForm.Edge();
                if (entry instanceof List<?> pair && pair.size() >= 2) {
                    // Pre-2.7.0 exports were [from, to]; a third element carries the condition.
                    edge.setFrom(text(pair.get(0)));
                    edge.setTo(text(pair.get(1)));
                    if (pair.size() >= 3) {
                        edge.setCondition(text(pair.get(2)));
                    }
                } else if (entry instanceof Map<?, ?> map) {
                    edge.setFrom(text(map.get("from")));
                    edge.setTo(text(map.get("to")));
                    edge.setCondition(text(map.get("condition")));
                } else {
                    throw new IllegalArgumentException("error.etl.workflow.json.invalid");
                }
                form.getEdges().add(edge);
            }
        }
        return save(form, actor);
    }

    /**
     * Copies a workflow's graph and scheduling shape under a new name. The clone starts
     * disabled and never copies encrypted secrets (custom webhooks / HTTP headers), matching
     * JSON export. Ownership checks run as the cloning actor through {@link #save}.
     */
    @Transactional
    public EtlWorkflow duplicate(Long id, AccessGuard actor) {
        EtlWorkflow source = workflows.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.workflow.not.found"));
        actor.requireEditable(source.getOwnerUsername());
        List<EtlWorkflowNode> sourceNodes = nodesOf(id);
        if (sourceNodes.isEmpty()) {
            throw new IllegalArgumentException("error.etl.workflow.nodes.required");
        }
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName(uniqueCopyName(source.getName()));
        form.setDescription(source.getDescription());
        form.setCronExpression(source.getCronExpression());
        form.setEnabled(false);
        form.setConcurrencyPolicy(source.concurrencyPolicyOrDefault().name());
        Map<Long, String> keys = new HashMap<>();
        for (int i = 0; i < sourceNodes.size(); i++) {
            EtlWorkflowNode node = sourceNodes.get(i);
            String key = "n" + (i + 1);
            keys.put(node.getId(), key);
            EtlWorkflowForm.Node out = new EtlWorkflowForm.Node();
            out.setKey(key);
            out.setKind(node.kindOrDefault().name());
            out.setName(node.getNodeName());
            out.setTaskId(node.getTaskId());
            out.setX(node.getPosX());
            out.setY(node.getPosY());
            out.setRetry(node.getRetryCount());
            out.setConditionExpr(node.getConditionExpr());
            out.setScriptConnectionId(node.getScriptConnectionId());
            out.setScriptSql(node.getScriptSql());
            out.setQueryOutputName(node.getQueryOutputName());
            out.setDelaySeconds(node.getDelaySeconds());
            out.setTimeoutSeconds(node.getTimeoutSeconds());
            out.setBypassed(node.getBypassed());
            out.setHttpMethod(node.getHttpMethod());
            out.setHttpUrl(node.getHttpUrl());
            out.setHttpBody(node.getHttpBody());
            out.setHttpExpectStatus(node.getHttpExpectStatus());
            out.setHttpExtractName(node.getHttpExtractName());
            out.setHttpExtractPath(node.getHttpExtractPath());
            out.setHttpAssertPath(node.getHttpAssertPath());
            out.setHttpAssertValue(node.getHttpAssertValue());
            out.setVariableName(node.getVarName());
            out.setVariableValue(node.getVarValue());
            out.setNotifyMessage(node.getNotifyMessage());
            out.setNotifyFormat(node.getNotifyFormat());
            out.setNotifyChannel(node.getNotifyChannel());
            // Secrets stay behind on purpose (same rule as exportJson).
            out.setHttpHeaders(null);
            out.setNotifyWebhookUrl(null);
            form.getNodes().add(out);
        }
        for (EtlWorkflowEdge edge : edgesOf(id)) {
            EtlWorkflowForm.Edge out = new EtlWorkflowForm.Edge();
            out.setFrom(keys.get(edge.getFromNodeId()));
            out.setTo(keys.get(edge.getToNodeId()));
            out.setCondition(edge.conditionOrDefault().name());
            form.getEdges().add(out);
        }
        return save(form, actor);
    }

    private String uniqueCopyName(String sourceName) {
        String base = (sourceName == null ? "workflow" : sourceName.trim()) + " (copy)";
        if (base.length() > 128) {
            base = base.substring(0, 128);
        }
        String candidate = base;
        for (int i = 2; i < 1000 && workflows.findByName(candidate).isPresent(); i++) {
            String tail = " " + i;
            String stem = base.length() + tail.length() > 128
                    ? base.substring(0, 128 - tail.length()) : base;
            candidate = stem + tail;
        }
        return candidate;
    }

    /** Quick enable/disable from the list; enabling still requires a valid cron. */
    @Transactional
    public EtlWorkflow setEnabled(Long id, boolean enabled, AccessGuard actor) {
        EtlWorkflow workflow = workflows.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("error.etl.workflow.not.found"));
        actor.requireEditable(workflow.getOwnerUsername());
        EtlExecutionGuard.MutationLease editLease = acquireEditLease(id);
        try {
            workflow = reloadWorkflow(id);
            actor.requireEditable(workflow.getOwnerUsername());
            if (enabled) {
                if (workflow.getCronExpression() == null
                        || workflow.getCronExpression().isBlank()) {
                    throw new IllegalArgumentException("error.etl.cron.required");
                }
                String cron = workflow.getCronExpression().trim();
                if (cron.length() > 128) {
                    throw new IllegalArgumentException("error.etl.cron.tooLong");
                }
                try {
                    CronExpression.parse(cron);
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("error.etl.cron.invalid");
                }
                if (nodesOf(id).isEmpty()) {
                    throw new IllegalArgumentException("error.etl.workflow.nodes.required");
                }
            } else {
                workflow.setQueuedAt(null);
                workflow.setQueuedTrigger(null);
            }
            workflow.setEnabled(enabled);
            EtlWorkflow saved = workflows.save(workflow);
            events.publishEvent(new EtlWorkflowChangedEvent(id, false));
            return saved;
        } finally {
            if (editLease != null) {
                editLease.close();
            }
        }
    }

    /** Target product of the node's script connection, or null when unknown in unit tests. */
    private com.qqmu.jync.model.DatabaseType scriptDialect(EtlWorkflowForm.Node node,
            Map<Long, com.qqmu.jync.model.DatabaseConfig> connectionCache) {
        com.qqmu.jync.model.DatabaseConfig config = cachedConnection(node, connectionCache);
        return config == null ? null : config.effectiveType();
    }

    private com.qqmu.jync.model.DatabaseConfig cachedConnection(EtlWorkflowForm.Node node,
            Map<Long, com.qqmu.jync.model.DatabaseConfig> connectionCache) {
        if (databaseConfigs == null || node.getScriptConnectionId() == null) {
            return null;
        }
        Long id = node.getScriptConnectionId();
        if (connectionCache != null && connectionCache.containsKey(id)) {
            return connectionCache.get(id);
        }
        com.qqmu.jync.model.DatabaseConfig config =
                databaseConfigs.findById(id).orElse(null);
        if (connectionCache != null) {
            connectionCache.put(id, config);
        }
        return config;
    }

    private void requireConnectionReference(EtlWorkflowForm.Node node, AccessGuard actor,
                                             String owner, AccessGuard[] referenceGuardCache,
                                             Map<Long, com.qqmu.jync.model.DatabaseConfig> connectionCache) {
        if (databaseConfigs == null) {
            return;
        }
        com.qqmu.jync.model.DatabaseConfig config = cachedConnection(node, connectionCache);
        if (config == null) {
            throw new IllegalArgumentException(
                    "error.etl.workflow.script.connectionMissing");
        }
        Ownership.requireReferenceable(config.getOwnerUsername(), config.getName(),
                referenceGuardCached(owner, actor, referenceGuardCache));
        if (config.effectiveType() == com.qqmu.jync.model.DatabaseType.MONGODB_NATIVE) {
            throw new IllegalArgumentException("error.etl.workflow.script.connectionType");
        }
    }

    private AccessGuard referenceGuardCached(String owner, AccessGuard actor,
                                             AccessGuard[] cache) {
        if (cache != null && cache[0] != null) {
            return cache[0];
        }
        AccessGuard guard = referenceGuard(owner, actor);
        if (cache != null) {
            cache[0] = guard;
        }
        return guard;
    }

    private static Integer normalizeTimeoutSeconds(Integer raw) {
        if (raw == null || raw < 1 || raw > 86_400) {
            throw new IllegalArgumentException("error.etl.workflow.poll.timeout");
        }
        return raw;
    }

    private static String normalizeNotifyChannel(String raw) {
        if (raw == null || raw.isBlank()) {
            return "WEBHOOK";
        }
        String upper = raw.trim().toUpperCase(Locale.ROOT);
        if (!Set.of("WEBHOOK", "EMAIL").contains(upper)) {
            throw new IllegalArgumentException("error.etl.workflow.notify.channelInvalid");
        }
        return upper;
    }

    private static String normalizeQueryOutputName(String raw) {
        String name = raw == null || raw.isBlank() ? "value" : raw.trim();
        if (!name.matches("[A-Za-z_][A-Za-z0-9_]{0,63}")) {
            throw new IllegalArgumentException("error.etl.workflow.query.outputName");
        }
        return name;
    }

    private static String normalizeVariableName(String raw) {
        String name = raw == null ? "" : raw.trim();
        if (!name.matches("[A-Za-z_][A-Za-z0-9_]{0,63}")) {
            throw new IllegalArgumentException("error.etl.workflow.var.name");
        }
        return name;
    }

    private static String normalizeVariableValue(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("error.etl.workflow.var.value");
        }
        if (raw.length() > 4_000) {
            throw new IllegalArgumentException("error.etl.workflow.var.tooLong");
        }
        return raw;
    }

    private static Integer normalizeDelaySeconds(Integer raw) {
        if (raw == null || raw < 1 || raw > 86_400) {
            throw new IllegalArgumentException("error.etl.workflow.wait.seconds");
        }
        return raw;
    }

    private static String normalizeNotifyFormat(String raw) {
        if (raw == null || raw.isBlank()) {
            return "AUTO";
        }
        String upper = raw.trim().toUpperCase(Locale.ROOT);
        if (!Set.of("AUTO", "GENERIC", "WE_COM", "DING_TALK", "FEISHU").contains(upper)) {
            throw new IllegalArgumentException("error.etl.workflow.notify.format");
        }
        return upper;
    }

    private void validate(EtlWorkflowForm form, AccessGuard actor, String owner) {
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
            String cron = form.getCronExpression().trim();
            if (cron.length() > 128) {
                // cron_expression is varchar(128); catch it here instead of failing at
                // persist (the editor's maxlength is client-side only).
                throw new IllegalArgumentException("error.etl.cron.tooLong");
            }
            try {
                CronExpression.parse(cron);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("error.etl.cron.invalid");
            }
        }
        if (form.isEnabled()
                && (form.getCronExpression() == null || form.getCronExpression().isBlank())) {
            // 启用但没有 cron 的工作流不会注册触发器，页面却显示“已启用”，与任务/批次的校验对齐
            throw new IllegalArgumentException("error.etl.cron.required");
        }
        EtlWorkflowConcurrencyPolicy.parse(form.getConcurrencyPolicy());
        if (form.getNodes() == null || form.getNodes().isEmpty()) {
            throw new IllegalArgumentException("error.etl.workflow.nodes.required");
        }
        if (form.getNodes().size() > MAX_NODES) {
            throw new IllegalArgumentException("error.etl.workflow.tooManyNodes");
        }
        Set<String> keys = new HashSet<>();
        Set<String> nodeNames = new HashSet<>();
        Set<Long> taskIds = new HashSet<>();
        // Resolve the global switches once per save instead of once per node: a 200-node
        // workflow previously issued 200 identical setting reads for the same answer.
        boolean scriptAllowed = featureSwitches == null || featureSwitches.scriptEnabled();
        boolean httpAllowed = featureSwitches == null || featureSwitches.httpEnabled();
        Map<Long, com.qqmu.jync.model.DatabaseConfig> connectionCache = new HashMap<>();
        AccessGuard[] referenceGuardCache = new AccessGuard[1];
        for (EtlWorkflowForm.Node node : form.getNodes()) {
            if (node == null) {
                throw new IllegalArgumentException("error.etl.workflow.node.invalid");
            }
            if (node.getKey() == null || node.getKey().isBlank()
                    || !keys.add(node.getKey())) {
                throw new IllegalArgumentException("error.etl.workflow.node.key");
            }
            String nodeName = normalizeNodeName(node.getName());
            if (nodeName != null && !nodeNames.add(nodeName.toLowerCase(Locale.ROOT))) {
                throw new IllegalArgumentException(
                        "error.etl.workflow.nodeName.duplicate:" + nodeName);
            }
            EtlWorkflowNodeKind kind = EtlWorkflowNodeKind.parseStrict(node.getKind());
            if (kind != EtlWorkflowNodeKind.TASK) {
                validateBuiltInNode(node, kind, actor, owner, scriptAllowed, httpAllowed,
                        referenceGuardCache, connectionCache);
                continue;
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
            // The runner re-checks TASK references as the workflow OWNER, not the person
            // saving the graph; use the same guard here so an admin cannot save a DAG that
            // fails on every scheduled or manual run.
            Ownership.requireReferenceable(task.getOwnerUsername(), task.getName(),
                    referenceGuardCached(owner, actor, referenceGuardCache));
        }
        Set<String> edgeKeys = new HashSet<>();
        Map<String, List<String>> adjacency = new HashMap<>();
        Map<String, Integer> inDegree = new HashMap<>();
        for (String key : keys) {
            adjacency.put(key, new ArrayList<>());
            inDegree.put(key, 0);
        }
        for (EtlWorkflowForm.Edge edge : form.getEdges()) {
            if (edge == null) {
                throw new IllegalArgumentException("error.etl.workflow.edge.invalid");
            }
            if (edge.getFrom() == null || edge.getTo() == null
                    || !keys.contains(edge.getFrom()) || !keys.contains(edge.getTo())) {
                throw new IllegalArgumentException("error.etl.workflow.edge.unknown");
            }
            if (edge.getFrom().equals(edge.getTo())) {
                throw new IllegalArgumentException("error.etl.workflow.edge.self");
            }
            // Normalize now: the canvas and CSV/JSON import both submit strings, and save()
            // persists exactly one spelling.
            edge.setCondition(EtlWorkflowEdgeCondition.parse(edge.getCondition()).name());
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

    /** Kind-specific validation for CONDITION / SCRIPT / NOTIFY nodes. */
    private void validateBuiltInNode(EtlWorkflowForm.Node node, EtlWorkflowNodeKind kind,
                                     AccessGuard actor, String owner,
                                     boolean scriptAllowed, boolean httpAllowed,
                                     AccessGuard[] referenceGuardCache,
                                     Map<Long, com.qqmu.jync.model.DatabaseConfig> connectionCache) {
        switch (kind) {
            case CONDITION -> {
                // The column is varchar(500) and the import path enforces the same bound;
                // check it before parsing so an over-long expression gets the bound error
                // (and cannot spend work tokenizing a huge payload first).
                if (node.getConditionExpr() != null && node.getConditionExpr().length() > 500) {
                    throw new IllegalArgumentException("error.etl.workflow.condition.tooLong");
                }
                WorkflowCondition.validate(node.getConditionExpr());
            }
            case SCRIPT, QUERY -> {
                if (!scriptAllowed) {
                    throw new IllegalArgumentException("error.etl.workflow.script.disabled");
                }
                if (node.getScriptConnectionId() == null) {
                    throw new IllegalArgumentException(
                            "error.etl.workflow.script.connection");
                }
                if (node.getScriptSql() == null || node.getScriptSql().isBlank()) {
                    throw new IllegalArgumentException(
                            kind == EtlWorkflowNodeKind.QUERY
                                    ? "error.etl.workflow.query.sql"
                                    : "error.etl.workflow.script.sql");
                }
                if (node.getScriptSql().length() > 100_000) {
                    throw new IllegalArgumentException("error.etl.workflow.script.tooLong");
                }
                if (kind == EtlWorkflowNodeKind.QUERY) {
                    if (!EtlWorkflowNodeActions.isReadOnlyQuery(node.getScriptSql(),
                            scriptDialect(node, connectionCache))) {
                        throw new IllegalArgumentException("error.etl.workflow.query.sql");
                    }
                    normalizeQueryOutputName(node.getQueryOutputName());
                }
                requireConnectionReference(node, actor, owner, referenceGuardCache,
                        connectionCache);
            }
            case WAIT -> {
                Integer seconds = node.getDelaySeconds();
                if (seconds == null || seconds < 1 || seconds > 86_400) {
                    throw new IllegalArgumentException("error.etl.workflow.wait.seconds");
                }
            }
            case WAIT_UNTIL -> {
                if (!scriptAllowed) {
                    throw new IllegalArgumentException("error.etl.workflow.script.disabled");
                }
                if (node.getScriptConnectionId() == null) {
                    throw new IllegalArgumentException("error.etl.workflow.poll.connection");
                }
                if (node.getScriptSql() == null || node.getScriptSql().isBlank()) {
                    throw new IllegalArgumentException("error.etl.workflow.poll.sql");
                }
                if (node.getScriptSql().length() > 100_000) {
                    throw new IllegalArgumentException("error.etl.workflow.script.tooLong");
                }
                if (!EtlWorkflowNodeActions.isReadOnlyQuery(node.getScriptSql(),
                        scriptDialect(node, connectionCache))) {
                    throw new IllegalArgumentException("error.etl.workflow.poll.sql");
                }
                if (node.getConditionExpr() != null && node.getConditionExpr().length() > 500) {
                    throw new IllegalArgumentException("error.etl.workflow.condition.tooLong");
                }
                WorkflowCondition.validate(node.getConditionExpr());
                normalizeDelaySeconds(node.getDelaySeconds());
                normalizeTimeoutSeconds(node.getTimeoutSeconds());
                requireConnectionReference(node, actor, owner, referenceGuardCache,
                        connectionCache);
            }
            case HTTP -> {
                if (!httpAllowed) {
                    throw new IllegalArgumentException("error.etl.workflow.http.disabled");
                }
                String method = normalizeHttpMethod(node.getHttpMethod());
                if (!isAllowedHttpMethod(method)) {
                    throw new IllegalArgumentException("error.etl.workflow.http.method");
                }
                if (node.getHttpUrl() == null || node.getHttpUrl().isBlank()) {
                    throw new IllegalArgumentException("error.etl.workflow.http.url");
                }
                if (node.getHttpUrl().trim().length() > 2048) {
                    throw new IllegalArgumentException("error.etl.workflow.http.urlTooLong");
                }
                if (node.getHttpBody() != null && node.getHttpBody().length() > 100_000) {
                    throw new IllegalArgumentException("error.etl.workflow.http.bodyTooLong");
                }
                if (node.getHttpHeaders() != null && node.getHttpHeaders().length() > 10_000) {
                    throw new IllegalArgumentException("error.etl.workflow.http.headersTooLong");
                }
                if (node.getHttpExpectStatus() != null && !node.getHttpExpectStatus().isBlank()) {
                    String expect = node.getHttpExpectStatus().trim();
                    if (expect.length() > 64
                            || !expect.matches("\\d{3}(,\\d{3})*")) {
                        throw new IllegalArgumentException(
                                "error.etl.workflow.http.statusInvalid");
                    }
                }
                String extractName = blankToNull(node.getHttpExtractName());
                String extractPath = blankToNull(node.getHttpExtractPath());
                if ((extractName == null) != (extractPath == null)) {
                    throw new IllegalArgumentException("error.etl.workflow.http.extractInvalid");
                }
                if (extractName != null && !extractName.matches("[A-Za-z_][A-Za-z0-9_]{0,63}")) {
                    throw new IllegalArgumentException("error.etl.workflow.http.extractInvalid");
                }
                if (extractPath != null && extractPath.length() > 256) {
                    throw new IllegalArgumentException("error.etl.workflow.http.extractInvalid");
                }
                if (blankToNull(node.getHttpAssertPath()) != null
                        && node.getHttpAssertPath().trim().length() > 256) {
                    throw new IllegalArgumentException("error.etl.workflow.http.assertInvalid");
                }
                if (node.getHttpAssertValue() != null
                        && node.getHttpAssertValue().length() > 512) {
                    throw new IllegalArgumentException("error.etl.workflow.http.assertInvalid");
                }
                String url = node.getHttpUrl().trim();
                String urlForValidation = sampleUrlForValidation(url);
                if (alertConfigs != null) {
                    alertConfigs.validateWebhookUrl(urlForValidation);
                } else {
                    try {
                        java.net.URI uri = java.net.URI.create(urlForValidation);
                        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase();
                        if (!("http".equals(scheme) || "https".equals(scheme))
                                || uri.getHost() == null) {
                            throw new IllegalArgumentException("error.etl.workflow.http.url");
                        }
                    } catch (IllegalArgumentException e) {
                        throw new IllegalArgumentException("error.etl.workflow.http.url");
                    }
                }
            }
            case SET_VAR -> {
                normalizeVariableName(node.getVariableName());
                normalizeVariableValue(node.getVariableValue());
            }
            case NOTIFY -> {
                if (node.getNotifyMessage() == null || node.getNotifyMessage().isBlank()) {
                    throw new IllegalArgumentException("error.etl.workflow.notify.message");
                }
                if (node.getNotifyMessage().length() > 4_000) {
                    throw new IllegalArgumentException("error.etl.workflow.notify.tooLong");
                }
                normalizeNotifyFormat(node.getNotifyFormat());
                normalizeNotifyChannel(node.getNotifyChannel());
            }
            default -> {
                // TASK is handled by the caller.
            }
        }
    }

    /**
     * The identity the runner's run-time re-check uses for a SCRIPT node: the workflow owner.
     * A null owner is a legacy administrator-owned workflow and may reference any connection
     * (the runner returns early for it too). Unit contexts without the user store keep the
     * editing actor's check; when the store IS wired and the owner row is gone, fail closed —
     * the scheduled run would refuse the node anyway.
     */
    private AccessGuard referenceGuard(String owner, AccessGuard actor) {
        if (owner == null || java.util.Objects.equals(owner, actor.username())) {
            return actor;
        }
        if (users == null) {
            return actor;
        }
        com.qqmu.jync.model.UserRole role = users.findByUsername(owner)
                .map(com.qqmu.jync.model.AppUser::getRole).orElse(null);
        if (role == null) {
            throw new IllegalArgumentException(
                    "error.etl.workflow.script.connectionForbidden");
        }
        return AccessGuard.of(owner, role);
    }

    /**
     * Tri-state webhook handling for a NOTIFY node: null keeps the stored ciphertext (matched
     * by the editor's node key), blank clears it, anything else is validated and encrypted.
     * The stored URL never leaves the server, so "keep" is the only way an untouched field
     * survives a save.
     */
    private String notifyWebhookEnc(EtlWorkflowForm.Node node, Map<String, String> kept) {
        String url = node.getNotifyWebhookUrl();
        if (url == null) {
            return kept.get(node.getKey());
        }
        if (url.isBlank()) {
            return null;
        }
        if (crypto == null || alertConfigs == null) {
            throw new IllegalStateException("error.etl.workflow.notify.webhookUnavailable");
        }
        // The same validator the alert settings use: scheme, length and the allow-private
        // rule all apply, so a node webhook cannot reach where the alert webhook may not.
        alertConfigs.validateWebhookUrl(url.trim());
        return crypto.encrypt(url.trim());
    }

    private static final java.util.Set<String> ALLOWED_HTTP_METHODS =
            java.util.Set.of("POST", "PUT", "PATCH", "DELETE", "GET");

    /** Replaces template variables with benign sample values for save/import validation. */
    public static String sampleUrlForValidation(String url) {
        if (url == null) {
            return "";
        }
        String sample = url.replace("${workflow}", "workflow")
                .replace("${run}", "1").replace("${status}", "SUCCESS")
                .replace("${predecessorStatus}", "SUCCESS")
                .replace("${node}", "node").replace("${error}", "error")
                .replace("${elapsedMs}", "1");
        return sample.replaceAll("\\$\\{var\\.[A-Za-z0-9_]+\\}", "value");
    }

    public static String normalizeHttpMethod(String method) {
        return method == null || method.isBlank()
                ? "POST" : method.trim().toUpperCase(java.util.Locale.ROOT);
    }

    public static boolean isAllowedHttpMethod(String method) {
        return ALLOWED_HTTP_METHODS.contains(normalizeHttpMethod(method));
    }

    /** Tri-state encrypted headers, matching {@link #notifyWebhookEnc}. */
    private String httpHeadersEnc(EtlWorkflowForm.Node node, Map<String, String> kept) {
        String headers = node.getHttpHeaders();
        if (headers == null) {
            return kept.get(node.getKey());
        }
        if (headers.isBlank()) {
            return null;
        }
        if (crypto == null) {
            throw new IllegalStateException("error.etl.workflow.http.headersUnavailable");
        }
        validateHeaderLines(headers);
        return crypto.encrypt(headers.trim());
    }

    static void validateHeaderLines(String headers) {
        // \R also splits CR-only pasted text; runtime parses the same way, so a save never
        // accepts headers the run would reject as one line containing a carriage return.
        for (String raw : headers.split("\\R")) {
            String line = raw.trim();
            if (line.isEmpty()) {
                continue;
            }
            int colon = line.indexOf(':');
            if (colon <= 0 || colon == line.length() - 1
                    || !line.substring(0, colon).trim().matches("[A-Za-z0-9!#$%&'*+.^_`|~-]+")) {
                throw new IllegalArgumentException("error.etl.workflow.http.headersInvalid");
            }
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

    private static Long longValue(Object value) {
        if (value instanceof Number number) {
            return number.longValue();
        }
        try {
            return value == null || String.valueOf(value).isBlank()
                    ? null : Long.valueOf(String.valueOf(value).trim());
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** Retry budget is bounded so a typo cannot turn one failure into an hour of replays. */
    private static int normalizeRetry(Integer retry) {
        if (retry == null) {
            return 0;
        }
        return Math.max(0, Math.min(10, retry));
    }

    /** Editor keys for existing nodes are {@code n<id>}; anything else is a fresh node. */
    private static Long existingNodeIdFromKey(String key) {
        if (key == null || key.length() < 2 || key.charAt(0) != 'n') {
            return null;
        }
        try {
            long id = Long.parseLong(key.substring(1));
            return id > 0 ? id : null;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

}
