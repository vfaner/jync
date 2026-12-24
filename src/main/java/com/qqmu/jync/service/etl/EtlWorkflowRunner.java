package com.qqmu.jync.service.etl;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import jakarta.annotation.PreDestroy;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlWorkflowConcurrencyPolicy;
import com.qqmu.jync.model.EtlRunTrigger;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowEdge;
import com.qqmu.jync.model.EtlWorkflowEdgeCondition;
import com.qqmu.jync.model.EtlWorkflowNode;
import com.qqmu.jync.model.EtlWorkflowNodeKind;
import com.qqmu.jync.model.EtlWorkflowNodeRun;
import com.qqmu.jync.model.EtlWorkflowNodeStatus;
import com.qqmu.jync.model.EtlWorkflowRun;
import com.qqmu.jync.model.EtlWorkflowRunStatus;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.repository.EtlWorkflowEdgeRepository;
import com.qqmu.jync.repository.EtlWorkflowNodeRepository;
import com.qqmu.jync.repository.EtlWorkflowNodeRunRepository;
import com.qqmu.jync.repository.EtlWorkflowRepository;
import com.qqmu.jync.repository.EtlWorkflowRunRepository;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import lombok.extern.slf4j.Slf4j;

/**
 * Executes one workflow run: a coordinator thread walks the DAG while node executions occupy
 * the shared ETL pool, exactly like standalone task runs.
 *
 * <p>A node starts as soon as every predecessor succeeded, so independent branches run in
 * parallel (bounded by the two-thread ETL pool, the product-wide "two copies at a time" rule).
 * A failed node skips its descendants but never touches unrelated branches — the run ends
 * FAILED with every branch's own outcome recorded. Cancel skips what has not started and asks
 * the running tasks to stop through the ordinary task cancel path.
 *
 * <p>The coordinator lives on its own small pool ({@code sync.workflow-coordinators}, default
 * 2): parking it on the ETL pool would let waiting coordinators starve the very node
 * executions they wait for.
 */
@Slf4j
@Service
public class EtlWorkflowRunner {

    private static final String CANCEL_REASON = "error.etl.workflow.canceled";
    private static final String INTERRUPTED = "error.etl.workflow.run.interrupted";
    private static final String TASK_BUSY = "error.etl.workflow.taskBusy";
    /**
     * Node futures kept outstanding at once. The shared ETL executor is small (default two
     * workers) with a 50-slot queue; submitting a 200-root DAG at once hits AbortPolicy and
     * aborts the whole coordinator while the accepted nodes keep writing.
     */
    private static final int MAX_IN_FLIGHT_NODES = 32;
    /** Wall-clock budget for a saturated ETL pool before the run gives up on waiting nodes. */
    private static final long QUEUE_FULL_GIVE_UP_MS = 60_000L;
    private static final ObjectMapper JSON = JsonMapper.builderWithJackson2Defaults().build();

    private final EtlWorkflowRepository workflows;
    private final EtlWorkflowNodeRepository nodes;
    private final EtlWorkflowEdgeRepository edges;
    private final EtlWorkflowRunRepository runs;
    private final EtlWorkflowNodeRunRepository nodeRuns;
    private final EtlRunRepository etlRuns;
    private final com.qqmu.jync.repository.EtlTaskRepository tasks;
    private final EtlTaskService taskService;
    private final EtlExecutionGuard guard;
    private final Executor nodeExecutor;
    /**
     * Dedicated pool for WAIT_UNTIL polling. A long poll must not consume an ETL worker
     * slot that TASK/SCRIPT/HTTP nodes need. Plain WAIT is driven by the coordinator timer
     * and uses no worker thread at all.
     */
    private final Executor waitExecutor;
    /** Delay between a failed node attempt and its retry; 0 in unit tests. */
    private final long retryDelayMs;
    /**
     * Own pool, never the ETL one: a coordinator parks while its nodes occupy ETL threads, so
     * parking it there would let two waiting coordinators starve the executions they wait for.
     * Tests inject a direct executor to make a run complete inside {@link #start}.
     */
    private final Executor coordinators;

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private org.springframework.context.ApplicationEventPublisher openApiEvents;

    /**
     * Script/notify actions. Optional so the existing unit tests can build a runner without
     * the whole alerting/connection stack; a TASK-only graph never touches it.
     */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private EtlWorkflowNodeActions nodeActions;
    /** Optional so hand-built runner tests keep their constructor; used for TASK owner re-check. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.AppUserRepository users;

    /** How often an orphaned RUNNING run is re-checked after its owner disappeared. */
    private static final long RECOVERY_INTERVAL_SECONDS = 60L;

    /** Workflow id -> run id currently coordinated on this node. */
    private final Map<Long, Long> active = new ConcurrentHashMap<>();
    private final Set<Long> cancelRequested = ConcurrentHashMap.newKeySet();
    /**
     * Node runs that currently hold their task's execution lease on this node. A TASK node
     * is marked RUNNING before it acquires the lease (the row must be cancellable once the
     * task truly starts), so the cancel path needs this set to tell "running our task" from
     * "waiting behind another owner": cancelling the latter would stop somebody else's run.
     */
    private final Set<Long> taskLeaseHolders = ConcurrentHashMap.newKeySet();

    /**
     * Created by the first ApplicationReadyEvent, never by a unit test: the tests build a
     * runner with direct executors and must not leave a timer behind. A second event on the
     * same instance (tests that refresh a context) must not stack another sweep.
     */
    private final AtomicBoolean recoveryStarted = new AtomicBoolean();
    private ScheduledExecutorService recovery;

    @org.springframework.beans.factory.annotation.Autowired
    public EtlWorkflowRunner(EtlWorkflowRepository workflows, EtlWorkflowNodeRepository nodes,
                             EtlWorkflowEdgeRepository edges, EtlWorkflowRunRepository runs,
                             EtlWorkflowNodeRunRepository nodeRuns, EtlRunRepository etlRuns,
                             com.qqmu.jync.repository.EtlTaskRepository tasks,
                             EtlTaskService taskService, EtlExecutionGuard guard,
                             SyncProperties properties,
                             @Qualifier("etlExecutor") Executor nodeExecutor) {
        this(workflows, nodes, edges, runs, nodeRuns, etlRuns, tasks, taskService, guard,
                nodeExecutor, coordinatorPool(properties.getWorkflowCoordinators()),
                waitPool(), properties.getEtl().getWorkflowRetryDelayMs());
    }

    private static ExecutorService coordinatorPool(int size) {
        return Executors.newFixedThreadPool(Math.max(1, size), runnable -> {
            Thread thread = new Thread(runnable, "jync-etl-workflow");
            thread.setDaemon(true);
            return thread;
        });
    }

    private static ExecutorService waitPool() {
        return Executors.newFixedThreadPool(4, runnable -> {
            Thread thread = new Thread(runnable, "jync-etl-workflow-wait");
            thread.setDaemon(true);
            return thread;
        });
    }

    EtlWorkflowRunner(EtlWorkflowRepository workflows, EtlWorkflowNodeRepository nodes,
                      EtlWorkflowEdgeRepository edges, EtlWorkflowRunRepository runs,
                      EtlWorkflowNodeRunRepository nodeRuns, EtlRunRepository etlRuns,
                      com.qqmu.jync.repository.EtlTaskRepository tasks,
                      EtlTaskService taskService, EtlExecutionGuard guard,
                      Executor nodeExecutor, Executor coordinators) {
        this(workflows, nodes, edges, runs, nodeRuns, etlRuns, tasks, taskService, guard,
                nodeExecutor, coordinators, nodeExecutor, 0L);
    }

    EtlWorkflowRunner(EtlWorkflowRepository workflows, EtlWorkflowNodeRepository nodes,
                      EtlWorkflowEdgeRepository edges, EtlWorkflowRunRepository runs,
                      EtlWorkflowNodeRunRepository nodeRuns, EtlRunRepository etlRuns,
                      com.qqmu.jync.repository.EtlTaskRepository tasks,
                      EtlTaskService taskService, EtlExecutionGuard guard,
                      Executor nodeExecutor, Executor coordinators, long retryDelayMs) {
        this(workflows, nodes, edges, runs, nodeRuns, etlRuns, tasks, taskService, guard,
                nodeExecutor, coordinators, nodeExecutor, retryDelayMs);
    }

    EtlWorkflowRunner(EtlWorkflowRepository workflows, EtlWorkflowNodeRepository nodes,
                      EtlWorkflowEdgeRepository edges, EtlWorkflowRunRepository runs,
                      EtlWorkflowNodeRunRepository nodeRuns, EtlRunRepository etlRuns,
                      com.qqmu.jync.repository.EtlTaskRepository tasks,
                      EtlTaskService taskService, EtlExecutionGuard guard,
                      Executor nodeExecutor, Executor coordinators, Executor waitExecutor,
                      long retryDelayMs) {
        this.workflows = workflows;
        this.nodes = nodes;
        this.edges = edges;
        this.runs = runs;
        this.nodeRuns = nodeRuns;
        this.etlRuns = etlRuns;
        this.tasks = tasks;
        this.taskService = taskService;
        this.guard = guard;
        this.nodeExecutor = nodeExecutor;
        this.coordinators = coordinators;
        this.waitExecutor = waitExecutor == null ? nodeExecutor : waitExecutor;
        this.retryDelayMs = Math.max(0L, retryDelayMs);
    }

    @PreDestroy
    void shutdown() {
        if (coordinators instanceof ExecutorService service) {
            service.shutdownNow();
        }
        if (waitExecutor instanceof ExecutorService waitService
                && waitService != nodeExecutor && waitService != coordinators) {
            waitService.shutdownNow();
        }
        synchronized (this) {
            if (recovery != null) {
                recovery.shutdownNow();
            }
        }
    }

    public java.util.Optional<EtlWorkflowRun> runOf(Long runId) {
        return runs.findById(runId);
    }

    public boolean isRunning(Long workflowId) {
        // The DB lease is what another node sees; the map only answers this JVM faster.
        return active.containsKey(workflowId) || guard.isLeased(workflowKey(workflowId));
    }

    /**
     * The list-page form of {@link #isRunning}: one lease query for the whole page instead
     * of one per row. Pages and the AI status tool ask this once and index the result.
     */
    public Set<Long> runningWorkflowIds(Collection<Long> workflowIds) {
        if (workflowIds == null || workflowIds.isEmpty()) {
            return Set.of();
        }
        List<String> keys = workflowIds.stream().map(EtlWorkflowRunner::workflowKey).toList();
        Set<String> live = guard.liveKeys(keys);
        Set<Long> running = new HashSet<>();
        for (Long id : workflowIds) {
            if (active.containsKey(id) || live.contains(workflowKey(id))) {
                running.add(id);
            }
        }
        return running;
    }

    /** Cross-node lease key of one workflow run (the guard's watchdog renews it). */
    static String workflowKey(Long workflowId) {
        return "workflow:" + workflowId;
    }

    /**
     * Separate mutation lease key. Saving/deleting a workflow must exclude a run start without
     * making the workflow look like it is currently running on the list page or scheduler.
     */
    static String editKey(Long workflowId) {
        return "workflow-edit:" + workflowId;
    }

    /** Takes the run lease and rejects a concurrent graph mutation before any graph is read. */
    private void acquireRunLease(Long workflowId) {
        if (!guard.tryAcquire(workflowKey(workflowId))) {
            // Another node runs this workflow right now; its scheduled trigger and this one
            // are the same DAG and must not execute twice.
            throw new IllegalStateException("error.etl.workflow.running");
        }
        if (guard.isLeased(editKey(workflowId))) {
            guard.release(workflowKey(workflowId));
            throw new IllegalStateException("error.etl.workflow.running");
        }
    }

    /** Creates the run and its node rows, then hands it to a coordinator thread. */
    public EtlWorkflowRun start(EtlWorkflow workflow, String triggerType) {
        synchronized (active) {
            if (active.containsKey(workflow.getId())) {
                throw new IllegalStateException("error.etl.workflow.running");
            }
            Long workflowId = workflow.getId();
            acquireRunLease(workflowId);
            // Everything from the lease acquisition to handing the run to a coordinator is
            // one failure domain: a transient node-row write or a rejected enqueue must not
            // leave the workflow lease renewing forever with no run to release it.
            EtlWorkflowRun saved = null;
            try {
                if (workflows.findById(workflowId).isEmpty()) {
                    throw new IllegalArgumentException("error.etl.workflow.not.found");
                }
                List<EtlWorkflowNode> nodeList =
                        nodes.findByWorkflowIdOrderByIdAsc(workflowId);
                if (nodeList.isEmpty()) {
                    throw new IllegalArgumentException("error.etl.workflow.nodes.required");
                }
                clearQueuedMarker(workflow);
                EtlWorkflowRun run = new EtlWorkflowRun();
                run.setWorkflowId(workflowId);
                run.setTriggerType(triggerType);
                run.setStatus(EtlWorkflowRunStatus.RUNNING);
                run.setStartedAt(Instant.now());
                EtlWorkflowRun persisted = runs.save(run);
                saved = persisted;
                for (EtlWorkflowNode node : nodeList) {
                    EtlWorkflowNodeRun nodeRun = new EtlWorkflowNodeRun();
                    nodeRun.setRunId(persisted.getId());
                    nodeRun.setNodeId(node.getId());
                    nodeRun.setTaskId(node.getTaskId());
                    nodeRun.setStatus(EtlWorkflowNodeStatus.WAITING);
                    nodeRuns.save(nodeRun);
                }
                active.put(workflowId, persisted.getId());
                coordinators.execute(() -> coordinate(persisted.getId(), workflowId));
                return persisted;
            } catch (RuntimeException e) {
                active.remove(workflowId);
                closeFailedStart(saved);
                guard.release(workflowKey(workflowId));
                throw e;
            }
        }
    }

    /**
     * Continues a finished FAILED or CANCELED run as a new run: every node that reached
     * SUCCESS is reused as a terminal row (original times and task-run link kept, marked in
     * its detail), everything else — the failed node, its blocked downstream, skipped and
     * false-condition branches — executes again. Successors of reused nodes see a terminal
     * SUCCESS immediately, so only the unfinished part of the DAG actually runs.
     *
     * <p>Matching is by task id for TASK nodes (saving the graph replaces node rows with new
     * ids; the task is the stable identity, same key the monitor uses). Built-in nodes match
     * by node id AND definition fingerprint: a node edited after the failed run re-executes
     * instead of reusing a row that no longer describes it.
     *
     * <p>Non-idempotent writes carry the same caveat as node retries: a reused APPEND task is
     * skipped, but a re-run one appends again.
     */
    public EtlWorkflowRun resume(EtlWorkflow workflow, Long fromRunId) {
        EtlWorkflowRun previous = runs.findById(fromRunId).orElse(null);
        if (previous == null || !previous.getWorkflowId().equals(workflow.getId())) {
            throw new IllegalArgumentException("error.etl.workflow.run.notFound");
        }
        if (previous.getStatus() != EtlWorkflowRunStatus.FAILED
                && previous.getStatus() != EtlWorkflowRunStatus.CANCELED) {
            throw new IllegalStateException("error.etl.workflow.resume.notResumable");
        }
        Map<Long, EtlWorkflowNodeRun> previousByTask = new HashMap<>();
        Map<Long, EtlWorkflowNodeRun> previousByNode = new HashMap<>();
        for (EtlWorkflowNodeRun nodeRun : nodeRuns.findByRunIdOrderByIdAsc(fromRunId)) {
            if (nodeRun.getTaskId() != null && nodeRun.getTaskId() > 0) {
                previousByTask.put(nodeRun.getTaskId(), nodeRun);
            } else {
                previousByNode.put(nodeRun.getNodeId(), nodeRun);
            }
        }
        synchronized (active) {
            if (active.containsKey(workflow.getId())) {
                throw new IllegalStateException("error.etl.workflow.running");
            }
            Long workflowId = workflow.getId();
            acquireRunLease(workflowId);
            // Same single failure domain as start(): a half-created resume run must not
            // leave the workflow lease renewing forever.
            EtlWorkflowRun saved = null;
            try {
                if (workflows.findById(workflowId).isEmpty()) {
                    throw new IllegalArgumentException("error.etl.workflow.not.found");
                }
                List<EtlWorkflowNode> nodeList =
                        nodes.findByWorkflowIdOrderByIdAsc(workflowId);
                if (nodeList.isEmpty()) {
                    throw new IllegalArgumentException("error.etl.workflow.nodes.required");
                }
                clearQueuedMarker(workflow);
                EtlWorkflowRun run = new EtlWorkflowRun();
                run.setWorkflowId(workflowId);
                run.setTriggerType(EtlRunTrigger.MANUAL.name());
                run.setStatus(EtlWorkflowRunStatus.RUNNING);
                run.setStartedAt(Instant.now());
                EtlWorkflowRun persisted = runs.save(run);
                saved = persisted;
                for (EtlWorkflowNode node : nodeList) {
                    EtlWorkflowNodeRun previousNode = previousNodeFor(node, previousByTask,
                            previousByNode);
                    EtlWorkflowNodeRun nodeRun = new EtlWorkflowNodeRun();
                    nodeRun.setRunId(persisted.getId());
                    nodeRun.setNodeId(node.getId());
                    nodeRun.setTaskId(node.getTaskId());
                    if (canReuseSuccess(node, previousNode)) {
                        nodeRun.setStatus(EtlWorkflowNodeStatus.SUCCESS);
                        nodeRun.setStartedAt(previousNode.getStartedAt());
                        nodeRun.setFinishedAt(previousNode.getFinishedAt());
                        nodeRun.setEtlRunId(previousNode.getEtlRunId());
                        nodeRun.setOutputVars(previousNode.getOutputVars());
                        nodeRun.setDefinitionHash(previousNode.getDefinitionHash());
                        nodeRun.setDetail("wf.node.reused:" + fromRunId);
                    } else {
                        nodeRun.setStatus(EtlWorkflowNodeStatus.WAITING);
                    }
                    nodeRuns.save(nodeRun);
                }
                active.put(workflowId, persisted.getId());
                coordinators.execute(() -> coordinate(persisted.getId(), workflowId));
                return persisted;
            } catch (RuntimeException e) {
                active.remove(workflowId);
                closeFailedStart(saved);
                guard.release(workflowKey(workflowId));
                throw e;
            }
        }
    }

    /**
     * Re-runs one node and all of its downstream nodes from a finished run. Every other
     * node that previously SUCCEEDED is reused, so an unrelated branch is not repeated.
     * Non-idempotent nodes re-executed here carry the same duplicate-write caveat as resume.
     */
    public EtlWorkflowRun rerunFrom(EtlWorkflow workflow, Long fromRunId, Long fromNodeRunId) {
        EtlWorkflowRun previous = runs.findById(fromRunId).orElse(null);
        if (previous == null || !previous.getWorkflowId().equals(workflow.getId())) {
            throw new IllegalArgumentException("error.etl.workflow.run.notFound");
        }
        if (previous.getStatus() == EtlWorkflowRunStatus.RUNNING) {
            throw new IllegalStateException("error.etl.workflow.resume.notResumable");
        }
        Map<Long, EtlWorkflowNodeRun> previousByTask = new HashMap<>();
        Map<Long, EtlWorkflowNodeRun> previousByNode = new HashMap<>();
        EtlWorkflowNodeRun targetRun = null;
        for (EtlWorkflowNodeRun nodeRun : nodeRuns.findByRunIdOrderByIdAsc(fromRunId)) {
            if (fromNodeRunId != null && fromNodeRunId.equals(nodeRun.getId())) {
                targetRun = nodeRun;
            }
            if (nodeRun.getTaskId() != null && nodeRun.getTaskId() > 0) {
                previousByTask.put(nodeRun.getTaskId(), nodeRun);
            } else {
                previousByNode.put(nodeRun.getNodeId(), nodeRun);
            }
        }
        if (targetRun == null) {
            throw new IllegalArgumentException("error.etl.workflow.node.notFound");
        }
        synchronized (active) {
            if (active.containsKey(workflow.getId())) {
                throw new IllegalStateException("error.etl.workflow.running");
            }
            Long workflowId = workflow.getId();
            acquireRunLease(workflowId);
            EtlWorkflowRun saved = null;
            try {
                if (workflows.findById(workflowId).isEmpty()) {
                    throw new IllegalArgumentException("error.etl.workflow.not.found");
                }
                List<EtlWorkflowNode> nodeList =
                        nodes.findByWorkflowIdOrderByIdAsc(workflowId);
                if (nodeList.isEmpty()) {
                    throw new IllegalArgumentException("error.etl.workflow.nodes.required");
                }
                EtlWorkflowNode target = null;
                if (targetRun.getTaskId() != null && targetRun.getTaskId() > 0) {
                    for (EtlWorkflowNode node : nodeList) {
                        if (node.isTask() && targetRun.getTaskId().equals(node.getTaskId())) {
                            target = node;
                            break;
                        }
                    }
                } else {
                    for (EtlWorkflowNode node : nodeList) {
                        if (node.getId().equals(targetRun.getNodeId())) {
                            target = node;
                            break;
                        }
                    }
                }
                if (target == null) {
                    throw new IllegalArgumentException("error.etl.workflow.node.notFound");
                }
                Set<Long> rerunNodes = new HashSet<>();
                java.util.ArrayDeque<Long> queue = new java.util.ArrayDeque<>();
                rerunNodes.add(target.getId());
                queue.add(target.getId());
                List<EtlWorkflowEdge> edgeList =
                        edges.findByWorkflowIdOrderByIdAsc(workflowId);
                while (!queue.isEmpty()) {
                    Long current = queue.poll();
                    for (EtlWorkflowEdge edge : edgeList) {
                        if (current.equals(edge.getFromNodeId())
                                && rerunNodes.add(edge.getToNodeId())) {
                            queue.add(edge.getToNodeId());
                        }
                    }
                }
                clearQueuedMarker(workflow);
                EtlWorkflowRun run = new EtlWorkflowRun();
                run.setWorkflowId(workflowId);
                run.setTriggerType(EtlRunTrigger.MANUAL.name());
                run.setStatus(EtlWorkflowRunStatus.RUNNING);
                run.setStartedAt(Instant.now());
                EtlWorkflowRun persisted = runs.save(run);
                saved = persisted;
                for (EtlWorkflowNode node : nodeList) {
                    EtlWorkflowNodeRun previousNode = previousNodeFor(node, previousByTask,
                            previousByNode);
                    EtlWorkflowNodeRun nodeRun = new EtlWorkflowNodeRun();
                    nodeRun.setRunId(persisted.getId());
                    nodeRun.setNodeId(node.getId());
                    nodeRun.setTaskId(node.getTaskId());
                    if (!rerunNodes.contains(node.getId())
                            && canReuseSuccess(node, previousNode)) {
                        nodeRun.setStatus(EtlWorkflowNodeStatus.SUCCESS);
                        nodeRun.setStartedAt(previousNode.getStartedAt());
                        nodeRun.setFinishedAt(previousNode.getFinishedAt());
                        nodeRun.setEtlRunId(previousNode.getEtlRunId());
                        nodeRun.setOutputVars(previousNode.getOutputVars());
                        nodeRun.setDefinitionHash(previousNode.getDefinitionHash());
                        nodeRun.setDetail("wf.node.reused:" + fromRunId);
                    } else {
                        nodeRun.setStatus(EtlWorkflowNodeStatus.WAITING);
                    }
                    nodeRuns.save(nodeRun);
                }
                active.put(workflowId, persisted.getId());
                coordinators.execute(() -> coordinate(persisted.getId(), workflowId));
                return persisted;
            } catch (RuntimeException e) {
                active.remove(workflowId);
                closeFailedStart(saved);
                guard.release(workflowKey(workflowId));
                throw e;
            }
        }
    }

    /** Asks a run to stop: waiting nodes are skipped, running tasks get the task cancel. */
    public void cancel(Long runId) {
        EtlWorkflowRun run = runs.findById(runId).orElse(null);
        if (run == null || run.getStatus() != EtlWorkflowRunStatus.RUNNING) {
            // A finished run has nothing to interrupt; not remembering the id keeps the set
            // bounded when a page keeps posting the stale run of an old selection.
            return;
        }
        // The coordinator may live on another cluster node (the run row is visible from any
        // node), so the request has to be shared — a JVM-local set alone would leave that
        // node's waiting branches running and finish the run FAILED instead of CANCELED.
        runs.requestCancel(runId, EtlWorkflowRunStatus.RUNNING, Instant.now());
        workflows.findById(run.getWorkflowId()).ifPresent(this::clearQueuedMarker);
        if (runId.equals(active.get(run.getWorkflowId()))) {
            // Only a coordinator for this exact run on this node will ever consume (and
            // remove) the local set; a cross-node cancel is carried by the metadata marker
            // above. An older orphan RUNNING row must not add an id that no local
            // coordinator will ever remove.
            cancelRequested.add(runId);
        }
        for (EtlWorkflowNodeRun nodeRun : nodeRuns.findByRunIdOrderByIdAsc(runId)) {
            if (nodeRun.getStatus() == EtlWorkflowNodeStatus.RUNNING) {
                cancelTask(nodeRun);
            }
        }
    }

    /**
     * TASK nodes cancel through their task; a SCRIPT node cancels its live statement.
     *
     * <p>A TASK node that never acquired its lease (TASK_BUSY behind another owner) must NOT
     * reach {@code taskService.cancel}: the task id belongs to whoever holds the lease — a
     * manual run, a batch, or a node of a second DAG — and cancelling it would stop that
     * unrelated execution. Such a node notices the cancel at its next retry check and skips.
     */
    private boolean cancelTask(EtlWorkflowNodeRun nodeRun) {
        if (nodeRun.getTaskId() != null && nodeRun.getTaskId() > 0) {
            if (taskLeaseHolders.contains(nodeRun.getId())) {
                return taskService.cancel(nodeRun.getTaskId());
            }
            // The node flipped to RUNNING but has not acquired its lease yet; the cancel is
            // not lost — the caller retries next round once the lease is on the books.
            return false;
        } else if (nodeActions != null) {
            return nodeActions.cancelScript(nodeRun.getId())
                    || nodeActions.cancelHttp(nodeRun.getId());
        }
        return false;
    }

    /**
     * Runs left RUNNING by a crashed process never finish: their coordinator thread died
     * with the old process. Mark them the way the batch crash history does, so the monitor
     * never shows a permanently spinning badge.
     *
     * <p>Two cases have to be told apart. A lease that is still live belongs to another
     * node's live run and must be left alone. A lease that has expired may still block the
     * first sweep: a restart inside the 60-second TTL cannot claim its predecessor's row,
     * and recovery used to run only once, leaving the run RUNNING (and the workflow
     * uneditable) until the next restart. The sweep therefore repeats every minute.
     *
     * <p>A workflow can have several RUNNING rows only after such a crash: the lease expiry
     * lets a new run start beside the abandoned row. Every row except the newest is
     * therefore an orphan by construction and is closed without touching the lease — the
     * newer run's lease would otherwise keep the old row alive forever.
     */
    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        recoverInterruptedRuns();
        if (recoveryStarted.compareAndSet(false, true)) {
            synchronized (this) {
                recovery = Executors.newSingleThreadScheduledExecutor(runnable -> {
                    Thread thread = new Thread(runnable, "jync-etl-workflow-recovery");
                    thread.setDaemon(true);
                    return thread;
                });
                recovery.scheduleWithFixedDelay(this::recoverQuietly,
                        RECOVERY_INTERVAL_SECONDS, RECOVERY_INTERVAL_SECONDS, TimeUnit.SECONDS);
            }
        }
    }

    private void recoverQuietly() {
        try {
            recoverInterruptedRuns();
        } catch (RuntimeException e) {
            // A metadata hiccup must not cancel the scheduled sweep: the orphan is still
            // there on the next tick.
            log.warn("Could not sweep interrupted workflow runs: {}", e.toString());
        }
    }

    public void recoverInterruptedRuns() {
        Map<Long, List<EtlWorkflowRun>> byWorkflow = new HashMap<>();
        for (EtlWorkflowRun run : runs.findByStatus(EtlWorkflowRunStatus.RUNNING)) {
            byWorkflow.computeIfAbsent(run.getWorkflowId(), id -> new ArrayList<>()).add(run);
        }
        for (Map.Entry<Long, List<EtlWorkflowRun>> entry : byWorkflow.entrySet()) {
            Long workflowId = entry.getKey();
            List<EtlWorkflowRun> runList = entry.getValue();
            // Newest first: only that one may still be alive.
            runList.sort(Comparator.comparing(EtlWorkflowRun::getId).reversed());
            Long localRunId = active.get(workflowId);
            String key = workflowKey(workflowId);
            for (int i = 0; i < runList.size(); i++) {
                EtlWorkflowRun run = runList.get(i);
                if (localRunId != null && localRunId.equals(run.getId())) {
                    continue; // this JVM's coordinator is still running it
                }
                if (i > 0) {
                    // The snapshot may have been taken just before the coordinator
                    // committed; never overwrite a run that is no longer RUNNING.
                    EtlWorkflowRun current = runs.findById(run.getId())
                            .filter(candidate -> candidate.getStatus()
                                    == EtlWorkflowRunStatus.RUNNING)
                            .orElse(null);
                    if (current != null) {
                        markInterrupted(current);
                    }
                    continue;
                }
                if (!guard.tryAcquire(key)) {
                    // A live peer holds the lease: its run is alive, not orphaned.
                    continue;
                }
                try {
                    // Same race as above: the run may have finished between the query and
                    // the lease acquisition (which is exactly why the lease was free).
                    EtlWorkflowRun current = runs.findById(run.getId())
                            .filter(candidate -> candidate.getStatus()
                                    == EtlWorkflowRunStatus.RUNNING)
                            .orElse(null);
                    if (current != null) {
                        markInterrupted(current);
                    }
                } finally {
                    guard.release(key);
                }
            }
        }
    }

    /**
     * Best-effort cleanup when {@link #start} fails after persisting the run row: without it
     * the monitor shows a spinning RUNNING run (and editing is blocked) until the next sweep.
     * Metadata may still be failing here, so failures are only logged.
     */
    private void closeFailedStart(EtlWorkflowRun saved) {
        if (saved == null || saved.getId() == null) {
            return;
        }
        try {
            for (EtlWorkflowNodeRun nodeRun : nodeRuns
                    .findByRunIdOrderByIdAsc(saved.getId())) {
                if (nodeRun.getStatus() == EtlWorkflowNodeStatus.WAITING
                        || nodeRun.getStatus() == EtlWorkflowNodeStatus.RUNNING) {
                    nodeRun.setStatus(EtlWorkflowNodeStatus.SKIPPED);
                    nodeRun.setErrorMessage(INTERRUPTED);
                    nodeRun.setFinishedAt(Instant.now());
                    nodeRuns.save(nodeRun);
                }
            }
            saved.setStatus(EtlWorkflowRunStatus.FAILED);
            saved.setFinishedAt(Instant.now());
            runs.save(saved);
        } catch (RuntimeException cleanupFailure) {
            log.warn("Could not close workflow run {} after a failed start: {}",
                    saved.getId(), cleanupFailure.toString());
        }
    }

    private void markInterrupted(EtlWorkflowRun run) {
        for (EtlWorkflowNodeRun nodeRun : nodeRuns.findByRunIdOrderByIdAsc(run.getId())) {
            if (nodeRun.getStatus() == EtlWorkflowNodeStatus.RUNNING) {
                nodeRun.setStatus(EtlWorkflowNodeStatus.FAILED);
                nodeRun.setErrorMessage(INTERRUPTED);
                nodeRun.setFinishedAt(Instant.now());
                nodeRuns.save(nodeRun);
            } else if (nodeRun.getStatus() == EtlWorkflowNodeStatus.WAITING) {
                nodeRun.setStatus(EtlWorkflowNodeStatus.SKIPPED);
                nodeRun.setErrorMessage(INTERRUPTED);
                nodeRun.setFinishedAt(Instant.now());
                nodeRuns.save(nodeRun);
            }
        }
        run.setStatus(EtlWorkflowRunStatus.FAILED);
        run.setFinishedAt(Instant.now());
        runs.save(run);
        log.warn("Workflow run {} was interrupted by a restart; marked failed", run.getId());
    }

    private void coordinate(Long runId, Long workflowId) {
        boolean canceled = false;
        boolean leaseLost = false;
        boolean failed = false;
        List<EtlWorkflowNodeRun> state = null;
        Map<Long, CompletableFuture<Void>> futures = new LinkedHashMap<>();
        EtlConnections workflowConnections = taskService == null ? null
                : taskService.openConnections(MAX_IN_FLIGHT_NODES);
        try {
            EtlWorkflowRun run = runs.findById(runId).orElse(null);
            if (run == null) {
                return;
            }
            state = nodeRuns.findByRunIdOrderByIdAsc(runId);
            Map<Long, EtlWorkflowNodeRun> byNode = new HashMap<>();
            state.forEach(nodeRun -> byNode.put(nodeRun.getNodeId(), nodeRun));
            Map<Long, Integer> retryByNode = new HashMap<>();
            Map<Long, EtlWorkflowNode> nodeById = new HashMap<>();
            for (EtlWorkflowNode node : nodes.findByWorkflowIdOrderByIdAsc(workflowId)) {
                retryByNode.put(node.getId(),
                        node.getRetryCount() == null ? 0 : node.getRetryCount());
                nodeById.put(node.getId(), node);
            }
            Map<Long, List<Dependency>> deps = new HashMap<>();
            Map<Long, List<Long>> predecessorIds = new HashMap<>();
            for (EtlWorkflowEdge edge : edges
                    .findByWorkflowIdOrderByIdAsc(run.getWorkflowId())) {
                // save() writes nodes and edges in one transaction, so a dangling reference
                // means corrupted metadata: fail the run loudly instead of NPE-ing mid-loop.
                if (!byNode.containsKey(edge.getFromNodeId())
                        || !byNode.containsKey(edge.getToNodeId())) {
                    throw new IllegalStateException(
                            "workflow " + run.getWorkflowId() + " edge " + edge.getId()
                                    + " references a missing node");
                }
                deps.computeIfAbsent(edge.getToNodeId(), key -> new ArrayList<>())
                        .add(new Dependency(edge.getFromNodeId(), edge.conditionOrDefault()));
                predecessorIds.computeIfAbsent(edge.getToNodeId(), key -> new ArrayList<>())
                        .add(edge.getFromNodeId());
            }
            String leaseKey = workflowKey(workflowId);
            long queueFullDeadline = 0L;
            long lastSharedCancelCheck = 0L;
            // A cancel observed through the shared marker must reach a running task/script
            // once, not once per polling round.
            Set<Long> cancelIssued = new HashSet<>();
            // Plain WAIT nodes are timed by the coordinator itself instead of parking an
            // ETL worker thread for seconds or hours.
            Map<Long, WaitState> waitStates = new HashMap<>();
            while (true) {
                // Any in-memory state transition (submit / block / wait completion) needs one
                // more scheduling pass before the coordinator may call itself stalled. Nodes
                // are stored in id order, not topological order: a descendant with a smaller
                // id can be waiting for a predecessor that becomes BLOCKED later in this pass.
                boolean progressed = false;
                if (guard.isLeaseLost(leaseKey)) {
                    // Another node took the workflow over (meta-store outage longer than the
                    // TTL). Stop our nodes and close the run; continuing would write the same
                    // targets beside the new owner.
                    leaseLost = true;
                    log.error("Workflow run {} lost its lease; stopping this coordinator", runId);
                    for (EtlWorkflowNodeRun nodeRun : state) {
                        if (nodeRun.getStatus() == EtlWorkflowNodeStatus.RUNNING) {
                            if (waitStates.remove(nodeRun.getId()) != null) {
                                skip(nodeRun, "error.etl.workflow.leaseLost");
                            } else {
                                cancelTask(nodeRun);
                            }
                        } else if (nodeRun.getStatus() == EtlWorkflowNodeStatus.WAITING) {
                            skip(nodeRun, "error.etl.workflow.leaseLost");
                        }
                    }
                    break;
                }
                // Local click first (no query), then the shared marker written by any node.
                // Keep the local marker until the run ends: running node loops (especially a
                // sleeping WAIT_UNTIL) read it directly, so consuming it here would leave
                // them waiting on the shared row alone if that write raced the run's status.
                boolean localCancel = cancelRequested.contains(runId);
                long cancelCheckNow = System.currentTimeMillis();
                boolean sharedCancel = false;
                if (localCancel || cancelCheckNow - lastSharedCancelCheck >= 1_000L) {
                    lastSharedCancelCheck = cancelCheckNow;
                    sharedCancel = !localCancel
                            && runs.existsByIdAndCancelRequestedAtIsNotNull(runId);
                }
                if (localCancel || sharedCancel) {
                    canceled = true;
                }
                if (canceled) {
                    for (EtlWorkflowNodeRun nodeRun : state) {
                        if (nodeRun.getStatus() == EtlWorkflowNodeStatus.WAITING) {
                            skip(nodeRun, CANCEL_REASON);
                        } else if (nodeRun.getStatus() == EtlWorkflowNodeStatus.RUNNING
                                && waitStates.remove(nodeRun.getId()) != null) {
                            // A wait timer does not need a worker cancellation: close its row
                            // immediately so the run can finish CANCELED without waiting out
                            // the configured delay.
                            skip(nodeRun, CANCEL_REASON);
                        } else if (nodeRun.getStatus() == EtlWorkflowNodeStatus.RUNNING
                                && !cancelIssued.contains(nodeRun.getId())) {
                            // The click may have landed on another instance; the owner
                            // notices the marker here and stops its local statement. Record
                            // the cancel only when it was actually delivered: a node still
                            // opening its connection or waiting for its lease must be
                            // retried next round, or the statement would run to completion
                            // while the run already reads CANCELED.
                            if (cancelTask(nodeRun)) {
                                cancelIssued.add(nodeRun.getId());
                            }
                        }
                    }
                }
                if (completeWaitNodes(waitStates, workflowId)) {
                    progressed = true;
                }
                boolean submitted = false;
                boolean rejected = false;
                if (!canceled) {
                    for (EtlWorkflowNodeRun nodeRun : state) {
                        // A cancel that arrives mid-iteration (a node's own execution can
                        // request it) must stop the very next submission, not the next round.
                        if (cancelRequested.contains(runId)) {
                            canceled = true;
                            break;
                        }
                        if (nodeRun.getStatus() != EtlWorkflowNodeStatus.WAITING
                                || futures.containsKey(nodeRun.getNodeId())) {
                            continue;
                        }
                        List<Dependency> predecessors = deps.get(nodeRun.getNodeId());
                        // A worker mutates its in-memory row before saveTerminal/future
                        // completion. Until the coordinator has joined that future, keep
                        // treating the predecessor as in flight: submitting a successor on
                        // the premature in-memory status could start downstream work even
                        // when the terminal save later retries/throws and fails the run.
                        boolean allTerminal = predecessors == null || predecessors.stream()
                                .allMatch(dep -> !futures.containsKey(dep.nodeId())
                                        && byNode.get(dep.nodeId()).getStatus().isTerminal());
                        // Every incoming edge is a gate: the node runs only when all of them
                        // match. A failure branch and a success branch therefore belong on
                        // separate targets; duplicate (from, to) edges are rejected.
                        boolean satisfied = predecessors == null || predecessors.stream()
                                .allMatch(dep -> !futures.containsKey(dep.nodeId())
                                        && conditionMatches(dep.condition(),
                                        byNode.get(dep.nodeId()).getStatus()));
                        if (allTerminal && satisfied) {
                            EtlWorkflowNode definition = nodeById.get(nodeRun.getNodeId());
                            if (definition == null) {
                                throw new IllegalStateException("workflow " + workflowId
                                        + " run " + runId + " references node "
                                        + nodeRun.getNodeId() + " that no longer exists");
                            }
                            EtlWorkflowNodeKind kind = definition.kindOrDefault();
                            if (kind == EtlWorkflowNodeKind.WAIT) {
                                // Timed by the coordinator loop: no ETL worker is parked on
                                // the delay, so other branches keep using the pool.
                                startWaitNode(nodeRun, definition, workflowId, waitStates);
                                submitted = true;
                                continue;
                            }
                            if (futures.size() >= MAX_IN_FLIGHT_NODES) {
                                break;
                            }
                            try {
                                int retries = retryByNode.getOrDefault(
                                        nodeRun.getNodeId(), 0);
                                // WAIT_UNTIL polls a database and sleeps between polls; it
                                // gets its own small pool so long polling cannot starve the
                                // ETL workers that run TASK/SCRIPT/HTTP nodes.
                                Executor target = kind == EtlWorkflowNodeKind.WAIT_UNTIL
                                        ? waitExecutor : nodeExecutor;
                                futures.put(nodeRun.getNodeId(),
                                        CompletableFuture.runAsync(
                                                () -> executeWorkflowNode(nodeRun, definition,
                                                        workflowId, retries, byNode,
                                                        predecessorIds, nodeById,
                                                        workflowConnections),
                                                target));
                                submitted = true;
                            } catch (java.util.concurrent.RejectedExecutionException e) {
                                // Pool/queue saturated: leave the node WAITING and retry after
                                // an in-flight node completes; never report it as skipped.
                                log.warn("Workflow run {} could not submit node {}: {}",
                                        runId, nodeRun.getNodeId(), e.toString());
                                rejected = true;
                            }
                        } else if (allTerminal) {
                            block(nodeRun);
                            progressed = true;
                        }
                    }
                }
                if (submitted) {
                    queueFullDeadline = 0L;
                    progressed = true;
                }
                // Observe completed futures before dropping them: a node that threw before
                // persisting its terminal row (the terminal write failed twice) completes
                // exceptionally, and silently discarding it would let finish() see no
                // FAILED row and report the run SUCCESS with the row still RUNNING.
                var done = futures.entrySet().iterator();
                while (done.hasNext()) {
                    var entry = done.next();
                    if (!entry.getValue().isDone()) {
                        continue;
                    }
                    try {
                        entry.getValue().join();
                    } catch (java.util.concurrent.CompletionException e) {
                        Throwable cause = e.getCause();
                        if (cause instanceof RuntimeException runtime) {
                            throw runtime;
                        }
                        if (cause == null) {
                            throw new IllegalStateException(e.toString());
                        }
                        throw new IllegalStateException(cause);
                    }
                    done.remove();
                    // A future that completed after the submission pass already made its
                    // node terminal; its successors must be re-evaluated instead of racing
                    // into the "stalled" branch below.
                    progressed = true;
                }
                boolean anyWaiting = state.stream().anyMatch(nodeRun
                        -> nodeRun.getStatus() == EtlWorkflowNodeStatus.WAITING);
                if (rejected && futures.isEmpty() && anyWaiting) {
                    long nowMs = System.currentTimeMillis();
                    if (queueFullDeadline == 0L) {
                        queueFullDeadline = nowMs + QUEUE_FULL_GIVE_UP_MS;
                    }
                    if (nowMs > queueFullDeadline) {
                        // ~60 s of a saturated pool is a real failure, not a transient wait:
                        // mark the unstarted nodes failed so the run cannot end SUCCESS.
                        failed = true;
                        for (EtlWorkflowNodeRun nodeRun : state) {
                            if (nodeRun.getStatus() == EtlWorkflowNodeStatus.WAITING) {
                                nodeRun.setStatus(EtlWorkflowNodeStatus.FAILED);
                                nodeRun.setErrorMessage("error.etl.workflow.queueFull");
                                nodeRun.setFinishedAt(Instant.now());
                                nodeRuns.save(nodeRun);
                            }
                        }
                        break;
                    }
                    try {
                        Thread.sleep(200L);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                    continue;
                }
                if (!anyWaiting && futures.isEmpty() && waitStates.isEmpty()) {
                    // A cancel that landed while the last node completed inside its own
                    // execution (its retry/skip check) would be dropped by this break and
                    // the run would finish SUCCESS despite the request. Consume the marker
                    // once more on the way out, same sources as the loop head.
                    if (cancelRequested.remove(runId)
                            || runs.existsByIdAndCancelRequestedAtIsNotNull(runId)) {
                        canceled = true;
                    }
                    break;
                }
                if (progressed) {
                    // Re-evaluate gates immediately: a predecessor just became terminal or a
                    // wait completed, so its successors may already be runnable.
                    continue;
                }
                if (!futures.isEmpty()) {
                    // Bounded wait: a cross-instance cancel only becomes visible through
                    // the metadata marker, and join() would not return until some node
                    // finished. One second keeps cancel latency small without hammering
                    // the metadata store.
                    try {
                        CompletableFuture.anyOf(futures.values()
                                .toArray(CompletableFuture[]::new))
                                .get(1, TimeUnit.SECONDS);
                    } catch (java.util.concurrent.TimeoutException e) {
                        // Nothing finished this second; loop to re-check cancel and lease.
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    } catch (java.util.concurrent.ExecutionException e) {
                        Throwable cause = e.getCause();
                        if (cause instanceof RuntimeException runtime) {
                            throw runtime;
                        }
                        throw new IllegalStateException(cause);
                    }
                    continue;
                }
                if (!waitStates.isEmpty()) {
                    // Only WAIT timers are outstanding. Sleep until the nearest deadline,
                    // capped at 250 ms so cross-instance cancel/lease checks stay responsive.
                    long nowMs = System.currentTimeMillis();
                    long nextDeadline = Long.MAX_VALUE;
                    for (WaitState wait : waitStates.values()) {
                        nextDeadline = Math.min(nextDeadline, wait.deadlineMs());
                    }
                    long sleepMs = Math.max(1L, Math.min(250L, nextDeadline - nowMs));
                    try {
                        Thread.sleep(sleepMs);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                    continue;
                }
                // Waiting nodes whose predecessors neither succeeded nor failed cannot
                // exist in a validated DAG; bail out instead of spinning.
                log.error("Workflow run {} stalled with waiting nodes; marking it failed",
                        runId);
                failed = true;
                for (EtlWorkflowNodeRun nodeRun : state) {
                    if (nodeRun.getStatus() == EtlWorkflowNodeStatus.WAITING) {
                        nodeRun.setStatus(EtlWorkflowNodeStatus.FAILED);
                        nodeRun.setErrorMessage("error.etl.workflow.stalled");
                        nodeRun.setFinishedAt(Instant.now());
                        nodeRuns.save(nodeRun);
                    }
                }
                break;
            }
            if (leaseLost) {
                awaitFuturesRetryingCancel(futures, state);
            } else {
                for (CompletableFuture<Void> future : futures.values()) {
                    future.join();
                }
            }
            closePendingWaits(waitStates);
            finish(runId, canceled, leaseLost || failed);
        } catch (RuntimeException e) {
            log.error("Workflow run {} coordinator failed: {}", runId, e.toString());
            // Stop the work already submitted before closing the rows: otherwise accepted
            // futures keep writing targets after the run is reported failed.
            if (state != null) {
                for (EtlWorkflowNodeRun nodeRun : state) {
                    if (nodeRun.getStatus() == EtlWorkflowNodeStatus.RUNNING) {
                        cancelTask(nodeRun);
                    }
                }
            }
            for (CompletableFuture<Void> future : futures.values()) {
                try {
                    future.join();
                } catch (RuntimeException ignored) {
                    // The node's own failure is recorded by executeNode.
                }
            }
            // A coordinator exception (rejected future, failed terminal write) can leave node
            // rows in WAITING/RUNNING; finish() alone would see no FAILED row and could
            // report SUCCESS. Close them best-effort and force the run to FAILED.
            try {
                for (EtlWorkflowNodeRun nodeRun : nodeRuns
                        .findByRunIdOrderByIdAsc(runId)) {
                    if (nodeRun.getStatus() == EtlWorkflowNodeStatus.WAITING) {
                        skip(nodeRun, INTERRUPTED);
                    } else if (nodeRun.getStatus() == EtlWorkflowNodeStatus.RUNNING) {
                        nodeRun.setStatus(EtlWorkflowNodeStatus.FAILED);
                        nodeRun.setErrorMessage(INTERRUPTED);
                        nodeRun.setFinishedAt(Instant.now());
                        nodeRuns.save(nodeRun);
                    }
                }
            } catch (RuntimeException cleanupFailure) {
                log.warn("Could not close node rows of failed workflow run {}: {}",
                        runId, cleanupFailure.toString());
            }
            finish(runId, canceled, true);
        } finally {
            if (workflowConnections != null) {
                workflowConnections.close();
            }
            // Releasing must not depend on the run row still being readable: a concurrent
            // delete or a metadata hiccup would otherwise leak the lease forever.
            active.remove(workflowId, runId);
            guard.release(workflowKey(workflowId));
            cancelRequested.remove(runId);
            if (!canceled && !leaseLost) {
                startQueuedIfAny(workflowId);
            }
        }
    }

    /**
     * After the workflow lease is lost, waits for already-submitted nodes while retrying the
     * cooperative cancel. A node still opening its connection or registering its statement
     * returns false from {@link #cancelTask}; a single attempt would let that SQL keep
     * running beside the new lease owner until it finishes on its own.
     */
    private void awaitFuturesRetryingCancel(Map<Long, CompletableFuture<Void>> futures,
                                            List<EtlWorkflowNodeRun> state) {
        Set<Long> cancelDelivered = new HashSet<>();
        while (!futures.isEmpty()) {
            for (EtlWorkflowNodeRun nodeRun : state) {
                if (nodeRun.getStatus() == EtlWorkflowNodeStatus.RUNNING
                        && !cancelDelivered.contains(nodeRun.getId())
                        && cancelTask(nodeRun)) {
                    cancelDelivered.add(nodeRun.getId());
                }
            }
            try {
                CompletableFuture.anyOf(futures.values().toArray(CompletableFuture[]::new))
                        .get(250, TimeUnit.MILLISECONDS);
            } catch (java.util.concurrent.TimeoutException e) {
                // Nothing finished yet; retry the cancel on the next tick.
            } catch (InterruptedException e) {
                // Mirrors the normal join path, which does not give up waiting on interrupt.
                Thread.currentThread().interrupt();
                for (CompletableFuture<Void> future : futures.values()) {
                    future.join();
                }
                return;
            } catch (java.util.concurrent.ExecutionException e) {
                // A node failure is propagated by the join below after it is drained.
            }
            var iterator = futures.entrySet().iterator();
            while (iterator.hasNext()) {
                var entry = iterator.next();
                if (entry.getValue().isDone()) {
                    iterator.remove();
                    entry.getValue().join();
                }
            }
        }
    }

    /** One incoming gate: the source node and the outcome the edge expects from it. */
    private record Dependency(Long nodeId, EtlWorkflowEdgeCondition condition) {
    }

    private static boolean conditionMatches(EtlWorkflowEdgeCondition condition,
                                            EtlWorkflowNodeStatus status) {
        return switch (condition) {
            case SUCCESS -> status == EtlWorkflowNodeStatus.SUCCESS;
            // A false CONDITION is the intended "else" path, so it feeds the same branch as
            // a failed task. The run itself stays successful when no node failed.
            case FAILURE -> status == EtlWorkflowNodeStatus.FAILED
                    || status == EtlWorkflowNodeStatus.CONDITION_FALSE;
            case ALWAYS -> status.isTerminal();
        };
    }

    /** A plain WAIT timer owned by the coordinator loop (no worker thread is parked). */
    private record WaitState(long deadlineMs, int seconds, EtlWorkflowNodeRun row) {
    }

    private void startWaitNode(EtlWorkflowNodeRun nodeRun, EtlWorkflowNode definition,
                               Long workflowId, Map<Long, WaitState> waitStates) {
        if (guard.isLeaseLost(workflowKey(workflowId))) {
            skip(nodeRun, "error.etl.workflow.leaseLost");
            return;
        }
        if (cancelled(nodeRun)) {
            skip(nodeRun, CANCEL_REASON);
            return;
        }
        nodeRun.setDefinitionHash(definitionHash(definition));
        nodeRun.setStatus(EtlWorkflowNodeStatus.RUNNING);
        nodeRun.setStartedAt(Instant.now());
        nodeRuns.save(nodeRun);
        if (cancelled(nodeRun)) {
            skip(nodeRun, CANCEL_REASON);
            return;
        }
        if (definition.bypassedOrDefault()) {
            nodeRun.setDetail("wf.node.bypassed");
            saveTerminal(nodeRun, true, null);
            return;
        }
        int seconds = definition.getDelaySeconds() == null ? 1
                : Math.max(1, Math.min(86_400, definition.getDelaySeconds()));
        waitStates.put(nodeRun.getId(), new WaitState(
                System.currentTimeMillis() + seconds * 1000L, seconds, nodeRun));
    }

    /** @return whether any wait timer completed and changed a row's state this pass. */
    private boolean completeWaitNodes(Map<Long, WaitState> waitStates, Long workflowId) {
        if (waitStates.isEmpty()) {
            return false;
        }
        boolean changed = false;
        long now = System.currentTimeMillis();
        var iterator = waitStates.entrySet().iterator();
        while (iterator.hasNext()) {
            var entry = iterator.next();
            if (entry.getValue().deadlineMs() > now) {
                continue;
            }
            iterator.remove();
            EtlWorkflowNodeRun row = entry.getValue().row();
            if (row == null || row.getStatus() != EtlWorkflowNodeStatus.RUNNING) {
                continue;
            }
            changed = true;
            if (guard.isLeaseLost(workflowKey(workflowId))) {
                skip(row, "error.etl.workflow.leaseLost");
            } else if (cancelled(row)) {
                skip(row, CANCEL_REASON);
            } else {
                row.setDetail("wf.node.wait.result:" + entry.getValue().seconds());
                saveTerminal(row, true, null);
            }
        }
        return changed;
    }

    /** A coordinator interrupted while wait timers were pending must not leave RUNNING rows. */
    private void closePendingWaits(Map<Long, WaitState> waitStates) {
        if (waitStates.isEmpty()) {
            return;
        }
        for (WaitState wait : waitStates.values()) {
            EtlWorkflowNodeRun row = wait.row();
            if (row != null && row.getStatus() == EtlWorkflowNodeStatus.RUNNING) {
                saveTerminal(row, false, INTERRUPTED);
            }
        }
        waitStates.clear();
    }

    private void executeWorkflowNode(EtlWorkflowNodeRun nodeRun, EtlWorkflowNode definition,
                                     Long workflowId, int retryLimit,
                                     Map<Long, EtlWorkflowNodeRun> byNode,
                                     Map<Long, List<Long>> predecessorIds,
                                     Map<Long, EtlWorkflowNode> nodeById,
                                     EtlConnectionProvider connections) {
        if (connections == null) {
            executeNode(nodeRun, definition, workflowId, retryLimit, byNode, predecessorIds,
                    nodeById, null);
        } else {
            EtlTaskService.runWithScopedConnections(connections,
                    () -> executeNode(nodeRun, definition, workflowId, retryLimit, byNode,
                            predecessorIds, nodeById, connections));
        }
    }

    private void executeNode(EtlWorkflowNodeRun nodeRun, EtlWorkflowNode definition,
                             Long workflowId, int retryLimit,
                             Map<Long, EtlWorkflowNodeRun> byNode,
                             Map<Long, List<Long>> predecessorIds,
                             Map<Long, EtlWorkflowNode> nodeById,
                             EtlConnectionProvider connections) {
        // A node already queued on the executor must not start after the workflow lease was
        // taken over by another node, nor after a cancel.
        if (guard.isLeaseLost(workflowKey(workflowId))) {
            skip(nodeRun, "error.etl.workflow.leaseLost");
            return;
        }
        // A node already queued on the executor must not start its ETL task after a cancel:
        // the coordinator marks WAITING rows SKIPPED, and this future would otherwise
        // overwrite that row with RUNNING/SUCCESS and still write the target.
        if (cancelled(nodeRun)) {
            skip(nodeRun, CANCEL_REASON);
            return;
        }
        EtlWorkflowNodeKind kind = definition.kindOrDefault();
        nodeRun.setDefinitionHash(definitionHash(definition));
        nodeRun.setStatus(EtlWorkflowNodeStatus.RUNNING);
        nodeRun.setStartedAt(Instant.now());
        nodeRuns.save(nodeRun);
        // Second look after the row is RUNNING: a cancel that committed between the first
        // check and this save now cancels through the task channel (cancel() sees RUNNING),
        // and a cancel that lands after this check meets a started task. Either way the
        // coordinator's SKIPPED write can no longer be overwritten by this node.
        if (cancelled(nodeRun)) {
            skip(nodeRun, CANCEL_REASON);
            return;
        }

        if (definition.bypassedOrDefault()) {
            nodeRun.setDetail("wf.node.bypassed");
            saveTerminal(nodeRun, true, null);
            return;
        }
        if (kind == EtlWorkflowNodeKind.CONDITION) {
            // A predicate is deterministic and cheap: retrying cannot change the outcome.
            executeCondition(nodeRun, definition, byNode, predecessorIds);
            return;
        }
        if (kind == EtlWorkflowNodeKind.WAIT_UNTIL) {
            executeWaitUntil(nodeRun, definition, workflowId, connections, nodeById,
                    byNode, predecessorIds);
            return;
        }
        if (kind == EtlWorkflowNodeKind.SET_VAR) {
            executeSetVar(nodeRun, definition, workflowId, byNode, predecessorIds, nodeById);
            return;
        }

        int attempts = 1 + Math.max(0, Math.min(10, retryLimit));
        String error = null;
        for (int attempt = 1; attempt <= attempts; attempt++) {
            if (attempt > 1) {
                if (cancelled(nodeRun)) {
                    skip(nodeRun, CANCEL_REASON);
                    return;
                }
                if (guard.isLeaseLost(workflowKey(workflowId))) {
                    skip(nodeRun, "error.etl.workflow.leaseLost");
                    return;
                }
                if (retryDelayMs > 0) {
                    try {
                        Thread.sleep(retryDelayMs);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        saveTerminal(nodeRun, false, INTERRUPTED);
                        return;
                    }
                }
                // A cancel (or a lease takeover) that lands during the delay must stop the
                // next attempt here — waiting for the coordinator's ~1s poll can be too late
                // for a non-idempotent SCRIPT that would otherwise commit after the click.
                if (cancelled(nodeRun)) {
                    skip(nodeRun, CANCEL_REASON);
                    return;
                }
                if (guard.isLeaseLost(workflowKey(workflowId))) {
                    skip(nodeRun, "error.etl.workflow.leaseLost");
                    return;
                }
            }
            boolean success = false;
            boolean terminal = false;
            boolean retryable = true;
            // Each attempt starts clean: without this, a SCRIPT/NOTIFY node that failed
            // attempt 1 and succeeded on attempt 2 would persist the stale failure text on
            // its SUCCESS row (the monitor shows errorMessage ahead of the detail). detail
            // is reset for the same symmetry — today only a successful SCRIPT sets it.
            error = null;
            nodeRun.setDetail(null);
            boolean leased = kind == EtlWorkflowNodeKind.TASK
                    && guard.tryAcquireForRunningWorkflow(nodeRun.getTaskId());
            if (leased) {
                taskLeaseHolders.add(nodeRun.getId());
            }
            try {
                try {
                    if (leased && cancelled(nodeRun)) {
                        // A cancel that landed between the pre-lease check and lease
                        // acquisition: do not start the task (the shared cancel marker stays
                        // set until the run finishes, so this cannot be missed).
                        skip(nodeRun, CANCEL_REASON);
                        return;
                    }
                    if (kind == EtlWorkflowNodeKind.TASK) {
                        if (!leased) {
                            // The task's own lease is the cross-node guard: another run (a
                            // manual one, a batch, or a node of a second DAG) already owns it.
                            // A retry may find the other run finished.
                            error = TASK_BUSY;
                        } else {
                            EtlWorkflow taskWorkflow = workflows.findById(workflowId).orElse(null);
                            com.qqmu.jync.model.EtlTask task = tasks.findById(nodeRun.getTaskId())
                                    .orElse(null);
                            requireOwnerMayUseTask(taskWorkflow, task);
                            // Capture the task's previous run so the node only links a
                            // history row produced by this attempt; a stale row from an
                            // earlier manual/batch run must not feed downstream metrics.
                            Long previousRunId = etlRuns
                                    .findFirstByEtlTaskIdOrderByIdDesc(nodeRun.getTaskId())
                                    .map(EtlRun::getId).orElse(null);
                            EtlRunResult result = taskService.execute(nodeRun.getTaskId(),
                                    EtlRunTrigger.WORKFLOW);
                            if (result.canceled()) {
                                // Only a cancel of this workflow skips the node. A task
                                // canceled from its own page or stopped by its run-timeout
                                // must fail the node so the DAG cannot report SUCCESS.
                                if (cancelled(nodeRun)) {
                                    skip(nodeRun, CANCEL_REASON);
                                    return;
                                }
                                success = false;
                                error = result.errorMessage() == null
                                        ? "error.etl.workflow.canceled"
                                        : result.errorMessage();
                                // An operator cancel from the task page is a deliberate
                                // stop, not a transient failure; retrying it would restart
                                // the task behind the operator's back.
                                if ("error.etl.cancelled".equals(error)) {
                                    retryable = false;
                                }
                            } else {
                                success = result.success();
                                error = result.success() ? null
                                        : (result.errorMessage() == null
                                                ? "error.etl.workflow.nodeFailed"
                                                : result.errorMessage());
                            }
                            Long completedRunId = etlRuns
                                    .findFirstByEtlTaskIdOrderByIdDesc(nodeRun.getTaskId())
                                    .map(EtlRun::getId).orElse(null);
                            if (completedRunId != null
                                    && !completedRunId.equals(previousRunId)) {
                                nodeRun.setEtlRunId(completedRunId);
                            }
                        }
                    } else if (kind == EtlWorkflowNodeKind.SCRIPT) {
                        // The ownership re-check inside runScript needs the current owner
                        // and role, so the row is re-read rather than trusted from start().
                        EtlWorkflow scriptWorkflow = workflows.findById(workflowId).orElse(null);
                        EtlWorkflowNodeActions.ScriptResult result = connections == null
                                ? requireActions().runScript(definition, nodeRun.getId(),
                                        scriptWorkflow)
                                : requireActions().runScript(definition, nodeRun.getId(),
                                        scriptWorkflow, connections);
                        // The monitor localizes this; a negative count means the driver
                        // reported none (DDL), and the view then shows the time alone.
                        nodeRun.setDetail("wf.node.script.result:" + result.updateCount()
                                + "," + result.elapsedMs());
                        success = true;
                    } else if (kind == EtlWorkflowNodeKind.QUERY) {
                        EtlWorkflow queryWorkflow = workflows.findById(workflowId).orElse(null);
                        EtlWorkflowNodeActions.QueryResult result = connections == null
                                ? requireActions().runQuery(definition, nodeRun.getId(),
                                        queryWorkflow, null, 0)
                                : requireActions().runQuery(definition, nodeRun.getId(),
                                        queryWorkflow, connections, 0);
                        String outputName = definition.getQueryOutputName() == null
                                || definition.getQueryOutputName().isBlank()
                                ? "value" : definition.getQueryOutputName().trim();
                        Map<String, String> vars = new LinkedHashMap<>();
                        Map<String, String> columns = result.outputVars();
                        // Preserve a real result column that happens to share the alias name;
                        // otherwise the alias goes first so the output budget keeps it even
                        // for a very wide SELECT.
                        if (columns == null || !columns.containsKey(outputName)) {
                            vars.put(outputName, result.value());
                        }
                        if (columns != null) {
                            vars.putAll(columns);
                        }
                        nodeRun.setOutputVars(writeOutputVars(vars));
                        String preview = result.value() == null ? "" : result.value();
                        if (preview.length() > 80) {
                            preview = preview.substring(0, 80) + "…";
                        }
                        nodeRun.setDetail("wf.node.query.result:" + result.elapsedMs()
                                + "," + preview.replace(',', ' '));
                        success = true;
                    } else if (kind == EtlWorkflowNodeKind.HTTP) {
                        EtlWorkflow httpWorkflow = workflows.findById(workflowId).orElse(null);
                        EtlWorkflowRun run = runs.findById(nodeRun.getRunId()).orElse(null);
                        Map<String, String> context = templateContext(httpWorkflow, run,
                                nodeRun, definition, byNode, predecessorIds, nodeById);
                        EtlWorkflowNodeActions.HttpResult result =
                                requireActions().runHttp(definition, nodeRun.getId(),
                                        httpWorkflow, context);
                        nodeRun.setDetail("wf.node.http.result:" + result.statusCode()
                                + "," + result.elapsedMs());
                        if (result.outputVars() != null && !result.outputVars().isEmpty()) {
                            nodeRun.setOutputVars(writeOutputVars(result.outputVars()));
                        }
                        success = true;
                    } else {
                        EtlWorkflowRun run = runs.findById(nodeRun.getRunId()).orElse(null);
                        EtlWorkflow notifyWorkflow = workflows.findById(workflowId).orElse(null);
                        Map<String, String> context = templateContext(notifyWorkflow, run,
                                nodeRun, definition, byNode, predecessorIds, nodeById);
                        requireActions().runNotify(definition, context);
                        success = true;
                    }
                } catch (Exception e) {
                    success = false;
                    // A driver-level cancel often arrives as a vendor SQLException; when the
                    // run was cancelled record that rather than a node failure reason.
                    if (cancelled(nodeRun)) {
                        skip(nodeRun, CANCEL_REASON);
                        return;
                    }
                    error = e.getMessage() == null ? e.toString() : e.getMessage();
                }
                terminal = success || !retryable || attempt == attempts;
                if (terminal) {
                    // Persist the terminal state BEFORE releasing the task lease: a
                    // concurrent cancel that still reads RUNNING would otherwise be able to
                    // cancel a new run of the task that acquired the freed lease in the gap.
                    saveTerminal(nodeRun, success, error);
                }
            } finally {
                taskLeaseHolders.remove(nodeRun.getId());
                if (leased) {
                    guard.release(nodeRun.getTaskId());
                }
            }
            if (terminal) {
                return;
            }
            log.info("Workflow node {} attempt {}/{} failed; retrying{}: {}", nodeRun.getId(),
                    attempt, attempts,
                    retryDelayMs > 0 ? " in " + retryDelayMs + " ms" : "",
                    truncate(error));
        }
    }

    /**
     * Re-applies the save-time rule for TASK nodes as the workflow's current owner: an
     * admin-owned workflow (null owner, legacy data) may run any task; otherwise the
     * owner's current role and the task's current owner decide. A deleted owner or missing
     * task fails closed, mirroring the SCRIPT node's run-time ownership check.
     */
    private void requireOwnerMayUseTask(EtlWorkflow workflow,
                                        com.qqmu.jync.model.EtlTask task) {
        if (workflow == null) {
            throw new IllegalStateException("error.etl.workflow.not.found");
        }
        String owner = workflow.getOwnerUsername();
        if (owner == null) {
            return;
        }
        if (task == null) {
            throw new IllegalStateException("error.etl.workflow.taskForbidden");
        }
        com.qqmu.jync.model.UserRole role = users == null ? null
                : users.findByUsername(owner)
                        .map(com.qqmu.jync.model.AppUser::getRole).orElse(null);
        if (role == null) {
            throw new IllegalStateException("error.etl.workflow.taskForbidden");
        }
        if (!com.qqmu.jync.service.auth.AccessGuard.of(owner, role)
                .canEdit(task.getOwnerUsername())) {
            throw new IllegalStateException("error.etl.workflow.taskForbidden");
        }
    }

    private static EtlWorkflowNodeRun previousNodeFor(EtlWorkflowNode node,
                                                      Map<Long, EtlWorkflowNodeRun> byTask,
                                                      Map<Long, EtlWorkflowNodeRun> byNode) {
        return node.isTask() ? byTask.get(node.getTaskId()) : byNode.get(node.getId());
    }

    /**
     * Whether a previous run's node row can stand in for this node on resume/rerun.
     * TASK nodes keep their task-id identity (documented behaviour), but still compare the
     * node-level fingerprint when one was recorded so un-bypassing a skipped task re-runs
     * it. Built-in nodes require the same fingerprint, so a node edited between runs is
     * re-executed instead of showing a stale SUCCESS from the old SQL/URL/condition. Legacy
     * rows without a fingerprint are still reused for TASK nodes and never for built-ins.
     */
    private static boolean canReuseSuccess(EtlWorkflowNode node, EtlWorkflowNodeRun previous) {
        if (previous == null || previous.getStatus() != EtlWorkflowNodeStatus.SUCCESS) {
            return false;
        }
        String hash = definitionHash(node);
        if (node.isTask()) {
            return previous.getDefinitionHash() == null
                    || previous.getDefinitionHash().equals(hash);
        }
        return previous.getDefinitionHash() != null
                && previous.getDefinitionHash().equals(hash);
    }

    /** Stable SHA-256 of every node-level field that changes what the node executes. */
    static String definitionHash(EtlWorkflowNode node) {
        StringBuilder canonical = new StringBuilder();
        EtlWorkflowNodeKind kind = node.kindOrDefault();
        hashField(canonical, kind.name());
        hashField(canonical, node.getTaskId());
        hashField(canonical, node.bypassedOrDefault());
        hashField(canonical, node.getConditionExpr());
        hashField(canonical, node.getScriptConnectionId());
        hashField(canonical, node.getScriptSql());
        hashField(canonical, node.getQueryOutputName());
        hashField(canonical, node.getDelaySeconds());
        hashField(canonical, node.getTimeoutSeconds());
        hashField(canonical, kind == EtlWorkflowNodeKind.HTTP
                ? EtlWorkflowService.normalizeHttpMethod(node.getHttpMethod()) : null);
        hashField(canonical, node.getHttpUrl());
        hashField(canonical, node.getHttpHeadersEnc());
        hashField(canonical, node.getHttpBody());
        hashField(canonical, node.getHttpExpectStatus());
        hashField(canonical, node.getHttpExtractName());
        hashField(canonical, node.getHttpExtractPath());
        hashField(canonical, node.getHttpAssertPath());
        hashField(canonical, node.getHttpAssertValue());
        hashField(canonical, node.getVarName());
        hashField(canonical, node.getVarValue());
        hashField(canonical, node.getNotifyMessage());
        hashField(canonical, node.getNotifyFormat());
        hashField(canonical, node.getNotifyChannel());
        hashField(canonical, node.getNotifyWebhookUrlEnc());
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(canonical.toString().getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(digest.length * 2);
            for (byte b : digest) {
                hex.append(Character.forDigit((b >> 4) & 0xF, 16))
                        .append(Character.forDigit(b & 0xF, 16));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static void hashField(StringBuilder out, Object value) {
        if (value == null) {
            out.append("-|");
            return;
        }
        String text = String.valueOf(value);
        out.append(text.length()).append(':').append(text).append('|');
    }

    /**
     * Evaluates a CONDITION node. Success takes the SUCCESS branch, false takes the FAILURE
     * branch as {@link EtlWorkflowNodeStatus#CONDITION_FALSE}; an invalid expression is a real
     * failure, because nothing downstream can trust a node that never evaluated.
     */
    private void executeCondition(EtlWorkflowNodeRun nodeRun, EtlWorkflowNode definition,
                                  Map<Long, EtlWorkflowNodeRun> byNode,
                                  Map<Long, List<Long>> predecessorIds) {
        if (cancelled(nodeRun)) {
            skip(nodeRun, CANCEL_REASON);
            return;
        }
        try {
            Map<String, Long> metrics = predecessorMetrics(nodeRun, byNode, predecessorIds);
            Map<String, String> vars = predecessorVariables(nodeRun, byNode, predecessorIds);
            boolean matched = WorkflowCondition.evaluate(
                    definition.getConditionExpr(), metrics, vars);
            nodeRun.setStatus(matched ? EtlWorkflowNodeStatus.SUCCESS
                    : EtlWorkflowNodeStatus.CONDITION_FALSE);
            nodeRun.setErrorMessage(matched ? null : "error.etl.workflow.condition.false");
            nodeRun.setFinishedAt(Instant.now());
            nodeRuns.save(nodeRun);
        } catch (RuntimeException e) {
            saveTerminal(nodeRun, false,
                    e.getMessage() == null ? e.toString() : e.getMessage());
        }
    }

    /**
     * Aggregates the direct predecessors' outcomes for a condition expression. Rows come from
     * the ETL run each predecessor produced (affected rows for rowsWritten); built-in
     * predecessors contribute only duration and their own success/failure counts.
     */
    // Package-private so the aggregation semantics (skipped predecessors count in the
    // total only, durations sum) stay test-covered.
    Map<String, Long> predecessorMetrics(EtlWorkflowNodeRun nodeRun,
                                         Map<Long, EtlWorkflowNodeRun> byNode,
                                         Map<Long, List<Long>> predecessorIds) {
        // The graph and the run rows are already in memory; asking the database per condition
        // (edges, all node runs, one query per predecessor ETL run) was O(conditions x nodes).
        List<Long> ids = predecessorIds.getOrDefault(nodeRun.getNodeId(), List.of());
        List<EtlWorkflowNodeRun> predecessors = new ArrayList<>(ids.size());
        Set<Long> etlRunIds = new HashSet<>();
        for (Long id : ids) {
            EtlWorkflowNodeRun predecessor = byNode.get(id);
            if (predecessor == null) {
                continue;
            }
            predecessors.add(predecessor);
            if (predecessor.getEtlRunId() != null) {
                etlRunIds.add(predecessor.getEtlRunId());
            }
        }
        Map<Long, EtlRun> etlRunById = new HashMap<>();
        if (!etlRunIds.isEmpty()) {
            for (EtlRun etlRun : etlRuns.findAllById(etlRunIds)) {
                etlRunById.put(etlRun.getId(), etlRun);
            }
        }
        long rowsRead = 0;
        long rowsWritten = 0;
        long durationMs = 0;
        long succeeded = 0;
        long failed = 0;
        long httpStatus = 0;
        long httpElapsedMs = 0;
        long scriptRows = 0;
        for (EtlWorkflowNodeRun predecessor : predecessors) {
            if (predecessor.getStatus() == EtlWorkflowNodeStatus.SUCCESS) {
                succeeded++;
            } else if (predecessor.getStatus() == EtlWorkflowNodeStatus.FAILED) {
                failed++;
            }
            if (predecessor.getStartedAt() != null && predecessor.getFinishedAt() != null) {
                durationMs += Math.max(0L, java.time.Duration.between(
                        predecessor.getStartedAt(), predecessor.getFinishedAt()).toMillis());
            }
            EtlRun etlRun = predecessor.getEtlRunId() == null
                    ? null : etlRunById.get(predecessor.getEtlRunId());
            if (etlRun != null) {
                rowsRead += etlRun.getRowsRead() == null ? 0 : etlRun.getRowsRead();
                rowsWritten += etlRun.getAffectedRows() == null ? 0 : etlRun.getAffectedRows();
            }
            String errorMessage = predecessor.getErrorMessage();
            if (errorMessage != null
                    && errorMessage.startsWith("error.etl.workflow.http.failed:HTTP ")) {
                String code = errorMessage.substring(
                        "error.etl.workflow.http.failed:HTTP ".length()).trim();
                int space = code.indexOf(' ');
                if (space > 0) {
                    code = code.substring(0, space);
                }
                try {
                    httpStatus = Long.parseLong(code);
                } catch (NumberFormatException ignored) {
                    // Non-numeric detail keeps the previous value.
                }
            }
            String detail = predecessor.getDetail();
            if (detail != null && detail.startsWith("wf.node.http.result:")) {
                String[] parts = detail.substring("wf.node.http.result:".length())
                        .split(",", 2);
                try {
                    httpStatus = Long.parseLong(parts[0].trim());
                    if (parts.length > 1) {
                        httpElapsedMs += Long.parseLong(parts[1].trim());
                    }
                } catch (NumberFormatException ignored) {
                    // A malformed legacy detail contributes nothing.
                }
            } else if (detail != null && detail.startsWith("wf.node.script.result:")) {
                String[] parts = detail.substring("wf.node.script.result:".length())
                        .split(",", 2);
                try {
                    long rows = Long.parseLong(parts[0].trim());
                    if (rows > 0) {
                        scriptRows += rows;
                    }
                } catch (NumberFormatException ignored) {
                    // No update count.
                }
            }
        }
        Map<String, Long> metrics = new HashMap<>();
        metrics.put("rowsread", rowsRead);
        metrics.put("rowswritten", rowsWritten);
        metrics.put("durationms", durationMs);
        metrics.put("nodessucceeded", succeeded);
        metrics.put("nodesfailed", failed);
        metrics.put("nodestotal", (long) predecessors.size());
        metrics.put("httpstatus", httpStatus);
        metrics.put("httpelapsedms", httpElapsedMs);
        metrics.put("scriptrows", scriptRows);
        refreshClockMetrics(metrics);
        return metrics;
    }

    /** Refreshes the wall-clock keys read by CONDITION / WAIT_UNTIL expressions. */
    private static void refreshClockMetrics(Map<String, Long> metrics) {
        java.time.ZonedDateTime now = java.time.ZonedDateTime.now();
        metrics.put("hour", (long) now.getHour());
        metrics.put("minute", (long) now.getMinute());
        metrics.put("dayofweek", (long) now.getDayOfWeek().getValue());
        metrics.put("dayofmonth", (long) now.getDayOfMonth());
        metrics.put("month", (long) now.getMonthValue());
    }

    /** Output variables of direct predecessors, exposed to conditions as var.NAME. */
    Map<String, String> predecessorVariables(EtlWorkflowNodeRun nodeRun,
                                             Map<Long, EtlWorkflowNodeRun> byNode,
                                             Map<Long, List<Long>> predecessorIds) {
        Map<String, String> vars = new HashMap<>();
        for (Long id : predecessorIds.getOrDefault(nodeRun.getNodeId(), List.of())) {
            EtlWorkflowNodeRun predecessor = byNode.get(id);
            if (predecessor == null || predecessor.getOutputVars() == null
                    || predecessor.getOutputVars().isBlank()) {
                continue;
            }
            try {
                JsonNode node = JSON.readTree(predecessor.getOutputVars());
                if (node != null && node.isObject()) {
                    for (var entry : node.properties()) {
                        JsonNode value = entry.getValue();
                        String text = value == null || value.isNull() ? ""
                                : (value.isString() ? value.asString("") : value.toString());
                        String exact = "var." + entry.getKey();
                        vars.put(exact, text);
                        String folded = "var." + entry.getKey().toLowerCase(java.util.Locale.ROOT);
                        if (!folded.equals(exact)) {
                            vars.putIfAbsent(folded, text);
                        }
                    }
                }
            } catch (RuntimeException ignored) {
                // Malformed legacy output is ignored rather than failing the condition.
            }
        }
        return vars;
    }

    /** Serialized JSON string budget for output_vars (column is VARCHAR(4000)). */
    private static final int OUTPUT_VARS_JSON_LIMIT = 3800;

    private String writeOutputVars(Map<String, String> vars) {
        try {
            // output_vars is VARCHAR(4000). Cap each value first, then verify the actual
            // serialized JSON length: JSON escaping expands control characters 6x ("\u0001"),
            // so a raw character budget alone can still overflow the column.
            Map<String, String> bounded = new LinkedHashMap<>();
            int budget = 1800;
            for (Map.Entry<String, String> entry : vars.entrySet()) {
                String key = entry.getKey() == null ? "" : entry.getKey();
                if (key.isEmpty() || key.length() > 64) {
                    continue;
                }
                String value = entry.getValue() == null ? "" : entry.getValue();
                int maxValue = Math.min(800, budget - key.length() - 8);
                if (maxValue < 0) {
                    break;
                }
                if (value.length() > maxValue) {
                    value = value.substring(0, maxValue);
                }
                budget -= key.length() + value.length() + 8;
                bounded.put(key, value);
            }
            String json = JSON.writeValueAsString(bounded);
            if (json.length() <= OUTPUT_VARS_JSON_LIMIT) {
                return json;
            }
            return shrinkOutputVarsJson(bounded);
        } catch (RuntimeException e) {
            log.warn("Could not serialize workflow output variables: {}", e.toString());
            return null;
        }
    }

    /** Rebuilds the JSON within the column limit by truncating the last overflowing value. */
    private static String shrinkOutputVarsJson(Map<String, String> bounded) {
        Map<String, String> compact = new LinkedHashMap<>();
        int budget = OUTPUT_VARS_JSON_LIMIT - 2; // enclosing braces
        for (Map.Entry<String, String> entry : bounded.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();
            String keyJson = JSON.writeValueAsString(key);
            int available = budget - keyJson.length() - 2; // colon + comma separator
            if (available < 2) {
                break;
            }
            String valueJson = JSON.writeValueAsString(value);
            String chosen = value;
            int used = valueJson.length();
            if (used > available) {
                int maxPrefix = Math.min(value.length(), available - 2);
                int lo = 0;
                int hi = maxPrefix;
                while (lo < hi) {
                    int mid = (lo + hi + 1) >>> 1;
                    if (JSON.writeValueAsString(value.substring(0, mid)).length() <= available) {
                        lo = mid;
                    } else {
                        hi = mid - 1;
                    }
                }
                if (lo == 0) {
                    break;
                }
                chosen = value.substring(0, lo);
                used = JSON.writeValueAsString(chosen).length();
            }
            compact.put(key, chosen);
            budget -= keyJson.length() + 2 + used;
            if (used < valueJson.length()) {
                break;
            }
        }
        return JSON.writeValueAsString(compact);
    }

    /** Effective branch status, triggering node name/error and variables for built-in nodes. */
    private Map<String, String> templateContext(EtlWorkflow workflow, EtlWorkflowRun run,
                                                EtlWorkflowNodeRun nodeRun,
                                                EtlWorkflowNode definition,
                                                Map<Long, EtlWorkflowNodeRun> byNode,
                                                Map<Long, List<Long>> predecessorIds,
                                                Map<Long, EtlWorkflowNode> nodeById) {
        Map<String, String> ctx = new LinkedHashMap<>();
        ctx.put("workflow", workflow == null || workflow.getName() == null
                ? "" : workflow.getName());
        ctx.put("run", nodeRun.getRunId() == null ? "" : String.valueOf(nodeRun.getRunId()));
        String runStatus = run == null || run.getStatus() == null ? "" : run.getStatus().name();
        List<Long> predIds = predecessorIds.getOrDefault(nodeRun.getNodeId(), List.of());
        EtlWorkflowNodeRun trigger = null;
        EtlWorkflowNodeRun firstNonSuccess = null;
        EtlWorkflowNodeRun fallback = null;
        boolean allSuccess = !predIds.isEmpty();
        boolean anyCondFalse = false;
        boolean anyFailed = false;
        for (Long id : predIds) {
            EtlWorkflowNodeRun pred = byNode.get(id);
            if (pred == null) {
                allSuccess = false;
                continue;
            }
            EtlWorkflowNodeStatus status = pred.getStatusOrDefault();
            if (status != EtlWorkflowNodeStatus.SUCCESS && firstNonSuccess == null) {
                firstNonSuccess = pred;
            }
            if (status == EtlWorkflowNodeStatus.FAILED) {
                anyFailed = true;
                if (trigger == null) trigger = pred;
            } else if (status == EtlWorkflowNodeStatus.CONDITION_FALSE) {
                anyCondFalse = true;
                if (trigger == null) trigger = pred;
            } else if (status != EtlWorkflowNodeStatus.SUCCESS) {
                allSuccess = false;
            }
            if (fallback == null) fallback = pred;
        }
        String branchStatus;
        if (predIds.isEmpty()) {
            branchStatus = runStatus;
        } else if (anyFailed) {
            branchStatus = "FAILED";
        } else if (anyCondFalse) {
            branchStatus = "CONDITION_FALSE";
        } else if (allSuccess) {
            branchStatus = "SUCCESS";
        } else if (firstNonSuccess != null) {
            // ALWAYS edges also run after a BLOCKED / SKIPPED predecessor; expose that
            // real outcome instead of the live run status ("RUNNING") to templates.
            branchStatus = firstNonSuccess.getStatusOrDefault().name();
        } else {
            branchStatus = runStatus;
        }
        ctx.put("status", branchStatus);
        ctx.put("predecessorStatus", branchStatus);
        EtlWorkflowNodeRun picked = trigger != null ? trigger
                : (firstNonSuccess != null ? firstNonSuccess : fallback);
        EtlWorkflowNode pickedNode = picked == null ? null : nodeById.get(picked.getNodeId());
        ctx.put("node", pickedNode == null ? "" : nodeDisplayName(pickedNode));
        String error = picked == null || picked.getErrorMessage() == null
                ? "" : picked.getErrorMessage();
        if (error.length() > 500) {
            error = error.substring(0, 500);
        }
        ctx.put("error", error);
        long elapsedMs = run != null && run.getStartedAt() != null
                ? Math.max(0L, java.time.Duration.between(run.getStartedAt(),
                        Instant.now()).toMillis()) : 0L;
        ctx.put("elapsedMs", String.valueOf(elapsedMs));
        ctx.putAll(predecessorVariables(nodeRun, byNode, predecessorIds));
        return ctx;
    }

    private String nodeDisplayName(EtlWorkflowNode node) {
        if (node == null) {
            return "";
        }
        if (node.getNodeName() != null && !node.getNodeName().isBlank()) {
            return node.getNodeName();
        }
        if (node.isTask()) {
            return tasks.findById(node.getTaskId())
                    .map(com.qqmu.jync.model.EtlTask::getName)
                    .orElse("task #" + node.getTaskId());
        }
        return switch (node.kindOrDefault()) {
            case CONDITION -> "Condition";
            case SCRIPT -> "Script";
            case QUERY -> "Query";
            case WAIT -> "Wait";
            case WAIT_UNTIL -> "Wait until";
            case SET_VAR -> "Set variable";
            case HTTP -> "HTTP";
            case NOTIFY -> "Notify";
            default -> "ETL";
        };
    }

    /** Evaluates a SET_VAR template against upstream variables and exposes the result. */
    private void executeSetVar(EtlWorkflowNodeRun nodeRun, EtlWorkflowNode definition,
                               Long workflowId, Map<Long, EtlWorkflowNodeRun> byNode,
                               Map<Long, List<Long>> predecessorIds,
                               Map<Long, EtlWorkflowNode> nodeById) {
        if (cancelled(nodeRun)) {
            skip(nodeRun, CANCEL_REASON);
            return;
        }
        try {
            String name = definition.getVarName();
            String raw = definition.getVarValue();
            if (name == null || !name.matches("[A-Za-z_][A-Za-z0-9_]{0,63}")) {
                throw new IllegalArgumentException("error.etl.workflow.var.name");
            }
            if (raw == null || raw.isBlank()) {
                throw new IllegalArgumentException("error.etl.workflow.var.value");
            }
            EtlWorkflow workflow = workflows.findById(workflowId).orElse(null);
            EtlWorkflowRun run = runs.findById(nodeRun.getRunId()).orElse(null);
            Map<String, String> context = templateContext(workflow, run, nodeRun,
                    definition, byNode, predecessorIds, nodeById);
            String value = EtlWorkflowNodeActions.expandTemplate(raw, context);
            nodeRun.setOutputVars(writeOutputVars(Map.of(name, value)));
            nodeRun.setDetail("wf.node.var.result:" + name);
            saveTerminal(nodeRun, true, null);
        } catch (RuntimeException e) {
            saveTerminal(nodeRun, false,
                    e.getMessage() == null ? e.toString() : e.getMessage());
        }
    }

    /**
     * Polls a read-only query until its columns satisfy the node's condition expression.
     * Each poll is a normal read-only Query; variables from the last row are exposed as
     * {@code var.NAME} both to the expression and to downstream nodes on success.
     */
    private void executeWaitUntil(EtlWorkflowNodeRun nodeRun, EtlWorkflowNode definition,
                                  Long workflowId, EtlConnectionProvider connections,
                                  Map<Long, EtlWorkflowNode> nodeById,
                                  Map<Long, EtlWorkflowNodeRun> byNode,
                                  Map<Long, List<Long>> predecessorIds) {
        int intervalSec = definition.getDelaySeconds() == null ? 5
                : Math.max(1, Math.min(86_400, definition.getDelaySeconds()));
        int timeoutSec = definition.getTimeoutSeconds() == null ? 300
                : Math.max(1, Math.min(86_400, definition.getTimeoutSeconds()));
        long startedNs = System.nanoTime();
        long deadlineMs = System.currentTimeMillis() + timeoutSec * 1000L;
        long lastSharedCheck = 0L;
        int attempts = 0;
        // Predecessors are already terminal when this node starts: their metrics and
        // variables are stable across every poll, so read the ETL runs once instead of
        // querying the metadata store on each interval.
        Map<String, Long> metrics = null;
        Map<String, String> predecessorVars =
                predecessorVariables(nodeRun, byNode, predecessorIds);
        while (true) {
            if (guard.isLeaseLost(workflowKey(workflowId))) {
                skip(nodeRun, "error.etl.workflow.leaseLost");
                return;
            }
            if (cancelRequested.contains(nodeRun.getRunId())) {
                skip(nodeRun, CANCEL_REASON);
                return;
            }
            long nowForCheck = System.currentTimeMillis();
            if (nowForCheck - lastSharedCheck >= 1_000L) {
                lastSharedCheck = nowForCheck;
                if (runs.existsByIdAndCancelRequestedAtIsNotNull(nodeRun.getRunId())) {
                    skip(nodeRun, CANCEL_REASON);
                    return;
                }
            }
            // The sleep before this iteration may have reached the deadline: stop before
            // issuing one more poll query after the configured timeout has already expired.
            // Read the clock again after the shared-cancel check, which may have gone to the
            // metadata store and crossed the deadline.
            long remainingForQuery = deadlineMs - System.currentTimeMillis();
            if (remainingForQuery <= 0L) {
                saveTerminal(nodeRun, false, "error.etl.workflow.poll.timeout");
                return;
            }
            attempts++;
            Map<String, String> vars;
            try {
                int queryTimeoutSeconds = (int) Math.max(1L,
                        Math.min(86_400L, remainingForQuery / 1000L));
                EtlWorkflow queryWorkflow = workflows.findById(workflowId).orElse(null);
                EtlWorkflowNodeActions.QueryResult result = connections == null
                        ? requireActions().runQuery(definition, nodeRun.getId(),
                                queryWorkflow, null, queryTimeoutSeconds)
                        : requireActions().runQuery(definition, nodeRun.getId(),
                                queryWorkflow, connections, queryTimeoutSeconds);
                if (System.currentTimeMillis() > deadlineMs) {
                    saveTerminal(nodeRun, false, "error.etl.workflow.poll.timeout");
                    return;
                }
                vars = new LinkedHashMap<>();
                Map<String, String> columns = result.outputVars();
                if (columns == null || !columns.containsKey("value")) {
                    vars.put("value", result.value());
                }
                if (columns != null) {
                    vars.putAll(columns);
                }
                Map<String, String> queryVars = new HashMap<>();
                for (Map.Entry<String, String> entry : vars.entrySet()) {
                    String key = "var." + entry.getKey();
                    queryVars.put(key, entry.getValue());
                    queryVars.putIfAbsent(key.toLowerCase(java.util.Locale.ROOT),
                            entry.getValue());
                }
                // Upstream variables are available like in CONDITION nodes; the current
                // poll's columns win on a name collision.
                Map<String, String> evalVars = new HashMap<>(predecessorVars);
                evalVars.putAll(queryVars);
                if (metrics == null) {
                    metrics = predecessorMetrics(nodeRun, byNode, predecessorIds);
                } else {
                    // Predecessor outcomes are stable, but the clock metrics are not: a
                    // WAIT_UNTIL condition like hour >= 2 or minute >= 30 must observe the
                    // advancing wall clock on every poll instead of the first-poll snapshot.
                    refreshClockMetrics(metrics);
                }
                boolean matched = WorkflowCondition.evaluate(definition.getConditionExpr(),
                        metrics, evalVars);
                if (matched) {
                    nodeRun.setOutputVars(writeOutputVars(vars));
                    long elapsedMs = (System.nanoTime() - startedNs) / 1_000_000L;
                    nodeRun.setDetail("wf.node.poll.result:" + attempts + "," + elapsedMs);
                    saveTerminal(nodeRun, true, null);
                    return;
                }
            } catch (Exception e) {
                if (guard.isLeaseLost(workflowKey(workflowId))) {
                    skip(nodeRun, "error.etl.workflow.leaseLost");
                    return;
                }
                if (cancelled(nodeRun)) {
                    // Cancelling a running poll query surfaces as a driver SQLException;
                    // record it as canceled rather than a red node failure.
                    skip(nodeRun, CANCEL_REASON);
                    return;
                }
                if (System.currentTimeMillis() >= deadlineMs || isQueryTimeout(e)) {
                    saveTerminal(nodeRun, false, "error.etl.workflow.poll.timeout");
                    return;
                }
                if (isTransientPollFailure(e)) {
                    // A dropped connection, failover or lock conflict during one poll is
                    // not a terminal answer: keep polling until the deadline instead of
                    // abandoning the wait on a single blip.
                    log.debug("Transient wait-until poll failure for node run {}: {}",
                            nodeRun.getId(), e.toString());
                } else {
                    saveTerminal(nodeRun, false,
                            e.getMessage() == null ? e.toString() : e.getMessage());
                    return;
                }
            }
            long remainingMs = deadlineMs - System.currentTimeMillis();
            if (remainingMs <= 0L) {
                saveTerminal(nodeRun, false, "error.etl.workflow.poll.timeout");
                return;
            }
            long sleepMs = Math.min(intervalSec * 1000L, remainingMs);
            if (!waitSleep(sleepMs, nodeRun, workflowId)) {
                return;
            }
        }
    }

    private static boolean isTransientPollFailure(Throwable failure) {
        Throwable current = failure;
        int depth = 0;
        while (current != null && depth++ < 8) {
            if (current instanceof java.sql.SQLTransientException
                    || current instanceof java.sql.SQLRecoverableException
                    || current instanceof java.sql.SQLNonTransientConnectionException
                    || current instanceof java.net.SocketException
                    || current instanceof java.net.SocketTimeoutException
                    || current instanceof java.net.ConnectException
                    || current instanceof java.io.IOException) {
                return true;
            }
            if (current instanceof java.sql.SQLException sql
                    && sql.getSQLState() != null) {
                String state = sql.getSQLState();
                // Class 08: connection exception; class 40: transaction rollback
                // (deadlock / serialization failure), both retryable on the next poll.
                if (state.startsWith("08") || state.startsWith("40")) {
                    return true;
                }
            }
            Throwable next = current.getCause();
            current = next == current ? null : next;
        }
        return false;
    }

    private static boolean isQueryTimeout(Throwable failure) {
        Throwable current = failure;
        int depth = 0;
        while (current != null && depth++ < 8) {
            if (current instanceof java.sql.SQLTimeoutException) {
                return true;
            }
            if (current instanceof java.sql.SQLException sql
                    && sql.getSQLState() != null && sql.getSQLState().startsWith("HYT")) {
                return true;
            }
            Throwable next = current.getCause();
            current = next == current ? null : next;
        }
        return false;
    }

    private boolean waitSleep(long totalMs, EtlWorkflowNodeRun nodeRun, Long workflowId) {
        long endMs = System.currentTimeMillis() + totalMs;
        long lastSharedCheck = 0L;
        while (true) {
            if (guard.isLeaseLost(workflowKey(workflowId))) {
                skip(nodeRun, "error.etl.workflow.leaseLost");
                return false;
            }
            boolean localCancel = cancelRequested.contains(nodeRun.getRunId());
            boolean sharedCancel = false;
            long now = System.currentTimeMillis();
            if (!localCancel && now - lastSharedCheck >= 1_000L) {
                lastSharedCheck = now;
                sharedCancel = runs.existsByIdAndCancelRequestedAtIsNotNull(nodeRun.getRunId());
            }
            if (localCancel || sharedCancel) {
                skip(nodeRun, CANCEL_REASON);
                return false;
            }
            long remainingMs = endMs - now;
            if (remainingMs <= 0L) {
                return true;
            }
            try {
                Thread.sleep(Math.min(250L, remainingMs));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                if (cancelled(nodeRun)) {
                    skip(nodeRun, CANCEL_REASON);
                } else {
                    saveTerminal(nodeRun, false, INTERRUPTED);
                }
                return false;
            }
        }
    }

    /**
     * Any new run consumes a queued marker left by a previous run (including one that
     * survived a restart). Without this, finish() would launch an extra stale run later.
     */
    private void clearQueuedMarker(EtlWorkflow workflow) {
        if (workflow == null || workflow.getId() == null) {
            return;
        }
        // Always issue the targeted UPDATE: the caller's snapshot may be stale even when its
        // queued fields look empty, and a marker left behind would start a second run later.
        workflows.clearQueued(workflow.getId());
        workflow.setQueuedAt(null);
        workflow.setQueuedTrigger(null);
    }

    /**
     * Closes the queue-commit race from the scheduler side: if the running coordinator
     * already checked for a queued marker before this firing was committed, there is no
     * active run left to notice it; start it now. If a run is still active its own finish
     * path will consume the marker.
     */
    public void startQueuedWhenIdle(Long workflowId) {
        if (workflowId == null || isRunning(workflowId)) {
            return;
        }
        startQueuedIfAny(workflowId);
    }

    /** Starts one queued scheduled firing after the current run releases the lease. */
    private void startQueuedIfAny(Long workflowId) {
        try {
            EtlWorkflow workflow = workflows.findById(workflowId).orElse(null);
            if (workflow == null) {
                return;
            }
            if (!Boolean.TRUE.equals(workflow.getEnabled())
                    || workflow.concurrencyPolicyOrDefault() != EtlWorkflowConcurrencyPolicy.QUEUE) {
                // Just loaded from the store: only issue the targeted UPDATE when a marker is
                // actually present, avoiding a pointless write on every run completion.
                if (workflow.getQueuedAt() != null || workflow.getQueuedTrigger() != null) {
                    clearQueuedMarker(workflow);
                }
                return;
            }
            if (workflow.getQueuedAt() == null) {
                if (workflow.getQueuedTrigger() != null) {
                    clearQueuedMarker(workflow);
                }
                return;
            }
            String trigger = workflow.getQueuedTrigger() == null
                    ? EtlRunTrigger.SCHEDULE.name() : workflow.getQueuedTrigger();
            // Do not clear the marker before start() takes the lease: if another node or a
            // manual click wins the race, start() refuses with "running" and the queued
            // firing must stay pending for the next run's completion. start() clears the
            // marker itself once the lease is held.
            EtlWorkflowRun started = start(workflow, trigger);
            log.info("ETL workflow {} started queued firing ({}) as run {}",
                    workflowId, trigger, started.getId());
        } catch (RuntimeException e) {
            log.warn("Could not start queued ETL workflow {}: {}", workflowId, e.toString());
        }
    }

    private EtlWorkflowNodeActions requireActions() {
        if (nodeActions == null) {
            throw new IllegalStateException("error.etl.workflow.nodeActions.unavailable");
        }
        return nodeActions;
    }

    /** Cancel arrives both locally and through the shared metadata marker. */
    private boolean cancelled(EtlWorkflowNodeRun nodeRun) {
        return cancelRequested.contains(nodeRun.getRunId())
                || runs.existsByIdAndCancelRequestedAtIsNotNull(nodeRun.getRunId());
    }

    /** Terminal node write; the caller releases the task lease after this returns. */
    private void saveTerminal(EtlWorkflowNodeRun nodeRun, boolean success, String error) {
        nodeRun.setStatus(success ? EtlWorkflowNodeStatus.SUCCESS
                : EtlWorkflowNodeStatus.FAILED);
        nodeRun.setErrorMessage(truncate(error));
        nodeRun.setFinishedAt(Instant.now());
        try {
            nodeRuns.save(nodeRun);
        } catch (RuntimeException firstSaveFailure) {
            // One retry: a transient metadata blip here would otherwise leave the row
            // RUNNING while the outer finally releases the lease. A second failure
            // propagates to the coordinator, which closes the rows and fails the run.
            log.warn("Workflow node {} terminal save failed; retrying once: {}",
                    nodeRun.getId(), firstSaveFailure.toString());
            nodeRuns.save(nodeRun);
        }
    }

    private void skip(EtlWorkflowNodeRun nodeRun, String reason) {
        nodeRun.setStatus(EtlWorkflowNodeStatus.SKIPPED);
        nodeRun.setErrorMessage(reason);
        nodeRun.setFinishedAt(Instant.now());
        nodeRuns.save(nodeRun);
    }

    /** The node never started because an incoming edge's gate was not satisfied. */
    private void block(EtlWorkflowNodeRun nodeRun) {
        nodeRun.setStatus(EtlWorkflowNodeStatus.BLOCKED);
        nodeRun.setErrorMessage("error.etl.workflow.conditionUnmet");
        nodeRun.setFinishedAt(Instant.now());
        nodeRuns.save(nodeRun);
    }

    private void finish(Long runId, boolean canceled, boolean failed) {
        EtlWorkflowRun run = runs.findById(runId).orElse(null);
        if (run == null || run.getStatus() != EtlWorkflowRunStatus.RUNNING) {
            return;
        }
        boolean anyFailed = false;
        int nodeCount = 0;
        int succeededNodes = 0;
        int failedNodes = 0;
        for (EtlWorkflowNodeRun nodeRun : nodeRuns.findByRunIdOrderByIdAsc(runId)) {
            nodeCount++;
            if (nodeRun.getStatus() == EtlWorkflowNodeStatus.SUCCESS) {
                succeededNodes++;
            } else if (nodeRun.getStatus() == EtlWorkflowNodeStatus.FAILED) {
                failedNodes++;
            }
            if (nodeRun.getStatus() == EtlWorkflowNodeStatus.FAILED
                    // A row still RUNNING/WAITING at finish means the coordinator lost track
                    // of it (e.g. an exceptional future); reporting SUCCESS would hide it.
                    || nodeRun.getStatus() == EtlWorkflowNodeStatus.RUNNING
                    || nodeRun.getStatus() == EtlWorkflowNodeStatus.WAITING) {
                anyFailed = true;
            }
        }
        // A cancel that landed after the loop's last check but before this terminal write
        // must still win: re-read the durable marker in the finish path so the run cannot be
        // reported SUCCESS while the operator already canceled it.
        if (!canceled && (run.getCancelRequestedAt() != null
                || runs.existsByIdAndCancelRequestedAtIsNotNull(runId))) {
            canceled = true;
        }
        run.setStatus(canceled ? EtlWorkflowRunStatus.CANCELED
                : (failed || anyFailed) ? EtlWorkflowRunStatus.FAILED
                : EtlWorkflowRunStatus.SUCCESS);
        Instant finishedAt = Instant.now();
        run.setFinishedAt(finishedAt);
        runs.save(run);
        if (openApiEvents != null) {
            java.util.Map<String, Object> data = new java.util.LinkedHashMap<>();
            data.put("status", run.getStatus().name());
            data.put("nodes", nodeCount);
            data.put("succeededNodes", succeededNodes);
            data.put("failedNodes", failedNodes);
            if (run.getTriggerType() != null) {
                data.put("trigger", run.getTriggerType());
            }
            if (run.getStartedAt() != null) {
                data.put("durationMs", Math.max(0L,
                        java.time.Duration.between(run.getStartedAt(), finishedAt).toMillis()));
            }
            openApiEvents.publishEvent(new com.qqmu.jync.service.openapi.OpenApiEvent(
                    com.qqmu.jync.service.openapi.OpenApiEvent.WORKFLOW_RUN_FINISHED,
                    "workflow", run.getWorkflowId(), runId,
                    run.getStatus() == EtlWorkflowRunStatus.SUCCESS, data));
        }
        log.info("Workflow run {} finished as {}", runId, run.getStatus());
    }

    private static String truncate(String value) {
        if (value == null) {
            return null;
        }
        return value.length() <= 2000 ? value : value.substring(0, 2000);
    }

    /** Task names for the monitor page; keeps the template free of repository calls. */
    public Map<Long, String> nodeTaskNames(Long runId) {
        Set<Long> ids = new HashSet<>();
        for (EtlWorkflowNodeRun nodeRun : nodeRuns.findByRunIdOrderByIdAsc(runId)) {
            // Built-in nodes carry the NO_TASK sentinel; only real tasks have names.
            if (nodeRun.getTaskId() != null && nodeRun.getTaskId() > 0) {
                ids.add(nodeRun.getTaskId());
            }
        }
        Map<Long, String> names = new HashMap<>();
        for (com.qqmu.jync.model.EtlTask task : tasks.findAllById(ids)) {
            names.put(task.getId(), task.getName());
        }
        return names;
    }

}
