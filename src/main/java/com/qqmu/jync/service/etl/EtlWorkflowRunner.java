package com.qqmu.jync.service.etl;

import java.time.Instant;
import java.util.ArrayList;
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
import java.util.concurrent.atomic.AtomicLong;

import jakarta.annotation.PreDestroy;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import com.qqmu.jync.model.EtlRunTrigger;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowEdge;
import com.qqmu.jync.model.EtlWorkflowNode;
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
 * <p>The coordinator lives on its own two-thread pool: parking it on the ETL pool would let
 * two waiting coordinators starve the very node executions they wait for.
 */
@Slf4j
@Service
public class EtlWorkflowRunner {

    private static final String CANCEL_REASON = "error.etl.workflow.canceled";
    private static final String INTERRUPTED = "error.etl.workflow.run.interrupted";
    private static final String TASK_BUSY = "error.etl.workflow.taskBusy";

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
     * Own pool, never the ETL one: a coordinator parks while its nodes occupy ETL threads, so
     * parking it there would let two waiting coordinators starve the executions they wait for.
     * Tests inject a direct executor to make a run complete inside {@link #start}.
     */
    private final Executor coordinators;
    private final AtomicLong coordinatorIds = new AtomicLong();

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private org.springframework.context.ApplicationEventPublisher openApiEvents;

    /** Workflow id -> run id currently coordinated on this node. */
    private final Map<Long, Long> active = new ConcurrentHashMap<>();
    private final Set<Long> cancelRequested = ConcurrentHashMap.newKeySet();

    @org.springframework.beans.factory.annotation.Autowired
    public EtlWorkflowRunner(EtlWorkflowRepository workflows, EtlWorkflowNodeRepository nodes,
                             EtlWorkflowEdgeRepository edges, EtlWorkflowRunRepository runs,
                             EtlWorkflowNodeRunRepository nodeRuns, EtlRunRepository etlRuns,
                             com.qqmu.jync.repository.EtlTaskRepository tasks,
                             EtlTaskService taskService, EtlExecutionGuard guard,
                             @Qualifier("etlExecutor") Executor nodeExecutor) {
        this(workflows, nodes, edges, runs, nodeRuns, etlRuns, tasks, taskService, guard,
                nodeExecutor, coordinatorPool());
    }

    private static ExecutorService coordinatorPool() {
        return Executors.newFixedThreadPool(2, runnable -> {
            Thread thread = new Thread(runnable, "jync-etl-workflow");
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
    }

    @PreDestroy
    void shutdown() {
        if (coordinators instanceof ExecutorService service) {
            service.shutdownNow();
        }
    }

    public java.util.Optional<EtlWorkflowRun> runOf(Long runId) {
        return runs.findById(runId);
    }

    public boolean isRunning(Long workflowId) {
        return active.containsKey(workflowId);
    }

    /** Creates the run and its node rows, then hands it to a coordinator thread. */
    public EtlWorkflowRun start(EtlWorkflow workflow, String triggerType) {
        synchronized (active) {
            if (active.containsKey(workflow.getId())) {
                throw new IllegalStateException("error.etl.workflow.running");
            }
            List<EtlWorkflowNode> nodeList = nodes
                    .findByWorkflowIdOrderByIdAsc(workflow.getId());
            if (nodeList.isEmpty()) {
                throw new IllegalArgumentException("error.etl.workflow.nodes.required");
            }
            EtlWorkflowRun run = new EtlWorkflowRun();
            run.setWorkflowId(workflow.getId());
            run.setTriggerType(triggerType);
            run.setStatus(EtlWorkflowRunStatus.RUNNING);
            run.setStartedAt(Instant.now());
            EtlWorkflowRun saved = runs.save(run);
            for (EtlWorkflowNode node : nodeList) {
                EtlWorkflowNodeRun nodeRun = new EtlWorkflowNodeRun();
                nodeRun.setRunId(saved.getId());
                nodeRun.setNodeId(node.getId());
                nodeRun.setTaskId(node.getTaskId());
                nodeRun.setStatus(EtlWorkflowNodeStatus.WAITING);
                nodeRuns.save(nodeRun);
            }
            active.put(workflow.getId(), saved.getId());
            coordinators.execute(() -> coordinate(saved.getId()));
            return saved;
        }
    }

    /** Asks a run to stop: waiting nodes are skipped, running tasks get the task cancel. */
    public void cancel(Long runId) {
        cancelRequested.add(runId);
        for (EtlWorkflowNodeRun nodeRun : nodeRuns.findByRunIdOrderByIdAsc(runId)) {
            if (nodeRun.getStatus() == EtlWorkflowNodeStatus.RUNNING) {
                taskService.cancel(nodeRun.getTaskId());
            }
        }
    }

    /**
     * Runs left RUNNING by a restart never finish: their coordinator thread died with the old
     * process. Mark them the way the batch crash history does, so the monitor never shows a
     * permanently spinning badge.
     */
    @EventListener(ApplicationReadyEvent.class)
    public void recoverInterruptedRuns() {
        for (EtlWorkflowRun run : runs.findByStatus(EtlWorkflowRunStatus.RUNNING)) {
            for (EtlWorkflowNodeRun nodeRun : nodeRuns
                    .findByRunIdOrderByIdAsc(run.getId())) {
                if (nodeRun.getStatus() == EtlWorkflowNodeStatus.RUNNING) {
                    nodeRun.setStatus(EtlWorkflowNodeStatus.FAILED);
                    nodeRun.setErrorMessage(INTERRUPTED);
                    nodeRun.setFinishedAt(Instant.now());
                    nodeRuns.save(nodeRun);
                } else if (nodeRun.getStatus() == EtlWorkflowNodeStatus.WAITING) {
                    nodeRun.setStatus(EtlWorkflowNodeStatus.SKIPPED);
                    nodeRun.setErrorMessage(INTERRUPTED);
                    nodeRuns.save(nodeRun);
                }
            }
            run.setStatus(EtlWorkflowRunStatus.FAILED);
            run.setFinishedAt(Instant.now());
            runs.save(run);
            log.warn("Workflow run {} was interrupted by a restart; marked failed", run.getId());
        }
    }

    private void coordinate(Long runId) {
        boolean canceled = false;
        try {
            EtlWorkflowRun run = runs.findById(runId).orElse(null);
            if (run == null) {
                return;
            }
            List<EtlWorkflowNodeRun> state = nodeRuns.findByRunIdOrderByIdAsc(runId);
            Map<Long, EtlWorkflowNodeRun> byNode = new HashMap<>();
            state.forEach(nodeRun -> byNode.put(nodeRun.getNodeId(), nodeRun));
            Map<Long, List<Long>> deps = new HashMap<>();
            for (EtlWorkflowEdge edge : edges
                    .findByWorkflowIdOrderByIdAsc(run.getWorkflowId())) {
                deps.computeIfAbsent(edge.getToNodeId(), key -> new ArrayList<>())
                        .add(edge.getFromNodeId());
            }
            Map<Long, CompletableFuture<Void>> futures = new LinkedHashMap<>();
            while (true) {
                if (cancelRequested.remove(runId)) {
                    canceled = true;
                }
                if (canceled) {
                    for (EtlWorkflowNodeRun nodeRun : state) {
                        if (nodeRun.getStatus() == EtlWorkflowNodeStatus.WAITING) {
                            skip(nodeRun, CANCEL_REASON);
                        }
                    }
                }
                boolean submitted = false;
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
                        List<Long> predecessors = deps.get(nodeRun.getNodeId());
                        boolean ready = predecessors == null || predecessors.stream()
                                .allMatch(dep -> byNode.get(dep).getStatus()
                                        == EtlWorkflowNodeStatus.SUCCESS);
                        boolean blocked = predecessors != null && predecessors.stream()
                                .anyMatch(dep -> isTerminalFailure(
                                        byNode.get(dep).getStatus()));
                        if (ready) {
                            futures.put(nodeRun.getNodeId(),
                                    CompletableFuture.runAsync(
                                            () -> executeNode(nodeRun), nodeExecutor));
                            submitted = true;
                        } else if (blocked) {
                            skip(nodeRun, "error.etl.workflow.depFailed");
                        }
                    }
                }
                futures.values().removeIf(CompletableFuture::isDone);
                boolean anyWaiting = state.stream().anyMatch(nodeRun
                        -> nodeRun.getStatus() == EtlWorkflowNodeStatus.WAITING);
                if (!anyWaiting && futures.isEmpty()) {
                    break;
                }
                if (!futures.isEmpty()) {
                    CompletableFuture.anyOf(futures.values()
                            .toArray(CompletableFuture[]::new)).join();
                    continue;
                }
                if (submitted) {
                    // A direct executor (tests) completes nodes inline; loop again so their
                    // successors become ready without waiting on a future that is already done.
                    continue;
                }
                // Waiting nodes whose predecessors neither succeeded nor failed cannot
                // exist in a validated DAG; bail out instead of spinning.
                log.error("Workflow run {} stalled with waiting nodes; marking it failed",
                        runId);
                for (EtlWorkflowNodeRun nodeRun : state) {
                    if (nodeRun.getStatus() == EtlWorkflowNodeStatus.WAITING) {
                        skip(nodeRun, INTERRUPTED);
                    }
                }
                break;
            }
            for (CompletableFuture<Void> future : futures.values()) {
                future.join();
            }
            finish(runId, canceled);
        } catch (RuntimeException e) {
            log.error("Workflow run {} coordinator failed: {}", runId, e.toString());
            finish(runId, canceled);
        } finally {
            runs.findById(runId).ifPresent(run -> active.remove(run.getWorkflowId(), runId));
            cancelRequested.remove(runId);
        }
    }

    private static boolean isTerminalFailure(EtlWorkflowNodeStatus status) {
        return status == EtlWorkflowNodeStatus.FAILED
                || status == EtlWorkflowNodeStatus.SKIPPED;
    }

    private void executeNode(EtlWorkflowNodeRun nodeRun) {
        nodeRun.setStatus(EtlWorkflowNodeStatus.RUNNING);
        nodeRun.setStartedAt(Instant.now());
        nodeRuns.save(nodeRun);
        String error = null;
        boolean success = false;
        try {
            if (guard.isRunning(nodeRun.getTaskId())) {
                error = TASK_BUSY;
            } else {
                EtlRunResult result = taskService.execute(nodeRun.getTaskId(),
                        EtlRunTrigger.WORKFLOW);
                success = result.success();
                error = result.success() ? null
                        : (result.errorMessage() == null
                                ? "error.etl.workflow.nodeFailed" : result.errorMessage());
                etlRuns.findFirstByEtlTaskIdOrderByIdDesc(nodeRun.getTaskId())
                        .ifPresent(etlRun -> nodeRun.setEtlRunId(etlRun.getId()));
            }
        } catch (RuntimeException e) {
            error = e.getMessage() == null ? e.toString() : e.getMessage();
        }
        nodeRun.setStatus(success ? EtlWorkflowNodeStatus.SUCCESS
                : EtlWorkflowNodeStatus.FAILED);
        nodeRun.setErrorMessage(truncate(error));
        nodeRun.setFinishedAt(Instant.now());
        nodeRuns.save(nodeRun);
    }

    private void skip(EtlWorkflowNodeRun nodeRun, String reason) {
        nodeRun.setStatus(EtlWorkflowNodeStatus.SKIPPED);
        nodeRun.setErrorMessage(reason);
        nodeRun.setFinishedAt(Instant.now());
        nodeRuns.save(nodeRun);
    }

    private void finish(Long runId, boolean canceled) {
        EtlWorkflowRun run = runs.findById(runId).orElse(null);
        if (run == null || run.getStatus() != EtlWorkflowRunStatus.RUNNING) {
            return;
        }
        boolean anyFailed = false;
        for (EtlWorkflowNodeRun nodeRun : nodeRuns.findByRunIdOrderByIdAsc(runId)) {
            if (nodeRun.getStatus() == EtlWorkflowNodeStatus.FAILED) {
                anyFailed = true;
            }
        }
        run.setStatus(canceled ? EtlWorkflowRunStatus.CANCELED
                : anyFailed ? EtlWorkflowRunStatus.FAILED : EtlWorkflowRunStatus.SUCCESS);
        run.setFinishedAt(Instant.now());
        runs.save(run);
        if (openApiEvents != null) {
            openApiEvents.publishEvent(new com.qqmu.jync.service.openapi.OpenApiEvent(
                    com.qqmu.jync.service.openapi.OpenApiEvent.WORKFLOW_RUN_FINISHED,
                    "workflow", run.getWorkflowId(), runId,
                    run.getStatus() == EtlWorkflowRunStatus.SUCCESS,
                    java.util.Map.of("status", run.getStatus().name())));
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
            ids.add(nodeRun.getTaskId());
        }
        Map<Long, String> names = new HashMap<>();
        for (com.qqmu.jync.model.EtlTask task : tasks.findAllById(ids)) {
            names.put(task.getId(), task.getName());
        }
        return names;
    }

}
