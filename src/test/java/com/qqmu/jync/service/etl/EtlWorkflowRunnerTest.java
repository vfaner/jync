package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowEdge;
import com.qqmu.jync.model.EtlWorkflowNode;
import com.qqmu.jync.model.EtlWorkflowNodeKind;
import com.qqmu.jync.model.EtlWorkflowNodeRun;
import com.qqmu.jync.model.EtlWorkflowNodeStatus;
import com.qqmu.jync.model.EtlWorkflowRun;
import com.qqmu.jync.model.EtlWorkflowRunStatus;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.EtlWorkflowEdgeRepository;
import com.qqmu.jync.repository.EtlWorkflowNodeRepository;
import com.qqmu.jync.repository.EtlWorkflowNodeRunRepository;
import com.qqmu.jync.repository.EtlWorkflowRepository;
import com.qqmu.jync.repository.EtlWorkflowRunRepository;

/**
 * The DAG engine against a direct executor, so a run completes inside {@code start} and the
 * assertions see the final state without sleeping.
 */
class EtlWorkflowRunnerTest {

    private EtlWorkflowRepository workflows;
    private EtlWorkflowNodeRepository nodes;
    private EtlWorkflowEdgeRepository edges;
    private EtlWorkflowRunRepository runs;
    private EtlWorkflowNodeRunRepository nodeRuns;
    private EtlRunRepository etlRuns;
    private EtlTaskRepository tasks;
    private EtlTaskService taskService;
    private EtlExecutionGuard guard;
    private EtlWorkflowRunner runner;

    private final List<EtlWorkflowRun> runStore = new ArrayList<>();
    private final List<EtlWorkflowNodeRun> nodeRunStore = new ArrayList<>();
    private final List<Long> executionOrder = new ArrayList<>();

    @BeforeEach
    void setUp() {
        workflows = mock(EtlWorkflowRepository.class);
        nodes = mock(EtlWorkflowNodeRepository.class);
        edges = mock(EtlWorkflowEdgeRepository.class);
        runs = mock(EtlWorkflowRunRepository.class);
        nodeRuns = mock(EtlWorkflowNodeRunRepository.class);
        etlRuns = mock(EtlRunRepository.class);
        tasks = mock(EtlTaskRepository.class);
        taskService = mock(EtlTaskService.class);
        guard = mock(EtlExecutionGuard.class);
        when(guard.isRunning(anyLong())).thenReturn(false);
        // Every workflow run and node now takes the guard's DB-backed lease; the shared
        // guard mock grants it so the engine's own logic is what the tests exercise.
        when(guard.tryAcquire(anyLong())).thenReturn(true);
        when(guard.tryAcquireForRunningWorkflow(anyLong())).thenReturn(true);
        when(guard.tryAcquire(org.mockito.ArgumentMatchers.anyString())).thenReturn(true);
        when(etlRuns.findFirstByEtlTaskIdOrderByIdDesc(anyLong())).thenReturn(Optional.empty());
        when(runs.save(any())).thenAnswer(invocation -> {
            EtlWorkflowRun run = invocation.getArgument(0);
            if (run.getId() == null) {
                run.setId((long) runStore.size() + 1);
                runStore.add(run);
            }
            return run;
        });
        when(runs.findById(anyLong())).thenAnswer(invocation -> runStore.stream()
                .filter(run -> run.getId().equals(invocation.<Long>getArgument(0)))
                .findFirst());
        when(nodeRuns.save(any())).thenAnswer(invocation -> {
            EtlWorkflowNodeRun nodeRun = invocation.getArgument(0);
            if (nodeRun.getId() == null) {
                nodeRun.setId((long) nodeRunStore.size() + 1);
                nodeRunStore.add(nodeRun);
            }
            return nodeRun;
        });
        when(nodeRuns.findByRunIdOrderByIdAsc(anyLong()))
                .thenAnswer(invocation -> {
                    Long runId = invocation.getArgument(0);
                    ArrayList<EtlWorkflowNodeRun> rows = new ArrayList<>();
                    for (EtlWorkflowNodeRun nodeRun : nodeRunStore) {
                        if (runId.equals(nodeRun.getRunId())) {
                            rows.add(nodeRun);
                        }
                    }
                    return rows;
                });
        org.mockito.Mockito.lenient().when(workflows.findById(anyLong())).thenReturn(Optional.of(workflow()));
        // A direct executor for both pools makes a run complete inside start().
        runner = new EtlWorkflowRunner(workflows, nodes, edges, runs, nodeRuns, etlRuns,
                tasks, taskService, guard, Runnable::run, Runnable::run);
    }

    private static EtlWorkflowNode node(Long id, Long taskId) {
        EtlWorkflowNode node = new EtlWorkflowNode();
        node.setId(id);
        node.setWorkflowId(1L);
        node.setTaskId(taskId);
        return node;
    }

    private static EtlWorkflowEdge edge(Long from, Long to) {
        return edge(from, to, com.qqmu.jync.model.EtlWorkflowEdgeCondition.SUCCESS);
    }

    private static EtlWorkflowEdge edge(Long from, Long to,
                                        com.qqmu.jync.model.EtlWorkflowEdgeCondition condition) {
        EtlWorkflowEdge edge = new EtlWorkflowEdge();
        edge.setWorkflowId(1L);
        edge.setFromNodeId(from);
        edge.setToNodeId(to);
        edge.setCondition(condition);
        return edge;
    }

    private void graph(List<EtlWorkflowNode> nodeList, List<EtlWorkflowEdge> edgeList) {
        when(nodes.findByWorkflowIdOrderByIdAsc(1L)).thenReturn(nodeList);
        when(edges.findByWorkflowIdOrderByIdAsc(1L)).thenReturn(edgeList);
    }

    private static EtlWorkflow workflow() {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(1L);
        workflow.setName("wf");
        return workflow;
    }

    @Test
    void aDiamondRunsRootFirstAndJoinLast() {
        graph(List.of(node(1L, 10L), node(2L, 20L), node(3L, 30L), node(4L, 40L)),
                List.of(edge(1L, 2L), edge(1L, 3L), edge(2L, 4L), edge(3L, 4L)));
        when(taskService.execute(anyLong(), any())).thenAnswer(invocation -> {
            executionOrder.add(invocation.getArgument(0));
            return EtlRunResult.success(1, 1);
        });

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(executionOrder).startsWith(10L);
        assertThat(executionOrder).endsWith(40L);
        assertThat(executionOrder).containsExactlyInAnyOrder(10L, 20L, 30L, 40L);
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        assertThat(nodeRunStore).allSatisfy(nodeRun ->
                assertThat(nodeRun.getStatus()).isEqualTo(EtlWorkflowNodeStatus.SUCCESS));
    }

    @Test
    void aTaskOwnedBySomeoneElseIsRefusedBeforeExecution() {
        graph(List.of(node(1L, 10L)), List.of());
        EtlWorkflow owned = workflow();
        owned.setOwnerUsername("alice");
        when(workflows.findById(1L)).thenReturn(Optional.of(owned));
        com.qqmu.jync.model.AppUser alice = new com.qqmu.jync.model.AppUser();
        alice.setUsername("alice");
        alice.setRole(com.qqmu.jync.model.UserRole.OPS);
        com.qqmu.jync.repository.AppUserRepository users =
                mock(com.qqmu.jync.repository.AppUserRepository.class);
        when(users.findByUsername("alice")).thenReturn(Optional.of(alice));
        org.springframework.test.util.ReflectionTestUtils.setField(runner, "users", users);
        com.qqmu.jync.model.EtlTask task = new com.qqmu.jync.model.EtlTask();
        task.setId(10L);
        task.setOwnerUsername("bob");
        when(tasks.findById(10L)).thenReturn(Optional.of(task));

        EtlWorkflowRun run = runner.start(owned, "MANUAL");

        verify(taskService, org.mockito.Mockito.never()).execute(anyLong(), any());
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.FAILED);
        assertThat(nodeRunStore).anySatisfy(nodeRun -> {
            assertThat(nodeRun.getStatus()).isEqualTo(EtlWorkflowNodeStatus.FAILED);
            assertThat(nodeRun.getErrorMessage()).isEqualTo("error.etl.workflow.taskForbidden");
        });
    }

    /**
     * Node rows are stored in id order, which is not necessarily topological order. A
     * descendant with a lower id must still be BLOCKED (not "stalled") when its predecessor
     * becomes blocked later in the same coordinator pass.
     */
    @Test
    void aBlockedPredecessorPropagatesToEarlierIdsInsteadOfReportingStalled() {
        EtlWorkflowNode condition = builtin(3L, EtlWorkflowNodeKind.CONDITION,
                "nodesSucceeded > 5");
        graph(List.of(node(1L, 10L), node(2L, 20L), condition),
                List.of(edge(3L, 2L), edge(2L, 1L)));

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(statusOf(3L)).isEqualTo(EtlWorkflowNodeStatus.CONDITION_FALSE);
        assertThat(statusOf(2L)).isEqualTo(EtlWorkflowNodeStatus.BLOCKED);
        assertThat(statusOf(1L)).isEqualTo(EtlWorkflowNodeStatus.BLOCKED);
        assertThat(nodeRunStore).noneMatch(nr ->
                "error.etl.workflow.stalled".equals(nr.getErrorMessage()));
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
    }

    @Test
    void aFailedNodeSkipsItsDescendantsButNotUnrelatedBranches() {
        graph(List.of(node(1L, 10L), node(2L, 20L), node(3L, 30L), node(4L, 40L)),
                List.of(edge(1L, 2L), edge(2L, 4L), edge(1L, 3L)));
        when(taskService.execute(anyLong(), any())).thenAnswer(invocation -> {
            Long taskId = invocation.getArgument(0);
            executionOrder.add(taskId);
            return taskId == 20L
                    ? EtlRunResult.failure(0, 0, EtlRunResult.Side.TARGET, "boom")
                    : EtlRunResult.success(1, 1);
        });

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.FAILED);
        assertThat(executionOrder).containsExactlyInAnyOrder(10L, 20L, 30L);
        EtlWorkflowNodeRun join = nodeRunStore.stream()
                .filter(nodeRun -> nodeRun.getNodeId().equals(4L)).findFirst().orElseThrow();
        assertThat(join.getStatus()).isEqualTo(EtlWorkflowNodeStatus.BLOCKED);
        assertThat(join.getErrorMessage()).isEqualTo("error.etl.workflow.conditionUnmet");
        EtlWorkflowNodeRun failed = nodeRunStore.stream()
                .filter(nodeRun -> nodeRun.getNodeId().equals(2L)).findFirst().orElseThrow();
        assertThat(failed.getStatus()).isEqualTo(EtlWorkflowNodeStatus.FAILED);
        assertThat(failed.getErrorMessage()).isEqualTo("boom");
    }

    @Test
    void aNodeRetriesUntilAnAttemptSucceeds() {
        EtlWorkflowNode retrying = node(1L, 10L);
        retrying.setRetryCount(2);
        graph(List.of(retrying), List.of());
        AtomicInteger attempts = new AtomicInteger();
        when(taskService.execute(anyLong(), any())).thenAnswer(invocation -> {
            executionOrder.add(invocation.getArgument(0));
            return attempts.incrementAndGet() < 3
                    ? EtlRunResult.failure(0, 0, EtlRunResult.Side.TARGET, "boom")
                    : EtlRunResult.success(1, 1);
        });

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(executionOrder).containsExactly(10L, 10L, 10L);
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        // Every attempt (including the terminal one) must hand the task lease back.
        verify(guard, org.mockito.Mockito.atLeastOnce()).release(10L);
    }

    @Test
    void aNodeStopsAfterItsRetryBudgetIsExhausted() {
        EtlWorkflowNode retrying = node(1L, 10L);
        retrying.setRetryCount(1);
        graph(List.of(retrying), List.of());
        when(taskService.execute(anyLong(), any())).thenAnswer(invocation -> {
            executionOrder.add(invocation.getArgument(0));
            return EtlRunResult.failure(0, 0, EtlRunResult.Side.TARGET, "boom");
        });

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(executionOrder).containsExactly(10L, 10L);
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.FAILED);
        assertThat(nodeRunStore).singleElement().satisfies(nodeRun -> {
            assertThat(nodeRun.getStatus()).isEqualTo(EtlWorkflowNodeStatus.FAILED);
            assertThat(nodeRun.getErrorMessage()).isEqualTo("boom");
        });
    }

    @Test
    void aFailureBranchRunsWhenItsSourceFails() {
        graph(List.of(node(1L, 10L), node(2L, 20L), node(3L, 30L)),
                List.of(edge(1L, 2L), edge(1L, 3L,
                        com.qqmu.jync.model.EtlWorkflowEdgeCondition.FAILURE)));
        when(taskService.execute(anyLong(), any())).thenAnswer(invocation -> {
            Long taskId = invocation.getArgument(0);
            executionOrder.add(taskId);
            return taskId == 10L
                    ? EtlRunResult.failure(0, 0, EtlRunResult.Side.SOURCE, "boom")
                    : EtlRunResult.success(1, 1);
        });

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(executionOrder).containsExactlyInAnyOrder(10L, 30L);
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.FAILED);
        assertThat(nodeRunStore.stream()
                .filter(nodeRun -> nodeRun.getNodeId().equals(2L)).findFirst().orElseThrow()
                .getStatus()).isEqualTo(EtlWorkflowNodeStatus.BLOCKED);
        assertThat(nodeRunStore.stream()
                .filter(nodeRun -> nodeRun.getNodeId().equals(3L)).findFirst().orElseThrow()
                .getStatus()).isEqualTo(EtlWorkflowNodeStatus.SUCCESS);
    }

    @Test
    void aFailureBranchIsBlockedWhenItsSourceSucceeds() {
        graph(List.of(node(1L, 10L), node(2L, 20L)),
                List.of(edge(1L, 2L,
                        com.qqmu.jync.model.EtlWorkflowEdgeCondition.FAILURE)));
        when(taskService.execute(anyLong(), any())).thenAnswer(invocation -> {
            executionOrder.add(invocation.getArgument(0));
            return EtlRunResult.success(1, 1);
        });

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(executionOrder).containsExactly(10L);
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        assertThat(nodeRunStore.stream()
                .filter(nodeRun -> nodeRun.getNodeId().equals(2L)).findFirst().orElseThrow()
                .getStatus()).isEqualTo(EtlWorkflowNodeStatus.BLOCKED);
    }

    @Test
    void anAlwaysEdgeRunsAfterSuccessToo() {
        graph(List.of(node(1L, 10L), node(2L, 20L)),
                List.of(edge(1L, 2L,
                        com.qqmu.jync.model.EtlWorkflowEdgeCondition.ALWAYS)));
        when(taskService.execute(anyLong(), any())).thenAnswer(invocation -> {
            executionOrder.add(invocation.getArgument(0));
            return EtlRunResult.success(1, 1);
        });

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(executionOrder).containsExactlyInAnyOrder(10L, 20L);
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
    }

    /**
     * A TASK node is marked RUNNING before it acquires the task lease. A cancel that lands
     * while the node waits behind another owner (TASK_BUSY) must NOT reach
     * {@code taskService.cancel}: the task id belongs to whoever holds the lease — a manual
     * run, a batch, or a second DAG — and cancelling it would stop that unrelated execution.
     */
    @Test
    void aCancelWhileWaitingBehindAnotherOwnerDoesNotCancelThatOwnersTask() {
        EtlWorkflowNode retrying = node(1L, 10L);
        retrying.setRetryCount(1);
        graph(List.of(retrying), List.of());
        when(guard.tryAcquireForRunningWorkflow(10L)).thenAnswer(invocation -> {
            // First attempt: the lease is refused AND a cancel lands in the same instant.
            runner.cancel(1L);
            return false;
        });

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        verify(taskService, org.mockito.Mockito.never()).cancel(10L);
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.CANCELED);
        assertThat(nodeRunStore.get(0).getStatus())
                .isEqualTo(EtlWorkflowNodeStatus.SKIPPED);
    }

    @Test
    void cancelSkipsWhatHasNotStarted() {
        graph(List.of(node(1L, 10L), node(2L, 20L)), List.of(edge(1L, 2L)));
        when(taskService.execute(anyLong(), any())).thenAnswer(invocation -> {
            executionOrder.add(invocation.getArgument(0));
            runner.cancel(1L);
            return EtlRunResult.success(1, 1);
        });

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(executionOrder).containsExactly(10L);
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.CANCELED);
        assertThat(nodeRunStore.stream()
                .filter(nodeRun -> nodeRun.getNodeId().equals(2L)).findFirst().orElseThrow()
                .getStatus()).isEqualTo(EtlWorkflowNodeStatus.SKIPPED);
    }

    @Test
    void aCancelRecordedByAnotherNodeSkipsWaitingBranches() {
        graph(List.of(node(1L, 10L), node(2L, 20L)), List.of(edge(1L, 2L)));
        AtomicBoolean sharedCancel = new AtomicBoolean();
        when(runs.existsByIdAndCancelRequestedAtIsNotNull(1L))
                .thenAnswer(invocation -> sharedCancel.get());
        when(taskService.execute(anyLong(), any())).thenAnswer(invocation -> {
            executionOrder.add(invocation.getArgument(0));
            // The page was served by a node that does not own this coordinator.
            sharedCancel.set(true);
            return EtlRunResult.success(1, 1);
        });
        // A real node pool, not the inline executor: the coordinator must observe the
        // shared flag between two waiting rounds, exactly as it does while parked on a
        // long-running node in production.
        ExecutorService nodesPool = Executors.newSingleThreadExecutor();
        try {
            EtlWorkflowRun run = runnerWith(nodesPool).start(workflow(), "MANUAL");

            assertThat(executionOrder).containsExactly(10L);
            assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.CANCELED);
            assertThat(nodeRunStore.stream()
                    .filter(nodeRun -> nodeRun.getNodeId().equals(2L)).findFirst().orElseThrow()
                    .getStatus()).isEqualTo(EtlWorkflowNodeStatus.SKIPPED);
        } finally {
            nodesPool.shutdownNow();
        }
    }

    @Test
    void aTaskCanceledOutsideTheWorkflowFailsTheNodeInsteadOfSkippingIt() {
        graph(List.of(node(1L, 10L)), List.of());
        when(taskService.execute(anyLong(), any()))
                .thenReturn(EtlRunResult.canceled(0, 0, "error.etl.timeout"));

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.FAILED);
        assertThat(nodeRunStore.get(0).getStatus()).isEqualTo(EtlWorkflowNodeStatus.FAILED);
    }

    @Test
    void anOperatorCanceledTaskIsNotRetriedByTheWorkflow() {
        EtlWorkflowNode retrying = node(1L, 10L);
        retrying.setRetryCount(2);
        graph(List.of(retrying), List.of());
        when(guard.tryAcquireForRunningWorkflow(10L)).thenReturn(true);
        when(taskService.execute(anyLong(), any()))
                .thenReturn(EtlRunResult.canceled(0, 0, "error.etl.cancelled"));

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        verify(taskService, org.mockito.Mockito.times(1)).execute(anyLong(), any());
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.FAILED);
        assertThat(nodeRunStore.get(0).getStatus()).isEqualTo(EtlWorkflowNodeStatus.FAILED);
    }

    @Test
    void anEdgeReferencingAMissingNodeFailsTheRunInsteadOfCrashing() {
        graph(List.of(node(1L, 10L)), List.of(edge(1L, 99L)));
        when(taskService.execute(anyLong(), any())).thenAnswer(invocation -> {
            executionOrder.add(invocation.getArgument(0));
            return EtlRunResult.success(1, 1);
        });

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.FAILED);
        assertThat(executionOrder).isEmpty();
    }

    @Test
    void aLostWorkflowLeaseStopsTheCoordinator() {
        graph(List.of(node(1L, 10L), node(2L, 20L)), List.of(edge(1L, 2L)));
        AtomicBoolean lost = new AtomicBoolean();
        when(guard.isLeaseLost("workflow:1")).thenAnswer(invocation -> lost.get());
        when(taskService.execute(anyLong(), any())).thenAnswer(invocation -> {
            executionOrder.add(invocation.getArgument(0));
            // Another node took the lease while this node was executing.
            lost.set(true);
            return EtlRunResult.success(1, 1);
        });
        ExecutorService nodesPool = Executors.newSingleThreadExecutor();
        try {
            EtlWorkflowRun run = runnerWith(nodesPool).start(workflow(), "MANUAL");

            assertThat(executionOrder).containsExactly(10L);
            assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.FAILED);
            assertThat(nodeRunStore.stream()
                    .filter(nodeRun -> nodeRun.getNodeId().equals(2L)).findFirst().orElseThrow()
                    .getStatus()).isEqualTo(EtlWorkflowNodeStatus.SKIPPED);
            assertThat(nodeRunStore.stream()
                    .filter(nodeRun -> nodeRun.getNodeId().equals(2L)).findFirst().orElseThrow()
                    .getErrorMessage()).isEqualTo("error.etl.workflow.leaseLost");
        } finally {
            nodesPool.shutdownNow();
        }
    }

    /**
     * A lease lost while a SCRIPT node is still opening its connection must keep retrying
     * the cancel while waiting for the node; otherwise that SQL runs to completion beside
     * the new lease owner.
     */
    @Test
    void aLostLeaseRetriesNodeCancellationUntilItIsDelivered() throws Exception {
        EtlWorkflowNode script = builtin(1L, EtlWorkflowNodeKind.SCRIPT, null);
        script.setScriptConnectionId(5L);
        script.setScriptSql("UPDATE t SET flag = 1");
        graph(List.of(script), List.of());
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        java.util.concurrent.CountDownLatch entered =
                new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch release =
                new java.util.concurrent.CountDownLatch(1);
        doAnswer(invocation -> {
            entered.countDown();
            release.await(10, java.util.concurrent.TimeUnit.SECONDS);
            return new EtlWorkflowNodeActions.ScriptResult(0, 1);
        }).when(actions).runScript(org.mockito.ArgumentMatchers.eq(script),
                org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.any());
        java.util.concurrent.atomic.AtomicInteger deliveries =
                new java.util.concurrent.atomic.AtomicInteger();
        when(actions.cancelScript(org.mockito.ArgumentMatchers.anyLong()))
                .thenAnswer(invocation -> deliveries.incrementAndGet() > 1);
        AtomicBoolean lost = new AtomicBoolean();
        when(guard.isLeaseLost("workflow:1")).thenAnswer(invocation -> lost.get());

        ExecutorService nodesPool = Executors.newSingleThreadExecutor();
        ExecutorService startThread = Executors.newSingleThreadExecutor();
        try {
            EtlWorkflowRunner async = runnerWith(nodesPool);
            org.springframework.test.util.ReflectionTestUtils.setField(
                    async, "nodeActions", actions);
            java.util.concurrent.Future<EtlWorkflowRun> started = startThread.submit(
                    () -> async.start(workflow(), "MANUAL"));

            assertThat(entered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            lost.set(true);

            verify(actions, org.mockito.Mockito.timeout(5_000).atLeast(2))
                    .cancelScript(org.mockito.ArgumentMatchers.anyLong());

            release.countDown();
            assertThat(started.get(10, java.util.concurrent.TimeUnit.SECONDS).getStatus())
                    .isEqualTo(EtlWorkflowRunStatus.FAILED);
        } finally {
            release.countDown();
            startThread.shutdownNow();
            nodesPool.shutdownNow();
        }
    }

    @Test
    void recoveryRetriesAfterACrashedPredecessorsLeaseExpires() {
        EtlWorkflowRun orphan = runningRun(1L, 1L);
        runStore.add(orphan);
        when(runs.findByStatus(EtlWorkflowRunStatus.RUNNING)).thenReturn(List.of(orphan));
        // The restart happened inside the 60 s TTL: the predecessor's row still exists and
        // belongs to a process id this JVM cannot claim.
        when(guard.tryAcquire("workflow:1")).thenReturn(false);

        runner.recoverInterruptedRuns();
        assertThat(orphan.getStatus()).isEqualTo(EtlWorkflowRunStatus.RUNNING);

        // The next periodic sweep sees the expired row and closes the run.
        when(guard.tryAcquire("workflow:1")).thenReturn(true);
        runner.recoverInterruptedRuns();
        assertThat(orphan.getStatus()).isEqualTo(EtlWorkflowRunStatus.FAILED);
    }

    @Test
    void recoveryClosesOlderRunsEvenWhileANewerRunHoldsTheLease() {
        EtlWorkflowRun abandoned = runningRun(1L, 1L);
        EtlWorkflowRun current = runningRun(2L, 1L);
        runStore.add(abandoned);
        runStore.add(current);
        when(runs.findByStatus(EtlWorkflowRunStatus.RUNNING))
                .thenReturn(List.of(abandoned, current));
        when(guard.tryAcquire("workflow:1")).thenReturn(false);

        runner.recoverInterruptedRuns();

        assertThat(abandoned.getStatus()).isEqualTo(EtlWorkflowRunStatus.FAILED);
        assertThat(current.getStatus()).isEqualTo(EtlWorkflowRunStatus.RUNNING);
    }

    @Test
    void aFailedNodeRowWriteReleasesTheWorkflowLease() {
        graph(List.of(node(1L, 10L)), List.of());
        doThrow(new RuntimeException("metadata down")).when(nodeRuns).save(any());

        assertThatThrownBy(() -> runner.start(workflow(), "MANUAL"))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("metadata down");
        verify(guard).release("workflow:1");
        assertThat(runner.isRunning(1L)).isFalse();
    }

    @Test
    void aFalseConditionTakesTheFailureBranchAndLeavesTheRunSuccessful() {
        EtlWorkflowNode condition = builtin(2L, EtlWorkflowNodeKind.CONDITION,
                "nodesSucceeded > 5");
        graph(List.of(node(1L, 10L), condition, node(3L, 30L), node(4L, 40L)),
                List.of(edge(1L, 2L),
                        edge(2L, 3L, com.qqmu.jync.model.EtlWorkflowEdgeCondition.SUCCESS),
                        edge(2L, 4L, com.qqmu.jync.model.EtlWorkflowEdgeCondition.FAILURE)));
        when(taskService.execute(anyLong(), any())).thenReturn(EtlRunResult.success(1, 1));

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(statusOf(1L)).isEqualTo(EtlWorkflowNodeStatus.SUCCESS);
        assertThat(statusOf(2L)).isEqualTo(EtlWorkflowNodeStatus.CONDITION_FALSE);
        assertThat(statusOf(3L)).isEqualTo(EtlWorkflowNodeStatus.BLOCKED);
        assertThat(statusOf(4L)).isEqualTo(EtlWorkflowNodeStatus.SUCCESS);
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
    }

    @Test
    void aTrueConditionRunsTheSuccessBranchAndBlocksTheFailureBranch() {
        EtlWorkflowNode condition = builtin(2L, EtlWorkflowNodeKind.CONDITION,
                "nodesSucceeded > 0");
        graph(List.of(node(1L, 10L), condition, node(3L, 30L), node(4L, 40L)),
                List.of(edge(1L, 2L),
                        edge(2L, 3L, com.qqmu.jync.model.EtlWorkflowEdgeCondition.SUCCESS),
                        edge(2L, 4L, com.qqmu.jync.model.EtlWorkflowEdgeCondition.FAILURE)));
        when(taskService.execute(anyLong(), any())).thenReturn(EtlRunResult.success(1, 1));

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(statusOf(2L)).isEqualTo(EtlWorkflowNodeStatus.SUCCESS);
        assertThat(statusOf(3L)).isEqualTo(EtlWorkflowNodeStatus.SUCCESS);
        assertThat(statusOf(4L)).isEqualTo(EtlWorkflowNodeStatus.BLOCKED);
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
    }

    /**
     * The documented metric semantics, pinned: skipped/condition-false predecessors count
     * in nodesTotal only (succeeded + failed may stay below total), parallel predecessors'
     * durations sum, and rows come from each predecessor's ETL run.
     */
    @Test
    void theConditionMetricsCountSkippedPredecessorsInTotalOnlyAndSumDurations() {
        EtlWorkflowNodeRun current = new EtlWorkflowNodeRun();
        current.setNodeId(5L);
        EtlWorkflowNodeRun ok = nodeRun(1L, EtlWorkflowNodeStatus.SUCCESS, 100, 91L);
        EtlWorkflowNodeRun skipped = nodeRun(2L, EtlWorkflowNodeStatus.SKIPPED, 50, null);
        EtlRun etl = new EtlRun();
        etl.setId(91L);
        etl.setRowsRead(7L);
        etl.setAffectedRows(3);
        when(etlRuns.findAllById(any())).thenReturn(List.of(etl));

        Map<String, Long> metrics = runner.predecessorMetrics(current,
                Map.of(1L, ok, 2L, skipped), Map.of(5L, List.of(1L, 2L)));

        assertThat(metrics).containsEntry("nodestotal", 2L)
                .containsEntry("nodessucceeded", 1L)
                .containsEntry("nodesfailed", 0L)
                .containsEntry("durationms", 150L)
                .containsEntry("rowsread", 7L)
                .containsEntry("rowswritten", 3L);

        EtlWorkflowNodeRun failedHttp = nodeRun(3L, EtlWorkflowNodeStatus.FAILED, 20, null);
        failedHttp.setErrorMessage("error.etl.workflow.http.failed:HTTP 503");
        Map<String, Long> httpMetrics = runner.predecessorMetrics(current,
                Map.of(3L, failedHttp), Map.of(5L, List.of(3L)));
        assertThat(httpMetrics).containsEntry("httpstatus", 503L);
    }

    private static EtlWorkflowNodeRun nodeRun(long id, EtlWorkflowNodeStatus status,
                                              long millis, Long etlRunId) {
        EtlWorkflowNodeRun run = new EtlWorkflowNodeRun();
        run.setId(id);
        run.setStatus(status);
        Instant start = Instant.parse("2026-01-01T00:00:00Z");
        run.setStartedAt(start);
        run.setFinishedAt(start.plusMillis(millis));
        run.setEtlRunId(etlRunId);
        return run;
    }

    @Test
    void aScriptNodeDelegatesToTheActionService() throws Exception {
        EtlWorkflowNode script = builtin(1L, EtlWorkflowNodeKind.SCRIPT, null);
        script.setScriptConnectionId(5L);
        script.setScriptSql("UPDATE t SET flag = 1");
        graph(List.of(script), List.of());
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        when(actions.runScript(org.mockito.ArgumentMatchers.eq(script),
                org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.any()))
                .thenReturn(new EtlWorkflowNodeActions.ScriptResult(7, 12));
        org.springframework.test.util.ReflectionTestUtils.setField(
                runner, "nodeActions", actions);

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        verify(actions).runScript(org.mockito.ArgumentMatchers.eq(script),
                org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.any());
        // The monitor shows the outcome: an i18n key with the update count and elapsed ms.
        assertThat(nodeRunStore.get(0).getDetail()).isEqualTo("wf.node.script.result:7,12");
        assertThat(statusOf(1L)).isEqualTo(EtlWorkflowNodeStatus.SUCCESS);
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        // The built-in node never tries to take the task lease.
        verify(guard, org.mockito.Mockito.never()).tryAcquireForRunningWorkflow(0L);
    }

    @Test
    void aScriptSuccessAfterRetryDoesNotKeepTheFailureText() throws Exception {
        EtlWorkflowNode script = builtin(1L, EtlWorkflowNodeKind.SCRIPT, null);
        script.setScriptConnectionId(5L);
        script.setScriptSql("UPDATE t SET flag = 1");
        script.setRetryCount(2);
        graph(List.of(script), List.of());
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        when(actions.runScript(org.mockito.ArgumentMatchers.eq(script),
                org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.any()))
                .thenThrow(new java.sql.SQLException("connection refused"))
                .thenReturn(new EtlWorkflowNodeActions.ScriptResult(3, 9));
        org.springframework.test.util.ReflectionTestUtils.setField(
                runner, "nodeActions", actions);

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        // The retried success must not carry attempt 1's error text into the SUCCESS row:
        // the monitor renders errorMessage ahead of the detail.
        EtlWorkflowNodeRun nodeRun = nodeRunStore.stream()
                .filter(candidate -> candidate.getNodeId().equals(1L))
                .findFirst().orElseThrow();
        assertThat(nodeRun.getStatus()).isEqualTo(EtlWorkflowNodeStatus.SUCCESS);
        assertThat(nodeRun.getErrorMessage()).isNull();
        assertThat(nodeRun.getDetail()).isEqualTo("wf.node.script.result:3,9");
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
    }

    @Test
    void aFailingScriptMarksTheNodeAndTheRunFailed() throws Exception {
        EtlWorkflowNode script = builtin(1L, EtlWorkflowNodeKind.SCRIPT, null);
        script.setScriptConnectionId(5L);
        script.setScriptSql("UPDATE t SET flag = 1");
        graph(List.of(script), List.of());
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        doThrow(new java.sql.SQLException("boom")).when(actions).runScript(
                org.mockito.ArgumentMatchers.eq(script), org.mockito.ArgumentMatchers.anyLong(),
                org.mockito.ArgumentMatchers.any());
        org.springframework.test.util.ReflectionTestUtils.setField(
                runner, "nodeActions", actions);

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(statusOf(1L)).isEqualTo(EtlWorkflowNodeStatus.FAILED);
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.FAILED);
    }

    private EtlWorkflowNodeStatus statusOf(Long nodeId) {
        return nodeRunStore.stream()
                .filter(nodeRun -> nodeId.equals(nodeRun.getNodeId()))
                .map(EtlWorkflowNodeRun::getStatus)
                .findFirst().orElse(null);
    }

    private static EtlWorkflowNode builtin(Long id, EtlWorkflowNodeKind kind,
                                           String conditionExpr) {
        EtlWorkflowNode node = new EtlWorkflowNode();
        node.setId(id);
        node.setWorkflowId(1L);
        node.setKind(kind);
        node.setTaskId(EtlWorkflowNode.NO_TASK);
        node.setConditionExpr(conditionExpr);
        return node;
    }

    @Test
    void aSharedCancelMarkerCancelsARunningScriptWithoutWaitingForItToFinish() throws Exception {
        EtlWorkflowNode script = builtin(1L, EtlWorkflowNodeKind.SCRIPT, null);
        script.setScriptConnectionId(5L);
        script.setScriptSql("UPDATE t SET flag = 1");
        graph(List.of(script), List.of());
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        java.util.concurrent.CountDownLatch entered =
                new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch release =
                new java.util.concurrent.CountDownLatch(1);
        doAnswer(invocation -> {
            entered.countDown();
            release.await(10, java.util.concurrent.TimeUnit.SECONDS);
            return new EtlWorkflowNodeActions.ScriptResult(0, 1);
        }).when(actions).runScript(org.mockito.ArgumentMatchers.eq(script),
                org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.any());
        java.util.concurrent.atomic.AtomicBoolean marker =
                new java.util.concurrent.atomic.AtomicBoolean(false);
        when(runs.existsByIdAndCancelRequestedAtIsNotNull(anyLong()))
                .thenAnswer(invocation -> marker.get());

        java.util.concurrent.ExecutorService nodesPool =
                Executors.newSingleThreadExecutor();
        java.util.concurrent.ExecutorService startThread =
                Executors.newSingleThreadExecutor();
        try {
            EtlWorkflowRunner async = runnerWith(nodesPool);
            org.springframework.test.util.ReflectionTestUtils.setField(
                    async, "nodeActions", actions);
            java.util.concurrent.Future<?> started = startThread.submit(
                    () -> async.start(workflow(), "MANUAL"));

            assertThat(entered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            // The click landed on another instance: only the shared marker is visible here.
            marker.set(true);

            verify(actions, org.mockito.Mockito.timeout(4_000))
                    .cancelScript(org.mockito.ArgumentMatchers.anyLong());
            release.countDown();
            started.get(10, java.util.concurrent.TimeUnit.SECONDS);
        } finally {
            release.countDown();
            startThread.shutdownNow();
            nodesPool.shutdownNow();
        }
    }

    /**
     * A cancel that lands while the SCRIPT node is still opening its connection finds no
     * statement to cancel. The coordinator must retry on its next round — recording the
     * cancel as issued on the first miss would let the SQL run to completion while the run
     * already reads CANCELED.
     */
    @Test
    void aCancelThatCannotBeDeliveredYetIsRetriedInsteadOfBeingLost() throws Exception {
        EtlWorkflowNode script = builtin(1L, EtlWorkflowNodeKind.SCRIPT, null);
        script.setScriptConnectionId(5L);
        script.setScriptSql("UPDATE t SET flag = 1");
        graph(List.of(script), List.of());
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        java.util.concurrent.CountDownLatch entered =
                new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch release =
                new java.util.concurrent.CountDownLatch(1);
        doAnswer(invocation -> {
            entered.countDown();
            release.await(10, java.util.concurrent.TimeUnit.SECONDS);
            return new EtlWorkflowNodeActions.ScriptResult(0, 1);
        }).when(actions).runScript(org.mockito.ArgumentMatchers.eq(script),
                org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.any());
        java.util.concurrent.atomic.AtomicBoolean marker =
                new java.util.concurrent.atomic.AtomicBoolean(false);
        when(runs.existsByIdAndCancelRequestedAtIsNotNull(anyLong()))
                .thenAnswer(invocation -> marker.get());
        // First delivery attempt finds no statement; the second one lands.
        java.util.concurrent.atomic.AtomicInteger deliveries =
                new java.util.concurrent.atomic.AtomicInteger();
        when(actions.cancelScript(org.mockito.ArgumentMatchers.anyLong()))
                .thenAnswer(invocation -> deliveries.incrementAndGet() > 1);

        java.util.concurrent.ExecutorService nodesPool =
                Executors.newSingleThreadExecutor();
        java.util.concurrent.ExecutorService startThread =
                Executors.newSingleThreadExecutor();
        try {
            EtlWorkflowRunner async = runnerWith(nodesPool);
            org.springframework.test.util.ReflectionTestUtils.setField(
                    async, "nodeActions", actions);
            java.util.concurrent.Future<EtlWorkflowRun> started = startThread.submit(
                    () -> async.start(workflow(), "MANUAL"));

            assertThat(entered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            marker.set(true);

            // The first attempt failed to deliver; only the retry after the coordinator's
            // bounded wait may record the cancel.
            verify(actions, org.mockito.Mockito.timeout(6_000).atLeast(2))
                    .cancelScript(org.mockito.ArgumentMatchers.anyLong());

            release.countDown();
            assertThat(started.get(10, java.util.concurrent.TimeUnit.SECONDS).getStatus())
                    .isEqualTo(EtlWorkflowRunStatus.CANCELED);
        } finally {
            release.countDown();
            startThread.shutdownNow();
            nodesPool.shutdownNow();
        }
    }

    @Test
    void resumeReusesSucceededNodesAndRerunsTheFailedBranch() {
        graph(List.of(node(1L, 10L), node(2L, 20L)), List.of(edge(1L, 2L)));
        // A finished FAILED run: node 1 (task 10) succeeded, node 2 (task 20) failed.
        EtlWorkflowRun previous = new EtlWorkflowRun();
        previous.setId(77L);
        previous.setWorkflowId(1L);
        previous.setStatus(EtlWorkflowRunStatus.FAILED);
        runStore.add(previous);
        EtlWorkflowNodeRun succeeded = new EtlWorkflowNodeRun();
        succeeded.setId(501L);
        succeeded.setRunId(77L);
        succeeded.setNodeId(1L);
        succeeded.setTaskId(10L);
        succeeded.setStatus(EtlWorkflowNodeStatus.SUCCESS);
        succeeded.setEtlRunId(9L);
        nodeRunStore.add(succeeded);
        EtlWorkflowNodeRun failed = new EtlWorkflowNodeRun();
        failed.setId(502L);
        failed.setRunId(77L);
        failed.setNodeId(2L);
        failed.setTaskId(20L);
        failed.setStatus(EtlWorkflowNodeStatus.FAILED);
        nodeRunStore.add(failed);
        when(taskService.execute(org.mockito.ArgumentMatchers.eq(20L), any()))
                .thenReturn(EtlRunResult.success(1, 1));

        EtlWorkflowRun resumed = runner.resume(workflow(), 77L);

        // The succeeded task never re-runs; only the failed branch does, and the reused row
        // keeps its task-run link plus the reuse marker for the monitor.
        verify(taskService, org.mockito.Mockito.never())
                .execute(org.mockito.ArgumentMatchers.eq(10L), any());
        verify(taskService).execute(org.mockito.ArgumentMatchers.eq(20L), any());
        assertThat(resumed.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        EtlWorkflowNodeRun reused = nodeRunStore.stream()
                .filter(row -> resumed.getId().equals(row.getRunId())
                        && row.getNodeId().equals(1L))
                .findFirst().orElseThrow();
        assertThat(reused.getStatus()).isEqualTo(EtlWorkflowNodeStatus.SUCCESS);
        assertThat(reused.getEtlRunId()).isEqualTo(9L);
        assertThat(reused.getDetail()).isEqualTo("wf.node.reused:77");
    }

    @Test
    void resumeRefusesRunsThatDidNotFailOrGetCanceled() {
        EtlWorkflowRun previous = new EtlWorkflowRun();
        previous.setId(78L);
        previous.setWorkflowId(1L);
        previous.setStatus(EtlWorkflowRunStatus.SUCCESS);
        runStore.add(previous);

        assertThatThrownBy(() -> runner.resume(workflow(), 78L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.etl.workflow.resume.notResumable");
    }

    @Test
    void resumeRefusesARunOfAnotherWorkflow() {
        EtlWorkflowRun previous = new EtlWorkflowRun();
        previous.setId(79L);
        previous.setWorkflowId(999L);
        previous.setStatus(EtlWorkflowRunStatus.FAILED);
        runStore.add(previous);

        assertThatThrownBy(() -> runner.resume(workflow(), 79L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.workflow.run.notFound");
    }

    private EtlWorkflowRunner runnerWith(java.util.concurrent.Executor nodeExecutor) {
        return new EtlWorkflowRunner(workflows, nodes, edges, runs, nodeRuns, etlRuns,
                tasks, taskService, guard, nodeExecutor, Runnable::run);
    }

    private static EtlWorkflowRun runningRun(Long id, Long workflowId) {
        EtlWorkflowRun run = new EtlWorkflowRun();
        run.setId(id);
        run.setWorkflowId(workflowId);
        run.setStatus(EtlWorkflowRunStatus.RUNNING);
        return run;
    }

    @Test
    void aWaitNodeSleepsThenSucceeds() {
        EtlWorkflowNode wait = builtin(1L, EtlWorkflowNodeKind.WAIT, null);
        wait.setDelaySeconds(1);
        graph(List.of(wait), List.of());

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        assertThat(nodeRunStore.get(0).getDetail()).isEqualTo("wf.node.wait.result:1");
        assertThat(nodeRunStore.get(0).getDefinitionHash()).isNotBlank();
    }

    @Test
    void startingARunConsumesAnyStaleQueuedMarker() {
        graph(List.of(node(1L, 10L)), List.of());
        when(taskService.execute(anyLong(), any())).thenReturn(EtlRunResult.success(1, 1));
        EtlWorkflow workflow = workflow();
        workflow.setQueuedAt(Instant.now());
        workflow.setQueuedTrigger("SCHEDULE");

        EtlWorkflowRun run = runner.start(workflow, "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        assertThat(workflow.getQueuedAt()).isNull();
        assertThat(workflow.getQueuedTrigger()).isNull();
        verify(workflows).clearQueued(1L);
    }

    @Test
    void aQueuedFiringStartsAsTheNextRunWithItsQueuedTrigger() {
        graph(List.of(node(1L, 10L)), List.of());
        EtlWorkflow workflow = workflow();
        workflow.setEnabled(true);
        workflow.setConcurrencyPolicy(com.qqmu.jync.model.EtlWorkflowConcurrencyPolicy.QUEUE);
        when(workflows.findById(1L)).thenReturn(Optional.of(workflow));
        AtomicInteger executions = new AtomicInteger();
        when(taskService.execute(anyLong(), any())).thenAnswer(invocation -> {
            if (executions.incrementAndGet() == 1) {
                // The scheduler fires while the first run is active and queues one pending run.
                workflow.setQueuedAt(Instant.now());
                workflow.setQueuedTrigger("SCHEDULE");
            }
            return EtlRunResult.success(1, 1);
        });

        EtlWorkflowRun first = runner.start(workflow, "MANUAL");

        assertThat(first.getTriggerType()).isEqualTo("MANUAL");
        assertThat(runStore).hasSize(2);
        assertThat(runStore.get(1).getTriggerType()).isEqualTo("SCHEDULE");
        assertThat(runStore.get(1).getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        assertThat(workflow.getQueuedAt()).isNull();
        assertThat(workflow.getQueuedTrigger()).isNull();
    }

    @Test
    void aWaitNodeIsTimedByTheCoordinatorInsteadOfAnEtlWorker() {
        EtlWorkflowNode wait = builtin(1L, EtlWorkflowNodeKind.WAIT, null);
        wait.setDelaySeconds(1);
        graph(List.of(wait), List.of());
        java.util.concurrent.Executor forbidden = runnable -> {
            throw new AssertionError("WAIT must not occupy an ETL or wait worker");
        };
        runner = new EtlWorkflowRunner(workflows, nodes, edges, runs, nodeRuns, etlRuns,
                tasks, taskService, guard, forbidden, Runnable::run, forbidden, 0L);

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        assertThat(nodeRunStore.get(0).getDetail()).isEqualTo("wf.node.wait.result:1");
        assertThat(nodeRunStore.get(0).getDefinitionHash()).isNotBlank();
    }

    @Test
    void aQueryOutputFeedsTheNextHttpNodeContext() throws Exception {
        EtlWorkflowNode query = builtin(1L, EtlWorkflowNodeKind.QUERY, null);
        query.setNodeName("query-node");
        query.setScriptConnectionId(5L);
        query.setScriptSql("SELECT 42");
        query.setQueryOutputName("value");
        EtlWorkflowNode http = builtin(2L, EtlWorkflowNodeKind.HTTP, null);
        http.setHttpMethod("POST");
        http.setHttpUrl("https://example.com/cb");
        graph(List.of(query, http), List.of(edge(1L, 2L)));
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        when(actions.runQuery(org.mockito.ArgumentMatchers.eq(query),
                anyLong(), any(),
                org.mockito.ArgumentMatchers.nullable(EtlConnectionProvider.class),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(new EtlWorkflowNodeActions.QueryResult("42",
                        Map.of("status", "OK", "total", "3", "MODE", "READY"), 7));
        java.util.concurrent.atomic.AtomicReference<Map<String, String>> ctx =
                new java.util.concurrent.atomic.AtomicReference<>();
        when(actions.runHttp(org.mockito.ArgumentMatchers.eq(http), anyLong(), any(),
                org.mockito.ArgumentMatchers.anyMap())).thenAnswer(invocation -> {
                    ctx.set(invocation.getArgument(3));
                    return new EtlWorkflowNodeActions.HttpResult(200, 3,
                            Map.of("result", "ok"));
                });
        org.springframework.test.util.ReflectionTestUtils.setField(
                runner, "nodeActions", actions);

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        assertThat(ctx.get())
                .containsEntry("workflow", "wf")
                .containsEntry("run", "1")
                .containsEntry("status", "SUCCESS")
                .containsEntry("predecessorStatus", "SUCCESS")
                .containsEntry("node", "query-node")
                .containsEntry("var.value", "42")
                .containsEntry("var.status", "OK")
                .containsEntry("var.total", "3")
                .containsEntry("var.MODE", "READY")
                // Case-folded alias lets conditions write var.mode even when the label is MODE.
                .containsEntry("var.mode", "READY");
        EtlWorkflowNodeRun httpRow = nodeRunStore.stream()
                .filter(nr -> nr.getNodeId().equals(2L)).findFirst().orElseThrow();
        assertThat(httpRow.getOutputVars()).contains("\"result\":\"ok\"");
    }

    @Test
    void controlCharactersInOutputVariablesStillFitTheColumn() throws Exception {
        EtlWorkflowNode query = builtin(1L, EtlWorkflowNodeKind.QUERY, null);
        query.setScriptConnectionId(5L);
        query.setScriptSql("SELECT 'x'");
        query.setQueryOutputName("value");
        graph(List.of(query), List.of());
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        when(actions.runQuery(org.mockito.ArgumentMatchers.eq(query), anyLong(), any(),
                org.mockito.ArgumentMatchers.nullable(EtlConnectionProvider.class),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(new EtlWorkflowNodeActions.QueryResult("x",
                        Map.of("value", "\u0001".repeat(800)), 1));
        org.springframework.test.util.ReflectionTestUtils.setField(
                runner, "nodeActions", actions);

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        String vars = nodeRunStore.get(0).getOutputVars();
        assertThat(vars).startsWith("{").endsWith("}").contains("\"value\":\"");
        assertThat(vars.length()).isLessThanOrEqualTo(3800);
    }

    @Test
    void aFailureBranchNotifyReceivesFailedNodeAndError() {
        EtlWorkflowNode task = node(1L, 10L);
        EtlWorkflowNode notify = builtin(2L, EtlWorkflowNodeKind.NOTIFY, null);
        notify.setNotifyMessage("failed");
        graph(List.of(task, notify),
                List.of(edge(1L, 2L, com.qqmu.jync.model.EtlWorkflowEdgeCondition.FAILURE)));
        com.qqmu.jync.model.EtlTask etlTask = new com.qqmu.jync.model.EtlTask();
        etlTask.setId(10L);
        etlTask.setName("load-orders");
        when(tasks.findById(10L)).thenReturn(Optional.of(etlTask));
        when(taskService.execute(anyLong(), any()))
                .thenReturn(EtlRunResult.failure(0, 0, EtlRunResult.Side.TARGET, "boom"));
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        java.util.concurrent.atomic.AtomicReference<Map<String, String>> ctx =
                new java.util.concurrent.atomic.AtomicReference<>();
        org.mockito.Mockito.doAnswer(invocation -> {
            ctx.set(invocation.getArgument(1));
            return null;
        }).when(actions).runNotify(org.mockito.ArgumentMatchers.eq(notify),
                org.mockito.ArgumentMatchers.anyMap());
        org.springframework.test.util.ReflectionTestUtils.setField(
                runner, "nodeActions", actions);

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.FAILED);
        assertThat(ctx.get())
                .containsEntry("status", "FAILED")
                .containsEntry("predecessorStatus", "FAILED")
                .containsEntry("node", "load-orders")
                .containsEntry("error", "boom");
    }

    @Test
    void anAlwaysNotifyAfterABlockedNodeReceivesBlockedAsStatus() {
        EtlWorkflowNode root = node(1L, 10L);
        EtlWorkflowNode blocked = node(2L, 20L);
        EtlWorkflowNode notify = builtin(3L, EtlWorkflowNodeKind.NOTIFY, null);
        notify.setNotifyMessage("done");
        graph(List.of(root, blocked, notify),
                List.of(edge(1L, 2L),
                        edge(2L, 3L, com.qqmu.jync.model.EtlWorkflowEdgeCondition.ALWAYS)));
        when(taskService.execute(anyLong(), any()))
                .thenReturn(EtlRunResult.failure(0, 0, EtlRunResult.Side.TARGET, "boom"));
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        java.util.concurrent.atomic.AtomicReference<Map<String, String>> ctx =
                new java.util.concurrent.atomic.AtomicReference<>();
        org.mockito.Mockito.doAnswer(invocation -> {
            ctx.set(invocation.getArgument(1));
            return null;
        }).when(actions).runNotify(org.mockito.ArgumentMatchers.eq(notify),
                org.mockito.ArgumentMatchers.anyMap());
        org.springframework.test.util.ReflectionTestUtils.setField(
                runner, "nodeActions", actions);

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.FAILED);
        assertThat(statusOf(2L)).isEqualTo(EtlWorkflowNodeStatus.BLOCKED);
        assertThat(statusOf(3L)).isEqualTo(EtlWorkflowNodeStatus.SUCCESS);
        assertThat(ctx.get())
                .containsEntry("status", "BLOCKED")
                .containsEntry("predecessorStatus", "BLOCKED")
                .containsEntry("error", "error.etl.workflow.conditionUnmet");
    }

    @Test
    void rerunFromANodeReusesUnrelatedSuccessBranches() {
        graph(List.of(node(1L, 10L), node(2L, 20L), node(3L, 30L)),
                List.of(edge(1L, 2L)));
        when(taskService.execute(anyLong(), any())).thenAnswer(invocation -> {
            executionOrder.add(invocation.getArgument(0));
            return EtlRunResult.success(1, 1);
        });
        EtlWorkflowRun first = runner.start(workflow(), "MANUAL");
        EtlWorkflowNodeRun firstNodeRun = nodeRunStore.stream()
                .filter(nr -> nr.getRunId().equals(first.getId())
                        && nr.getTaskId().equals(10L))
                .findFirst().orElseThrow();
        executionOrder.clear();

        EtlWorkflowRun second = runner.rerunFrom(workflow(), first.getId(),
                firstNodeRun.getId());

        assertThat(second.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        assertThat(executionOrder).containsExactlyInAnyOrder(10L, 20L);
        EtlWorkflowNodeRun reused = nodeRunStore.stream()
                .filter(nr -> nr.getRunId().equals(second.getId())
                        && nr.getTaskId().equals(30L))
                .findFirst().orElseThrow();
        assertThat(reused.getStatus()).isEqualTo(EtlWorkflowNodeStatus.SUCCESS);
        assertThat(reused.getDetail()).isEqualTo("wf.node.reused:" + first.getId());
    }


    @Test
    void aBypassedTaskNodeIsSkippedAndTreatedAsSuccess() {
        EtlWorkflowNode task = node(1L, 10L);
        task.setBypassed(true);
        EtlWorkflowNode child = node(2L, 20L);
        graph(List.of(task, child), List.of(edge(1L, 2L)));
        when(taskService.execute(anyLong(), any())).thenReturn(EtlRunResult.success(1, 1));

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        verify(taskService, org.mockito.Mockito.never()).execute(
                org.mockito.ArgumentMatchers.eq(10L), any());
        verify(taskService).execute(org.mockito.ArgumentMatchers.eq(20L), any());
        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        EtlWorkflowNodeRun skipped = nodeRunStore.stream()
                .filter(nr -> nr.getTaskId().equals(10L)).findFirst().orElseThrow();
        assertThat(skipped.getStatus()).isEqualTo(EtlWorkflowNodeStatus.SUCCESS);
        assertThat(skipped.getDetail()).isEqualTo("wf.node.bypassed");
    }

    @Test
    void aSetVarNodeExpandsItsTemplateAndExposesTheVariable() {
        EtlWorkflowNode set = builtin(1L, EtlWorkflowNodeKind.SET_VAR, null);
        set.setVarName("target");
        set.setVarValue("orders-${workflow}");
        graph(List.of(set), List.of());

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        EtlWorkflowNodeRun row = nodeRunStore.get(0);
        assertThat(row.getDetail()).isEqualTo("wf.node.var.result:target");
        assertThat(row.getOutputVars()).contains("\"target\":\"orders-wf\"");
    }

    @Test
    void aTaskNodeThatNeverRanDoesNotLinkAnEarlierEtlRun() {
        graph(List.of(node(1L, 10L)), List.of());
        when(guard.tryAcquireForRunningWorkflow(10L)).thenReturn(false);
        EtlRun stale = new EtlRun();
        stale.setId(99L);
        when(etlRuns.findFirstByEtlTaskIdOrderByIdDesc(10L))
                .thenReturn(Optional.of(stale));

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.FAILED);
        assertThat(nodeRunStore.get(0).getEtlRunId()).isNull();
        verify(taskService, org.mockito.Mockito.never()).execute(anyLong(), any());
    }

    @Test
    void aWaitUntilNodeToleratesATransientPollErrorUntilTheConditionHolds() throws Exception {
        EtlWorkflowNode poll = builtin(1L, EtlWorkflowNodeKind.WAIT_UNTIL, null);
        poll.setScriptConnectionId(5L);
        poll.setScriptSql("SELECT status FROM t");
        poll.setConditionExpr("var.status == \"READY\"");
        poll.setDelaySeconds(1);
        poll.setTimeoutSeconds(5);
        graph(List.of(poll), List.of());
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        AtomicInteger polls = new AtomicInteger();
        when(actions.runQuery(org.mockito.ArgumentMatchers.eq(poll), anyLong(), any(),
                org.mockito.ArgumentMatchers.nullable(EtlConnectionProvider.class),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenAnswer(invocation -> {
                    if (polls.incrementAndGet() == 1) {
                        throw new java.sql.SQLException("connection reset", "08S01");
                    }
                    return new EtlWorkflowNodeActions.QueryResult("READY",
                            Map.of("status", "READY"), 1);
                });
        org.springframework.test.util.ReflectionTestUtils.setField(
                runner, "nodeActions", actions);

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        assertThat(polls.get()).isEqualTo(2);
        assertThat(nodeRunStore.get(0).getOutputVars()).contains("\"status\":\"READY\"");
        verify(actions, org.mockito.Mockito.times(2)).runQuery(
                org.mockito.ArgumentMatchers.eq(poll), anyLong(), any(),
                org.mockito.ArgumentMatchers.nullable(EtlConnectionProvider.class),
                org.mockito.ArgumentMatchers.anyInt());
    }

    @Test
    void aWaitUntilNodeFailsImmediatelyOnANonTransientPollError() throws Exception {
        EtlWorkflowNode poll = builtin(1L, EtlWorkflowNodeKind.WAIT_UNTIL, null);
        poll.setScriptConnectionId(5L);
        poll.setScriptSql("SELECT status FROM missing_table");
        poll.setConditionExpr("var.status == \"READY\"");
        poll.setDelaySeconds(1);
        poll.setTimeoutSeconds(5);
        graph(List.of(poll), List.of());
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        when(actions.runQuery(org.mockito.ArgumentMatchers.eq(poll), anyLong(), any(),
                org.mockito.ArgumentMatchers.nullable(EtlConnectionProvider.class),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenThrow(new java.sql.SQLSyntaxErrorException("table missing", "42S02"));
        org.springframework.test.util.ReflectionTestUtils.setField(
                runner, "nodeActions", actions);

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.FAILED);
        assertThat(nodeRunStore.get(0).getErrorMessage()).contains("table missing");
        verify(actions, org.mockito.Mockito.times(1)).runQuery(
                org.mockito.ArgumentMatchers.eq(poll), anyLong(), any(),
                org.mockito.ArgumentMatchers.nullable(EtlConnectionProvider.class),
                org.mockito.ArgumentMatchers.anyInt());
    }

    @Test
    void aWaitUntilNodeTimesOutWithoutPollingAgainAfterTheDeadline() throws Exception {
        EtlWorkflowNode poll = builtin(1L, EtlWorkflowNodeKind.WAIT_UNTIL, null);
        poll.setScriptConnectionId(5L);
        poll.setScriptSql("SELECT status FROM t");
        poll.setConditionExpr("var.status == \"READY\"");
        poll.setDelaySeconds(1);
        poll.setTimeoutSeconds(1);
        graph(List.of(poll), List.of());
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        AtomicInteger polls = new AtomicInteger();
        when(actions.runQuery(org.mockito.ArgumentMatchers.eq(poll), anyLong(), any(),
                org.mockito.ArgumentMatchers.nullable(EtlConnectionProvider.class),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenAnswer(invocation -> {
                    polls.incrementAndGet();
                    return new EtlWorkflowNodeActions.QueryResult("WAIT",
                            Map.of("status", "WAIT"), 1);
                });
        org.springframework.test.util.ReflectionTestUtils.setField(
                runner, "nodeActions", actions);

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.FAILED);
        assertThat(polls.get()).isEqualTo(1);
        assertThat(nodeRunStore.get(0).getErrorMessage())
                .isEqualTo("error.etl.workflow.poll.timeout");
    }

    @Test
    void aWaitUntilNodePollsUntilTheConditionHolds() throws Exception {
        EtlWorkflowNode poll = builtin(1L, EtlWorkflowNodeKind.WAIT_UNTIL, null);
        poll.setScriptConnectionId(5L);
        poll.setScriptSql("SELECT status FROM t");
        poll.setConditionExpr("var.status == \"READY\"");
        poll.setDelaySeconds(1);
        poll.setTimeoutSeconds(5);
        graph(List.of(poll), List.of());
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        AtomicInteger polls = new AtomicInteger();
        when(actions.runQuery(org.mockito.ArgumentMatchers.eq(poll), anyLong(), any(),
                org.mockito.ArgumentMatchers.nullable(EtlConnectionProvider.class),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenAnswer(invocation -> polls.incrementAndGet() == 1
                        ? new EtlWorkflowNodeActions.QueryResult("WAIT",
                                Map.of("status", "WAIT"), 4)
                        : new EtlWorkflowNodeActions.QueryResult("READY",
                                Map.of("status", "READY"), 3));
        org.springframework.test.util.ReflectionTestUtils.setField(
                runner, "nodeActions", actions);

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        EtlWorkflowNodeRun row = nodeRunStore.get(0);
        assertThat(row.getDetail()).startsWith("wf.node.poll.result:2,");
        assertThat(row.getOutputVars()).contains("\"status\":\"READY\"");
    }

    @Test
    void aWaitUntilConditionSeesUpstreamVariablesAndMetricsAreLoadedOnceAcrossPolls()
            throws Exception {
        EtlWorkflowNode query = builtin(2L, EtlWorkflowNodeKind.QUERY, null);
        query.setScriptConnectionId(5L);
        query.setScriptSql("SELECT 'READY' AS target");
        EtlWorkflowNode poll = builtin(3L, EtlWorkflowNodeKind.WAIT_UNTIL, null);
        poll.setScriptConnectionId(5L);
        poll.setScriptSql("SELECT status FROM t");
        poll.setConditionExpr("var.target == \"READY\" AND var.status == \"READY\"");
        poll.setDelaySeconds(1);
        poll.setTimeoutSeconds(5);
        graph(List.of(node(1L, 10L), query, poll),
                List.of(edge(1L, 3L), edge(2L, 3L)));
        when(taskService.execute(anyLong(), any())).thenReturn(EtlRunResult.success(1, 1));
        EtlRun taskRun = new EtlRun();
        taskRun.setId(99L);
        taskRun.setRowsRead(7L);
        taskRun.setAffectedRows(3);
        when(etlRuns.findFirstByEtlTaskIdOrderByIdDesc(10L))
                .thenReturn(Optional.empty(), Optional.of(taskRun));
        when(etlRuns.findAllById(any())).thenReturn(List.of(taskRun));
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        when(actions.runQuery(org.mockito.ArgumentMatchers.eq(query), anyLong(), any(),
                org.mockito.ArgumentMatchers.nullable(EtlConnectionProvider.class),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(new EtlWorkflowNodeActions.QueryResult("READY",
                        Map.of("target", "READY"), 2));
        AtomicInteger polls = new AtomicInteger();
        when(actions.runQuery(org.mockito.ArgumentMatchers.eq(poll), anyLong(), any(),
                org.mockito.ArgumentMatchers.nullable(EtlConnectionProvider.class),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenAnswer(invocation -> polls.incrementAndGet() == 1
                        ? new EtlWorkflowNodeActions.QueryResult("WAIT",
                                Map.of("status", "WAIT"), 4)
                        : new EtlWorkflowNodeActions.QueryResult("READY",
                                Map.of("status", "READY"), 3));
        org.springframework.test.util.ReflectionTestUtils.setField(
                runner, "nodeActions", actions);

        EtlWorkflowRun run = runner.start(workflow(), "MANUAL");

        assertThat(run.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        EtlWorkflowNodeRun row = nodeRunStore.stream()
                .filter(nr -> nr.getNodeId().equals(3L)).findFirst().orElseThrow();
        assertThat(row.getOutputVars()).contains("\"status\":\"READY\"");
        // Two polls, one metadata read for the predecessor's ETL metrics.
        assertThat(polls.get()).isEqualTo(2);
        verify(etlRuns, org.mockito.Mockito.times(1)).findAllById(any());
    }


    @Test
    void resumeDoesNotReuseABuiltInNodeWhoseDefinitionChanged() throws Exception {
        EtlWorkflowNode oldScript = builtin(1L, EtlWorkflowNodeKind.SCRIPT, null);
        oldScript.setScriptConnectionId(5L);
        oldScript.setScriptSql("UPDATE t SET a = 1");
        EtlWorkflowNode newScript = builtin(1L, EtlWorkflowNodeKind.SCRIPT, null);
        newScript.setScriptConnectionId(5L);
        newScript.setScriptSql("UPDATE t SET a = 2");
        graph(List.of(newScript), List.of());
        EtlWorkflowRun previous = new EtlWorkflowRun();
        previous.setId(77L);
        previous.setWorkflowId(1L);
        previous.setStatus(EtlWorkflowRunStatus.FAILED);
        runStore.add(previous);
        EtlWorkflowNodeRun oldRow = new EtlWorkflowNodeRun();
        oldRow.setId(501L);
        oldRow.setRunId(77L);
        oldRow.setNodeId(1L);
        oldRow.setTaskId(EtlWorkflowNode.NO_TASK);
        oldRow.setStatus(EtlWorkflowNodeStatus.SUCCESS);
        oldRow.setDefinitionHash(EtlWorkflowRunner.definitionHash(oldScript));
        nodeRunStore.add(oldRow);
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        when(actions.runScript(org.mockito.ArgumentMatchers.eq(newScript),
                anyLong(), any()))
                .thenReturn(new EtlWorkflowNodeActions.ScriptResult(1, 5));
        org.springframework.test.util.ReflectionTestUtils.setField(
                runner, "nodeActions", actions);

        EtlWorkflowRun resumed = runner.resume(workflow(), 77L);

        verify(actions).runScript(org.mockito.ArgumentMatchers.eq(newScript),
                anyLong(), any());
        assertThat(resumed.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        EtlWorkflowNodeRun newRow = nodeRunStore.stream()
                .filter(row -> resumed.getId().equals(row.getRunId())
                        && row.getNodeId().equals(1L))
                .findFirst().orElseThrow();
        assertThat(newRow.getDetail()).isEqualTo("wf.node.script.result:1,5");
        assertThat(newRow.getDefinitionHash())
                .isEqualTo(EtlWorkflowRunner.definitionHash(newScript));
    }

    @Test
    void resumeReusesAnUnchangedBuiltInNode() throws Exception {
        EtlWorkflowNode script = builtin(1L, EtlWorkflowNodeKind.SCRIPT, null);
        script.setScriptConnectionId(5L);
        script.setScriptSql("UPDATE t SET a = 1");
        graph(List.of(script), List.of());
        EtlWorkflowRun previous = new EtlWorkflowRun();
        previous.setId(77L);
        previous.setWorkflowId(1L);
        previous.setStatus(EtlWorkflowRunStatus.FAILED);
        runStore.add(previous);
        EtlWorkflowNodeRun oldRow = new EtlWorkflowNodeRun();
        oldRow.setId(501L);
        oldRow.setRunId(77L);
        oldRow.setNodeId(1L);
        oldRow.setTaskId(EtlWorkflowNode.NO_TASK);
        oldRow.setStatus(EtlWorkflowNodeStatus.SUCCESS);
        oldRow.setDefinitionHash(EtlWorkflowRunner.definitionHash(script));
        nodeRunStore.add(oldRow);
        EtlWorkflowNodeActions actions = mock(EtlWorkflowNodeActions.class);
        org.springframework.test.util.ReflectionTestUtils.setField(
                runner, "nodeActions", actions);

        EtlWorkflowRun resumed = runner.resume(workflow(), 77L);

        verify(actions, org.mockito.Mockito.never())
                .runScript(any(), anyLong(), any());
        EtlWorkflowNodeRun newRow = nodeRunStore.stream()
                .filter(row -> resumed.getId().equals(row.getRunId())
                        && row.getNodeId().equals(1L))
                .findFirst().orElseThrow();
        assertThat(newRow.getDetail()).isEqualTo("wf.node.reused:77");
        assertThat(newRow.getStatus()).isEqualTo(EtlWorkflowNodeStatus.SUCCESS);
    }

    @Test
    void resumeRerunsAPreviouslyBypassedTaskThatIsNoLongerBypassed() {
        EtlWorkflowNode oldTask = node(1L, 10L);
        oldTask.setBypassed(true);
        EtlWorkflowNode task = node(1L, 10L);
        graph(List.of(task), List.of());
        EtlWorkflowRun previous = new EtlWorkflowRun();
        previous.setId(77L);
        previous.setWorkflowId(1L);
        previous.setStatus(EtlWorkflowRunStatus.FAILED);
        runStore.add(previous);
        EtlWorkflowNodeRun oldRow = new EtlWorkflowNodeRun();
        oldRow.setId(501L);
        oldRow.setRunId(77L);
        oldRow.setNodeId(1L);
        oldRow.setTaskId(10L);
        oldRow.setStatus(EtlWorkflowNodeStatus.SUCCESS);
        oldRow.setDetail("wf.node.bypassed");
        oldRow.setDefinitionHash(EtlWorkflowRunner.definitionHash(oldTask));
        nodeRunStore.add(oldRow);
        when(taskService.execute(anyLong(), any())).thenReturn(EtlRunResult.success(1, 1));

        EtlWorkflowRun resumed = runner.resume(workflow(), 77L);

        verify(taskService).execute(org.mockito.ArgumentMatchers.eq(10L), any());
        assertThat(resumed.getStatus()).isEqualTo(EtlWorkflowRunStatus.SUCCESS);
        EtlWorkflowNodeRun newRow = nodeRunStore.stream()
                .filter(row -> resumed.getId().equals(row.getRunId())
                        && row.getNodeId().equals(1L))
                .findFirst().orElseThrow();
        assertThat(newRow.getDetail()).isNotEqualTo("wf.node.bypassed");
        assertThat(newRow.getDefinitionHash())
                .isEqualTo(EtlWorkflowRunner.definitionHash(task));
    }
}
