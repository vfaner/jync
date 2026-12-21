package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlRunTrigger;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowRun;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlTaskRepository;

/**
 * What a cron trigger does when the run cannot start, and which rows are allowed to register a
 * trigger at all.
 *
 * <p>The scheduler thread only logs whatever the trigger throws, so a task that is still running
 * or a full executor queue would drop a scheduled run with nothing but a stack trace in the
 * server log. The trigger swallows those two outcomes deliberately; this pins that they do not
 * escape into the scheduler.
 */
class EtlSchedulerTest {

    private static final String CRON = "0 0 3 * * *";

    private final EtlTaskRepository repository = mock(EtlTaskRepository.class);
    private final EtlTaskService taskService = mock(EtlTaskService.class);
    private final EtlBatchRepository batchRepository = mock(EtlBatchRepository.class);
    private final EtlBatchService batchService = mock(EtlBatchService.class);
    private final com.qqmu.jync.repository.EtlWorkflowRepository workflowRepository =
            mock(com.qqmu.jync.repository.EtlWorkflowRepository.class);
    private final EtlWorkflowRunner workflowRunner = mock(EtlWorkflowRunner.class);
    private final com.qqmu.jync.repository.EtlWorkflowRunRepository workflowRuns =
            mock(com.qqmu.jync.repository.EtlWorkflowRunRepository.class);
    private final com.qqmu.jync.config.SyncProperties properties =
            new com.qqmu.jync.config.SyncProperties();
    private EtlScheduler scheduler;

    @BeforeEach
    void setUp() {
        scheduler = new EtlScheduler(repository, taskService, batchRepository, batchService,
                workflowRepository, workflowRunner, workflowRuns, properties);
    }

    @AfterEach
    void tearDown() {
        scheduler.shutdown();
    }

    @Test
    void aTriggerWhileTheTaskIsAlreadyRunningDoesNotEscape() {
        when(repository.findById(9L)).thenReturn(Optional.of(task(9L)));
        when(taskService.submit(eq(9L), any())).thenReturn(false);

        scheduler.trigger(9L);

        verify(taskService).submit(eq(9L), any());
    }

    @Test
    void aTriggerWithAFullQueueDoesNotEscape() {
        when(repository.findById(9L)).thenReturn(Optional.of(task(9L)));
        when(taskService.submit(eq(9L), any())).thenThrow(new IllegalStateException("error.etl.queue.full"));

        scheduler.trigger(9L);

        verify(taskService).submit(eq(9L), any());
    }

    @Test
    void aTriggeredBatchSubmitsIt() {
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch(5L)));
        when(batchService.submit(eq(5L), any())).thenReturn(true);

        scheduler.triggerBatch(5L);

        verify(batchService).submit(eq(5L), any());
    }

    @Test
    void aTriggeredBatchSwallowsSubmitFailures() {
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch(5L)));
        when(batchService.submit(eq(5L), any())).thenThrow(new IllegalStateException("error.etl.queue.full"));

        scheduler.triggerBatch(5L);

        verify(batchService).submit(eq(5L), any());
    }

    @Test
    void aStaleTriggerDoesNotRunATaskOrBatchDisabledOnAnotherNode() {
        EtlTask disabled = task(9L);
        disabled.setEnabled(false);
        EtlBatch paused = batch(5L);
        paused.setEnabled(false);
        when(repository.findById(9L)).thenReturn(Optional.of(disabled));
        when(batchRepository.findById(5L)).thenReturn(Optional.of(paused));

        scheduler.trigger(9L);
        scheduler.triggerBatch(5L);

        verify(taskService, never()).submit(eq(9L), any());
        verify(batchService, never()).submit(eq(5L), any());
    }

    @Test
    void reconcileCancelsTriggersDisabledOnAnotherNode() {
        EtlTask enabled = task(9L);
        when(repository.findByEnabledTrueAndBatchIdIsNull()).thenReturn(List.of(enabled));
        when(repository.findById(9L)).thenReturn(Optional.of(enabled));
        scheduler.scheduleAllOnStartup();
        assertThat(scheduler.nextRun(9L)).isNotNull();

        when(repository.findByEnabledTrueAndBatchIdIsNull()).thenReturn(List.of());

        scheduler.reconcileSchedules();

        assertThat(scheduler.nextRun(9L)).isNull();
    }

    /** A member's schedule belongs to its batch; registering it here would run it twice. */
    @Test
    void aMemberTaskIsNeverScheduled() {
        EtlTask member = task(9L);
        member.setBatchId(5L);

        assertThat(EtlScheduler.shouldSchedule(member)).isFalse();
    }

    @Test
    void aStandaloneEnabledTaskWithACronIsScheduled() {
        assertThat(EtlScheduler.shouldSchedule(task(9L))).isTrue();
    }

    @Test
    void aBatchWithoutACronIsNotScheduled() {
        EtlBatch batch = batch(5L);
        batch.setCronExpression(null);

        assertThat(EtlScheduler.shouldSchedule(batch)).isFalse();
    }

    @Test
    void anEnabledBatchWithACronIsScheduled() {
        assertThat(EtlScheduler.shouldSchedule(batch(5L))).isTrue();
    }

    /** Hourly on the hour: the last firing is at most 59 minutes ago at any wall-clock. */
    private static final String HOURLY = "0 0 * * * *";

    @Test
    void startupCatchesUpATaskFiringMissedWhileDown() {
        EtlTask task = task(9L);
        task.setCronExpression(HOURLY);
        task.setLastRunTime(Instant.now().minus(Duration.ofHours(2)));
        when(repository.findByEnabledTrueAndBatchIdIsNull()).thenReturn(List.of(task));
        when(repository.findById(9L)).thenReturn(Optional.of(task));

        scheduler.scheduleAllOnStartup();

        verify(taskService).submit(9L, EtlRunTrigger.MISFIRE);
    }

    @Test
    void aTaskThatAlreadyRanAfterTheMissedFiringIsNotCaughtUp() {
        EtlTask task = task(9L);
        task.setCronExpression(HOURLY);
        task.setLastRunTime(Instant.now());
        when(repository.findByEnabledTrueAndBatchIdIsNull()).thenReturn(List.of(task));
        when(repository.findById(9L)).thenReturn(Optional.of(task));

        scheduler.scheduleAllOnStartup();

        verify(taskService, never()).submit(eq(9L), eq(EtlRunTrigger.MISFIRE));
    }

    @Test
    void aTaskThatNeverRanIsNotCaughtUpAtStartup() {
        // Enabled at 10:00 with a 09:00 cron, the first firing must be the next real one —
        // a boot must not immediately run a schedule nobody has ever started.
        EtlTask task = task(9L);
        task.setCronExpression(HOURLY);
        when(repository.findByEnabledTrueAndBatchIdIsNull()).thenReturn(List.of(task));
        when(repository.findById(9L)).thenReturn(Optional.of(task));

        scheduler.scheduleAllOnStartup();

        verify(taskService, never()).submit(eq(9L), eq(EtlRunTrigger.MISFIRE));
    }

    @Test
    void aZeroCatchupWindowDisablesMisfireRuns() {
        properties.setMisfireCatchupHours(0);
        EtlTask task = task(9L);
        task.setCronExpression(HOURLY);
        task.setLastRunTime(Instant.now().minus(Duration.ofHours(2)));
        when(repository.findByEnabledTrueAndBatchIdIsNull()).thenReturn(List.of(task));
        when(repository.findById(9L)).thenReturn(Optional.of(task));

        scheduler.scheduleAllOnStartup();

        verify(taskService, never()).submit(eq(9L), eq(EtlRunTrigger.MISFIRE));
    }

    @Test
    void startupCatchesUpABatchFiringMissedWhileDown() {
        EtlBatch batch = batch(5L);
        batch.setCronExpression(HOURLY);
        batch.setLastRunTime(Instant.now().minus(Duration.ofHours(2)));
        when(batchRepository.findByEnabledTrue()).thenReturn(List.of(batch));
        when(batchRepository.findById(5L)).thenReturn(Optional.of(batch));

        scheduler.scheduleAllOnStartup();

        verify(batchService).submit(5L, EtlRunTrigger.MISFIRE);
    }

    @Test
    void startupCatchesUpAWorkflowFiringMissedWhileDown() {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(3L);
        workflow.setName("nightly");
        workflow.setEnabled(true);
        workflow.setCronExpression(HOURLY);
        EtlWorkflowRun run = new EtlWorkflowRun();
        run.setId(31L);
        run.setWorkflowId(3L);
        run.setStartedAt(Instant.now().minus(Duration.ofHours(2)));
        when(workflowRepository.findByEnabledTrue()).thenReturn(List.of(workflow));
        when(workflowRepository.findById(3L)).thenReturn(Optional.of(workflow));
        when(workflowRuns.findFirstByWorkflowIdOrderByIdDesc(3L))
                .thenReturn(Optional.of(run));

        scheduler.scheduleAllOnStartup();

        verify(workflowRunner).start(workflow, "MISFIRE");
    }

    @Test
    void aDisabledWorkflowIsNotStartedByAScheduledFiring() {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(3L);
        workflow.setName("nightly");
        workflow.setEnabled(false);
        workflow.setCronExpression(HOURLY);
        when(workflowRepository.findById(3L)).thenReturn(Optional.of(workflow));

        scheduler.triggerWorkflow(3L);

        verify(workflowRunner, never()).start(any(), any());
    }

    @Test
    void aWorkflowThatNeverRanIsNotCaughtUpAtStartup() {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(3L);
        workflow.setName("nightly");
        workflow.setEnabled(true);
        workflow.setCronExpression(HOURLY);
        when(workflowRepository.findByEnabledTrue()).thenReturn(List.of(workflow));
        when(workflowRepository.findById(3L)).thenReturn(Optional.of(workflow));
        when(workflowRuns.findFirstByWorkflowIdOrderByIdDesc(3L))
                .thenReturn(Optional.empty());

        scheduler.scheduleAllOnStartup();

        verify(workflowRunner, never()).start(any(), eq("MISFIRE"));
    }

    private static EtlTask task(Long id) {
        EtlTask task = new EtlTask();
        task.setId(id);
        task.setEnabled(true);
        task.setCronExpression(CRON);
        return task;
    }

    private static EtlBatch batch(Long id) {
        EtlBatch batch = new EtlBatch();
        batch.setId(id);
        batch.setEnabled(true);
        batch.setCronExpression(CRON);
        return batch;
    }

    @Test
    void aQueuedWorkflowStillQueuesWhenAnOlderRunIsActive() {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(3L);
        workflow.setName("nightly");
        workflow.setEnabled(true);
        workflow.setCronExpression(HOURLY);
        workflow.setConcurrencyPolicy(
                com.qqmu.jync.model.EtlWorkflowConcurrencyPolicy.QUEUE);
        when(workflowRepository.findById(3L)).thenReturn(Optional.of(workflow));
        when(workflowRunner.isRunning(3L)).thenReturn(true);
        EtlWorkflowRun active = new EtlWorkflowRun();
        active.setId(40L);
        active.setWorkflowId(3L);
        active.setStatus(com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING);
        active.setTriggerType("SCHEDULE");
        active.setStartedAt(Instant.now().minus(Duration.ofMinutes(5)));
        when(workflowRuns.findFirstByWorkflowIdAndStatusOrderByIdDesc(3L,
                com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING))
                .thenReturn(Optional.of(active));

        when(workflowRepository.queueIfIdle(eq(3L), any(Instant.class), eq("SCHEDULE")))
                .thenReturn(1);

        scheduler.triggerWorkflow(3L);

        verify(workflowRepository).queueIfIdle(eq(3L), any(Instant.class), eq("SCHEDULE"));
        verify(workflowRepository, never()).save(any());
    }

    @Test
    void aDuplicateClusterFiringDoesNotQueueBehindTheRunItJustStarted() {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(3L);
        workflow.setName("nightly");
        workflow.setEnabled(true);
        workflow.setCronExpression(HOURLY);
        workflow.setConcurrencyPolicy(
                com.qqmu.jync.model.EtlWorkflowConcurrencyPolicy.QUEUE);
        when(workflowRepository.findById(3L)).thenReturn(Optional.of(workflow));
        when(workflowRunner.isRunning(3L)).thenReturn(true);
        EtlWorkflowRun active = new EtlWorkflowRun();
        active.setId(41L);
        active.setWorkflowId(3L);
        active.setStatus(com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING);
        active.setTriggerType("SCHEDULE");
        active.setStartedAt(Instant.now());
        when(workflowRuns.findFirstByWorkflowIdAndStatusOrderByIdDesc(3L,
                com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING))
                .thenReturn(Optional.of(active));

        scheduler.triggerWorkflow(3L);

        org.assertj.core.api.Assertions.assertThat(workflow.getQueuedAt()).isNull();
        verify(workflowRepository, never()).save(any());
    }

    @Test
    void aManualRunJustStartedBeforeTheFiringStillQueues() {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(3L);
        workflow.setName("nightly");
        workflow.setEnabled(true);
        workflow.setCronExpression(HOURLY);
        workflow.setConcurrencyPolicy(
                com.qqmu.jync.model.EtlWorkflowConcurrencyPolicy.QUEUE);
        when(workflowRepository.findById(3L)).thenReturn(Optional.of(workflow));
        when(workflowRunner.isRunning(3L)).thenReturn(true);
        EtlWorkflowRun active = new EtlWorkflowRun();
        active.setId(42L);
        active.setWorkflowId(3L);
        active.setStatus(com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING);
        active.setTriggerType("MANUAL");
        active.setStartedAt(Instant.now());
        when(workflowRuns.findFirstByWorkflowIdAndStatusOrderByIdDesc(3L,
                com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING))
                .thenReturn(Optional.of(active));

        when(workflowRepository.queueIfIdle(eq(3L), any(Instant.class), eq("SCHEDULE")))
                .thenReturn(1);

        scheduler.triggerWorkflow(3L);

        verify(workflowRepository).queueIfIdle(eq(3L), any(Instant.class), eq("SCHEDULE"));
    }
}
