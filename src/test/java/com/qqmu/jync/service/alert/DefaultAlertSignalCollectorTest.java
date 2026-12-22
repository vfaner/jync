package com.qqmu.jync.service.alert;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.MessageSource;
import org.springframework.test.util.ReflectionTestUtils;

import com.qqmu.jync.model.AlertCategory;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.model.TaskStatus;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.ChangeLogDetailsLocalizer;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.connection.DatabaseHealthService;

/**
 * Each alert category is answered from state the application already keeps — change-log rows,
 * the polling lock's progress, the CDC consumer's counters, the health probe's verdict.
 *
 * <p>The collector is read-only and additive: a source that throws costs its own category,
 * never the rest of the run.
 */
@ExtendWith(MockitoExtension.class)
class DefaultAlertSignalCollectorTest {

    private static final Instant T0 = Instant.parse("2026-10-31T10:00:00Z");

    @Mock private ProjectRepository projectRepository;
    @Mock private ProjectService projectService;
    @Mock private CdcConsumerManager cdcManager;
    @Mock private DatabaseConfigService databaseConfigService;
    @Mock private DatabaseHealthService healthService;
    @Mock private ChangeLogRepository changeLogRepository;
    @Mock private MessageSource messages;
    @Mock private EtlTaskRepository etlTaskRepository;
    @Mock private EtlBatchRepository etlBatchRepository;
    @Mock private com.qqmu.jync.repository.EtlWorkflowRepository etlWorkflowRepository;
    @Mock private com.qqmu.jync.repository.EtlWorkflowRunRepository etlWorkflowRunRepository;
    @Mock private com.qqmu.jync.repository.EtlWorkflowNodeRunRepository etlWorkflowNodeRunRepository;
    @Mock private com.qqmu.jync.service.cdc.CdcBudgetEscalation cdcBudgetEscalation;
    @Mock private com.qqmu.jync.repository.MigrationTaskRepository migrationTaskRepository;
    @Mock private com.qqmu.jync.service.SystemMetrics systemMetrics;

    private MutableClock clock;
    private DefaultAlertSignalCollector collector;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(T0);
        collector = new DefaultAlertSignalCollector(projectRepository, projectService,
                cdcManager, databaseConfigService, healthService, changeLogRepository,
                messages, clock);
        lenient().when(projectRepository.findByEnabledTrue()).thenReturn(new ArrayList<>());
        lenient().when(projectService.findTasks(any())).thenReturn(Map.of());
        lenient().when(projectRepository.findAllById(any())).thenReturn(new ArrayList<>());
        lenient().when(databaseConfigService.findAll()).thenReturn(new ArrayList<>());
        lenient().when(healthService.check(anyList(), anyBoolean(), any(Duration.class))).thenReturn(new ArrayList<>());
        lenient().when(etlTaskRepository.findAllForAlerting()).thenReturn(new ArrayList<>());
        lenient().when(etlBatchRepository.findByEnabledTrue()).thenReturn(new ArrayList<>());
        lenient().when(etlWorkflowRepository.findAllByOrderByNameAsc())
                .thenReturn(new ArrayList<>());
        ReflectionTestUtils.setField(collector, "etlTaskRepository", etlTaskRepository);
        ReflectionTestUtils.setField(collector, "etlBatchRepository", etlBatchRepository);
        ReflectionTestUtils.setField(collector, "etlWorkflowRepository", etlWorkflowRepository);
        ReflectionTestUtils.setField(collector, "etlWorkflowRunRepository",
                etlWorkflowRunRepository);
        ReflectionTestUtils.setField(collector, "etlWorkflowNodeRunRepository",
                etlWorkflowNodeRunRepository);
        ReflectionTestUtils.setField(collector, "properties",
                new com.qqmu.jync.config.SyncProperties());
        lenient().when(migrationTaskRepository.findByEnabledTrue()).thenReturn(new ArrayList<>());
        ReflectionTestUtils.setField(collector, "migrationTaskRepository",
                migrationTaskRepository);
        lenient().when(systemMetrics.snapshot())
                .thenReturn(com.qqmu.jync.service.SystemMetrics.Snapshot.UNKNOWN);
        ReflectionTestUtils.setField(collector, "systemMetrics", systemMetrics);
    }

    @Test
    void aFailedScheduledWorkflowRunBecomesAWorkflowFailureAlert() {
        com.qqmu.jync.model.EtlWorkflow workflow = workflow(3L, "nightly-dag", true);
        when(etlWorkflowRepository.findAllByOrderByNameAsc()).thenReturn(List.of(workflow));
        when(etlWorkflowRunRepository.findLatestTerminalByWorkflowIds(List.of(3L),
                com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING))
                .thenReturn(List.of(workflowRun(3L, 31L,
                        com.qqmu.jync.model.EtlWorkflowRunStatus.FAILED,
                        T0.minus(Duration.ofMinutes(5)))));

        assertThat(collect()).anySatisfy(event -> {
            assertThat(event.category()).isEqualTo(AlertCategory.WORKFLOW_FAILURE);
            assertThat(event.subject()).isEqualTo("nightly-dag");
            assertThat(event.object()).isEqualTo("etl-workflow:3");
        });
    }

    /**
     * A scheduled retry that is currently RUNNING is the newest row by id, but it must not
     * hide the previous FAILED outcome: otherwise every retry of a persistently failing
     * workflow clears the state (a false recovery) and re-announces the failure, minute after
     * minute. The alert rules therefore look at the latest terminal run, like the task and
     * batch rules keep {@code lastRunSuccess} until the new run finishes.
     */
    @Test
    void aRunningRetryDoesNotHideThePreviousFailure() {
        com.qqmu.jync.model.EtlWorkflow workflow = workflow(3L, "nightly-dag", true);
        when(etlWorkflowRepository.findAllByOrderByNameAsc()).thenReturn(List.of(workflow));
        when(etlWorkflowRunRepository.findLatestTerminalByWorkflowIds(List.of(3L),
                com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING))
                .thenReturn(List.of(workflowRun(3L, 31L,
                        com.qqmu.jync.model.EtlWorkflowRunStatus.FAILED,
                        T0.minus(Duration.ofMinutes(5)))));

        assertThat(collect()).anySatisfy(event ->
                assertThat(event.category()).isEqualTo(AlertCategory.WORKFLOW_FAILURE));
        // The decision must not fall back to the all-statuses query (the RUNNING retry).
        org.mockito.Mockito.verify(etlWorkflowRunRepository,
                org.mockito.Mockito.never()).findLatestByWorkflowIds(any());
    }

    @Test
    void aScheduledWorkflowWithoutARecentRunBecomesNotRunning() {
        com.qqmu.jync.model.EtlWorkflow workflow = workflow(3L, "nightly-dag", true);
        when(etlWorkflowRepository.findAllByOrderByNameAsc()).thenReturn(List.of(workflow));
        when(etlWorkflowRunRepository.findLatestTerminalByWorkflowIds(List.of(3L),
                com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING))
                .thenReturn(List.of(workflowRun(3L, 30L,
                        com.qqmu.jync.model.EtlWorkflowRunStatus.SUCCESS,
                        T0.minus(Duration.ofHours(30)))));

        assertThat(collect()).anySatisfy(event -> {
            assertThat(event.category()).isEqualTo(AlertCategory.WORKFLOW_NOT_RUNNING);
            assertThat(event.object()).isEqualTo("etl-workflow:3");
        });
        assertThat(collect()).extracting(AlertEvent::category)
                .doesNotContain(AlertCategory.WORKFLOW_FAILURE);
    }

    /**
     * A brand-new scheduled workflow has simply not had its first fire yet; the grouped query
     * returns no run for it, and that must not read as "quietly stopped" — the same rule the
     * task and batch collectors apply to never-run schedulers.
     */
    @Test
    void aNeverRunScheduledWorkflowStaysQuiet() {
        com.qqmu.jync.model.EtlWorkflow workflow = workflow(3L, "brand-new", true);
        when(etlWorkflowRepository.findAllByOrderByNameAsc()).thenReturn(List.of(workflow));
        when(etlWorkflowRunRepository.findLatestTerminalByWorkflowIds(List.of(3L),
                com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING))
                .thenReturn(List.of());

        assertThat(collect()).extracting(AlertEvent::category)
                .doesNotContain(AlertCategory.WORKFLOW_NOT_RUNNING,
                        AlertCategory.WORKFLOW_FAILURE);
    }

    @Test
    void aCanceledOrFreshSuccessfulWorkflowRunRaisesNothing() {
        com.qqmu.jync.model.EtlWorkflow canceled = workflow(3L, "canceled-dag", true);
        com.qqmu.jync.model.EtlWorkflow healthy = workflow(4L, "healthy-dag", true);
        com.qqmu.jync.model.EtlWorkflow manual = workflow(5L, "manual-dag", false);
        when(etlWorkflowRepository.findAllByOrderByNameAsc())
                .thenReturn(List.of(canceled, healthy, manual));
        when(etlWorkflowRunRepository.findLatestTerminalByWorkflowIds(List.of(3L, 4L),
                com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING))
                .thenReturn(List.of(
                        workflowRun(3L, 31L,
                                com.qqmu.jync.model.EtlWorkflowRunStatus.CANCELED,
                                T0.minus(Duration.ofMinutes(5))),
                        workflowRun(4L, 41L,
                                com.qqmu.jync.model.EtlWorkflowRunStatus.SUCCESS,
                                T0.minus(Duration.ofMinutes(5)))));

        // The manual workflow is never queried (not enabled+cron) and raises nothing;
        // a cancel is the operator's own doing; a fresh success is healthy.
        assertThat(collect()).extracting(AlertEvent::category)
                .doesNotContain(AlertCategory.WORKFLOW_FAILURE,
                        AlertCategory.WORKFLOW_NOT_RUNNING);
    }

    private static com.qqmu.jync.model.EtlWorkflow workflow(Long id, String name,
                                                            boolean scheduled) {
        com.qqmu.jync.model.EtlWorkflow workflow = new com.qqmu.jync.model.EtlWorkflow();
        workflow.setId(id);
        workflow.setName(name);
        workflow.setEnabled(scheduled);
        workflow.setCronExpression(scheduled ? "0 0 3 * * *" : null);
        return workflow;
    }

    private static com.qqmu.jync.model.EtlWorkflowRun workflowRun(
            Long workflowId, Long runId,
            com.qqmu.jync.model.EtlWorkflowRunStatus status, Instant startedAt) {
        com.qqmu.jync.model.EtlWorkflowRun run = new com.qqmu.jync.model.EtlWorkflowRun();
        run.setId(runId);
        run.setWorkflowId(workflowId);
        run.setStatus(status);
        run.setStartedAt(startedAt);
        return run;
    }

    @Test
    void aFailedScheduledEtlTaskBecomesAnEtlFailureAlert() {
        EtlTaskRepository.EtlAlertView task = alertView(7L, "orders", true, "0 0 3 * * *",
                T0.minus(Duration.ofMinutes(5)), false, "FAILED side=TARGET error=denied");
        when(etlTaskRepository.findAllForAlerting()).thenReturn(List.of(task));

        assertThat(collect()).anySatisfy(event -> {
            assertThat(event.category()).isEqualTo(AlertCategory.ETL_FAILURE);
            assertThat(event.subject()).isEqualTo("orders");
            assertThat(event.object()).isEqualTo("etl:7");
        });
    }

    @Test
    void anOperatorCancelIsNotReportedAsAnEtlFailure() {
        EtlTaskRepository.EtlAlertView task = alertView(7L, "orders", true, "0 0 3 * * *",
                T0.minus(Duration.ofMinutes(5)), false,
                "CANCELED read=5 written=2 error=error.etl.cancelled");
        when(etlTaskRepository.findAllForAlerting()).thenReturn(List.of(task));

        assertThat(collect()).extracting(AlertEvent::category)
                .doesNotContain(AlertCategory.ETL_FAILURE);
    }

    @Test
    void aNearlyFullMetadataVolumeIsAlerted() {
        when(systemMetrics.snapshot()).thenReturn(
                new com.qqmu.jync.service.SystemMetrics.Snapshot(
                        0, 0, 1, 0, 0, 0, 0, 95, 100, "/data"));

        assertThat(collect()).anySatisfy(event -> {
            assertThat(event.category()).isEqualTo(AlertCategory.DISK_PRESSURE);
            assertThat(event.subject()).isEqualTo("/data");
        });
    }

    @Test
    void aFailedMigrationTaskBecomesAMigrationFailureAlert() {
        com.qqmu.jync.model.MigrationTask task = migrationTask(9L, "mig-orders", true,
                "0 0 2 * * *", T0.minus(Duration.ofMinutes(10)), false,
                "FAILED indices=1/3 message=duplicate key");
        when(migrationTaskRepository.findByEnabledTrue()).thenReturn(List.of(task));

        assertThat(collect()).anySatisfy(event -> {
            assertThat(event.category()).isEqualTo(AlertCategory.MIGRATION_FAILURE);
            assertThat(event.subject()).isEqualTo("mig-orders");
            assertThat(event.object()).isEqualTo("migration:9");
        });
    }

    @Test
    void anOperatorCancelIsNotReportedAsAMigrationFailure() {
        com.qqmu.jync.model.MigrationTask task = migrationTask(9L, "mig-orders", true,
                "0 0 2 * * *", T0.minus(Duration.ofMinutes(10)), false,
                "CANCELLED indices=1/3");
        when(migrationTaskRepository.findByEnabledTrue()).thenReturn(List.of(task));

        assertThat(collect()).extracting(AlertEvent::category)
                .doesNotContain(AlertCategory.MIGRATION_FAILURE);
    }

    @Test
    void aScheduledMigrationThatHasNotSucceededIsReportedAsNotRunning() {
        com.qqmu.jync.model.MigrationTask task = migrationTask(9L, "mig-orders", true,
                "0 0 2 * * *", T0.minus(Duration.ofHours(30)), true, "SUCCESS indices=3/3");
        when(migrationTaskRepository.findByEnabledTrue()).thenReturn(List.of(task));

        assertThat(collect()).anySatisfy(event -> {
            assertThat(event.category()).isEqualTo(AlertCategory.MIGRATION_NOT_RUNNING);
            assertThat(event.object()).isEqualTo("migration:9");
        });
    }

    private static com.qqmu.jync.model.MigrationTask migrationTask(
            Long id, String name, boolean enabled, String cron, Instant lastRunTime,
            boolean lastRunSuccess, String lastRunResult) {
        com.qqmu.jync.model.MigrationTask task = new com.qqmu.jync.model.MigrationTask();
        task.setId(id);
        task.setName(name);
        task.setEnabled(enabled);
        task.setCronExpression(cron);
        task.setLastRunTime(lastRunTime);
        task.setLastRunSuccess(lastRunSuccess);
        task.setLastRunResult(lastRunResult);
        return task;
    }

    private static EtlTaskRepository.EtlAlertView alertView(Long id, String name, boolean enabled,
                                                            String cron, Instant lastRunTime,
                                                            boolean lastRunSuccess,
                                                            String lastRunResult) {
        EtlTaskRepository.EtlAlertView view = mock(EtlTaskRepository.EtlAlertView.class);
        lenient().when(view.getId()).thenReturn(id);
        lenient().when(view.getName()).thenReturn(name);
        lenient().when(view.getEnabled()).thenReturn(enabled);
        lenient().when(view.getCronExpression()).thenReturn(cron);
        lenient().when(view.getLastRunTime()).thenReturn(lastRunTime);
        lenient().when(view.getLastRunSuccess()).thenReturn(lastRunSuccess);
        lenient().when(view.getLastRunResult()).thenReturn(lastRunResult);
        return view;
    }

    private static Project project(long id, String name) {
        Project project = new Project();
        project.setId(id);
        project.setName(name);
        project.setEnabled(true);
        return project;
    }

    private static ChangeLog failure(long projectId, ObjectType type, String object,
                                     ChangeType changeType, Instant at) {
        ChangeLog row = new ChangeLog();
        row.setProjectId(projectId);
        row.setObjectType(type);
        row.setObjectName(object);
        row.setChangeType(changeType);
        row.setSuccess(changeType != ChangeType.ERROR);
        row.setOccurredAt(at);
        return row;
    }

    private static SyncTask task(long projectId, TaskStatus status, String result) {
        SyncTask task = new SyncTask();
        task.setProjectId(projectId);
        task.setStatus(status);
        task.setLastSyncResult(result);
        return task;
    }

    private List<AlertEvent> collect() {
        return collect(Locale.SIMPLIFIED_CHINESE);
    }

    /**
     * Drift detection and targeted repairs read the same five-minute INFO window. Running the
     * query twice per evaluation doubled the work for one identical result.
     */
    @Test
    void theInfoWindowIsReadOncePerCollection() {
        when(changeLogRepository.findByChangeTypeAndOccurredAtAfter(eq(ChangeType.INFO), any()))
                .thenReturn(List.of());

        collector.collect(Locale.SIMPLIFIED_CHINESE);

        org.mockito.Mockito.verify(changeLogRepository, org.mockito.Mockito.times(1))
                .findByChangeTypeAndOccurredAtAfter(eq(ChangeType.INFO), any());
    }

    private List<AlertEvent> collect(Locale locale) {
        return collector.collect(locale);
    }

    private static AlertEvent only(List<AlertEvent> events, com.qqmu.jync.model.AlertCategory
            category) {
        List<AlertEvent> matching = new ArrayList<>();
        for (AlertEvent event : events) {
            if (event.category() == category) {
                matching.add(event);
            }
        }
        assertThat(matching).as(category.name()).hasSize(1);
        return matching.get(0);
    }

    @Test
    void skippedCdcDdlIsAnnouncedOnlyWhenTheCounterGrows() {
        Project project = project(3L, "ag_jhxy");
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(project));
        when(cdcManager.strategyOf(project)).thenReturn(CaptureStrategy.BINLOG_CDC);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        stats.setConnected(true);
        stats.addSkippedDdl(2);
        when(cdcManager.statsFor(3L)).thenReturn(stats);

        AlertEvent first = only(collect(), com.qqmu.jync.model.AlertCategory.DDL_SKIPPED);
        assertThat(first.detailKey()).isEqualTo("alert.detail.ddlSkipped");
        assertThat(first.detailArgs()[0]).isEqualTo(2L);
        assertThat(first.detailArgs()[1]).isEqualTo(2L);

        // The same cumulative count must not be announced again on the next minute's run.
        assertThat(collect()).noneMatch(
                e -> e.category() == com.qqmu.jync.model.AlertCategory.DDL_SKIPPED);

        stats.addSkippedDdl(1);
        AlertEvent next = only(collect(), com.qqmu.jync.model.AlertCategory.DDL_SKIPPED);
        assertThat(next.detailArgs()[0]).isEqualTo(1L);
        assertThat(next.detailArgs()[1]).isEqualTo(3L);
    }

    @Test
    void aRestartedConsumerReArmsTheDdlRule() {
        Project project = project(3L, "ag_jhxy");
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(project));
        when(cdcManager.strategyOf(project)).thenReturn(CaptureStrategy.BINLOG_CDC);
        CdcRuntimeStats before = new CdcRuntimeStats();
        before.setConnected(true);
        before.addSkippedDdl(5);
        CdcRuntimeStats after = new CdcRuntimeStats();
        after.setConnected(true);
        after.addSkippedDdl(1);
        when(cdcManager.statsFor(3L)).thenReturn(before, after);

        only(collect(), com.qqmu.jync.model.AlertCategory.DDL_SKIPPED);
        AlertEvent restarted = only(collect(), com.qqmu.jync.model.AlertCategory.DDL_SKIPPED);
        assertThat(restarted.detailArgs()[0]).isEqualTo(1L);
    }

    @Test
    void threeFailuresOfTheSameTableBecomeOneSyncFailureEvent() {
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(project(1L, "orders")));
        when(projectRepository.findAllById(any())).thenReturn(List.of(project(1L, "orders")));
        when(changeLogRepository.findBySuccessFalseAndOccurredAtAfter(any())).thenReturn(List.of(
                failure(1L, ObjectType.DATA, "ORDERS", ChangeType.ERROR, T0.minusSeconds(60)),
                failure(1L, ObjectType.DATA, "ORDERS", ChangeType.ERROR, T0.minusSeconds(30)),
                failure(1L, ObjectType.TABLE, "orders", ChangeType.ERROR, T0.minusSeconds(10)),
                // A second table with too few failures must stay quiet.
                failure(1L, ObjectType.DATA, "ITEMS", ChangeType.ERROR, T0.minusSeconds(5))));

        AlertEvent event = only(collect(), com.qqmu.jync.model.AlertCategory.SYNC_FAILURE);

        // Case-insensitive: the log may spell the table the way the driver reported it.
        assertThat(event.object()).isEqualTo("ORDERS");
        assertThat(event.subject()).isEqualTo("orders");
        assertThat(event.detailKey()).isEqualTo("alert.detail.syncFailure");
        assertThat(event.detailArgs()[0]).isEqualTo(3);
    }

    @Test
    void aFullTablespaceGetsItsOwnSyncFailureWording() {
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(project(1L, "orders")));
        when(projectRepository.findAllById(any())).thenReturn(List.of(project(1L, "orders")));
        ChangeLog first = failure(1L, ObjectType.DATA, "ORDERS", ChangeType.ERROR,
                T0.minusSeconds(60));
        first.setErrorDetail("ORA-01653: unable to extend table APP.ORDERS by 8192 in"
                + " tablespace ORDERS");
        ChangeLog second = failure(1L, ObjectType.DATA, "ORDERS", ChangeType.ERROR,
                T0.minusSeconds(30));
        second.setErrorDetail("ORA-01653: unable to extend table APP.ORDERS by 8192 in"
                + " tablespace ORDERS");
        ChangeLog third = failure(1L, ObjectType.DATA, "ORDERS", ChangeType.ERROR,
                T0.minusSeconds(10));
        third.setErrorDetail("ORA-01653: unable to extend table APP.ORDERS by 8192 in"
                + " tablespace ORDERS");
        when(changeLogRepository.findBySuccessFalseAndOccurredAtAfter(any()))
                .thenReturn(List.of(first, second, third));

        AlertEvent event = only(collect(), com.qqmu.jync.model.AlertCategory.SYNC_FAILURE);

        assertThat(event.detailKey()).isEqualTo("alert.detail.syncFailureSpace");
        assertThat(event.detailArgs()[2]).asString().contains("ORA-01653");
    }

    @Test
    void cycleLevelErrorsAreNotTableFailures() {
        when(changeLogRepository.findBySuccessFalseAndOccurredAtAfter(any())).thenReturn(List.of(
                failure(1L, ObjectType.PROJECT, "orders", ChangeType.ERROR, T0.minusSeconds(60)),
                failure(1L, ObjectType.PROJECT, "orders", ChangeType.ERROR, T0.minusSeconds(30)),
                failure(1L, ObjectType.PROJECT, "orders", ChangeType.ERROR, T0.minusSeconds(10))));

        assertThat(collect()).noneMatch(
                e -> e.category() == com.qqmu.jync.model.AlertCategory.SYNC_FAILURE);
    }

    @Test
    void aStuckPollingCycleIsReported() {
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(project(1L, "orders")));
        when(cdcManager.strategyOf(any())).thenReturn(CaptureStrategy.POLLING);
        when(projectService.isScheduled(1L)).thenReturn(true);
        when(projectService.activeCycle(1L)).thenReturn(new ProjectService.CycleView(
                true, null, null, 35, true, 30));

        AlertEvent event = only(collect(), com.qqmu.jync.model.AlertCategory.POLL_STUCK);

        assertThat(event.detailKey()).isEqualTo("alert.detail.pollStuck");
        assertThat(event.detailArgs()).containsExactly(35L, 30L);
    }

    @Test
    void anEnabledPollingProjectWithoutAScheduleIsReported() {
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(project(1L, "orders")));
        when(cdcManager.strategyOf(any())).thenReturn(CaptureStrategy.POLLING);
        when(projectService.isScheduled(1L)).thenReturn(false);

        AlertEvent event = only(collect(),
                com.qqmu.jync.model.AlertCategory.PROJECT_NOT_RUNNING);

        assertThat(event.detailKey()).isEqualTo("alert.detail.projectNotRunning");
    }

    @Test
    void aKafkaSourceProjectIsNotReportedAsNotScheduled() {
        Project mq = project(2L, "orders-mq");
        mq.setSourceKind(com.qqmu.jync.model.SyncSourceKind.KAFKA);
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(mq));
        when(cdcManager.strategyOf(any())).thenReturn(CaptureStrategy.POLLING);

        assertThat(collect()).noneMatch(e -> e.category()
                == com.qqmu.jync.model.AlertCategory.PROJECT_NOT_RUNNING);
    }

    @Test
    void aParkedCdcProjectIsReportedInsteadOfAMissingSchedule() {
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(project(1L, "orders")));
        when(cdcManager.strategyOf(any())).thenReturn(CaptureStrategy.LOGMINER_CDC);
        when(projectService.findTasks(any())).thenReturn(
                Map.of(1L, task(1L, TaskStatus.ERROR, "README: fatal stream failure")));

        List<AlertEvent> events = collect();

        AlertEvent event = only(events, com.qqmu.jync.model.AlertCategory.CDC_STOPPED);
        assertThat(event.detailKey()).isEqualTo("alert.detail.cdcParked");
        assertThat(String.valueOf(event.detailArgs()[0])).contains("fatal stream failure");
        // A CDC project is expected to have no polling schedule; that is not "not running".
        assertThat(events).noneMatch(
                e -> e.category() == com.qqmu.jync.model.AlertCategory.PROJECT_NOT_RUNNING);
    }

    /**
     * The alert body used to repeat the internal verdict verbatim ("APPLY_STRIKE_OUT: ...").
     * It now uses the same wording as the change-log page and appends the recovery hint, while
     * the stored task text (and therefore the dedupe key) is untouched.
     */
    @Test
    void aParkedCdcAlertTranslatesTheVerdictAndAddsTheRecoveryHint() {
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(project(1L, "orders")));
        when(cdcManager.strategyOf(any())).thenReturn(CaptureStrategy.BINLOG_CDC);
        String stored = "APPLY_STRIKE_OUT: No operations allowed after statement closed.";
        when(projectService.findTasks(any())).thenReturn(
                Map.of(1L, task(1L, TaskStatus.ERROR, stored)));
        org.springframework.context.support.ResourceBundleMessageSource source =
                new org.springframework.context.support.ResourceBundleMessageSource();
        source.setBasenames("i18n/messages");
        source.setDefaultEncoding("UTF-8");
        source.setFallbackToSystemLocale(false);
        ReflectionTestUtils.setField(collector, "changeLogDetailsLocalizer",
                new ChangeLogDetailsLocalizer(source));

        AlertEvent event = only(collect(), AlertCategory.CDC_STOPPED);
        String detail = String.valueOf(event.detailArgs()[0]);

        assertThat(detail).startsWith("写入连续失败");
        assertThat(detail).contains("连接已被目标库或连接池关闭");
        assertThat(detail).contains("wait_timeout");
    }

    @Test
    void aTransientCdcDisconnectNeedsThreeObservations() {
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(project(1L, "orders")));
        when(cdcManager.strategyOf(any())).thenReturn(CaptureStrategy.PG_LOGICAL_CDC);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        stats.setConnected(false);
        stats.setLastError("connection reset");
        when(cdcManager.statsFor(1L)).thenReturn(stats);

        assertThat(collect()).noneMatch(
                e -> e.category() == com.qqmu.jync.model.AlertCategory.CDC_STOPPED);
        clock.advance(Duration.ofMinutes(1));
        assertThat(collect()).noneMatch(
                e -> e.category() == com.qqmu.jync.model.AlertCategory.CDC_STOPPED);
        clock.advance(Duration.ofMinutes(1));

        AlertEvent event = only(collect(), com.qqmu.jync.model.AlertCategory.CDC_STOPPED);
        assertThat(event.detailKey()).isEqualTo("alert.detail.cdcDisconnected");
    }

    /**
     * A parked project and a dropped consumer are the same incident. Both events used the empty
     * object key, so the evaluator's map kept only the later one — the disconnected text
     * replaced the parked message that carries the reason.
     */
    @Test
    void aParkedProjectDoesNotAlsoReportADroppedConsumer() {
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(project(1L, "orders")));
        when(cdcManager.strategyOf(any())).thenReturn(CaptureStrategy.BINLOG_CDC);
        when(projectService.findTasks(any())).thenReturn(
                Map.of(1L, task(1L, TaskStatus.ERROR, "park: fatal stream failure")));
        CdcRuntimeStats stats = new CdcRuntimeStats();
        stats.setConnected(false);
        stats.setLastError("connection reset");
        when(cdcManager.statsFor(1L)).thenReturn(stats);

        for (int minute = 0; minute < 3; minute++) {
            AlertEvent event = only(collect(),
                    com.qqmu.jync.model.AlertCategory.CDC_STOPPED);
            assertThat(event.detailKey()).isEqualTo("alert.detail.cdcParked");
            clock.advance(Duration.ofMinutes(1));
        }
    }

    @Test
    void aLiveLaggingCdcStreamIsReportedAfterThreeObservations() {
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(project(1L, "orders")));
        when(cdcManager.strategyOf(any())).thenReturn(CaptureStrategy.BINLOG_CDC);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        stats.setConnected(true);
        // Simulate an event from before this connection? No: it must be after the connection
        // to count as current lag. Move the connection start back, then apply an older event.
        org.springframework.test.util.ReflectionTestUtils.setField(stats, "connectedAtMillis",
                System.currentTimeMillis() - 300_000L);
        stats.touchEvent(System.currentTimeMillis() - 200_000L);
        when(cdcManager.statsFor(1L)).thenReturn(stats);

        assertThat(collect()).noneMatch(
                e -> e.category() == com.qqmu.jync.model.AlertCategory.CDC_LAG);
        clock.advance(Duration.ofMinutes(1));
        assertThat(collect()).noneMatch(
                e -> e.category() == com.qqmu.jync.model.AlertCategory.CDC_LAG);
        clock.advance(Duration.ofMinutes(1));

        AlertEvent event = only(collect(),
                com.qqmu.jync.model.AlertCategory.CDC_LAG);
        assertThat(event.detailKey()).isEqualTo("alert.detail.cdcLag");
        assertThat(((Number) event.detailArgs()[0]).longValue()).isGreaterThan(120L);
    }

    @Test
    void aHighPgSlotBacklogIsReported() {
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(project(1L, "orders")));
        when(cdcManager.strategyOf(any())).thenReturn(CaptureStrategy.PG_LOGICAL_CDC);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        stats.setConnected(true);
        stats.recordRetainedWal(5L * 1024 * 1024 * 1024, 4L * 1024 * 1024 * 1024);
        when(cdcManager.statsFor(1L)).thenReturn(stats);

        AlertEvent event = only(collect(),
                com.qqmu.jync.model.AlertCategory.PG_SLOT_BACKLOG);

        assertThat(event.detailKey()).isEqualTo("alert.detail.pgSlotBacklog");
        assertThat(event.detailArgs()[0]).isEqualTo(stats.getRetainedWalLabel());
    }

    @Test
    void aRowCountAuditEntryBecomesADataDriftEvent() {
        when(projectRepository.findAllById(any())).thenReturn(List.of(project(1L, "orders")));
        ChangeLog drift = failure(1L, ObjectType.DATA, "ORDERS", ChangeType.INFO,
                T0.minusSeconds(60));
        drift.setDetails("Row count audit: target is missing 4 row(s) already marked as synced");
        ChangeLog unrelated = failure(1L, ObjectType.DATA, "ITEMS", ChangeType.INFO,
                T0.minusSeconds(30));
        unrelated.setDetails("Loaded 12 row(s)");
        when(changeLogRepository.findByChangeTypeAndOccurredAtAfter(any(), any()))
                .thenReturn(List.of(drift, unrelated));

        AlertEvent event = only(collect(), com.qqmu.jync.model.AlertCategory.DATA_DRIFT);

        assertThat(event.object()).isEqualTo("ORDERS");
        assertThat(event.occurredAt()).isEqualTo(drift.getOccurredAt());
        assertThat(event.detailKey()).isEqualTo("alert.detail.dataDrift");
    }

    /**
     * The usual repair path folds the audit into the reload entry as a trailing cause, so the
     * details start with the load counts, not with the audit. Matching only a leading prefix
     * lost the most common drift alert.
     */
    @Test
    void aRepairFoldedIntoAReloadEntryBecomesADataDriftEvent() {
        when(projectRepository.findAllById(any())).thenReturn(List.of(project(1L, "orders")));
        ChangeLog reload = failure(1L, ObjectType.DATA, "ORDERS", ChangeType.INSERT,
                T0.minusSeconds(60));
        reload.setDetails("51 row(s) inserted (51 scanned) — row count audit: target was missing"
                + " 4 row(s) already marked as synced (source 55 vs target 51 at or below"
                + " cursor 42); cursor cleared and the table reloaded");
        when(changeLogRepository.findByChangeTypeAndOccurredAtAfter(any(), any()))
                .thenReturn(List.of(reload));

        AlertEvent event = only(collect(), com.qqmu.jync.model.AlertCategory.DATA_DRIFT);

        assertThat(event.object()).isEqualTo("ORDERS");
    }

    /**
     * A target holding rows the source deleted is drift too, but nothing was repaired — the
     * polling window simply cannot see the deletes. It must not reuse the repair wording
     * ("automatically repaired"), or the alert lies about what happened.
     */
    @Test
    void aSurplusAuditEntryBecomesItsOwnDataDriftEvent() {
        when(projectRepository.findAllById(any())).thenReturn(List.of(project(1L, "orders")));
        ChangeLog surplus = failure(1L, ObjectType.DATA, "ORDERS", ChangeType.INFO,
                T0.minusSeconds(60));
        surplus.setDetails("Row count audit: target has 1 row(s) more than the source (source 455"
                + " vs target 456 at or below cursor 42). Timestamp / identity polling cannot"
                + " see physical deletes, so these rows stay on the target until deletion sync"
                + " or log-based CDC removes them.");
        when(changeLogRepository.findByChangeTypeAndOccurredAtAfter(any(), any()))
                .thenReturn(List.of(surplus));

        AlertEvent event = only(collect(), com.qqmu.jync.model.AlertCategory.DATA_DRIFT);

        assertThat(event.object()).isEqualTo("ORDERS");
        assertThat(event.detailKey()).isEqualTo("alert.detail.dataSurplus");
        assertThat(event.detailArgs()[0]).isEqualTo("ORDERS");
        assertThat(event.detailArgs()[1]).isEqualTo(1L);
    }

    /**
     * The content audit reports rows whose count is right but whose values differ. It is drift
     * too, but not a row-count repair: saying "automatically repaired" would be false, and the
     * row-count wording is tied to an action this audit deliberately does not take.
     */
    @Test
    void aContentAuditMismatchBecomesAContentDriftEvent() {
        when(projectRepository.findAllById(any())).thenReturn(List.of(project(1L, "orders")));
        ChangeLog drift = failure(1L, ObjectType.TABLE, "ORDERS", ChangeType.INFO,
                T0.minusSeconds(60));
        drift.setDetails("Content audit: table ORDERS: 50 sampled, 3 row(s) differ"
                + " (columns: NAME, FLAG)");
        when(changeLogRepository.findByChangeTypeAndOccurredAtAfter(any(), any()))
                .thenReturn(List.of(drift));

        AlertEvent event = only(collect(), com.qqmu.jync.model.AlertCategory.DATA_DRIFT);

        assertThat(event.object()).isEqualTo("ORDERS");
        assertThat(event.detailKey()).isEqualTo("alert.detail.contentDrift");
        assertThat(event.detailArgs()[0]).isEqualTo("ORDERS");
        assertThat(event.detailArgs()[1]).isEqualTo(3L);
    }

    @Test
    void aContentAuditEntryIsNotReportedAsARowCountRepair() {
        when(projectRepository.findAllById(any())).thenReturn(List.of(project(1L, "orders")));
        ChangeLog drift = failure(1L, ObjectType.TABLE, "ORDERS", ChangeType.INFO,
                T0.minusSeconds(60));
        drift.setDetails("Content audit: table ORDERS: 50 sampled, 3 row(s) differ"
                + " (columns: NAME)");
        ChangeLog ordinary = failure(1L, ObjectType.TABLE, "ITEMS", ChangeType.INFO,
                T0.minusSeconds(30));
        ordinary.setDetails("50 row(s) inserted");
        when(changeLogRepository.findByChangeTypeAndOccurredAtAfter(any(), any()))
                .thenReturn(List.of(drift, ordinary));

        AlertEvent event = only(collect(), com.qqmu.jync.model.AlertCategory.DATA_DRIFT);

        assertThat(event.detailKey()).isNotEqualTo("alert.detail.dataDrift");
        assertThat(event.detailKey()).isNotEqualTo("alert.detail.dataSurplus");
    }

    // ── CDC 目标表定向修复 ─────────────────────────────────────────────────────

    private static ChangeLog repair(long projectId, String table, Instant at) {
        ChangeLog row = failure(projectId, ObjectType.TABLE, table, ChangeType.INFO, at);
        row.setDetails(com.qqmu.jync.service.cdc.CdcTargetRepairService.REPAIR_LOG_MARKER
                + "recreated target table " + table + " and reloaded it from the source"
                + " (12 row(s) written); the CDC position was left untouched, so replay"
                + " continues from the same point");
        return row;
    }

    /**
     * A repair the stream performed on its own is exactly the kind of thing an operator must
     * hear about: the target lost a table, and it silently came back. It is an event, not a
     * condition — there is nothing to report as recovered.
     */
    @Test
    void aSuccessfulTargetedRepairBecomesItsOwnEvent() {
        when(projectRepository.findAllById(any())).thenReturn(List.of(project(1L, "orders")));
        ChangeLog repaired = repair(1L, "ORDERS", T0.minusSeconds(60));
        when(changeLogRepository.findByChangeTypeAndOccurredAtAfter(any(), any()))
                .thenReturn(List.of(repaired));

        AlertEvent event = only(collect(),
                com.qqmu.jync.model.AlertCategory.CDC_TARGET_REPAIRED);

        assertThat(event.projectId()).isEqualTo(1L);
        assertThat(event.subject()).isEqualTo("orders");
        assertThat(event.object()).isEqualTo("ORDERS");
        assertThat(event.detailKey()).isEqualTo("alert.detail.cdcTargetRepaired");
        assertThat(event.detailArgs()[0]).isEqualTo("ORDERS");
        assertThat(event.occurredAt()).isEqualTo(repaired.getOccurredAt());
    }

    @Test
    void aRepairEntryIsNotMistakenForDataDrift() {
        ChangeLog repaired = repair(1L, "ORDERS", T0.minusSeconds(60));
        when(changeLogRepository.findByChangeTypeAndOccurredAtAfter(any(), any()))
                .thenReturn(List.of(repaired));

        assertThat(collect()).noneMatch(
                e -> e.category() == com.qqmu.jync.model.AlertCategory.DATA_DRIFT);
    }

    /** One repair is reported once, even when several surfaces wrote the same incident. */
    @Test
    void severalEntriesForOneRepairCollapseToTheNewest() {
        ChangeLog older = repair(1L, "ORDERS", T0.minusSeconds(120));
        older.setDetails(com.qqmu.jync.service.cdc.CdcTargetRepairService.REPAIR_LOG_MARKER
                + "first attempt");
        ChangeLog newest = repair(1L, "ORDERS", T0.minusSeconds(30));
        when(changeLogRepository.findByChangeTypeAndOccurredAtAfter(any(), any()))
                .thenReturn(List.of(older, newest));

        AlertEvent event = only(collect(),
                com.qqmu.jync.model.AlertCategory.CDC_TARGET_REPAIRED);

        assertThat(event.occurredAt()).isEqualTo(newest.getOccurredAt());
    }

    @Test
    void threeFailedHealthChecksAreNeededBeforeAConnectionIsReported() {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(7L);
        config.setName("prod");
        when(databaseConfigService.findAll()).thenReturn(List.of(config));
        when(healthService.check(anyList(), eq(true), any(Duration.class))).thenReturn(List.of(
                new DatabaseHealthService.Health(7L, false, 12, "refused")));

        assertThat(collect()).noneMatch(
                e -> e.category() == com.qqmu.jync.model.AlertCategory.DB_UNHEALTHY);
        clock.advance(Duration.ofMinutes(5));
        assertThat(collect()).noneMatch(
                e -> e.category() == com.qqmu.jync.model.AlertCategory.DB_UNHEALTHY);
        clock.advance(Duration.ofMinutes(5));

        AlertEvent event = only(collect(),
                com.qqmu.jync.model.AlertCategory.DB_UNHEALTHY);
        assertThat(event.subject()).isEqualTo("prod");
        assertThat(event.projectId()).isZero();

        when(healthService.check(anyList(), eq(true), any(Duration.class))).thenReturn(List.of(
                new DatabaseHealthService.Health(7L, true, 3, null)));
        clock.advance(Duration.ofMinutes(5));
        assertThat(collect()).noneMatch(
                e -> e.category() == com.qqmu.jync.model.AlertCategory.DB_UNHEALTHY);
    }

    /**
     * Two broken connections are two incidents. With an empty object both events collapse onto
     * one dedup key ("DB_UNHEALTHY:0:"): only the last connection is announced, and when it
     * recovers its clearance message marks the still-broken one as healed.
     */
    @Test
    void eachUnhealthyConnectionGetsItsOwnAlertKey() {
        DatabaseConfig prod = new DatabaseConfig();
        prod.setId(7L);
        prod.setName("prod");
        DatabaseConfig stage = new DatabaseConfig();
        stage.setId(8L);
        stage.setName("stage");
        when(databaseConfigService.findAll()).thenReturn(List.of(prod, stage));
        when(healthService.check(anyList(), eq(true), any(Duration.class))).thenReturn(List.of(
                new DatabaseHealthService.Health(7L, false, 12, "refused"),
                new DatabaseHealthService.Health(8L, false, 9, "timeout")));

        collect();
        clock.advance(Duration.ofMinutes(5));
        collect();
        clock.advance(Duration.ofMinutes(5));

        List<AlertEvent> unhealthy = collect().stream()
                .filter(e -> e.category() == com.qqmu.jync.model.AlertCategory.DB_UNHEALTHY)
                .toList();
        assertThat(unhealthy).extracting(AlertEvent::subject)
                .containsExactlyInAnyOrder("prod", "stage");
        assertThat(unhealthy).extracting(AlertEvent::dedupKey).doesNotHaveDuplicates();
    }

    /**
     * A probe timeout is reported as an i18n key. The webhook used to carry that key verbatim
     * ("连接探测失败：error.db.health.timeout"); it must read like the connections page instead.
     */
    @Test
    void aHealthMessageThatIsATranslationKeyIsResolvedBeforeItReachesTheAlert() {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(7L);
        config.setName("prod");
        when(databaseConfigService.findAll()).thenReturn(List.of(config));
        when(healthService.check(anyList(), eq(true), any(Duration.class))).thenReturn(List.of(
                new DatabaseHealthService.Health(7L, false, 12, "error.db.health.timeout")));
        when(messages.getMessage(eq("error.db.health.timeout"), any(),
                eq("error.db.health.timeout"), any(Locale.class))).thenReturn("检测超时");

        collect();
        clock.advance(Duration.ofMinutes(5));
        collect();
        clock.advance(Duration.ofMinutes(5));

        AlertEvent event = only(collect(),
                com.qqmu.jync.model.AlertCategory.DB_UNHEALTHY);
        assertThat(event.detailArgs()[0]).isEqualTo("检测超时");
    }

    /**
     * The collector runs in a scheduler thread with no request locale. The language the
     * evaluator passes in (from the alert settings) must reach the message lookup.
     */
    @Test
    void healthMessagesUseTheLocaleTheEvaluatorPasses() {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(7L);
        config.setName("prod");
        when(databaseConfigService.findAll()).thenReturn(List.of(config));
        when(healthService.check(anyList(), eq(true), any(Duration.class))).thenReturn(List.of(
                new DatabaseHealthService.Health(7L, false, 12, "error.db.health.timeout")));
        when(messages.getMessage(eq("error.db.health.timeout"), any(),
                eq("error.db.health.timeout"), eq(Locale.ENGLISH)))
                .thenReturn("Health check timed out");

        collect();
        clock.advance(Duration.ofMinutes(5));
        collect();
        clock.advance(Duration.ofMinutes(5));

        AlertEvent event = only(collect(Locale.ENGLISH),
                com.qqmu.jync.model.AlertCategory.DB_UNHEALTHY);
        assertThat(event.detailArgs()[0]).isEqualTo("Health check timed out");
    }

    /** Driver text is not a translation key: an unresolved lookup leaves it untouched. */
    @Test
    void aDriverMessageIsNeverReplacedByATranslation() {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(7L);
        config.setName("prod");
        when(databaseConfigService.findAll()).thenReturn(List.of(config));
        when(healthService.check(anyList(), eq(true), any(Duration.class))).thenReturn(List.of(
                new DatabaseHealthService.Health(7L, false, 12, "Connection refused")));
        when(messages.getMessage(eq("Connection refused"), any(),
                eq("Connection refused"), any(Locale.class))).thenReturn(null);

        collect();
        clock.advance(Duration.ofMinutes(5));
        collect();
        clock.advance(Duration.ofMinutes(5));

        AlertEvent event = only(collect(),
                com.qqmu.jync.model.AlertCategory.DB_UNHEALTHY);
        assertThat(event.detailArgs()[0]).isEqualTo("Connection refused");
    }

    @Test
    void oneBrokenSignalSourceDoesNotHideTheOthers() {
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(project(1L, "orders")));
        when(cdcManager.strategyOf(any())).thenThrow(new IllegalStateException("bad config"));
        when(changeLogRepository.findBySuccessFalseAndOccurredAtAfter(any())).thenReturn(List.of(
                failure(1L, ObjectType.DATA, "ORDERS", ChangeType.ERROR, T0.minusSeconds(60)),
                failure(1L, ObjectType.DATA, "ORDERS", ChangeType.ERROR, T0.minusSeconds(30)),
                failure(1L, ObjectType.DATA, "ORDERS", ChangeType.ERROR, T0.minusSeconds(10))));

        only(collect(), com.qqmu.jync.model.AlertCategory.SYNC_FAILURE);
    }

    @Test
    void aFreshApplicationHealthCheckDoesNotDialOnEveryEvaluation() {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(7L);
        config.setName("prod");
        when(databaseConfigService.findAll()).thenReturn(List.of(config));

        collect();
        clock.advance(Duration.ofMinutes(1));
        collect();

        // Two evaluations inside the five-minute probe interval dial once.
        org.mockito.Mockito.verify(healthService, org.mockito.Mockito.times(1))
                .check(anyList(), eq(true), any(Duration.class));
    }

    private static final class MutableClock extends Clock {
        private Instant now;

        private MutableClock(Instant now) {
            this.now = now;
        }

        void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
    @Test
    void aRunningWorkflowWithoutNodeProgressBecomesWorkflowStuck() {
        com.qqmu.jync.model.EtlWorkflow workflow = workflow(3L, "nightly-dag", true);
        when(etlWorkflowRepository.findAllByOrderByNameAsc()).thenReturn(List.of(workflow));
        when(etlWorkflowRunRepository.findByStatus(
                com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING))
                .thenReturn(List.of(workflowRun(3L, 77L,
                        com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING,
                        T0.minus(Duration.ofMinutes(60)))));
        when(etlWorkflowRunRepository.findLatestTerminalByWorkflowIds(List.of(3L),
                com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING))
                .thenReturn(List.of());
        com.qqmu.jync.model.EtlWorkflowNodeRun node =
                new com.qqmu.jync.model.EtlWorkflowNodeRun();
        node.setId(1L);
        node.setRunId(77L);
        node.setNodeId(1L);
        node.setTaskId(1L);
        node.setStatus(com.qqmu.jync.model.EtlWorkflowNodeStatus.RUNNING);
        node.setStartedAt(T0.minus(Duration.ofMinutes(50)));
        when(etlWorkflowNodeRunRepository.findByRunIdOrderByIdAsc(77L))
                .thenReturn(List.of(node));

        AlertEvent event = only(collect(), AlertCategory.WORKFLOW_STUCK);

        assertThat(event.subject()).isEqualTo("nightly-dag");
        assertThat(event.detailKey()).isEqualTo("alert.detail.workflowStuck");
        assertThat(event.detailArgs()).containsExactly(77L, 50L, 30L);
    }

    @Test
    void aRunningWorkflowWithRecentNodeProgressIsNotStuck() {
        com.qqmu.jync.model.EtlWorkflow workflow = workflow(3L, "nightly-dag", true);
        when(etlWorkflowRepository.findAllByOrderByNameAsc()).thenReturn(List.of(workflow));
        when(etlWorkflowRunRepository.findByStatus(
                com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING))
                .thenReturn(List.of(workflowRun(3L, 77L,
                        com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING,
                        T0.minus(Duration.ofMinutes(60)))));
        when(etlWorkflowRunRepository.findLatestTerminalByWorkflowIds(List.of(3L),
                com.qqmu.jync.model.EtlWorkflowRunStatus.RUNNING))
                .thenReturn(List.of());
        com.qqmu.jync.model.EtlWorkflowNodeRun node =
                new com.qqmu.jync.model.EtlWorkflowNodeRun();
        node.setRunId(77L);
        node.setStatus(com.qqmu.jync.model.EtlWorkflowNodeStatus.SUCCESS);
        node.setStartedAt(T0.minus(Duration.ofMinutes(10)));
        node.setFinishedAt(T0.minus(Duration.ofMinutes(5)));
        when(etlWorkflowNodeRunRepository.findByRunIdOrderByIdAsc(77L))
                .thenReturn(List.of(node));

        assertThat(collect()).noneMatch(e -> e.category() == AlertCategory.WORKFLOW_STUCK);
    }

    @Test
    void aLogMinerArchiveFloorNearThePositionIsReportedAsLogRetentionRisk() {
        Project project = project(1L, "orders");
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(project));
        when(cdcManager.strategyOf(project)).thenReturn(CaptureStrategy.LOGMINER_CDC);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        stats.setConnected(true);
        stats.recordPositionScn(1_000_000L);
        stats.recordArchiveFloor(1_000_100L, 1_000_000L, null, 5_000_000L);
        when(cdcManager.statsFor(1L)).thenReturn(stats);

        AlertEvent event = only(collect(), AlertCategory.CDC_LOG_RETENTION);

        assertThat(event.detailKey())
                .isEqualTo("alert.detail.cdcLogRetentionArchiveCritical");
        assertThat(event.detailArgs()).containsExactly(1_000_100L, 1_000_000L);
    }

    @Test
    void aShortSqlServerCleanupRetentionIsReportedAsLogRetentionRisk() {
        Project project = project(1L, "orders");
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(project));
        when(cdcManager.strategyOf(project)).thenReturn(CaptureStrategy.SQLSERVER_CDC);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        stats.setConnected(true);
        stats.recordCdcCleanupRetentionMinutes(30);
        when(cdcManager.statsFor(1L)).thenReturn(stats);

        AlertEvent event = only(collect(), AlertCategory.CDC_LOG_RETENTION);

        assertThat(event.detailKey())
                .isEqualTo("alert.detail.cdcLogRetentionSqlServerShort");
        assertThat(event.detailArgs()).containsExactly(30L, 1440L);
    }

    @Test
    void aBinlogRetentionFailureUsesItsOwnCategoryInsteadOfPrereqDrift() {
        com.qqmu.jync.service.cdc.CdcPrereqDriftWatcher watcher =
                mock(com.qqmu.jync.service.cdc.CdcPrereqDriftWatcher.class);
        when(watcher.currentDrift()).thenReturn(Map.of(1L,
                new com.qqmu.jync.service.cdc.CdcPrereqDriftWatcher.Drift(
                        1L, "orders", List.of(
                                com.qqmu.jync.service.cdc.CdcProbeResult.BINLOG_RETENTION),
                        Map.of(com.qqmu.jync.service.cdc.CdcProbeResult.BINLOG_RETENTION,
                                "expire_logs_days=0"))));
        ReflectionTestUtils.setField(collector, "prereqDriftWatcher", watcher);

        List<AlertEvent> events = collect();

        AlertEvent event = only(events, AlertCategory.CDC_LOG_RETENTION);
        assertThat(event.detailKey()).isEqualTo("alert.detail.cdcLogRetentionBinlog");
        assertThat(event.detailArgs()).containsExactly("expire_logs_days=0");
        assertThat(events).noneMatch(e -> e.category() == AlertCategory.CDC_PREREQ_DRIFT);
    }

    @Test
    void anActiveCdcTransactionBufferEscalationIsReported() {
        Project project = project(1L, "orders");
        when(projectRepository.findByEnabledTrue()).thenReturn(List.of(project));
        when(cdcManager.strategyOf(project)).thenReturn(CaptureStrategy.BINLOG_CDC);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        stats.setConnected(true);
        when(cdcManager.statsFor(1L)).thenReturn(stats);
        Map<String, Object> status = new java.util.LinkedHashMap<>();
        status.put("escalations", 1);
        status.put("totalEscalations", 1);
        status.put("maxEscalations", 2);
        status.put("effectiveRows", 2_000_000);
        status.put("effectiveBytesLabel", "1.0 GiB");
        status.put("configuredRows", 1_000_000);
        status.put("configuredBytesLabel", "512 MiB");
        status.put("autoEscalateMaxHeapPercent", 25);
        when(cdcBudgetEscalation.statusFor(eq(1L),
                any(com.qqmu.jync.config.SyncProperties.class))).thenReturn(status);
        ReflectionTestUtils.setField(collector, "cdcBudgetEscalation", cdcBudgetEscalation);

        AlertEvent event = only(collect(), AlertCategory.CDC_TX_BUFFER_PRESSURE);

        assertThat(event.detailKey()).isEqualTo("alert.detail.cdcTxBufferPressure");
        assertThat(event.detailArgs()[4]).isEqualTo(1L);
        assertThat(event.detailArgs()[5]).isEqualTo(2);
    }

}
