package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.util.List;
import java.util.Locale;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowRun;
import com.qqmu.jync.model.EtlWorkflowRunStatus;
import com.qqmu.jync.model.MigrationRun;
import com.qqmu.jync.model.MigrationRunStatus;
import com.qqmu.jync.model.MigrationRunTrigger;
import com.qqmu.jync.model.MigrationType;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.EtlWorkflowRepository;
import com.qqmu.jync.repository.EtlWorkflowRunRepository;
import com.qqmu.jync.repository.MigrationRunRepository;
import com.qqmu.jync.repository.MigrationTaskRepository;
import com.qqmu.jync.service.ChangeLogDetailsLocalizer;
import com.qqmu.jync.service.ChangeLogService;
import com.qqmu.jync.service.ProjectService;
import com.qqmu.jync.service.etl.EtlWorkflowService;
import com.qqmu.jync.service.auth.SyncUserDetails;

@WebMvcTest(ChangeLogController.class)
@Import({GlobalModelAdvice.class, ChangeLogDetailsLocalizer.class})
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class ChangeLogTaskViewTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean private ChangeLogService changeLogService;
    @MockitoBean private ProjectService projectService;
    @MockitoBean private EtlRunRepository etlRunRepository;
    @MockitoBean private EtlBatchRunRepository etlBatchRunRepository;
    @MockitoBean private EtlTaskRepository etlTaskRepository;
    @MockitoBean private EtlBatchRepository etlBatchRepository;
    @MockitoBean private EtlWorkflowRepository etlWorkflowRepository;
    @MockitoBean private EtlWorkflowRunRepository etlWorkflowRunRepository;
    @MockitoBean private EtlWorkflowService etlWorkflowService;
    @MockitoBean private MigrationRunRepository migrationRunRepository;
    @MockitoBean private MigrationTaskRepository migrationTaskRepository;

    @Test
    void theEtlTabShowsTaskAndBatchRuns() throws Exception {
        EtlRun run = new EtlRun();
        run.setId(11L);
        run.setEtlTaskId(7L);
        run.setSuccess(true);
        run.setStartedAt(Instant.parse("2026-12-04T00:00:00Z"));
        run.setOccurredAt(Instant.parse("2026-12-04T00:00:05Z"));
        run.setDurationMs(5_000L);
        run.setRowsRead(10L);
        run.setAffectedRows(10);
        run.setTriggerType("MANUAL");
        EtlBatchRun batchRun = new EtlBatchRun();
        batchRun.setRunId("run-1");
        batchRun.setBatchId(5L);
        batchRun.setStartedAt(Instant.parse("2026-12-04T00:00:00Z"));
        batchRun.setFinishedAt(Instant.parse("2026-12-04T00:00:10Z"));
        batchRun.setDurationMs(10_000L);
        batchRun.setTriggerType("SCHEDULE");
        batchRun.setSuccess(true);
        batchRun.setMembers(1);
        batchRun.setOkCount(1);
        batchRun.setFailedCount(0);
        batchRun.setSkippedCount(0);
        batchRun.setRowsRead(10L);
        batchRun.setRowsWritten(10L);

        EtlTask orders = new EtlTask();
        orders.setId(7L);
        orders.setName("orders");
        EtlBatch nightly = new EtlBatch();
        nightly.setId(5L);
        nightly.setName("nightly");
        when(etlTaskRepository.findAllById(any())).thenReturn(List.of(orders));
        when(etlBatchRepository.findAllById(any())).thenReturn(List.of(nightly));
        when(etlRunRepository.count(any(Specification.class))).thenReturn(1L);
        when(etlBatchRunRepository.count(any(Specification.class))).thenReturn(1L);
        when(etlRunRepository.findAll(any(Specification.class), any(Pageable.class)))
                .thenReturn(new PageImpl<EtlRun>(List.of(run), PageRequest.of(0, 20), 1));
        when(etlBatchRunRepository.findAll(any(Specification.class), any(Pageable.class)))
                .thenReturn(new PageImpl<EtlBatchRun>(List.of(batchRun), PageRequest.of(0, 20), 1));

        String tasksPage = mvc.perform(get("/change-logs?type=ETL&etlView=TASKS")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        String batchesPage = mvc.perform(get("/change-logs?type=ETL&etlView=BATCHES")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(tasksPage).contains("ETL 任务运行")
                .contains("ETL 批次运行")
                .contains("ETL 工作流运行")
                .contains("orders")
                .contains("href=\"/etl/7\"")
                .contains("id=\"etlName\"")
                .doesNotContain("id=\"etlTaskId\"")
                .doesNotContain("id=\"etlBatchId\"")
                // Same pager as the realtime-sync tab: 20 rows by default, page links carry
                // only the active sub-tab's filters.
                .contains("data-role=\"pager\"")
                .contains("20 条/页")
                .contains("etlView=TASKS")
                .contains("href=\"/etl/runs/11\"")
                .contains("class=\"name-link etl-name\"")
                .contains("查看任务详情与运行监控")
                .contains("查看本次运行详情")
                .contains("data-tip-style=\"plain\"");
        assertThat(batchesPage).contains("nightly")
                .contains("href=\"/etl/batches/5\"")
                .contains("href=\"/etl/batches/5/runs/run-1\"")
                .contains("查看批次运行明细")
                .contains("id=\"etlName\"")
                .doesNotContain("id=\"etlTaskId\"")
                .doesNotContain("id=\"etlBatchId\"")
                .contains("data-role=\"pager\"")
                .contains("etlView=BATCHES");

        ArgumentCaptor<Pageable> pageable = ArgumentCaptor.forClass(Pageable.class);
        verify(etlRunRepository).findAll(any(Specification.class), pageable.capture());
        assertThat(pageable.getValue().getPageSize()).isEqualTo(20);
    }

    @Test
    void theWorkflowRunsTabShowsWorkflowRuns() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(3L);
        workflow.setName("orders-dag");
        EtlWorkflowRun run = new EtlWorkflowRun();
        run.setId(31L);
        run.setWorkflowId(3L);
        run.setStatus(EtlWorkflowRunStatus.SUCCESS);
        run.setTriggerType("MANUAL");
        run.setStartedAt(Instant.parse("2026-12-04T00:00:00Z"));
        run.setFinishedAt(Instant.parse("2026-12-04T00:00:10Z"));
        when(etlWorkflowRunRepository.count(any(Specification.class))).thenReturn(1L);
        when(etlWorkflowRunRepository.findAll(any(Specification.class), any(Pageable.class)))
                .thenReturn(new PageImpl<EtlWorkflowRun>(List.of(run), PageRequest.of(0, 20), 1));
        when(etlWorkflowRepository.findAllById(any())).thenReturn(List.of(workflow));

        String page = mvc.perform(get("/change-logs?type=ETL&etlView=WORKFLOWS")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("ETL 工作流运行")
                .contains("orders-dag")
                .contains("href=\"/etl/workflows/3\"")
                .contains("run=31")
                .contains("成功")
                .contains("id=\"etlWorkflowStatus\"")
                .contains("id=\"etlName\"")
                .doesNotContain("id=\"etlTaskId\"");
    }

    @Test
    void theTimeRangeFilterEchoesItsBounds() throws Exception {
        when(etlRunRepository.count(any(Specification.class))).thenReturn(0L);

        String page = mvc.perform(get("/change-logs?type=ETL&etlView=TASKS"
                        + "&etlTimeField=FINISHED&etlFrom=2026-12-01&etlTo=2026-12-05")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("id=\"etlTimeField\"")
                .contains("name=\"etlFrom\"").contains("value=\"2026-12-01\"")
                .contains("name=\"etlTo\"").contains("value=\"2026-12-05\"")
                .contains("id=\"etlRange\"")
                .contains("2026-12-01 ~ 2026-12-05")
                .contains("value=\"FINISHED\" selected")
                .contains("重置");
        verify(etlRunRepository).count(any(Specification.class));

        String started = mvc.perform(get("/change-logs?type=ETL&etlView=TASKS&etlTimeField=STARTED")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(started).contains("value=\"STARTED\" selected");
    }

    @Test
    void theWorkflowPurgeIsScopedToTheWorkflowView() throws Exception {
        when(etlWorkflowService.purgeRunsBefore(any(), isNull(), isNull())).thenReturn(4);

        String body = mvc.perform(post("/change-logs/purge").with(asAdmin()).with(csrf())
                        .param("date", "2026-12-01")
                        .param("type", "ETL")
                        .param("etlView", "WORKFLOWS"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(body).contains("\"success\":true").contains("4");
        verify(etlWorkflowService).purgeRunsBefore(any(), isNull(), isNull());
    }

    @Test
    void theNameFilterResolvesFuzzyMatchesBeforePaging() throws Exception {
        EtlTask orders = new EtlTask();
        orders.setId(7L);
        orders.setName("orders");
        EtlRun run = new EtlRun();
        run.setId(11L);
        run.setEtlTaskId(7L);
        run.setSuccess(true);
        run.setStartedAt(Instant.parse("2026-12-04T00:00:00Z"));
        run.setOccurredAt(Instant.parse("2026-12-04T00:00:05Z"));
        EtlTaskRepository.NameOption orderOption = taskOption(7L, "orders");
        when(etlTaskRepository.findNameOptionsByNameContaining("ord"))
                .thenReturn(List.of(orderOption));
        when(etlRunRepository.count(any(Specification.class))).thenReturn(1L);
        when(etlRunRepository.findAll(any(Specification.class), any(Pageable.class)))
                .thenReturn(new PageImpl<EtlRun>(List.of(run), PageRequest.of(0, 20), 1));
        when(etlTaskRepository.findAllById(any())).thenReturn(List.of(orders));

        String page = mvc.perform(get("/change-logs?type=ETL&etlView=TASKS&etlName=ord")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("orders").contains("id=\"etlName\"");
        verify(etlTaskRepository).findNameOptionsByNameContaining("ord");
        verify(etlRunRepository).findAll(any(Specification.class), any(Pageable.class));
    }

    @Test
    void theMigrationTabShowsRunHistoryAndLinksTheTask() throws Exception {
        MigrationRun run = new MigrationRun();
        run.setId(21L);
        run.setMigrationTaskId(9L);
        run.setStatus(MigrationRunStatus.SUCCESS);
        run.setTriggerType(MigrationRunTrigger.MANUAL);
        run.setStartedAt(Instant.parse("2026-12-04T00:00:00Z"));
        run.setFinishedAt(Instant.parse("2026-12-04T00:00:10Z"));
        run.setIndicesTotal(2);
        run.setIndicesSucceeded(2);
        run.setIndicesFailed(0);
        run.setDocumentsRead(20L);
        run.setDocumentsWritten(20L);

        MigrationTaskRepository.NameOption mongoOption =
                migrationOption(9L, "mongo-copy", MigrationType.MONGODB_TO_MONGODB);
        when(migrationTaskRepository.findNameOptions()).thenReturn(List.of(mongoOption));
        when(migrationRunRepository.findAllByOrderByStartedAtDesc(any()))
                .thenReturn(new PageImpl<>(List.of(run), PageRequest.of(0, 50), 1));

        String page = mvc.perform(get("/change-logs?type=MIGRATION")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("专属迁移运行")
                .contains("runs/21")
                .contains("查看迁移运行明细")
                .contains("mongo-copy")
                .contains("href=\"/migrations/mongodb-to-mongodb/9\"")
                .contains("成功");
    }

    private static EtlTaskRepository.NameOption taskOption(Long id, String name) {
        EtlTaskRepository.NameOption option = org.mockito.Mockito.mock(EtlTaskRepository.NameOption.class);
        when(option.getId()).thenReturn(id);
        when(option.getName()).thenReturn(name);
        return option;
    }

    private static EtlBatchRepository.NameOption batchOption(Long id, String name) {
        EtlBatchRepository.NameOption option = org.mockito.Mockito.mock(EtlBatchRepository.NameOption.class);
        when(option.getId()).thenReturn(id);
        when(option.getName()).thenReturn(name);
        return option;
    }

    private static MigrationTaskRepository.NameOption migrationOption(Long id, String name,
                                                                      MigrationType type) {
        MigrationTaskRepository.NameOption option =
                org.mockito.Mockito.mock(MigrationTaskRepository.NameOption.class);
        when(option.getId()).thenReturn(id);
        when(option.getName()).thenReturn(name);
        when(option.getType()).thenReturn(type);
        return option;
    }

    private static RequestPostProcessor asAdmin() {
        return authentication(principal(UserRole.ADMIN));
    }

    private static UsernamePasswordAuthenticationToken principal(UserRole role) {
        AppUser user = new AppUser();
        user.setId(1L);
        user.setUsername(role.name().toLowerCase());
        user.setPasswordHash("not-checked-here");
        user.setRole(role);
        SyncUserDetails details = new SyncUserDetails(user, false);
        return new UsernamePasswordAuthenticationToken(
                details, null, details.getAuthorities());
    }
}
