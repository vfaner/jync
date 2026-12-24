package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import com.qqmu.jync.service.ChangeLogDetailsLocalizer;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.data.domain.Pageable;

import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.context.annotation.Import;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlProgress;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.repository.EtlTaskListRow;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.etl.EtlBatchService;
import com.qqmu.jync.service.etl.EtlPrecheckService;
import com.qqmu.jync.service.etl.EtlResultText;
import com.qqmu.jync.service.etl.EtlTaskService;

/**
 * The ETL list is now two lists: batch cards whose members run together, and the standalone
 * tasks that keep their own schedule. A member belongs to exactly one of them.
 */
@WebMvcTest(EtlController.class)
@Import({GlobalModelAdvice.class, EtlResultText.class, ChangeLogDetailsLocalizer.class})
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class EtlListViewTest {

    private static final String BATCH_MARKER = "data-role=\"etl-batches\"";

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private EtlTaskService etlTaskService;

    @MockitoBean
    private EtlPrecheckService precheckService;

    @MockitoBean
    private EtlBatchService etlBatchService;

    @Test
    void theTaskAndBatchTabsKeepTheirResourcesApart() throws Exception {
        EtlTaskListRow member = row(7L, "orders-member", 5L, "orders");
        EtlTaskListRow lone = row(9L, "lone-task", null, "people");
        EtlBatch batch = batch(5L, "nightly");
        when(etlTaskService.countStandalone(any(), any(), any())).thenReturn(1L);
        when(etlTaskService.searchStandalone(any(), any(), any(), any())).thenReturn(List.of(lone));
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlTaskService.isRunning(9L)).thenReturn(false);
        when(etlBatchService.countBatches(any(), any(), any())).thenReturn(1L);

        String tasks = mvc.perform(get("/etl?view=TASKS").locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(tasks).contains("lone-task").doesNotContain("orders-member")
                .contains("href=\"/etl/9\"")
                .contains("data-role=\"standalone-tasks\"")
                .contains("data-role=\"pager\"")
                .contains("10 条/页")
                .doesNotContain("data-role=\"etl-batches\"")
                .contains("id=\"etl-live\"")
                // The workflow entry lives in the page subtitle and in the sync-tasks
                // menu, not in the action toolbar: that row is for actions on this page.
                .contains("class=\"sub-link\" href=\"/etl/workflows\"")
                .contains("searchParams.set('fragment', 'etl-live')");

        when(etlBatchService.searchBatches(any(), any(), any(), any())).thenReturn(List.of(batch));
        when(etlBatchService.memberCounts(any())).thenReturn(Map.of(5L, 1L));
        when(etlBatchService.isRunning(5L)).thenReturn(false);
        when(etlBatchService.countMembers(any(), any())).thenReturn(1L);
        when(etlBatchService.membersPage(any(), any(), any()))
                .thenReturn(List.of(member));

        String collapsed = mvc.perform(get("/etl?view=BATCHES").locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(collapsed).contains("nightly").contains("0 0 3 * * *")
                .contains("href=\"/etl/batches/5\"")
                .contains("expandedBatchId=5")
                .doesNotContain("orders-member")
                .doesNotContain("data-role=\"standalone-tasks\"")
                .contains("data-role=\"etl-batches\"");

        String expanded = mvc.perform(get("/etl?view=BATCHES&expandedBatchId=5")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(expanded).contains("orders-member").contains("href=\"/etl/7\"");
    }

    /** The poller asks for #etl-live only; the response must not carry the page chrome. */
    @Test
    void thePollingFragmentRendersOnlyTheLiveBlock() throws Exception {
        when(etlTaskService.countStandalone(any(), any(), any())).thenReturn(0L);
        when(etlTaskService.searchStandalone(any(), any(), any(), any())).thenReturn(List.of());
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlBatchService.countBatches(any(), any(), any())).thenReturn(0L);

        String fragment = mvc.perform(get("/etl").param("fragment", "etl-live")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(fragment).contains("id=\"etl-live\"")
                .doesNotContain("<!DOCTYPE html>")
                .doesNotContain("id=\"nav\"");
    }

    /**
     * A program failure stores its i18n key in {@code lastRunResult}. The badge must show the
     * sentence, not {@code error.etl.*} with a column name glued on.
     */
    @Test
    void aFailedSummaryShowsTheTranslatedReason() throws Exception {
        EtlTaskListRow lone = new EtlTaskListRow(9L, "lone-task", null, null, 1L, 2L,
                null, "people", EtlWriteMode.OVERWRITE, null, false, null, false,
                "FAILED side=PROGRAM error=error.etl.resumeKey.null:id", "admin");
        when(etlTaskService.countStandalone(any(), any(), any())).thenReturn(1L);
        when(etlTaskService.searchStandalone(any(), any(), any(), any())).thenReturn(List.of(lone));
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlTaskService.isRunning(9L)).thenReturn(false);
        when(etlBatchService.countBatches(any(), any(), any())).thenReturn(0L);

        String page = mvc.perform(get("/etl").locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("取数结果中的续传键值为 NULL，续跑永远读不到该行。")
                .doesNotContain("error.etl.resumeKey.null")
                // The long reason is clipped by CSS; the full text rides the error bubble.
                .contains("etl-result-badge").contains("data-error-tip");
    }

    @Test
    void savingAnEditedTaskReturnsToTheListStateItWasOpenedFrom() throws Exception {
        mvc.perform(post("/etl/save").with(asAdmin()).with(csrf())
                        .param("id", "9")
                        .param("returnTo", "/etl?view=BATCHES&expandedBatchId=5"))
                .andExpect(redirectedUrl("/etl?view=BATCHES&expandedBatchId=5"));
    }

    @Test
    void savingAnEditedTaskWithoutAReturnPathStaysOnItsEditPage() throws Exception {
        mvc.perform(post("/etl/save").with(asAdmin()).with(csrf())
                        .param("id", "9"))
                .andExpect(redirectedUrl("/etl/9/edit"));
    }

    @Test
    void aNewStandaloneTaskStillLandsOnTheTaskTab() throws Exception {
        mvc.perform(post("/etl/save").with(asAdmin()).with(csrf())
                        .param("name", "nightly")
                        .param("returnTo", "/etl?view=BATCHES"))
                .andExpect(redirectedUrl("/etl?view=TASKS"));
    }

    @Test
    void aViewerSeesTheBatchesButNoActionForms() throws Exception {
        when(etlTaskService.countStandalone(any(), any(), any())).thenReturn(0L);
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlBatchService.countBatches(any(), any(), any())).thenReturn(1L);
        when(etlBatchService.searchBatches(any(), any(), any(), any())).thenReturn(List.of(batch(5L, "nightly")));
        when(etlBatchService.memberCounts(any())).thenReturn(Map.of(5L, 0L));
        when(etlBatchService.isRunning(5L)).thenReturn(false);

        String page = mvc.perform(get("/etl?view=BATCHES").with(asViewer()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("nightly").doesNotContain("/etl/batches/5/run")
                .doesNotContain("/etl/batches/5/delete")
                .doesNotContain("href=\"/etl/batches/new\"");
    }

    @Test
    void aManualTaskShowsOneStatusAndNeverLooksDisabled() throws Exception {
        EtlTaskListRow lone = row(9L, "lone-task", null, "people");
        when(etlTaskService.countStandalone(any(), any(), any())).thenReturn(1L);
        when(etlTaskService.searchStandalone(any(), any(), any(), any())).thenReturn(List.of(lone));
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlTaskService.isRunning(9L)).thenReturn(false);
        when(etlBatchService.countBatches(any(), any(), any())).thenReturn(0L);

        String idle = mvc.perform(get("/etl").locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        String idleTable = idle.substring(idle.indexOf("data-role=\"standalone-tasks\""));
        assertThat(idleTable).contains("空闲").doesNotContain("已停用");

        when(etlTaskService.isRunning(9L)).thenReturn(true);
        String running = mvc.perform(get("/etl").locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        String runningTable = running.substring(
                running.indexOf("data-role=\"standalone-tasks\""));
        assertThat(runningTable).contains("运行中").doesNotContain("已停用");
    }

    @Test
    void aManualBatchShowsIdleInsteadOfDisabled() throws Exception {
        EtlBatch batch = batch(5L, "manual-batch");
        batch.setCronExpression(null);
        batch.setEnabled(false);
        when(etlTaskService.countStandalone(any(), any(), any())).thenReturn(0L);
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlBatchService.countBatches(any(), any(), any())).thenReturn(1L);
        when(etlBatchService.searchBatches(any(), any(), any(), any())).thenReturn(List.of(batch));
        when(etlBatchService.memberCounts(any())).thenReturn(Map.of(5L, 0L));
        when(etlBatchService.isRunning(5L)).thenReturn(false);

        String page = mvc.perform(get("/etl?view=BATCHES")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        String batches = page.substring(page.indexOf(BATCH_MARKER));
        assertThat(batches).contains("空闲").doesNotContain("已停用");
    }

    /** The detail poller asks for #etl-live only; the fragment must render without the layout. */
    @Test
    void theTaskDetailPollingFragmentCarriesOnlyTheLiveBlock() throws Exception {
        EtlTask lone = task(9L, "lone-task", null, "people");
        when(etlTaskService.findById(9L)).thenReturn(Optional.of(lone));
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlTaskService.isRunning(9L)).thenReturn(false);
        when(etlTaskService.recentRuns(9L)).thenReturn(List.of());
        when(etlTaskService.recentRuns(9L, null)).thenReturn(List.of());
        when(etlTaskService.progress(9L)).thenReturn(Optional.empty());

        String fragment = mvc.perform(get("/etl/9").param("fragment", "etl-live")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(fragment).contains("id=\"etl-live\"")
                .doesNotContain("<!DOCTYPE html>")
                .doesNotContain("id=\"nav\"");
    }

    @Test
    void theTaskDetailShowsALocalizedLatestResult() throws Exception {
        EtlTask lone = task(9L, "lone-task", null, "people");
        lone.setLastRunTime(java.time.Instant.parse("2026-12-03T14:40:13Z"));
        lone.setLastRunSuccess(true);
        lone.setLastRunResult("SUCCESS read=0 written=0 skipped=item_id");
        EtlRun run = new EtlRun();
        run.setEtlTaskId(9L);
        run.setStartedAt(java.time.Instant.parse("2026-12-03T14:40:00Z"));
        run.setOccurredAt(java.time.Instant.parse("2026-12-03T14:40:05Z"));
        run.setDurationMs(5_000L);
        run.setRowsRead(0L);
        run.setAffectedRows(0);
        run.setSuccess(true);
        run.setTriggerType("MANUAL");
        when(etlTaskService.findById(9L)).thenReturn(Optional.of(lone));
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlTaskService.isRunning(9L)).thenReturn(false);
        EtlProgress progress = new EtlProgress();
        progress.setProgressKey("task:9");
        progress.setTaskId(9L);
        progress.setStartedAt(java.time.Instant.parse("2026-12-03T14:40:00Z"));
        progress.setHeartbeatAt(java.time.Instant.now());
        progress.setPhase("COPY");
        progress.setRowsRead(10L);
        progress.setRowsWritten(9L);
        when(etlTaskService.recentRuns(9L)).thenReturn(List.of(run));
        when(etlTaskService.recentRuns(9L, null)).thenReturn(List.of(run));
        when(etlTaskService.progress(9L)).thenReturn(Optional.of(progress));

        String page = mvc.perform(get("/etl/9").locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("lone-task")
                .contains("跳过列 item_id")
                .contains("最近 24 小时")
                .contains("目标表中不存在的列")
                .contains("id=\"etl-live\"")
                .contains("searchParams.set('fragment', 'etl-live')")
                .contains("任务运行历史")
                .contains("实时进度")
                .contains("复制中")
                .contains("手动")
                .contains("查看全部历史")
                .contains("etlTaskId=9")
                .doesNotContain("SUCCESS read=0");
    }

    @Test
    void legacyRowsWithNullWriteModeDoNotBreakListOrDetail() throws Exception {
        EtlTaskListRow legacy = new EtlTaskListRow(11L, "legacy-task", null, null, 1L, 2L,
                null, "people", null, null, false, null, null, null, "admin");
        when(etlTaskService.countStandalone(any(), any(), any())).thenReturn(1L);
        when(etlTaskService.searchStandalone(any(), any(), any(), any()))
                .thenReturn(List.of(legacy));
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlTaskService.isRunning(11L)).thenReturn(false);
        when(etlBatchService.countBatches(any(), any(), any())).thenReturn(0L);

        String list = mvc.perform(get("/etl").locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(list).contains("legacy-task").contains("覆盖");

        EtlTask task = task(11L, "legacy-task", null, "people");
        task.setWriteMode(null);
        when(etlTaskService.findById(11L)).thenReturn(Optional.of(task));
        when(etlTaskService.recentRuns(11L)).thenReturn(List.of());
        when(etlTaskService.recentRuns(11L, null)).thenReturn(List.of());
        when(etlTaskService.progress(11L)).thenReturn(Optional.empty());

        String detail = mvc.perform(get("/etl/11").locale(Locale.SIMPLIFIED_CHINESE)
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(detail).contains("legacy-task").contains("覆盖");
    }

    private static EtlTaskListRow row(Long id, String name, Long batchId, String targetTable) {
        return new EtlTaskListRow(id, name, null, batchId, 1L, 2L, null, targetTable,
                EtlWriteMode.OVERWRITE, null, false, null, null, null, "admin");
    }

    private static EtlTask task(Long id, String name, Long batchId, String targetTable) {
        EtlTask task = new EtlTask();
        task.setId(id);
        task.setName(name);
        task.setBatchId(batchId);
        task.setTargetTable(targetTable);
        return task;
    }

    private static EtlBatch batch(Long id, String name) {
        EtlBatch batch = new EtlBatch();
        batch.setId(id);
        batch.setName(name);
        batch.setSourceDbId(1L);
        batch.setTargetDbId(2L);
        batch.setCronExpression("0 0 3 * * *");
        batch.setEnabled(true);
        return batch;
    }

    private static RequestPostProcessor asAdmin() {
        return authentication(principal(UserRole.ADMIN));
    }

    private static RequestPostProcessor asViewer() {
        return authentication(principal(UserRole.VIEWER));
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

    @Test
    void anExpandedBatchPagesItsMembersPastTen() throws Exception {
        EtlTaskListRow member = row(21L, "orders-21", 5L, "orders");
        when(etlTaskService.countStandalone(any(), any(), any())).thenReturn(0L);
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlBatchService.countBatches(any(), any(), any())).thenReturn(1L);
        when(etlBatchService.searchBatches(any(), any(), any(), any())).thenReturn(List.of(batch(5L, "nightly")));
        when(etlBatchService.memberCounts(any())).thenReturn(Map.of(5L, 23L));
        when(etlBatchService.isRunning(5L)).thenReturn(false);
        when(etlBatchService.countMembers(any(), any())).thenReturn(23L);
        when(etlBatchService.membersPage(any(), any(), any())).thenReturn(List.of(member));

        String page = mvc.perform(get("/etl?view=BATCHES&expandedBatchId=5&memberPage=2")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("23 张表")
                .contains("第 2/3 页 · 共 23 张表")
                .contains("orders-21")
                .contains("memberPage=1")
                .contains("memberPage=3")
                .contains("expandedBatchId=5");
    }

    @Test
    void batchCardsShowEffectiveMemberConcurrency() throws Exception {
        EtlBatch parallel = batch(5L, "parallel-batch");
        parallel.setParallelism(4);
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlBatchService.countBatches(any(), any(), any())).thenReturn(1L);
        when(etlBatchService.searchBatches(any(), any(), any(), any()))
                .thenReturn(List.of(parallel));
        when(etlBatchService.memberCounts(any())).thenReturn(Map.of(5L, 2L));
        when(etlBatchService.isRunning(5L)).thenReturn(false);
        when(etlBatchService.globalBatchParallelism()).thenReturn(1);
        when(etlBatchService.effectiveParallelism(parallel)).thenReturn(4, 1);

        String page = mvc.perform(get("/etl?view=BATCHES")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(page).contains("并行 ×4");

        parallel.setParallelism(null);
        when(etlBatchService.searchBatches(any(), any(), any(), any()))
                .thenReturn(List.of(parallel));
        String sequential = mvc.perform(get("/etl?view=BATCHES")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(sequential).contains("串行");
    }

    @Test
    void theSearchBoxFiltersTheVisibleTabAndKeepsTheQueryInLinks() throws Exception {
        EtlTaskListRow lone = row(9L, "nightly-orders", null, "orders");
        when(etlTaskService.countStandalone(eq("night"), any(), any())).thenReturn(1L);
        when(etlBatchService.countBatches(eq("night"), any(), any())).thenReturn(0L);
        when(etlTaskService.searchStandalone(eq("night"), any(), any(), any()))
                .thenReturn(List.of(lone));
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlTaskService.isRunning(9L)).thenReturn(false);

        String page = mvc.perform(get("/etl?view=TASKS&q=night")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("nightly-orders")
                .contains("value=\"night\"")
                .contains("q=night")
                .contains("清除");
    }

    @Test
    void theMemberFilterAndSortReachThePageQuery() throws Exception {
        EtlTaskListRow member = row(21L, "orders-21", 5L, "orders");
        when(etlTaskService.countStandalone(any(), any(), any())).thenReturn(0L);
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlBatchService.countBatches(any(), any(), any())).thenReturn(1L);
        when(etlBatchService.searchBatches(any(), any(), any(), any())).thenReturn(List.of(batch(5L, "nightly")));
        when(etlBatchService.memberCounts(any())).thenReturn(Map.of(5L, 1L));
        when(etlBatchService.isRunning(5L)).thenReturn(false);
        when(etlBatchService.countMembers(5L, "ord")).thenReturn(1L);
        when(etlBatchService.membersPage(eq(5L), eq("ord"), any()))
                .thenReturn(List.of(member));

        mvc.perform(get("/etl?view=BATCHES&expandedBatchId=5&memberQuery=ord&memberSort=NAME")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk());

        ArgumentCaptor<Pageable> captor = ArgumentCaptor.forClass(Pageable.class);
        org.mockito.Mockito.verify(etlBatchService)
                .membersPage(eq(5L), eq("ord"), captor.capture());
        assertThat(captor.getValue().getSort().getOrderFor("name")).isNotNull();
    }

    @Test
    void theStatusFilterUsesLocallyRunningIds() throws Exception {
        EtlTaskListRow lone = row(9L, "nightly-orders", null, "orders");
        when(etlTaskService.countStandalone(any(), any(), any())).thenReturn(1L);
        when(etlBatchService.countBatches(any(), any(), any())).thenReturn(0L);
        when(etlTaskService.locallyRunningTaskIds()).thenReturn(java.util.Set.of(9L));
        when(etlTaskService.searchStandalone(any(), any(), any(), any()))
                .thenReturn(List.of(lone));
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlTaskService.isRunning(9L)).thenReturn(true);

        String page = mvc.perform(get("/etl?view=TASKS&status=RUNNING")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("nightly-orders").contains("运行中");
        org.mockito.Mockito.verify(etlTaskService)
                .searchStandalone(isNull(), eq("RUNNING"), eq(List.of(9L)), any());
    }
}
