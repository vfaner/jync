package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;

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
@Import({GlobalModelAdvice.class, EtlResultText.class})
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
        EtlTask member = task(7L, "orders-member", 5L, "orders");
        EtlTask lone = task(9L, "lone-task", null, "people");
        EtlBatch batch = batch(5L, "nightly");
        when(etlTaskService.countStandalone()).thenReturn(1L);
        when(etlTaskService.pageStandalone(any())).thenReturn(List.of(lone));
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlTaskService.isRunning(9L)).thenReturn(false);
        when(etlBatchService.count()).thenReturn(1L);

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
                .contains("fetch(window.location.href");

        when(etlBatchService.page(any())).thenReturn(List.of(batch));
        when(etlBatchService.memberCounts(any())).thenReturn(Map.of(5L, 1L));
        when(etlBatchService.isRunning(5L)).thenReturn(false);
        when(etlBatchService.countMembers(5L)).thenReturn(1L);
        when(etlBatchService.membersPage(any(), any()))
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

    /**
     * A program failure stores its i18n key in {@code lastRunResult}. The badge must show the
     * sentence, not {@code error.etl.*} with a column name glued on.
     */
    @Test
    void aFailedSummaryShowsTheTranslatedReason() throws Exception {
        EtlTask lone = task(9L, "lone-task", null, "people");
        lone.setLastRunSuccess(false);
        lone.setLastRunResult("FAILED side=PROGRAM error=error.etl.resumeKey.null:id");
        when(etlTaskService.countStandalone()).thenReturn(1L);
        when(etlTaskService.pageStandalone(any())).thenReturn(List.of(lone));
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlTaskService.isRunning(9L)).thenReturn(false);
        when(etlBatchService.count()).thenReturn(0L);

        String page = mvc.perform(get("/etl").locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("取数结果中的续传键值为 NULL，续跑永远读不到该行。")
                .doesNotContain("error.etl.resumeKey.null");
    }

    @Test
    void aViewerSeesTheBatchesButNoActionForms() throws Exception {
        when(etlTaskService.countStandalone()).thenReturn(0L);
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlBatchService.count()).thenReturn(1L);
        when(etlBatchService.page(any())).thenReturn(List.of(batch(5L, "nightly")));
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
        EtlTask lone = task(9L, "lone-task", null, "people");
        lone.setCronExpression(null);
        lone.setEnabled(false);
        when(etlTaskService.countStandalone()).thenReturn(1L);
        when(etlTaskService.pageStandalone(any())).thenReturn(List.of(lone));
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlTaskService.isRunning(9L)).thenReturn(false);
        when(etlBatchService.count()).thenReturn(0L);

        String idle = mvc.perform(get("/etl").locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(idle).contains("空闲").doesNotContain("已停用");

        when(etlTaskService.isRunning(9L)).thenReturn(true);
        String running = mvc.perform(get("/etl").locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(running).contains("运行中").doesNotContain("已停用");
    }

    @Test
    void aManualBatchShowsIdleInsteadOfDisabled() throws Exception {
        EtlBatch batch = batch(5L, "manual-batch");
        batch.setCronExpression(null);
        batch.setEnabled(false);
        when(etlTaskService.countStandalone()).thenReturn(0L);
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlBatchService.count()).thenReturn(1L);
        when(etlBatchService.page(any())).thenReturn(List.of(batch));
        when(etlBatchService.memberCounts(any())).thenReturn(Map.of(5L, 0L));
        when(etlBatchService.isRunning(5L)).thenReturn(false);

        String page = mvc.perform(get("/etl?view=BATCHES")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        String batches = page.substring(page.indexOf(BATCH_MARKER));
        assertThat(batches).contains("空闲").doesNotContain("已停用");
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
                .contains("fetch(window.location.href")
                .contains("任务运行历史")
                .contains("实时进度")
                .contains("复制中")
                .contains("手动")
                .contains("查看全部历史")
                .contains("etlTaskId=9")
                .doesNotContain("SUCCESS read=0");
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
        EtlTask member = task(21L, "orders-21", 5L, "orders");
        when(etlTaskService.countStandalone()).thenReturn(0L);
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlBatchService.count()).thenReturn(1L);
        when(etlBatchService.page(any())).thenReturn(List.of(batch(5L, "nightly")));
        when(etlBatchService.memberCounts(any())).thenReturn(Map.of(5L, 23L));
        when(etlBatchService.isRunning(5L)).thenReturn(false);
        when(etlBatchService.countMembers(5L)).thenReturn(23L);
        when(etlBatchService.membersPage(any(), any())).thenReturn(List.of(member));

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
}
