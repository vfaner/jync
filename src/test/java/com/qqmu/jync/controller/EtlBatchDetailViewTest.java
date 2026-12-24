package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import com.qqmu.jync.service.ChangeLogDetailsLocalizer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlProgress;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.etl.EtlBatchService;
import com.qqmu.jync.service.etl.EtlProgressStore;
import com.qqmu.jync.service.etl.EtlResultText;
import com.qqmu.jync.service.etl.EtlTaskService;

/** The batch detail is the name-link target from the ETL list and localizes its last summary. */
@WebMvcTest(EtlBatchController.class)
@Import({GlobalModelAdvice.class, EtlResultText.class, ChangeLogDetailsLocalizer.class})
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class EtlBatchDetailViewTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private EtlBatchService etlBatchService;

    @MockitoBean
    private EtlTaskService etlTaskService;

    @MockitoBean
    private EtlProgressStore progressStore;

    @Test
    void theBatchDetailShowsMembersAndALocalizedLastResult() throws Exception {
        EtlBatch batch = new EtlBatch();
        batch.setId(5L);
        batch.setName("nightly");
        batch.setSourceDbId(1L);
        batch.setTargetDbId(2L);
        batch.setLastRunTime(Instant.parse("2026-12-03T14:40:13Z"));
        batch.setLastRunSuccess(false);
        batch.setLastRunResult("PARTIAL members=2 ok=1 failed=1 skipped=0 read=5 written=5");
        batch.setParallelism(3);
        EtlTask member = new EtlTask();
        member.setId(7L);
        member.setName("orders");
        member.setTargetTable("orders");
        member.setLastRunTime(Instant.parse("2026-12-03T14:40:13Z"));
        member.setLastRunResult("SUCCESS read=5 written=5");

        EtlBatchRun run = new EtlBatchRun();
        run.setRunId("run-1");
        run.setBatchId(5L);
        run.setStartedAt(Instant.parse("2026-12-03T14:40:00Z"));
        run.setFinishedAt(Instant.parse("2026-12-03T14:40:10Z"));
        run.setDurationMs(10_000L);
        run.setTriggerType("SCHEDULE");
        run.setSuccess(false);
        run.setMembers(2);
        run.setOkCount(1);
        run.setFailedCount(1);
        run.setSkippedCount(0);
        run.setRowsRead(10L);
        run.setRowsWritten(5L);
        run.setParallelism(2);

        when(etlBatchService.findById(5L)).thenReturn(Optional.of(batch));
        when(etlBatchService.memberRows(5L)).thenReturn(List.of(
                new com.qqmu.jync.repository.EtlBatchMemberRow(7L, "orders", "orders",
                        com.qqmu.jync.model.EtlWriteMode.OVERWRITE,
                        member.getLastRunTime(), member.getLastRunSuccess(),
                        member.getLastRunResult(), false)));
        when(etlBatchService.isRunning(5L)).thenReturn(false);
        EtlProgress progress = new EtlProgress();
        progress.setProgressKey("batch:5");
        progress.setBatchId(5L);
        progress.setCurrentTaskId(7L);
        progress.setTotalMembers(2);
        progress.setCompletedMembers(1);
        progress.setPhase("RUNNING");
        progress.setStartedAt(Instant.parse("2026-12-03T14:40:00Z"));
        progress.setHeartbeatAt(Instant.now());
        progress.setRowsRead(5L);
        progress.setRowsWritten(4L);
        when(etlBatchService.recentRuns(5L)).thenReturn(List.of(run));
        when(etlBatchService.recentRuns(5L, null)).thenReturn(List.of(run));
        when(etlBatchService.progress(5L)).thenReturn(Optional.of(progress));
        when(etlTaskService.isRunning(7L)).thenReturn(false);
        when(etlTaskService.connections()).thenReturn(List.of());

        String page = mvc.perform(get("/etl/batches/5")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("nightly")
                .contains("部分成功 · 成员 2 · 成功 1 · 失败 1 · 跳过 0 · 读取 5 · 写入 5")
                .contains("id=\"etl-live\"")
                .contains("最近 24 小时")
                .contains("运行趋势")
                .contains("失败率")
                .contains("成功 0 · 失败 1 · 成功率 0% · 平均耗时 10.0 秒")
                .contains("批次运行历史")
                .contains("实时进度")
                .contains("orders")
                .contains("定时")
                .contains("href=\"/etl/7\"")
                .contains("etl-result-badge")
                .contains("查看全部历史")
                .contains("etlBatchId=5")
                .contains("批次覆盖：3 个并行成员")
                .contains("最近运行实际使用 2")
                .contains("当前生效：最多 3 个成员并发")
                .contains("/etl/batches/5/precheck")
                .doesNotContain("PARTIAL members=2");
    }

    /** The detail poller asks for #etl-live only; the fragment must render without the layout. */
    @Test
    void theBatchDetailPollingFragmentCarriesOnlyTheLiveBlock() throws Exception {
        EtlBatch batch = new EtlBatch();
        batch.setId(5L);
        batch.setName("nightly");
        batch.setSourceDbId(1L);
        batch.setTargetDbId(2L);
        when(etlBatchService.findById(5L)).thenReturn(Optional.of(batch));
        when(etlBatchService.memberRows(5L)).thenReturn(List.of());
        when(etlBatchService.isRunning(5L)).thenReturn(false);
        when(etlBatchService.recentRuns(5L)).thenReturn(List.of());
        when(etlBatchService.recentRuns(5L, null)).thenReturn(List.of());
        when(etlBatchService.progress(5L)).thenReturn(Optional.empty());
        when(etlTaskService.connections()).thenReturn(List.of());

        String fragment = mvc.perform(get("/etl/batches/5").param("fragment", "etl-live")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(fragment).contains("id=\"etl-live\"")
                .doesNotContain("<!DOCTYPE html>")
                .doesNotContain("id=\"nav\"");
    }

    @Test
    void liveProgressListsEachActiveMemberWithItsPhaseAndCounters() throws Exception {
        EtlBatch batch = new EtlBatch();
        batch.setId(5L);
        batch.setName("nightly");
        batch.setSourceDbId(1L);
        batch.setTargetDbId(2L);
        EtlTask first = new EtlTask();
        first.setId(7L);
        first.setName("orders");
        EtlTask second = new EtlTask();
        second.setId(8L);
        second.setName("items");
        EtlProgress orders = new EtlProgress();
        orders.setProgressKey("task:7");
        orders.setTaskId(7L);
        orders.setBatchId(5L);
        orders.setPhase("COPY");
        orders.setRowsRead(120L);
        orders.setRowsWritten(100L);
        orders.setStartedAt(Instant.now().minusSeconds(2));
        orders.setHeartbeatAt(Instant.now());
        EtlProgress items = new EtlProgress();
        items.setProgressKey("task:8");
        items.setTaskId(8L);
        items.setBatchId(5L);
        items.setPhase("MERGE");
        items.setRowsRead(40L);
        items.setRowsWritten(39L);
        items.setStartedAt(Instant.now().minusSeconds(1));
        items.setHeartbeatAt(Instant.now());
        when(etlBatchService.findById(5L)).thenReturn(Optional.of(batch));
        when(etlBatchService.memberRows(5L)).thenReturn(List.of(
                new com.qqmu.jync.repository.EtlBatchMemberRow(7L, "orders", "orders",
                        com.qqmu.jync.model.EtlWriteMode.OVERWRITE, null, null, null, false),
                new com.qqmu.jync.repository.EtlBatchMemberRow(8L, "items", "items",
                        com.qqmu.jync.model.EtlWriteMode.OVERWRITE, null, null, null, false)));
        when(etlBatchService.isRunning(5L)).thenReturn(true);
        when(etlBatchService.recentRuns(5L)).thenReturn(List.of());
        when(etlBatchService.recentRuns(5L, null)).thenReturn(List.of());
        EtlProgress batchProgress = new EtlProgress();
        batchProgress.setProgressKey("batch:5");
        batchProgress.setBatchId(5L);
        batchProgress.setTotalMembers(2);
        batchProgress.setCompletedMembers(0);
        batchProgress.setPhase("RUNNING");
        batchProgress.setStartedAt(Instant.now().minusSeconds(2));
        batchProgress.setHeartbeatAt(Instant.now());
        when(etlBatchService.progress(5L)).thenReturn(Optional.of(batchProgress));
        when(progressStore.activeSince(org.mockito.ArgumentMatchers.any())).thenReturn(
                List.of(orders, items));
        when(etlTaskService.isRunning(7L)).thenReturn(true);
        when(etlTaskService.isRunning(8L)).thenReturn(true);
        when(etlTaskService.connections()).thenReturn(List.of());

        String page = mvc.perform(get("/etl/batches/5")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page)
                .contains("实时进度")
                .contains("orders")
                .contains("items")
                .contains("MERGE")
                .contains("120 / 100")
                .contains("40 / 39");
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
