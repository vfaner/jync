package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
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
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.etl.EtlBatchService;
import com.qqmu.jync.service.etl.EtlResultText;
import com.qqmu.jync.service.etl.EtlTaskService;

@WebMvcTest(EtlBatchController.class)
@Import({GlobalModelAdvice.class, EtlResultText.class, ChangeLogDetailsLocalizer.class})
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class EtlBatchRunDetailViewTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private EtlBatchService etlBatchService;

    @MockitoBean
    private EtlTaskService etlTaskService;

    @Test
    void oneBatchRunShowsItsMemberBreakdown() throws Exception {
        EtlBatch batch = new EtlBatch();
        batch.setId(5L);
        batch.setName("nightly");
        EtlBatchRun run = new EtlBatchRun();
        run.setRunId("run-1");
        run.setBatchId(5L);
        run.setStartedAt(Instant.parse("2026-12-03T14:40:00Z"));
        run.setFinishedAt(Instant.parse("2026-12-03T14:40:10Z"));
        run.setDurationMs(10_000L);
        run.setTriggerType("SCHEDULE");
        run.setSuccess(false);
        run.setMembers(1);
        run.setOkCount(0);
        run.setFailedCount(1);
        run.setSkippedCount(0);
        run.setRowsRead(5L);
        run.setRowsWritten(2L);
        EtlRun member = new EtlRun();
        member.setEtlTaskId(7L);
        member.setSuccess(false);
        member.setRowsRead(5L);
        member.setAffectedRows(2);
        member.setStartedAt(Instant.parse("2026-12-03T14:40:00Z"));
        member.setOccurredAt(Instant.parse("2026-12-03T14:40:10Z"));
        member.setDurationMs(10_000L);
        member.setTriggerType("SCHEDULE");

        when(etlBatchService.findById(5L)).thenReturn(Optional.of(batch));
        when(etlBatchService.batchRun("run-1")).thenReturn(Optional.of(run));
        when(etlBatchService.retryableMemberCount(org.mockito.ArgumentMatchers.eq(5L), org.mockito.ArgumentMatchers.eq(run), org.mockito.ArgumentMatchers.any())).thenReturn(1);
        EtlTaskRepository.NameOption orderOption = mock(EtlTaskRepository.NameOption.class);
        when(orderOption.getId()).thenReturn(7L);
        when(orderOption.getName()).thenReturn("orders");
        when(etlTaskService.namesByIds(List.of(7L))).thenReturn(List.of(orderOption));
        when(etlTaskService.runsForBatchRun("run-1")).thenReturn(List.of(member));

        String page = mvc.perform(get("/etl/batches/5/runs/run-1")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("批次运行详情")
                .contains("orders")
                .contains("失败")
                .contains("定时")
                .contains("重试 1 个失败成员")
                .contains("action=\"/etl/batches/5/runs/run-1/retry\"");
    }

    @Test
    void canceledRunWithQueuedMembersShowsTheRetryAction() throws Exception {
        EtlBatch batch = new EtlBatch();
        batch.setId(5L);
        batch.setName("nightly");
        EtlBatchRun run = new EtlBatchRun();
        run.setRunId("run-canceled");
        run.setBatchId(5L);
        run.setStartedAt(Instant.parse("2026-12-03T14:40:00Z"));
        run.setFinishedAt(Instant.parse("2026-12-03T14:40:01Z"));
        run.setDurationMs(1_000L);
        run.setTriggerType("MANUAL");
        run.setSuccess(false);
        run.setCanceled(true);
        run.setMembers(3);
        run.setOkCount(1);
        run.setFailedCount(0);
        run.setSkippedCount(0);
        run.setRowsRead(5L);
        run.setRowsWritten(2L);

        when(etlBatchService.findById(5L)).thenReturn(Optional.of(batch));
        when(etlBatchService.batchRun("run-canceled")).thenReturn(Optional.of(run));
        when(etlBatchService.retryableMemberCount(org.mockito.ArgumentMatchers.eq(5L), org.mockito.ArgumentMatchers.eq(run), org.mockito.ArgumentMatchers.any())).thenReturn(2);
        when(etlTaskService.runsForBatchRun("run-canceled")).thenReturn(List.of());
        when(etlTaskService.namesByIds(List.of())).thenReturn(List.of());

        String page = mvc.perform(get("/etl/batches/5/runs/run-canceled")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page)
                .contains("重试 2 个失败成员")
                .contains("action=\"/etl/batches/5/runs/run-canceled/retry\"");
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
