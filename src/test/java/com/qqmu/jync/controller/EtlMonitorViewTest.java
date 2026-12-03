package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.util.List;
import java.util.Locale;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.EtlBatch;
import com.qqmu.jync.model.EtlBatchRun;
import com.qqmu.jync.model.EtlProgress;
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.etl.EtlBatchService;
import com.qqmu.jync.service.etl.EtlProgressStore;
import com.qqmu.jync.service.etl.EtlResultText;
import com.qqmu.jync.service.etl.EtlTaskService;

@WebMvcTest(EtlMonitorController.class)
@Import({GlobalModelAdvice.class, EtlResultText.class})
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class EtlMonitorViewTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private EtlTaskService etlTaskService;

    @MockitoBean
    private EtlBatchService etlBatchService;

    @MockitoBean
    private EtlRunRepository runRepository;

    @MockitoBean
    private EtlBatchRunRepository batchRunRepository;

    @MockitoBean
    private EtlProgressStore progressStore;

    @Test
    void theMonitorShowsRecentRunsAndLocalizedTriggers() throws Exception {
        EtlTask task = new EtlTask();
        task.setId(7L);
        task.setName("orders");
        EtlBatch batch = new EtlBatch();
        batch.setId(5L);
        batch.setName("nightly");

        EtlRun run = new EtlRun();
        run.setEtlTaskId(7L);
        run.setStartedAt(Instant.parse("2026-12-03T14:40:00Z"));
        run.setOccurredAt(Instant.parse("2026-12-03T14:40:05Z"));
        run.setDurationMs(5000L);
        run.setRowsRead(10L);
        run.setAffectedRows(9);
        run.setSuccess(true);
        run.setTriggerType("SCHEDULE");

        EtlBatchRun batchRun = new EtlBatchRun();
        batchRun.setRunId("run-1");
        batchRun.setBatchId(5L);
        batchRun.setStartedAt(Instant.parse("2026-12-03T14:40:00Z"));
        batchRun.setFinishedAt(Instant.parse("2026-12-03T14:40:10Z"));
        batchRun.setDurationMs(10_000L);
        batchRun.setTriggerType("MANUAL");
        batchRun.setSuccess(false);
        batchRun.setMembers(2);
        batchRun.setOkCount(1);
        batchRun.setFailedCount(1);
        batchRun.setSkippedCount(0);
        batchRun.setRowsRead(10L);
        batchRun.setRowsWritten(9L);

        when(etlTaskService.findAll()).thenReturn(List.of(task));
        when(etlTaskService.connections()).thenReturn(List.of());
        when(etlTaskService.isRunning(7L)).thenReturn(true);
        when(etlBatchService.findAll()).thenReturn(List.of(batch));
        when(etlBatchService.isRunning(5L)).thenReturn(false);
        when(runRepository.summaryBetween(any(), any()))
                .thenReturn(new com.qqmu.jync.repository.EtlRunSummary(1L, 1L, 9L));
        when(runRepository.search(any(), any(), any()))
                .thenReturn(new PageImpl<>(List.of(run), PageRequest.of(0, 20), 1));
        when(batchRunRepository.summaryBetween(any(), any()))
                .thenReturn(new com.qqmu.jync.repository.EtlBatchSummary(1L, 0L));
        when(batchRunRepository.search(any(), any(), any()))
                .thenReturn(new PageImpl<>(List.of(batchRun), PageRequest.of(0, 20), 1));
        EtlProgress progress = new EtlProgress();
        progress.setProgressKey("task:7");
        progress.setTaskId(7L);
        progress.setStartedAt(Instant.parse("2026-12-03T14:40:00Z"));
        progress.setHeartbeatAt(Instant.now());
        progress.setPhase("COPY");
        progress.setRowsRead(10L);
        progress.setRowsWritten(9L);
        when(progressStore.activeSince(any())).thenReturn(List.of(progress));

        String page = mvc.perform(get("/etl/monitor")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("ETL 运行监控")
                .contains("orders")
                .contains("nightly")
                .contains("定时")
                .contains("手动")
                .contains("href=\"/etl/7\"")
                .contains("href=\"/etl/batches/5\"");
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
