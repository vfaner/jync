package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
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
import com.qqmu.jync.model.EtlRun;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.auth.SyncUserDetails;
import com.qqmu.jync.service.etl.EtlBatchService;
import com.qqmu.jync.service.etl.EtlPrecheckService;
import com.qqmu.jync.service.etl.EtlResultText;
import com.qqmu.jync.service.etl.EtlTaskService;

/**
 * The change log's task-run link opens one run. It must show the status, counters and, when
 * this is the newest run, the stored summary and skipped columns.
 */
@WebMvcTest(EtlController.class)
@Import({GlobalModelAdvice.class, EtlResultText.class, ChangeLogDetailsLocalizer.class})
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class EtlRunDetailViewTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean private EtlTaskService etlTaskService;
    @MockitoBean private EtlPrecheckService precheckService;
    @MockitoBean private EtlBatchService etlBatchService;

    @Test
    void theRunDetailShowsCountersAndTheNewestRunsSummary() throws Exception {
        Instant finished = Instant.parse("2026-12-04T02:00:05Z");
        EtlRun run = new EtlRun();
        run.setId(11L);
        run.setEtlTaskId(7L);
        run.setStartedAt(Instant.parse("2026-12-04T02:00:00Z"));
        run.setOccurredAt(finished);
        run.setDurationMs(5_000L);
        run.setRowsRead(1L);
        run.setAffectedRows(1);
        run.setSuccess(true);
        run.setTriggerType("MANUAL");
        // Pre-2.6 rows have NULL in the columns added later; the page must not 500 on them.
        run.setSkipped(null);
        run.setCanceled(null);
        EtlTask task = new EtlTask();
        task.setId(7L);
        task.setName("orders");
        task.setLastRunTime(finished);
        task.setLastRunResult("SUCCESS read=1 written=1 skipped=item_id");
        when(etlTaskService.run(11L)).thenReturn(Optional.of(run));
        when(etlTaskService.findById(7L)).thenReturn(Optional.of(task));

        String page = mvc.perform(get("/etl/runs/11")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("运行详情")
                .contains("orders")
                .contains("成功")
                .contains("手动")
                .contains("跳过列 item_id")
                .contains("href=\"/etl/7\"")
                .contains("etlTaskId=7");
    }

    @Test
    void anOlderRunDoesNotBorrowTheNewestRunsSummary() throws Exception {
        EtlRun run = new EtlRun();
        run.setId(12L);
        run.setEtlTaskId(7L);
        run.setOccurredAt(Instant.parse("2026-12-04T01:00:00Z"));
        run.setDurationMs(1_000L);
        run.setSuccess(false);
        EtlTask task = new EtlTask();
        task.setId(7L);
        task.setName("orders");
        task.setLastRunTime(Instant.parse("2026-12-04T02:00:00Z"));
        task.setLastRunResult("FAILED error=newer");
        when(etlTaskService.run(12L)).thenReturn(Optional.of(run));
        when(etlTaskService.findById(7L)).thenReturn(Optional.of(task));

        String page = mvc.perform(get("/etl/runs/12")
                        .locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("失败").doesNotContain("error=newer").doesNotContain("跳过列");
    }

    @Test
    void aPurgedRunRedirectsToTheChangeLog() throws Exception {
        when(etlTaskService.run(99L)).thenReturn(Optional.empty());

        mvc.perform(get("/etl/runs/99").locale(Locale.SIMPLIFIED_CHINESE).with(asAdmin()))
                .andExpect(status().is3xxRedirection());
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
