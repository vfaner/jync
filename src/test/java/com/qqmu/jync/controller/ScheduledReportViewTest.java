package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.data.domain.PageImpl;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.context.annotation.Import;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.ScheduledReport;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.EtlWorkflowRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.ai.AiProviderService;
import com.qqmu.jync.service.ai.ScheduledReportRunner;
import com.qqmu.jync.service.ai.ScheduledReportService;
import com.qqmu.jync.service.alert.AlertConfigService;
import com.qqmu.jync.service.auth.SyncUserDetails;

@WebMvcTest(ScheduledReportController.class)
@Import(GlobalModelAdvice.class)
@TestPropertySource(properties = "app.github-url=https://example.com/repo")
class ScheduledReportViewTest {

    @Autowired private MockMvc mvc;
    @MockitoBean private ScheduledReportService reports;
    @MockitoBean private ScheduledReportRunner runner;
    @MockitoBean private AiProviderService aiProviders;
    @MockitoBean private AlertConfigService alertConfig;
    @MockitoBean private ProjectRepository projects;
    @MockitoBean private EtlTaskRepository etlTasks;
    @MockitoBean private EtlBatchRepository etlBatches;
    @MockitoBean private EtlWorkflowRepository etlWorkflows;
    @MockitoBean private SyncProperties properties;

    private static RequestPostProcessor asAdmin() {
        AppUser user = new AppUser();
        user.setId(1L);
        user.setUsername("admin");
        user.setPasswordHash("not-checked-here");
        user.setRole(UserRole.ADMIN);
        SyncUserDetails principal = new SyncUserDetails(user, false);
        return authentication(new UsernamePasswordAuthenticationToken(
                principal, null, principal.getAuthorities()));
    }

    @org.junit.jupiter.api.BeforeEach
    void stubProperties() {
        when(properties.getAi()).thenReturn(new SyncProperties.Ai());
        org.mockito.Mockito.lenient().when(reports.historyMaxRows()).thenReturn(100);
        org.mockito.Mockito.lenient().when(reports.historyRetentionDays()).thenReturn(180);
        AlertConfigService.Snapshot snapshot =
                org.mockito.Mockito.mock(AlertConfigService.Snapshot.class);
        org.mockito.Mockito.lenient().when(alertConfig.snapshot()).thenReturn(snapshot);
        org.mockito.Mockito.lenient().when(snapshot.config())
                .thenReturn(new com.qqmu.jync.model.AlertConfig());
        org.mockito.Mockito.lenient().when(snapshot.webhookUrlOrNull())
                .thenReturn("https://hooks.example.com/x");
        org.mockito.Mockito.lenient().when(snapshot.emailSettingsOrNull()).thenReturn(null);
    }

    @Test
    void theListPageShowsReportDefinitionsAndTheAddButton() throws Exception {
        ScheduledReport r = new ScheduledReport();
        r.setId(3L);
        r.setName("生产日报");
        r.setDescription("每天汇总");
        r.setPeriod("DAILY");
        r.setSendTime("09:00");
        r.setWebhookEnabled(true);
        r.setEmailEnabled(false);
        r.setZone("UTC");
        r.setLastSentAt(java.time.Instant.parse("2026-12-21T01:00:00Z"));
        r.setLastResult("ai.report.dispatchFailed");
        java.time.ZonedDateTime now = java.time.ZonedDateTime.now(java.time.ZoneId.of("UTC"));
        r.setNextRetryAt(now.plusMinutes(5).toInstant());
        r.setRetryToken(com.qqmu.jync.service.ai.ScheduledReportSchedule.token("DAILY", now,
                java.time.ZoneId.of("UTC")));
        r.setRetryCount(1);
        when(reports.page(eq(""), any())).thenReturn(new PageImpl<>(List.of(r)));

        String page = mvc.perform(get("/scheduled-reports").header("Accept-Language", "zh-CN")
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("生产日报", "每天汇总", "每天 09:00", "新增报告",
                        "报告投递失败", "下次发送", "失败重试")
                .contains("/scheduled-reports/new")
                .doesNotContain("window.confirm", "??report.", "??alert.");
    }

    @Test
    void theFormPageShowsScopeChannelsEmailTemplatesExamplesAndVariableHelp() throws Exception {
        when(projects.findAllIdAndName()).thenReturn(List.of());
        when(etlTasks.findNameOptions()).thenReturn(List.of());
        when(etlBatches.findNameOptions()).thenReturn(List.of());
        when(etlWorkflows.findAllByOrderByNameAsc()).thenReturn(List.of());
        when(alertConfig.webhookUrlOrNull()).thenReturn("https://hooks.example.com/x");
        when(alertConfig.emailSettingsOrNull()).thenReturn(null);

        String page = mvc.perform(get("/scheduled-reports/new").header("Accept-Language", "zh-CN")
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("name=\"name\"", "name=\"period\"", "name=\"sendTime\"",
                        "name=\"scopeType\"", "name=\"scopeTarget\"", "name=\"webhookEnabled\"",
                        "name=\"emailEnabled\"", "name=\"messageTemplate\"",
                        "data-report-example=\"daily\"", "data-report-example=\"weekly\"",
                        "data-report-example=\"monthly\"",
                        "data-open-modal=\"report-variable-help\"",
                        "id=\"report-variable-help\"", "periodCode")
                .doesNotContain("??report.", "??alert.");
    }

    @Test
    void theHistoryPageShowsScheduledRetryAndManualAttempts() throws Exception {
        ScheduledReport r = new ScheduledReport();
        r.setId(3L);
        r.setName("生产日报");
        r.setPeriod("DAILY");
        when(reports.findById(3L)).thenReturn(java.util.Optional.of(r));
        com.qqmu.jync.model.ScheduledReportRun run = new com.qqmu.jync.model.ScheduledReportRun();
        run.setReportId(3L);
        run.setReportName("生产日报");
        run.setPeriod("DAILY");
        run.setToken("2026-12-23");
        run.setTriggerType("RETRY");
        run.setStartedAt(java.time.Instant.parse("2026-12-23T01:05:00Z"));
        run.setFinishedAt(java.time.Instant.parse("2026-12-23T01:05:01Z"));
        run.setSuccess(true);
        run.setResultKey("ai.report.sent");
        when(reports.historyPage(eq(3L), eq(null), eq(null), any()))
                .thenReturn(new PageImpl<>(List.of(run)));

        String page = mvc.perform(get("/scheduled-reports/3/history")
                        .header("Accept-Language", "zh-CN").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("发送历史", "生产日报", "失败重试", "2026-12-23", "日报")
                .doesNotContain("??report.", "??alert.");
    }


    @Test
    void aiSwitchIsDisabledWhenNoAiProviderIsEnabled() throws Exception {
        when(projects.findAllIdAndName()).thenReturn(List.of());
        when(etlTasks.findNameOptions()).thenReturn(List.of());
        when(etlBatches.findNameOptions()).thenReturn(List.of());
        when(etlWorkflows.findAllByOrderByNameAsc()).thenReturn(List.of());
        when(alertConfig.webhookUrlOrNull()).thenReturn("https://hooks.example.com/x");
        when(alertConfig.emailSettingsOrNull()).thenReturn(null);
        when(aiProviders.isAssistAvailable()).thenReturn(false);

        String page = mvc.perform(get("/scheduled-reports/new")
                        .header("Accept-Language", "zh-CN").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("id=\"aiEnabled\"", "disabled=\"disabled\"",
                        "未启用 AI 功能或没有已启用的 AI 提供方")
                .doesNotContain("可选；关闭或 AI 不可用时直接发送结构化事实。");
    }

    @Test
    void aiSwitchCanBeUsedWhenAnAiProviderIsEnabled() throws Exception {
        when(projects.findAllIdAndName()).thenReturn(List.of());
        when(etlTasks.findNameOptions()).thenReturn(List.of());
        when(etlBatches.findNameOptions()).thenReturn(List.of());
        when(etlWorkflows.findAllByOrderByNameAsc()).thenReturn(List.of());
        when(alertConfig.webhookUrlOrNull()).thenReturn("https://hooks.example.com/x");
        when(alertConfig.emailSettingsOrNull()).thenReturn(null);
        when(aiProviders.isAssistAvailable()).thenReturn(true);

        String page = mvc.perform(get("/scheduled-reports/new")
                        .header("Accept-Language", "zh-CN").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("id=\"aiEnabled\"")
                .containsPattern("id=\"aiEnabled\"(?![^>]*disabled)")
                .doesNotContain("未启用 AI 功能或没有已启用的 AI 提供方");
    }

    @Test
    void saveRejectsEnablingAiWhenNoAiProviderIsEnabled() throws Exception {
        when(projects.findAllIdAndName()).thenReturn(List.of());
        when(etlTasks.findNameOptions()).thenReturn(List.of());
        when(etlBatches.findNameOptions()).thenReturn(List.of());
        when(etlWorkflows.findAllByOrderByNameAsc()).thenReturn(List.of());
        when(alertConfig.webhookUrlOrNull()).thenReturn("https://hooks.example.com/x");
        when(alertConfig.emailSettingsOrNull()).thenReturn(null);
        when(aiProviders.isAssistAvailable()).thenReturn(false);

        String page = mvc.perform(post("/scheduled-reports/save")
                        .header("Accept-Language", "zh-CN").with(asAdmin()).with(csrf())
                        .param("name", "x").param("scopeType", "ALL").param("aiEnabled", "true"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("当前没有已启用的 AI 提供方，无法开启 AI 摘要");
        org.mockito.Mockito.verify(reports, org.mockito.Mockito.never()).save(any());
    }

    @Test
    void previewRequiresATargetForScopedReportsInsteadOfAggregatingEverything() throws Exception {
        when(projects.findAllIdAndName()).thenReturn(List.of());
        when(etlTasks.findNameOptions()).thenReturn(List.of());
        when(etlBatches.findNameOptions()).thenReturn(List.of());
        when(etlWorkflows.findAllByOrderByNameAsc()).thenReturn(List.of());
        when(alertConfig.webhookUrlOrNull()).thenReturn("https://hooks.example.com/x");
        when(alertConfig.emailSettingsOrNull()).thenReturn(null);

        String page = mvc.perform(post("/scheduled-reports/preview")
                        .header("Accept-Language", "zh-CN").with(asAdmin()).with(csrf())
                        .param("name", "x").param("scopeType", "ETL_TASK"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("请选择报告范围内的具体对象")
                .doesNotContain("class=\"report-preview-card\"");
        org.mockito.Mockito.verifyNoInteractions(runner);
    }

    @Test
    void previewRendersInsideAnAutoOpenedModal() throws Exception {
        when(projects.findAllIdAndName()).thenReturn(List.of());
        when(etlTasks.findNameOptions()).thenReturn(List.of());
        when(etlBatches.findNameOptions()).thenReturn(List.of());
        when(etlWorkflows.findAllByOrderByNameAsc()).thenReturn(List.of());
        when(alertConfig.webhookUrlOrNull()).thenReturn("https://hooks.example.com/x");
        when(alertConfig.emailSettingsOrNull()).thenReturn(null);
        when(runner.previewReport(any())).thenReturn("PREVIEW BODY");

        String page = mvc.perform(post("/scheduled-reports/preview")
                        .header("Accept-Language", "zh-CN").with(asAdmin()).with(csrf())
                        .param("name", "x").param("scopeType", "ALL"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("id=\"report-preview-modal\"",
                        "report-preview-dialog", "PREVIEW BODY", "aria-hidden=\"false\"")
                .containsPattern("class=\"modal\\s+open\"")
                .doesNotContain("report-preview-card");
    }

    @Test
    void manualSendQueuesAsynchronouslyAndReturnsToList() throws Exception {
        ScheduledReport r = new ScheduledReport();
        r.setId(3L);
        r.setName("生产日报");
        when(reports.findById(3L)).thenReturn(java.util.Optional.of(r));
        when(runner.queueReport(r)).thenReturn(true);

        mvc.perform(post("/scheduled-reports/3/send").with(asAdmin()).with(csrf()))
                .andExpect(status().is3xxRedirection())
                .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers
                        .redirectedUrl("/scheduled-reports"));
    }


    @Test
    void historyCanBeExportedAsCsvWithFiltersAndDetails() throws Exception {
        ScheduledReport r = new ScheduledReport();
        r.setId(3L);
        r.setName("生产日报");
        when(reports.findById(3L)).thenReturn(java.util.Optional.of(r));
        com.qqmu.jync.model.ScheduledReportRun run = new com.qqmu.jync.model.ScheduledReportRun();
        run.setTriggerType("RETRY");
        run.setToken("2026-12-23");
        run.setStartedAt(java.time.Instant.parse("2026-12-23T01:05:00Z"));
        run.setSuccess(false);
        run.setResultKey("ai.report.dispatchFailed");
        run.setResultDetail("Webhook: HTTP 500, \"busy\"");
        when(reports.history(3L, Boolean.FALSE, "RETRY")).thenReturn(List.of(run));

        String csv = mvc.perform(get("/scheduled-reports/3/history.csv")
                        .param("result", "failed").param("trigger", "retry")
                        .header("Accept-Language", "zh-CN").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(csv).contains("时间", "触发方式", "失败详情", "失败重试",
                "2026-12-23T01:05:00Z".substring(0, 10),
                "Webhook: HTTP 500, \"\"busy\"\"");
    }


    @Test
    void creatingAnAllScopeReportDoesNotLoadScopeOptionLists() throws Exception {
        mvc.perform(get("/scheduled-reports/new").header("Accept-Language", "zh-CN")
                        .with(asAdmin()))
                .andExpect(status().isOk());

        org.mockito.Mockito.verifyNoInteractions(projects, etlTasks, etlBatches, etlWorkflows);
    }

    @Test
    void scopeOptionsEndpointReturnsOnePageAndIncludesTheSelectedTarget() throws Exception {
        ProjectRepository.IdAndName prod = org.mockito.Mockito.mock(
                ProjectRepository.IdAndName.class);
        when(prod.getId()).thenReturn(1L);
        when(prod.getName()).thenReturn("prod-orders");
        ProjectRepository.IdAndName selected = org.mockito.Mockito.mock(
                ProjectRepository.IdAndName.class);
        when(selected.getId()).thenReturn(9L);
        when(selected.getName()).thenReturn("prod-selected");
        when(projects.searchIdAndName(eq("prod"), any())).thenReturn(List.of(prod));
        when(projects.findIdAndNameById(9L)).thenReturn(java.util.Optional.of(selected));

        String json = mvc.perform(get("/scheduled-reports/scope-options")
                        .param("scope", "PROJECT").param("q", "prod")
                        .param("selected", "9")
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(json).contains("\"value\":\"PROJECT:9\"", "prod-selected",
                        "\"value\":\"PROJECT:1\"", "prod-orders",
                        "\"truncated\":false");
        org.mockito.Mockito.verify(projects).searchIdAndName(eq("prod"), any());
        org.mockito.Mockito.verify(projects).findIdAndNameById(9L);
        org.mockito.Mockito.verify(projects, org.mockito.Mockito.never())
                .findAllIdAndName();
    }

    @Test
    void editingAScopedReportLoadsOnlyThatScopesOptions() throws Exception {
        ScheduledReport r = new ScheduledReport();
        r.setId(3L);
        r.setName("ETL report");
        r.setScopeType("ETL_TASK");
        r.setScopeId(9L);
        r.setPeriod("DAILY");
        r.setSendTime("09:00");
        when(reports.findById(3L)).thenReturn(java.util.Optional.of(r));
        EtlTaskRepository.NameOption task = org.mockito.Mockito.mock(
                EtlTaskRepository.NameOption.class);
        when(task.getId()).thenReturn(9L);
        when(task.getName()).thenReturn("nightly-orders");
        when(etlTasks.searchNameOptions(eq(""), any())).thenReturn(List.of(task));

        String page = mvc.perform(get("/scheduled-reports/3/edit")
                        .header("Accept-Language", "zh-CN").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();

        assertThat(page).contains("value=\"ETL_TASK:9\"", "nightly-orders")
                .contains("id=\"scopeSearch\"");
        org.mockito.Mockito.verify(etlTasks).searchNameOptions(eq(""), any());
        org.mockito.Mockito.verifyNoInteractions(projects, etlBatches, etlWorkflows);
    }
}
