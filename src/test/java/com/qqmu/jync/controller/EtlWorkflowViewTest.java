package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import com.qqmu.jync.model.AppUser;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowNodeRun;
import com.qqmu.jync.model.EtlWorkflowNodeStatus;
import com.qqmu.jync.model.EtlWorkflowRun;
import com.qqmu.jync.model.EtlWorkflowRunStatus;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.etl.EtlWorkflowRunner;
import com.qqmu.jync.service.etl.EtlWorkflowService;

/** The three workflow pages render with the shared layout and no unresolved keys. */
@SpringBootTest
@AutoConfigureMockMvc
@TestPropertySource(properties = {
        "app.github-url=https://example.com/repo",
        "sync.ai.enabled=false",
        "spring.datasource.url=jdbc:h2:mem:wfview;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.quartz.job-store-type=memory",
        "app.tls.enabled=false",
        "app.tls.directory=target/wfview-tls"
})
class EtlWorkflowViewTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private EtlWorkflowService workflowService;

    @MockitoBean
    private EtlWorkflowRunner workflowRunner;

    @org.springframework.beans.factory.annotation.Autowired
    private com.qqmu.jync.repository.EtlTaskRepository etlTasks;

    @Test
    void theListPageShowsWorkflowsAndTheirLastRun() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(1L);
        workflow.setName("ec-daily");
        workflow.setOwnerUsername("admin");
        EtlWorkflowRun run = new EtlWorkflowRun();
        run.setId(5L);
        run.setWorkflowId(1L);
        run.setStatus(EtlWorkflowRunStatus.SUCCESS);
        when(workflowService.findAll()).thenReturn(List.of(workflow));
        when(workflowService.latestRun(1L)).thenReturn(Optional.of(run));
        when(workflowService.nodesOf(1L)).thenReturn(List.of());

        String html = page("/etl/workflows");

        assertThat(html).contains("ec-daily")
                .contains("/etl/workflows/1/edit")
                .contains("/etl/workflows/1/export")
                .doesNotContain("??wf.");
    }

    @Test
    void theEditorRendersThePaletteAndTheCanvas() throws Exception {
        String html = page("/etl/workflows/new");

        assertThat(html).contains("id=\"wf-canvas\"")
                .contains("id=\"wf-palette\"")
                .contains("data-condition=\"SUCCESS\"")
                .contains("data-condition=\"FAILURE\"")
                .contains("data-condition=\"ALWAYS\"")
                .contains("/js/etl-workflow.js")
                .doesNotContain("??wf.");
    }

    @Test
    void thePaletteFlagsTasksThatKeepTheirOwnSchedule() throws Exception {
        com.qqmu.jync.model.EtlTask scheduled = new com.qqmu.jync.model.EtlTask();
        scheduled.setName("nightly");
        scheduled.setSourceDbId(1L);
        scheduled.setTargetDbId(2L);
        scheduled.setTargetTable("t");
        scheduled.setSourceSql("select 1");
        scheduled.setEnabled(true);
        scheduled.setCronExpression("0 0 2 * * ?");
        scheduled.setOwnerUsername("admin");
        com.qqmu.jync.model.EtlTask manual = new com.qqmu.jync.model.EtlTask();
        manual.setName("adhoc");
        manual.setSourceDbId(1L);
        manual.setTargetDbId(2L);
        manual.setTargetTable("t");
        manual.setSourceSql("select 1");
        manual.setOwnerUsername("admin");
        etlTasks.save(scheduled);
        etlTasks.save(manual);

        String html = page("/etl/workflows/new");

        assertThat(html).contains("data-scheduled=\"true\"")
                .contains("wf-clear-schedules");
        int scheduledPos = html.indexOf("title=\"nightly\"");
        int manualPos = html.indexOf("title=\"adhoc\"");
        assertThat(html.substring(scheduledPos, scheduledPos + 220))
                .contains("data-scheduled=\"true\"");
        assertThat(html.substring(manualPos, manualPos + 220))
                .doesNotContain("data-scheduled");
    }

    @Test
    void theDetailPageRendersWithoutRuns() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(2L);
        workflow.setName("empty");
        workflow.setOwnerUsername("admin");
        when(workflowService.findById(2L)).thenReturn(Optional.of(workflow));
        when(workflowService.runsOf(anyLong(), org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(List.of());

        String html = page("/etl/workflows/2");

        assertThat(html).contains("empty")
                .doesNotContain("??wf.");
    }

    @Test
    void theMonitorLocalizesNodeReasonsAndLinksTheTaskRun() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(3L);
        workflow.setName("mon");
        workflow.setOwnerUsername("admin");
        EtlWorkflowRun run = new EtlWorkflowRun();
        run.setId(9L);
        run.setWorkflowId(3L);
        run.setStatus(EtlWorkflowRunStatus.FAILED);
        run.setTriggerType("MANUAL");
        EtlWorkflowNodeRun nodeRun = new EtlWorkflowNodeRun();
        nodeRun.setId(1L);
        nodeRun.setRunId(9L);
        nodeRun.setNodeId(1L);
        nodeRun.setTaskId(42L);
        nodeRun.setStatus(EtlWorkflowNodeStatus.SKIPPED);
        nodeRun.setErrorMessage("error.etl.workflow.depFailed");
        when(workflowService.findById(3L)).thenReturn(Optional.of(workflow));
        when(workflowService.runsOf(anyLong(), org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(List.of(run));
        when(workflowService.nodeRunsOf(9L)).thenReturn(List.of(nodeRun));
        when(workflowRunner.runOf(9L)).thenReturn(Optional.of(run));
        when(workflowRunner.nodeTaskNames(9L)).thenReturn(java.util.Map.of(42L, "dim-date"));

        String html = page("/etl/workflows/3");

        assertThat(html).contains("A dependency failed")
                .contains("dim-date")
                .contains("/etl/42")
                .contains("data-refresh-url=\"/etl/workflows/runs/9/card\"")
                .doesNotContain("error.etl.workflow.depFailed");

        String fragment = mvc.perform(get("/etl/workflows/runs/9/card").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(fragment).contains("id=\"wf-run-card\"").contains("A dependency failed");

        String chinese = mvc.perform(get("/etl/workflows/runs/9/card").with(asAdmin())
                        .locale(java.util.Locale.CHINA))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(chinese).contains("依赖节点失败");
    }

    @Test
    void theCancelActionTargetsTheActiveRunNotTheSelectedHistoryRow() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(4L);
        workflow.setName("mon");
        workflow.setOwnerUsername("admin");
        EtlWorkflowRun old = new EtlWorkflowRun();
        old.setId(9L);
        old.setWorkflowId(4L);
        old.setStatus(EtlWorkflowRunStatus.SUCCESS);
        EtlWorkflowRun active = new EtlWorkflowRun();
        active.setId(10L);
        active.setWorkflowId(4L);
        active.setStatus(EtlWorkflowRunStatus.RUNNING);
        when(workflowService.findById(4L)).thenReturn(Optional.of(workflow));
        when(workflowService.runsOf(anyLong(), org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(java.util.List.of(active, old));
        when(workflowService.activeRun(4L)).thenReturn(Optional.of(active));
        when(workflowRunner.runOf(9L)).thenReturn(Optional.of(old));
        when(workflowService.nodeRunsOf(anyLong())).thenReturn(java.util.List.of());
        when(workflowRunner.isRunning(4L)).thenReturn(true);

        String html = page("/etl/workflows/4?run=9");

        assertThat(html).contains("/etl/workflows/runs/10/cancel")
                .doesNotContain("/etl/workflows/runs/9/cancel");
    }

    private String page(String url) throws Exception {
        return mvc.perform(get(url).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
    }

    private static RequestPostProcessor asAdmin() {
        AppUser user = new AppUser();
        user.setId(1L);
        user.setUsername("admin");
        user.setPasswordHash("not-checked-here");
        user.setRole(UserRole.ADMIN);
        com.qqmu.jync.service.auth.SyncUserDetails principal =
                new com.qqmu.jync.service.auth.SyncUserDetails(user, false);
        return authentication(new UsernamePasswordAuthenticationToken(
                principal, null, principal.getAuthorities()));
    }
}
