package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.authentication;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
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
import com.qqmu.jync.model.EtlWorkflowEdge;
import com.qqmu.jync.model.EtlWorkflowEdgeCondition;
import com.qqmu.jync.model.EtlWorkflowNode;
import com.qqmu.jync.model.EtlWorkflowNodeKind;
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

    @MockitoBean
    private com.qqmu.jync.service.DatabaseConfigService databaseConfigService;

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
        when(workflowService.latestRuns(List.of(1L)))
                .thenReturn(java.util.Map.of(1L, run));
        when(workflowService.nodeCounts(List.of(1L)))
                .thenReturn(java.util.Map.of(1L, 0L));

        String html = page("/etl/workflows");

        assertThat(html).contains("ec-daily")
                .contains("/etl/workflows/1/edit")
                .contains("/etl/workflows/1/export")
                // The run button is a plain form POST: the endpoint answers a redirect with
                // a flash message, which the fetch-based api-btn would misread as an error.
                .contains("action=\"/etl/workflows/1/run\"")
                .doesNotContain("data-action=\"/etl/workflows/1/run\"")
                // Workflows own their nav entry: the menu highlights them, not the tasks page.
                .contains("menu-item is-active\" href=\"/etl/workflows\"")
                .doesNotContain("menu-item is-active\" href=\"/etl\"")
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
                .contains("id=\"wf-node-retry\"")
                .contains("id=\"wf-kind-palette\"")
                .contains("data-kind=\"CONDITION\"")
                .contains("data-kind=\"SCRIPT\"")
                .contains("data-kind=\"NOTIFY\"")
                .contains("id=\"wf-node-config\"")
                .contains("id=\"wf-node-expr\"")
                .contains("id=\"wf-node-script-conn\"")
                .contains("id=\"wf-node-name\"")
                .contains("id=\"wf-node-notify-msg\"")
                // Settings and built-in nodes share the top row above the editor, so the
                // canvas is not pushed down by two stacked cards.
                .contains("class=\"wf-top-row\"")
                .contains("class=\"input wf-node-search\"")
                .contains("class=\"wf-canvas-toolbar\"")
                .contains("data-open-modal=\"etl-cron-help-modal\"")
                .contains("id=\"etl-cron-help-modal\"")
                .contains("id=\"wf-zoom-reset\"")
                .contains("id=\"wf-fullscreen\"")
                .contains("id=\"wf-fullscreen-save\"")
                .contains("id=\"wf-poll-expr-status\"")
                .contains("id=\"wf-add-node\"")
                .contains("id=\"wf-add-popover\"")
                .contains("id=\"wf-add-search\"")
                .contains("id=\"wf-add-kinds\"")
                .contains("id=\"wf-add-tasks\"")
                .doesNotContain("id=\"wf-zoom-in\"")
                .doesNotContain("id=\"wf-zoom-out\"")
                .contains("/js/etl-workflow.js")
                // Workflow pages load only the live/card-refresh domain helper they need;
                // project/ETL/table-preview and dashboard bundles must stay off this page.
                .contains("/js/app.js")
                .contains("/js/app-chrome.js")
                .contains("/js/app-live.js")
                .doesNotContain("/js/app-project.js")
                .doesNotContain("/js/app-etl.js")
                .doesNotContain("/js/app-dashboard.js")
                .doesNotContain("??wf.");
        int topRow = html.indexOf("class=\"wf-top-row\"");
        int kindPalette = html.indexOf("id=\"wf-kind-palette\"");
        int editor = html.indexOf("class=\"wf-editor\"");
        assertThat(topRow).isGreaterThan(-1);
        assertThat(kindPalette).isGreaterThan(topRow);
        assertThat(editor).isGreaterThan(kindPalette);
    }

    @Test
    void theEditorEmbedsBuiltInNodeSettingsInTheInitialGraph() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(8L);
        workflow.setName("builtins");
        workflow.setOwnerUsername("admin");
        EtlWorkflowNode condition = node(80L, 8L, 0L, 10, 20);
        condition.setKind(EtlWorkflowNodeKind.CONDITION);
        condition.setNodeName("检查结果");
        condition.setConditionExpr("nodesFailed == 0");
        when(workflowService.findById(8L)).thenReturn(Optional.of(workflow));
        when(workflowService.nodesOf(8L)).thenReturn(List.of(condition));
        when(workflowService.edgesOf(8L)).thenReturn(List.of());

        String html = page("/etl/workflows/8/edit");

        // The initial graph is inlined as a JS string, so its quotes are backslash-escaped.
        assertThat(html).contains("\\\"kind\\\":\\\"CONDITION\\\"")
                .contains("\\\"name\\\":\\\"\\u68C0\\u67E5\\u7ED3\\u679C\\\"")
                .contains("nodesFailed == 0")
                .contains("id=\"wf-auto-layout\"")
                .contains("id=\"wf-add-node\"")
                .doesNotContain("id=\"wf-duplicate-selected\"");
    }

    @Test
    void theEditorRendersItsScriptConnectionsWithoutTemplateErrors() throws Exception {
        com.qqmu.jync.repository.DatabaseConfigRepository.PaletteOption connection =
                org.mockito.Mockito.mock(
                        com.qqmu.jync.repository.DatabaseConfigRepository.PaletteOption.class);
        when(connection.getId()).thenReturn(1L);
        when(connection.getName()).thenReturn("mysql-src");
        when(connection.getType()).thenReturn(com.qqmu.jync.model.DatabaseType.MYSQL);
        when(connection.getRole()).thenReturn(com.qqmu.jync.model.ConnectionRole.SOURCE);
        when(databaseConfigService.paletteOptions()).thenReturn(List.of(connection));

        String html = page("/etl/workflows/new");

        assertThat(html).contains("mysql-src (MySQL)")
                .contains("id=\"wf-canvas\"")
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
        when(workflowService.runsOf(anyLong(),
                org.mockito.ArgumentMatchers.<Instant>isNull(),
                org.mockito.ArgumentMatchers.anyInt()))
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
        when(workflowService.runsOf(anyLong(),
                org.mockito.ArgumentMatchers.<Instant>isNull(),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(List.of(run));
        when(workflowService.countRuns(3L)).thenReturn(6L);
        when(workflowService.nodeRunsOf(9L)).thenReturn(List.of(nodeRun));
        when(workflowRunner.runOf(9L)).thenReturn(Optional.of(run));
        when(workflowRunner.nodeTaskNames(9L)).thenReturn(java.util.Map.of(42L, "dim-date"));

        String html = page("/etl/workflows/3");

        assertThat(html).contains("A dependency failed")
                .contains("dim-date")
                .contains("/etl/42")
                // A finished run never changes again: do not attach the 5-second refresh loop.
                .doesNotContain("data-refresh-url=\"/etl/workflows/runs/9/card\"")
                // Only the newest five runs are listed; the rest lives in the change log.
                .contains("Showing the latest 1 of 6 runs")
                .contains("View full history")
                .contains("etlView=WORKFLOWS")
                .contains("etlName=mon")
                // One finished FAILED run: the trend card appears with a 100% failure point.
                .contains("Run trend")
                .contains("Failure rate")
                .contains("Last 1 runs")
                .contains("0 succeeded · 1 failed · 0% success")
                .doesNotContain("error.etl.workflow.depFailed");
        // The default range is the bounded last-20 window; the table shows the newest five.
        verify(workflowService).runsOf(eq(3L), org.mockito.ArgumentMatchers.isNull(), eq(20));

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
    void theMonitorDrawsTheDagWithStatusColouredNodes() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(5L);
        workflow.setName("graph");
        workflow.setOwnerUsername("admin");
        EtlWorkflowRun run = new EtlWorkflowRun();
        run.setId(12L);
        run.setWorkflowId(5L);
        run.setStatus(EtlWorkflowRunStatus.SUCCESS);
        run.setTriggerType("MANUAL");
        when(workflowService.findById(5L)).thenReturn(Optional.of(workflow));
        when(workflowService.runsOf(anyLong(),
                org.mockito.ArgumentMatchers.<Instant>isNull(),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(List.of(run));
        // The node rows carry STALE node ids (901-903): the graph was re-saved after this
        // run, which replaces node rows. The colours must still follow the task ids.
        when(workflowService.nodeRunsOf(12L)).thenReturn(List.of(
                nodeRun(101L, 12L, 901L, 42L, EtlWorkflowNodeStatus.SUCCESS),
                nodeRun(102L, 12L, 902L, 43L, EtlWorkflowNodeStatus.FAILED),
                nodeRun(103L, 12L, 903L, 44L, EtlWorkflowNodeStatus.BLOCKED)));
        when(workflowRunner.runOf(12L)).thenReturn(Optional.of(run));
        when(workflowRunner.nodeTaskNames(12L)).thenReturn(java.util.Map.of(
                42L, "dim-date", 43L, "fact-sale", 44L, "notify"));
        when(workflowService.graph(5L)).thenReturn(new EtlWorkflowService.GraphSnapshot(
                workflow,
                List.of(node(1L, 5L, 42L, 40, 40),
                        node(2L, 5L, 43L, 280, 40),
                        node(3L, 5L, 44L, 520, 40)),
                List.of(edge(5L, 1L, 2L, EtlWorkflowEdgeCondition.SUCCESS),
                        edge(5L, 2L, 3L, EtlWorkflowEdgeCondition.FAILURE)),
                java.util.Map.of(42L, "dim-date", 43L, "fact-sale", 44L, "notify")));

        String html = page("/etl/workflows/5?run=12");

        assertThat(html).contains("wf-monitor-canvas")
                .contains("data-keep-scroll=\"wf-monitor\"")
                .contains("wf-monitor-legend")
                .contains("status-SUCCESS")
                .contains("status-FAILED")
                .contains("status-BLOCKED")
                .contains("dim-date")
                .contains("fact-sale")
                .contains("cond-FAILURE")
                .contains("wf-mon-arrow-success")
                .contains("wf-mon-arrow-failure")
                .contains("marker-end=\"url(#wf-mon-arrow-failure)\"")
                .contains("Succeeded")
                .contains("Failed")
                .contains("Blocked")
                .doesNotContain("??wf.");

        String chinese = mvc.perform(get("/etl/workflows/5?run=12").with(asAdmin())
                        .locale(java.util.Locale.CHINA))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(chinese).contains("已成功").contains("执行失败").contains("已阻断")
                .doesNotContain("??wf.");
    }

    @Test
    void theMonitorShiftsNegativeCanvasCoordinatesIntoView() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(8L);
        workflow.setName("negative");
        workflow.setOwnerUsername("admin");
        EtlWorkflowRun run = new EtlWorkflowRun();
        run.setId(13L);
        run.setWorkflowId(8L);
        run.setStatus(EtlWorkflowRunStatus.SUCCESS);
        when(workflowService.findById(8L)).thenReturn(Optional.of(workflow));
        when(workflowService.runsOf(anyLong(),
                org.mockito.ArgumentMatchers.<Instant>isNull(),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(List.of(run));
        when(workflowService.nodeRunsOf(13L)).thenReturn(List.of());
        when(workflowRunner.runOf(13L)).thenReturn(Optional.of(run));
        when(workflowService.graph(8L)).thenReturn(new EtlWorkflowService.GraphSnapshot(
                workflow,
                List.of(node(1L, 8L, 42L, -200, -100)),
                List.of(),
                java.util.Map.of(42L, "dim-date")));

        String html = page("/etl/workflows/8?run=13");

        assertThat(html).contains("style=\"left:40px;top:40px\"");
    }

    @Test
    void aRunningRunKeepsTheMonitorRefreshAndAFinishedOneStopsIt() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(7L);
        workflow.setName("live");
        workflow.setOwnerUsername("admin");
        EtlWorkflowRun running = new EtlWorkflowRun();
        running.setId(21L);
        running.setWorkflowId(7L);
        running.setStatus(EtlWorkflowRunStatus.RUNNING);
        running.setStartedAt(Instant.parse("2026-12-18T01:00:00Z"));
        when(workflowService.findById(7L)).thenReturn(Optional.of(workflow));
        when(workflowService.runsOf(anyLong(),
                org.mockito.ArgumentMatchers.<Instant>isNull(),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(List.of(running));
        when(workflowService.nodeRunsOf(21L)).thenReturn(List.of());
        when(workflowRunner.runOf(21L)).thenReturn(Optional.of(running));
        when(workflowRunner.isRunning(7L)).thenReturn(true);
        when(workflowService.graph(7L)).thenReturn(new EtlWorkflowService.GraphSnapshot(
                workflow,
                List.of(node(1L, 7L, 42L, 40, 40)),
                List.of(),
                java.util.Map.of(42L, "dim-date")));

        String runningPage = page("/etl/workflows/7");
        assertThat(runningPage)
                .contains("data-refresh-url=\"/etl/workflows/runs/21/card\"")
                .contains("bindCardRefresh('wf-run-card'");

        running.setStatus(EtlWorkflowRunStatus.SUCCESS);
        running.setFinishedAt(Instant.parse("2026-12-18T01:00:05Z"));
        String finishedFragment = mvc.perform(get("/etl/workflows/runs/21/card").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(finishedFragment)
                .contains("id=\"wf-run-card\"")
                .doesNotContain("data-refresh-url");
    }

    @Test
    void theExecutionFlowCardShowsTheStructureBeforeAnyRun() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(6L);
        workflow.setName("fresh");
        workflow.setOwnerUsername("admin");
        when(workflowService.findById(6L)).thenReturn(Optional.of(workflow));
        when(workflowService.runsOf(anyLong(),
                org.mockito.ArgumentMatchers.<Instant>isNull(),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(List.of());
        when(workflowService.activeRun(6L)).thenReturn(Optional.empty());
        when(workflowRunner.isRunning(6L)).thenReturn(false);
        when(workflowService.graph(6L)).thenReturn(new EtlWorkflowService.GraphSnapshot(
                workflow,
                List.of(node(1L, 6L, 42L, 40, 40), node(2L, 6L, 43L, 280, 40)),
                List.of(edge(6L, 1L, 2L, EtlWorkflowEdgeCondition.SUCCESS)),
                java.util.Map.of(42L, "dim-date", 43L, "fact-sale")));

        String html = page("/etl/workflows/6");

        // The left card is the execution flow (structural DAG, grey nodes), not a second
        // run-history card.
        assertThat(html).contains("wf-monitor-canvas")
                .contains("status-NONE")
                .contains("Execution flow")
                .doesNotContain("??wf.");
    }

    @Test
    void theMonitorNamesBuiltInNodesByKindAndShowsAFalseCondition() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(7L);
        workflow.setName("builtins");
        workflow.setOwnerUsername("admin");
        EtlWorkflowRun run = new EtlWorkflowRun();
        run.setId(9L);
        run.setWorkflowId(7L);
        run.setStatus(EtlWorkflowRunStatus.SUCCESS);
        run.setStartedAt(Instant.parse("2026-12-04T00:00:00Z"));
        run.setFinishedAt(Instant.parse("2026-12-04T00:00:10Z"));
        EtlWorkflowNode condition = node(70L, 7L, 0L, 40, 40);
        condition.setKind(EtlWorkflowNodeKind.CONDITION);
        condition.setConditionExpr("nodesSucceeded > 5");
        EtlWorkflowNode task = node(71L, 7L, 42L, 280, 40);
        EtlWorkflowNode script = node(72L, 7L, 0L, 520, 40);
        script.setKind(EtlWorkflowNodeKind.SCRIPT);
        EtlWorkflowNode ddl = node(73L, 7L, 0L, 760, 40);
        ddl.setKind(EtlWorkflowNodeKind.SCRIPT);
        when(workflowService.findById(7L)).thenReturn(Optional.of(workflow));
        when(workflowService.runsOf(anyLong(),
                org.mockito.ArgumentMatchers.<Instant>isNull(),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(List.of(run));
        when(workflowRunner.runOf(9L)).thenReturn(Optional.of(run));
        EtlWorkflowNodeRun scriptRun = nodeRun(3L, 9L, 72L, 0L,
                EtlWorkflowNodeStatus.SUCCESS);
        scriptRun.setDetail("wf.node.script.result:7,12");
        EtlWorkflowNodeRun ddlRun = nodeRun(4L, 9L, 73L, 0L,
                EtlWorkflowNodeStatus.SUCCESS);
        ddlRun.setDetail("wf.node.script.result:-1,30");
        when(workflowService.nodeRunsOf(9L)).thenReturn(List.of(
                nodeRun(1L, 9L, 70L, 0L, EtlWorkflowNodeStatus.CONDITION_FALSE),
                nodeRun(2L, 9L, 71L, 42L, EtlWorkflowNodeStatus.SUCCESS),
                scriptRun, ddlRun));
        when(workflowRunner.nodeTaskNames(9L)).thenReturn(java.util.Map.of(42L, "dim"));
        when(workflowService.graph(7L)).thenReturn(new EtlWorkflowService.GraphSnapshot(
                workflow, List.of(condition, task, script, ddl), List.of(),
                java.util.Map.of(42L, "dim")));

        String html = page("/etl/workflows/7");

        assertThat(html).contains("Condition")
                .contains("Condition false")
                .contains("dim")
                // The successful script node shows its outcome where an error would sit.
                .contains("7 row(s) affected \u00b7 12 ms")
                .contains("Done \u00b7 30 ms")
                .doesNotContain("#0");
    }

    @Test
    void theMonitorDistinguishesBypassedReusedAndNotRunNodes() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(8L);
        workflow.setName("statuses");
        workflow.setOwnerUsername("admin");
        EtlWorkflowRun run = new EtlWorkflowRun();
        run.setId(14L);
        run.setWorkflowId(8L);
        run.setStatus(EtlWorkflowRunStatus.SUCCESS);
        run.setStartedAt(Instant.parse("2026-12-04T00:00:00Z"));
        run.setFinishedAt(Instant.parse("2026-12-04T00:00:10Z"));
        EtlWorkflowNode condition = node(80L, 8L, 0L, 40, 40);
        condition.setKind(EtlWorkflowNodeKind.CONDITION);
        EtlWorkflowNode script = node(81L, 8L, 0L, 280, 40);
        script.setKind(EtlWorkflowNodeKind.SCRIPT);
        EtlWorkflowNode wait = node(82L, 8L, 0L, 520, 40);
        wait.setKind(EtlWorkflowNodeKind.WAIT);
        EtlWorkflowNode canceledNode = node(83L, 8L, 0L, 760, 40);
        canceledNode.setKind(EtlWorkflowNodeKind.WAIT);
        EtlWorkflowNodeRun bypassed = nodeRun(201L, 14L, 80L, 0L,
                EtlWorkflowNodeStatus.SUCCESS);
        bypassed.setDetail("wf.node.bypassed");
        EtlWorkflowNodeRun reused = nodeRun(202L, 14L, 81L, 0L,
                EtlWorkflowNodeStatus.SUCCESS);
        reused.setDetail("wf.node.reused:9");
        EtlWorkflowNodeRun canceled = nodeRun(203L, 14L, 83L, 0L,
                EtlWorkflowNodeStatus.SKIPPED);
        canceled.setErrorMessage("error.etl.workflow.canceled");
        when(workflowService.findById(8L)).thenReturn(Optional.of(workflow));
        when(workflowService.runsOf(anyLong(),
                org.mockito.ArgumentMatchers.<Instant>isNull(),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(List.of(run));
        when(workflowService.nodeRunsOf(14L)).thenReturn(List.of(bypassed, reused, canceled));
        when(workflowRunner.runOf(14L)).thenReturn(Optional.of(run));
        when(workflowService.graph(8L)).thenReturn(new EtlWorkflowService.GraphSnapshot(
                workflow, List.of(condition, script, wait, canceledNode),
                List.of(edge(8L, 80L, 81L, EtlWorkflowEdgeCondition.SUCCESS),
                        edge(8L, 82L, 81L, EtlWorkflowEdgeCondition.SUCCESS)),
                java.util.Map.of()));

        String html = page("/etl/workflows/8?run=14");

        assertThat(html).contains("data-status=\"BYPASSED\"")
                .contains("data-status=\"REUSED\"")
                .contains("data-status=\"CANCELED\"")
                .contains("data-status=\"NONE\"")
                .doesNotContain("data-status=\"WAITING\"")
                .contains("wf-view-icon")
                .containsPattern("href=\"/vendor/icons\\.svg\\?v=[^\"]*#pause-fill\"")
                .containsPattern("href=\"/vendor/icons\\.svg\\?v=[^\"]*#arrow-repeat\"")
                .containsPattern("href=\"/vendor/icons\\.svg\\?v=[^\"]*#x-lg\"")
                .contains("is-taken")
                .contains("is-idle")
                .contains("wf-legend-note");
    }

    @Test
    void theRunStateEndpointAndIdleWatchDetectNewScheduledRuns() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(3L);
        workflow.setName("idle");
        workflow.setOwnerUsername("admin");
        EtlWorkflowRun run = new EtlWorkflowRun();
        run.setId(9L);
        run.setWorkflowId(3L);
        run.setStatus(EtlWorkflowRunStatus.SUCCESS);
        when(workflowService.findById(3L)).thenReturn(Optional.of(workflow));
        when(workflowService.runsOf(3L, 1)).thenReturn(List.of(run));
        when(workflowService.runsOf(anyLong(),
                org.mockito.ArgumentMatchers.<Instant>isNull(),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(List.of(run));
        when(workflowService.nodeRunsOf(9L)).thenReturn(List.of());
        when(workflowRunner.runOf(9L)).thenReturn(Optional.of(run));
        when(workflowRunner.isRunning(3L)).thenReturn(true);

        String state = mvc.perform(get("/etl/workflows/3/run-state").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(state).contains("\"found\":true")
                .contains("\"running\":true")
                .contains("\"latestRunId\":9");

        String html = page("/etl/workflows/3");
        assertThat(html).contains("id=\"wf-run-watch\"")
                .contains("data-url=\"/etl/workflows/3/run-state\"")
                .contains("data-latest=\"9\"")
                .contains("data-pinned=\"false\"");

        // A bookmarked historical run must keep showing that run and not auto-jump.
        String pinned = page("/etl/workflows/3?run=9");
        assertThat(pinned).contains("data-pinned=\"true\"");

        // A poll for a deleted run must still render an empty card, never throw.
        String missing = mvc.perform(get("/etl/workflows/runs/999/card").with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(missing).contains("id=\"wf-run-card\"");
    }

    @Test
    void theTrendRangeUsesADateWindowAndTheCardRefreshesWhileRunning() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(3L);
        workflow.setName("trend");
        workflow.setOwnerUsername("admin");
        EtlWorkflowRun run = new EtlWorkflowRun();
        run.setId(9L);
        run.setWorkflowId(3L);
        run.setStatus(EtlWorkflowRunStatus.SUCCESS);
        run.setStartedAt(Instant.parse("2026-12-04T00:00:00Z"));
        run.setFinishedAt(Instant.parse("2026-12-04T00:00:10Z"));
        when(workflowService.findById(3L)).thenReturn(Optional.of(workflow));
        when(workflowService.runsOf(anyLong(),
                org.mockito.ArgumentMatchers.any(Instant.class),
                org.mockito.ArgumentMatchers.anyInt())).thenReturn(List.of(run));
        when(workflowService.nodeRunsOf(anyLong())).thenReturn(List.of());
        when(workflowRunner.isRunning(3L)).thenReturn(true);

        String html = page("/etl/workflows/3?range=7d");

        assertThat(html).contains("range=7d")
                .contains("data-refresh-url=\"/etl/workflows/3/trend-card?range=7d\"")
                .contains("id=\"wf-trend-card\"");
        verify(workflowService).runsOf(eq(3L),
                org.mockito.ArgumentMatchers.any(Instant.class), eq(1_000));

        String fragment = mvc.perform(get("/etl/workflows/3/trend-card?range=7d")
                        .with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        assertThat(fragment).contains("id=\"wf-trend-card\"")
                .contains("data-refresh-url")
                .contains("Run trend");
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
        when(workflowService.runsOf(anyLong(),
                org.mockito.ArgumentMatchers.<Instant>isNull(),
                org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(java.util.List.of(active, old));
        when(workflowService.activeRun(4L)).thenReturn(Optional.of(active));
        when(workflowRunner.runOf(9L)).thenReturn(Optional.of(old));
        when(workflowService.nodeRunsOf(anyLong())).thenReturn(java.util.List.of());
        when(workflowRunner.isRunning(4L)).thenReturn(true);

        String html = page("/etl/workflows/4?run=9");

        assertThat(html).contains("/etl/workflows/runs/10/cancel")
                .doesNotContain("/etl/workflows/runs/9/cancel")
                .contains("action=\"/etl/workflows/4/run\"")
                .doesNotContain("data-action=\"/etl/workflows/4/run\"");
    }

    private static EtlWorkflowNode node(Long id, Long workflowId, Long taskId, int x, int y) {
        EtlWorkflowNode node = new EtlWorkflowNode();
        node.setId(id);
        node.setWorkflowId(workflowId);
        node.setTaskId(taskId);
        node.setPosX(x);
        node.setPosY(y);
        return node;
    }

    private static EtlWorkflowEdge edge(Long workflowId, Long from, Long to,
                                        EtlWorkflowEdgeCondition condition) {
        EtlWorkflowEdge edge = new EtlWorkflowEdge();
        edge.setWorkflowId(workflowId);
        edge.setFromNodeId(from);
        edge.setToNodeId(to);
        edge.setCondition(condition);
        return edge;
    }

    private static EtlWorkflowNodeRun nodeRun(Long id, Long runId, Long nodeId, Long taskId,
                                              EtlWorkflowNodeStatus status) {
        EtlWorkflowNodeRun nodeRun = new EtlWorkflowNodeRun();
        nodeRun.setId(id);
        nodeRun.setRunId(runId);
        nodeRun.setNodeId(nodeId);
        nodeRun.setTaskId(taskId);
        nodeRun.setStatus(status);
        return nodeRun;
    }

    private String page(String url) throws Exception {
        return mvc.perform(get(url).with(asAdmin()))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
    }

    private static RequestPostProcessor asAdmin() {
        return asRole(UserRole.ADMIN);
    }

    private static RequestPostProcessor asRole(UserRole role) {
        AppUser user = new AppUser();
        user.setId(1L);
        user.setUsername(role.name().toLowerCase());
        user.setPasswordHash("not-checked-here");
        user.setRole(role);
        com.qqmu.jync.service.auth.SyncUserDetails principal =
                new com.qqmu.jync.service.auth.SyncUserDetails(user, false);
        return authentication(new UsernamePasswordAuthenticationToken(
                principal, null, principal.getAuthorities()));
    }

    /**
     * The range selector only re-windows the trend chart. A workflow whose last run is older
     * than the selected window must still show that run in the history table and the monitor.
     */
    @Test
    void theRangeSelectorDoesNotEmptyTheRunTable() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(3L);
        workflow.setName("idle");
        workflow.setOwnerUsername("admin");
        when(workflowService.findById(3L)).thenReturn(Optional.of(workflow));
        EtlWorkflowRun old = new EtlWorkflowRun();
        old.setId(9L);
        old.setWorkflowId(3L);
        old.setStatus(EtlWorkflowRunStatus.SUCCESS);
        old.setStartedAt(Instant.parse("2026-11-01T00:00:00Z"));
        when(workflowService.runsOf(eq(3L), org.mockito.ArgumentMatchers.<Instant>isNull(),
                anyInt())).thenReturn(List.of(old));
        // The trend window (7d) has nothing: the run is a month old.
        when(workflowService.runsOf(eq(3L),
                org.mockito.ArgumentMatchers.any(Instant.class),
                anyInt())).thenReturn(List.of());

        String html = page("/etl/workflows/3?range=7d");

        assertThat(html).contains("idle", "#9");
    }

    @Test
    void aFailedRunOffersResumeAndTheEndpointStartsANewRun() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(3L);
        workflow.setName("resume-me");
        workflow.setOwnerUsername("admin");
        EtlWorkflowRun failed = new EtlWorkflowRun();
        failed.setId(9L);
        failed.setWorkflowId(3L);
        failed.setStatus(EtlWorkflowRunStatus.FAILED);
        failed.setStartedAt(Instant.parse("2026-12-04T00:00:00Z"));
        failed.setFinishedAt(Instant.parse("2026-12-04T00:05:00Z"));
        when(workflowService.findById(3L)).thenReturn(Optional.of(workflow));
        when(workflowService.runsOf(anyLong(),
                org.mockito.ArgumentMatchers.<Instant>isNull(), anyInt()))
                .thenReturn(List.of(failed));
        when(workflowRunner.runOf(9L)).thenReturn(Optional.of(failed));
        when(workflowService.nodeRunsOf(9L)).thenReturn(List.of());
        when(workflowService.countRuns(3L)).thenReturn(1L);

        String html = page("/etl/workflows/3?run=9");

        assertThat(html).contains("/etl/workflows/3/resume/9");

        EtlWorkflowRun newRun = new EtlWorkflowRun();
        newRun.setId(10L);
        newRun.setWorkflowId(3L);
        when(workflowRunner.resume(any(), eq(9L))).thenReturn(newRun);

        mvc.perform(post("/etl/workflows/3/resume/9").with(asAdmin()).with(csrf()))
                .andExpect(redirectedUrl("/etl/workflows/3?run=10"));
        verify(workflowRunner).resume(any(), eq(9L));
    }

    @Test
    void theExportEndpointRefusesViewers() throws Exception {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(9L);
        workflow.setName("secret");
        workflow.setOwnerUsername("admin");
        when(workflowService.findById(9L)).thenReturn(Optional.of(workflow));
        when(workflowService.exportJson(9L)).thenReturn("{\"nodes\":[]}");

        // The JSON carries script SQL in plain text; the list page only renders the export
        // button for writers. A viewer fetching the URL directly gets the app's standard
        // page-request denial: a redirect to the home page's "no permission" banner.
        mvc.perform(get("/etl/workflows/9/export").with(asRole(UserRole.VIEWER)))
                .andExpect(status().isFound())
                .andExpect(redirectedUrl("/?denied"));

        // A writer is not free to read another owner's workflow either: exporting is as
        // sensitive as the editor (script SQL in plain text), so it carries the same
        // ownership gate — guessing an id must not download someone else's workflow.
        mvc.perform(get("/etl/workflows/9/export").with(asRole(UserRole.OPS)))
                .andExpect(status().isFound())
                .andExpect(redirectedUrl("/?denied"));

        mvc.perform(get("/etl/workflows/9/export").with(asAdmin()))
                .andExpect(status().isOk());
    }
}
