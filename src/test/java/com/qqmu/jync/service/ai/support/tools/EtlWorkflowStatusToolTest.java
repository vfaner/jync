package com.qqmu.jync.service.ai.support.tools;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowNode;
import com.qqmu.jync.model.EtlWorkflowRun;
import com.qqmu.jync.model.EtlWorkflowRunStatus;
import com.qqmu.jync.service.ai.support.ToolContext;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.etl.EtlWorkflowRunner;
import com.qqmu.jync.service.etl.EtlWorkflowService;

import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/** The assistant needs one cheap call for "which DAGs exist and how did the last run end". */
class EtlWorkflowStatusToolTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final ToolContext ctx = new ToolContext(mock(AccessGuard.class));
    private final EtlWorkflowService workflows = mock(EtlWorkflowService.class);
    private final EtlWorkflowRunner runner = mock(EtlWorkflowRunner.class);
    private final EtlWorkflowStatusTool tool = new EtlWorkflowStatusTool(workflows, runner);

    private String run() {
        ObjectNode args = mapper.createObjectNode();
        return mapper.writeValueAsString(tool.execute(args, ctx));
    }

    @Test
    void listsScheduleStateAndTheLastRun() {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(7L);
        workflow.setName("nightly-dag");
        workflow.setCronExpression("0 0 2 * * ?");
        workflow.setEnabled(true);
        when(workflows.findAll()).thenReturn(List.of(workflow));
        when(runner.runningWorkflowIds(List.of(7L))).thenReturn(java.util.Set.of(7L));
        when(workflows.nodeCounts(List.of(7L))).thenReturn(java.util.Map.of(7L, 1L));
        EtlWorkflowRun run = new EtlWorkflowRun();
        run.setId(9L);
        run.setStatus(EtlWorkflowRunStatus.SUCCESS);
        run.setTriggerType("SCHEDULE");
        run.setStartedAt(Instant.parse("2026-12-07T02:00:00Z"));
        when(workflows.latestRuns(List.of(7L))).thenReturn(java.util.Map.of(7L, run));

        String json = run();

        assertThat(json).contains("\"name\":\"nightly-dag\"")
                .contains("\"running\":true")
                .contains("\"nodes\":1")
                .contains("\"status\":\"SUCCESS\"")
                .contains("\"trigger\":\"SCHEDULE\"");
    }

    @Test
    void theQueryFiltersByName() {
        EtlWorkflow a = new EtlWorkflow();
        a.setId(1L);
        a.setName("orders-dag");
        EtlWorkflow b = new EtlWorkflow();
        b.setId(2L);
        b.setName("customers-dag");
        when(workflows.findAll()).thenReturn(List.of(a, b));
        when(runner.runningWorkflowIds(org.mockito.ArgumentMatchers.anyList()))
                .thenReturn(java.util.Set.of());
        when(workflows.latestRuns(org.mockito.ArgumentMatchers.anyList()))
                .thenReturn(java.util.Map.of());
        when(workflows.nodeCounts(org.mockito.ArgumentMatchers.anyList()))
                .thenReturn(java.util.Map.of(1L, 0L));

        ObjectNode args = mapper.createObjectNode();
        args.put("query", "order");

        String json = mapper.writeValueAsString(tool.execute(args, ctx));

        assertThat(json).contains("orders-dag").doesNotContain("customers-dag");
    }
}
