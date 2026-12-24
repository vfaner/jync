package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.context.ApplicationEventPublisher;

import com.qqmu.jync.dto.EtlWorkflowForm;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWorkflow;
import com.qqmu.jync.model.EtlWorkflowEdge;
import com.qqmu.jync.model.EtlWorkflowNode;
import com.qqmu.jync.model.EtlWorkflowNodeKind;
import com.qqmu.jync.model.EtlWorkflowRun;
import com.qqmu.jync.model.EtlWorkflowRunStatus;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.EtlWorkflowEdgeRepository;
import com.qqmu.jync.repository.EtlWorkflowNodeRepository;
import com.qqmu.jync.repository.EtlWorkflowNodeRunRepository;
import com.qqmu.jync.repository.EtlWorkflowRepository;
import com.qqmu.jync.repository.EtlWorkflowRunRepository;
import com.qqmu.jync.service.auth.AccessGuard;

class EtlWorkflowServiceTest {

    private EtlWorkflowRepository workflows;
    private EtlWorkflowNodeRepository nodes;
    private EtlWorkflowEdgeRepository edges;
    private EtlWorkflowRunRepository runs;
    private EtlWorkflowNodeRunRepository nodeRuns;
    private EtlTaskRepository tasks;
    private EtlWorkflowService service;

    @BeforeEach
    void setUp() {
        workflows = mock(EtlWorkflowRepository.class);
        nodes = mock(EtlWorkflowNodeRepository.class);
        edges = mock(EtlWorkflowEdgeRepository.class);
        runs = mock(EtlWorkflowRunRepository.class);
        nodeRuns = mock(EtlWorkflowNodeRunRepository.class);
        tasks = mock(EtlTaskRepository.class);
        when(runs.countByWorkflowIdAndStatus(any(), any())).thenReturn(0L);
        when(workflows.save(any())).thenAnswer(invocation -> {
            EtlWorkflow workflow = invocation.getArgument(0);
            if (workflow.getId() == null) {
                workflow.setId(1L);
            }
            return workflow;
        });
        when(nodes.save(any())).thenAnswer(invocation -> {
            EtlWorkflowNode node = invocation.getArgument(0);
            if (node.getId() == null) {
                node.setId((long) (int) (Math.random() * 1000) + 10);
            }
            return node;
        });
        service = new EtlWorkflowService(workflows, nodes, edges, runs, nodeRuns, tasks,
                new tools.jackson.databind.ObjectMapper(),
                mock(ApplicationEventPublisher.class), null);
    }

    @Test
    void purgeRunsBeforeDeletesNodeRowsTogetherWithTheirRuns() {
        EtlWorkflowRun first = new EtlWorkflowRun();
        first.setId(11L);
        EtlWorkflowRun second = new EtlWorkflowRun();
        second.setId(12L);
        when(runs.findExpired(any(), any(), any(), any()))
                .thenReturn(List.of(first, second), List.of());

        int removed = service.purgeRunsBefore(Instant.now(), null, EtlWorkflowRunStatus.SUCCESS);

        assertThat(removed).isEqualTo(2);
        verify(nodeRuns).deleteByRunIdIn(List.of(11L, 12L));
        verify(runs).deleteAllById(List.of(11L, 12L));
    }

    @Test
    void purgeRunsBeforeNeverTouchesRunningRows() {
        int removed = service.purgeRunsBefore(Instant.now(), null, EtlWorkflowRunStatus.RUNNING);

        assertThat(removed).isZero();
        verify(runs, times(0)).findExpired(any(), any(), any(), any());
    }

    @Test
    void theMonitorSnapshotIsCachedUntilTheWorkflowChanges() {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(1L);
        when(workflows.findById(1L)).thenReturn(Optional.of(workflow));
        when(nodes.findByWorkflowIdOrderByIdAsc(1L)).thenReturn(List.of());
        when(edges.findByWorkflowIdOrderByIdAsc(1L)).thenReturn(List.of());

        service.graph(1L);
        service.graph(1L);
        // Second read is a cache hit: the 5-second monitor refresh must not re-read the
        // definition, nodes, edges and task names on every tick.
        verify(workflows, times(1)).findById(1L);

        service.onWorkflowChanged(new EtlWorkflowChangedEvent(1L, false));
        service.graph(1L);
        verify(workflows, times(2)).findById(1L);
    }

    @Test
    void theListLookupsAreGrouped() {
        EtlWorkflowRun run = new EtlWorkflowRun();
        run.setId(9L);
        run.setWorkflowId(1L);
        when(runs.findLatestByWorkflowIds(List.of(1L))).thenReturn(List.of(run));
        EtlWorkflowNodeRepository.WorkflowNodeCount count =
                mock(EtlWorkflowNodeRepository.WorkflowNodeCount.class);
        when(count.getWorkflowId()).thenReturn(1L);
        when(count.getTotal()).thenReturn(3L);
        when(nodes.countByWorkflowIds(List.of(1L))).thenReturn(List.of(count));

        assertThat(service.latestRuns(List.of(1L))).containsEntry(1L, run);
        assertThat(service.nodeCounts(List.of(1L))).containsEntry(1L, 3L);
    }

    @Test
    void retryBudgetsAreClampedWhenSavedAndExported() {
        when(tasks.findById(1L)).thenReturn(Optional.of(task(1L, "one")));
        when(tasks.findById(2L)).thenReturn(Optional.of(task(2L, "two")));
        EtlWorkflowForm form = form("a", "b");
        form.getNodes().get(0).setRetry(3);
        form.getNodes().get(1).setRetry(99);

        EtlWorkflow saved = service.save(form, AccessGuard.system());

        ArgumentCaptor<EtlWorkflowNode> savedNodes =
                ArgumentCaptor.forClass(EtlWorkflowNode.class);
        verify(nodes, times(2)).save(savedNodes.capture());
        assertThat(savedNodes.getAllValues())
                .extracting(EtlWorkflowNode::getRetryCount).containsExactly(3, 10);
        when(workflows.findById(saved.getId())).thenReturn(Optional.of(saved));
        when(nodes.findByWorkflowIdOrderByIdAsc(saved.getId()))
                .thenReturn(savedNodes.getAllValues());
        when(edges.findByWorkflowIdOrderByIdAsc(saved.getId())).thenReturn(List.of());
        assertThat(service.exportJson(saved.getId()))
                .contains("\"retry\":3").contains("\"retry\":10");
    }

    @Test
    void builtInNodesKeepTheirKindAndUseTheNoTaskSentinel() {
        when(tasks.findById(1L)).thenReturn(Optional.of(task(1L, "one")));
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("wf");
        EtlWorkflowForm.Node task = new EtlWorkflowForm.Node();
        task.setKey("a");
        task.setTaskId(1L);
        EtlWorkflowForm.Node condition = new EtlWorkflowForm.Node();
        condition.setKey("c");
        condition.setKind("CONDITION");
        condition.setConditionExpr("rowsWritten > 0");
        EtlWorkflowForm.Node script = new EtlWorkflowForm.Node();
        script.setKey("s");
        script.setKind("SCRIPT");
        script.setScriptConnectionId(5L);
        script.setScriptSql("UPDATE t SET flag = 1");
        EtlWorkflowForm.Node notify = new EtlWorkflowForm.Node();
        notify.setKey("n");
        notify.setKind("NOTIFY");
        notify.setNotifyMessage("done ${workflow}");
        form.getNodes().addAll(List.of(task, condition, script, notify));
        EtlWorkflowForm.Edge edge = new EtlWorkflowForm.Edge();
        edge.setFrom("a");
        edge.setTo("c");
        form.getEdges().add(edge);

        EtlWorkflow saved = service.save(form, AccessGuard.system());

        ArgumentCaptor<EtlWorkflowNode> savedNodes =
                ArgumentCaptor.forClass(EtlWorkflowNode.class);
        verify(nodes, times(4)).save(savedNodes.capture());
        assertThat(savedNodes.getAllValues()).extracting(EtlWorkflowNode::getKind)
                .containsExactly(EtlWorkflowNodeKind.TASK, EtlWorkflowNodeKind.CONDITION,
                        EtlWorkflowNodeKind.SCRIPT, EtlWorkflowNodeKind.NOTIFY);
        assertThat(savedNodes.getAllValues()).extracting(EtlWorkflowNode::getTaskId)
                .containsExactly(1L, EtlWorkflowNode.NO_TASK, EtlWorkflowNode.NO_TASK,
                        EtlWorkflowNode.NO_TASK);
        assertThat(savedNodes.getAllValues().get(1).getConditionExpr())
                .isEqualTo("rowsWritten > 0");
        assertThat(savedNodes.getAllValues().get(2).getScriptConnectionId()).isEqualTo(5L);
        assertThat(savedNodes.getAllValues().get(3).getNotifyMessage())
                .isEqualTo("done ${workflow}");

        when(workflows.findById(saved.getId())).thenReturn(Optional.of(saved));
        when(nodes.findByWorkflowIdOrderByIdAsc(saved.getId()))
                .thenReturn(savedNodes.getAllValues());
        when(edges.findByWorkflowIdOrderByIdAsc(saved.getId())).thenReturn(List.of());
        assertThat(service.exportJson(saved.getId()))
                .contains("\"kind\":\"CONDITION\"")
                .contains("\"conditionExpr\":\"rowsWritten > 0\"")
                .contains("\"kind\":\"SCRIPT\"")
                .contains("\"scriptSql\":\"UPDATE t SET flag = 1\"")
                .contains("\"notifyMessage\":\"done ${workflow}\"");
    }

    @Test
    void httpNodeIsSavedAndTheGlobalSwitchesRejectDisabledKinds() {
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("http-wf");
        EtlWorkflowForm.Node http = new EtlWorkflowForm.Node();
        http.setKey("h");
        http.setKind("HTTP");
        http.setHttpMethod("post");
        http.setHttpUrl("https://api.example.com/callback");
        http.setHttpBody("{\"workflow\":\"${workflow}\"}");
        form.getNodes().add(http);

        EtlWorkflow saved = service.save(form, AccessGuard.system());
        ArgumentCaptor<EtlWorkflowNode> captor = ArgumentCaptor.forClass(EtlWorkflowNode.class);
        verify(nodes).save(captor.capture());
        assertThat(captor.getValue().getKind()).isEqualTo(EtlWorkflowNodeKind.HTTP);
        assertThat(captor.getValue().getHttpMethod()).isEqualTo("POST");
        assertThat(captor.getValue().getHttpUrl()).isEqualTo("https://api.example.com/callback");
        assertThat(saved.getId()).isEqualTo(1L);

        WorkflowFeatureSwitches disabled = mock(WorkflowFeatureSwitches.class);
        when(disabled.httpEnabled()).thenReturn(false);
        when(disabled.scriptEnabled()).thenReturn(false);
        org.springframework.test.util.ReflectionTestUtils.setField(
                service, "featureSwitches", disabled);
        EtlWorkflowForm disabledForm = new EtlWorkflowForm();
        disabledForm.setName("blocked");
        EtlWorkflowForm.Node script = new EtlWorkflowForm.Node();
        script.setKey("s");
        script.setKind("SCRIPT");
        script.setScriptConnectionId(5L);
        script.setScriptSql("UPDATE t SET x = 1");
        disabledForm.getNodes().add(script);
        assertThatThrownBy(() -> service.save(disabledForm, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.workflow.script.disabled");
        disabledForm.getNodes().clear();
        disabledForm.getNodes().add(http);
        assertThatThrownBy(() -> service.save(disabledForm, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.workflow.http.disabled");
    }

    @Test
    void nodeNamesAreNormalizedExportedAndRejectedWhenInvalid() {
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("named");
        EtlWorkflowForm.Node condition = new EtlWorkflowForm.Node();
        condition.setKey("c");
        condition.setKind("CONDITION");
        condition.setName("  回写   订单状态 ");
        condition.setConditionExpr("rowsWritten > 0");
        EtlWorkflowForm.Node notify = new EtlWorkflowForm.Node();
        notify.setKey("n");
        notify.setKind("NOTIFY");
        notify.setName("通知结果");
        notify.setNotifyMessage("done");
        form.getNodes().addAll(List.of(condition, notify));

        EtlWorkflow saved = service.save(form, AccessGuard.system());

        ArgumentCaptor<EtlWorkflowNode> captor = ArgumentCaptor.forClass(EtlWorkflowNode.class);
        verify(nodes, times(2)).save(captor.capture());
        assertThat(captor.getAllValues()).extracting(EtlWorkflowNode::getNodeName)
                .containsExactly("回写 订单状态", "通知结果");
        when(workflows.findById(saved.getId())).thenReturn(Optional.of(saved));
        when(nodes.findByWorkflowIdOrderByIdAsc(saved.getId()))
                .thenReturn(captor.getAllValues());
        when(edges.findByWorkflowIdOrderByIdAsc(saved.getId())).thenReturn(List.of());
        assertThat(service.exportJson(saved.getId()))
                .contains("\"name\":\"回写 订单状态\"")
                .contains("\"name\":\"通知结果\"");

        EtlWorkflowForm duplicate = new EtlWorkflowForm();
        duplicate.setName("dup");
        EtlWorkflowForm.Node first = new EtlWorkflowForm.Node();
        first.setKey("a");
        first.setKind("CONDITION");
        first.setName("同名");
        first.setConditionExpr("rowsWritten > 0");
        EtlWorkflowForm.Node second = new EtlWorkflowForm.Node();
        second.setKey("b");
        second.setKind("NOTIFY");
        second.setName(" 同名 ");
        second.setNotifyMessage("x");
        duplicate.getNodes().addAll(List.of(first, second));
        assertThatThrownBy(() -> service.save(duplicate, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.workflow.nodeName.duplicate:同名");

        EtlWorkflowForm tooLong = new EtlWorkflowForm();
        tooLong.setName("long");
        EtlWorkflowForm.Node longNode = new EtlWorkflowForm.Node();
        longNode.setKey("c");
        longNode.setKind("CONDITION");
        longNode.setName("x".repeat(65));
        longNode.setConditionExpr("rowsWritten > 0");
        tooLong.getNodes().add(longNode);
        assertThatThrownBy(() -> service.save(tooLong, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.workflow.nodeName.tooLong");
    }

    @Test
    void importedNodeNamesAreKept() {
        String json = "{\"name\":\"wf\",\"nodes\":[{\"key\":\"c\",\"kind\":\"CONDITION\","
                + "\"name\":\"检查写入\",\"conditionExpr\":\"rowsWritten > 0\"}],\"edges\":[]}";

        service.importJson(json, AccessGuard.system());

        ArgumentCaptor<EtlWorkflowNode> savedNode =
                ArgumentCaptor.forClass(EtlWorkflowNode.class);
        verify(nodes).save(savedNode.capture());
        assertThat(savedNode.getValue().getNodeName()).isEqualTo("检查写入");
    }

    @Test
    void aMalformedConditionIsRefusedBeforeSaving() {
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("wf");
        EtlWorkflowForm.Node condition = new EtlWorkflowForm.Node();
        condition.setKey("c");
        condition.setKind("CONDITION");
        condition.setConditionExpr("rowsWritten >> 0");
        form.getNodes().add(condition);

        assertThatThrownBy(() -> service.save(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.workflow.condition.invalid");
    }

    /**
     * The column is varchar(500); an over-long but syntactically valid expression used to pass
     * validation and die at persist with a 500. The import path already enforced the bound.
     */
    /**
     * The runner re-checks a SCRIPT node's connection against the workflow OWNER, so an
     * admin editing another user's workflow must not bind a connection that owner's
     * scheduled runs will always refuse — the save must fail, not the run.
     */
    @Test
    void anAdminCannotBindAConnectionTheWorkflowOwnerCannotUse() {
        com.qqmu.jync.model.EtlWorkflow existing = new com.qqmu.jync.model.EtlWorkflow();
        existing.setId(3L);
        existing.setName("owned-by-ops");
        existing.setOwnerUsername("ops");
        when(workflows.findById(3L)).thenReturn(java.util.Optional.of(existing));

        com.qqmu.jync.model.DatabaseConfig adminConnection =
                new com.qqmu.jync.model.DatabaseConfig();
        adminConnection.setId(5L);
        adminConnection.setName("admin-db");
        adminConnection.setType(com.qqmu.jync.model.DatabaseType.MYSQL);
        adminConnection.setOwnerUsername("admin");
        com.qqmu.jync.service.DatabaseConfigService configs =
                mock(com.qqmu.jync.service.DatabaseConfigService.class);
        when(configs.findById(5L)).thenReturn(java.util.Optional.of(adminConnection));
        org.springframework.test.util.ReflectionTestUtils.setField(
                service, "databaseConfigs", configs);

        com.qqmu.jync.model.AppUser opsUser = new com.qqmu.jync.model.AppUser();
        opsUser.setUsername("ops");
        opsUser.setRole(com.qqmu.jync.model.UserRole.OPS);
        com.qqmu.jync.repository.AppUserRepository users =
                mock(com.qqmu.jync.repository.AppUserRepository.class);
        when(users.findByUsername("ops")).thenReturn(java.util.Optional.of(opsUser));
        org.springframework.test.util.ReflectionTestUtils.setField(service, "users", users);

        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setId(3L);
        form.setName("owned-by-ops");
        EtlWorkflowForm.Node script = new EtlWorkflowForm.Node();
        script.setKey("s");
        script.setKind("SCRIPT");
        script.setScriptConnectionId(5L);
        script.setScriptSql("UPDATE t SET a = 1");
        form.getNodes().add(script);

        assertThatThrownBy(() -> service.save(form,
                AccessGuard.of("admin", com.qqmu.jync.model.UserRole.ADMIN)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.ownership.reference:admin-db");
    }

    @Test
    void anOverLongConditionIsRefusedBeforeSaving() {
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("wf");
        EtlWorkflowForm.Node condition = new EtlWorkflowForm.Node();
        condition.setKey("c");
        condition.setKind("CONDITION");
        StringBuilder expression = new StringBuilder("rowsWritten > 0");
        while (expression.length() <= 500) {
            expression.append(" AND rowsRead >= 0");
        }
        condition.setConditionExpr(expression.toString());
        form.getNodes().add(condition);

        assertThatThrownBy(() -> service.save(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.workflow.condition.tooLong");
    }

    @Test
    void importedBuiltInNodesAreRebuiltWithoutATaskName() {
        String json = "{\"name\":\"wf\",\"nodes\":[{\"key\":\"c\",\"kind\":\"CONDITION\","
                + "\"conditionExpr\":\"rowsWritten > 0\",\"x\":10,\"y\":20}],\"edges\":[]}";

        service.importJson(json, AccessGuard.system());

        ArgumentCaptor<EtlWorkflowNode> savedNode =
                ArgumentCaptor.forClass(EtlWorkflowNode.class);
        verify(nodes).save(savedNode.capture());
        assertThat(savedNode.getValue().getKind()).isEqualTo(EtlWorkflowNodeKind.CONDITION);
        assertThat(savedNode.getValue().getTaskId()).isEqualTo(EtlWorkflowNode.NO_TASK);
        assertThat(savedNode.getValue().getConditionExpr()).isEqualTo("rowsWritten > 0");
    }

    @Test
    void savingKeepsIdsOfSurvivingNodesAndDeletesRemovedOnes() {
        EtlWorkflow existing = new EtlWorkflow();
        existing.setId(1L);
        existing.setName("wf");
        when(workflows.findById(1L)).thenReturn(Optional.of(existing));
        EtlWorkflowNode kept = new EtlWorkflowNode();
        kept.setId(50L);
        kept.setWorkflowId(1L);
        kept.setKind(EtlWorkflowNodeKind.CONDITION);
        kept.setTaskId(EtlWorkflowNode.NO_TASK);
        kept.setPosX(10);
        kept.setPosY(10);
        EtlWorkflowNode removed = new EtlWorkflowNode();
        removed.setId(51L);
        removed.setWorkflowId(1L);
        removed.setKind(EtlWorkflowNodeKind.WAIT);
        removed.setTaskId(EtlWorkflowNode.NO_TASK);
        when(nodes.findByWorkflowIdOrderByIdAsc(1L)).thenReturn(List.of(kept, removed));

        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setId(1L);
        form.setName("wf");
        EtlWorkflowForm.Node condition = new EtlWorkflowForm.Node();
        condition.setKey("n50");
        condition.setKind("CONDITION");
        condition.setConditionExpr("rowsWritten > 0");
        condition.setX(88);
        condition.setY(99);
        EtlWorkflowForm.Node fresh = new EtlWorkflowForm.Node();
        fresh.setKey("n" + Long.MAX_VALUE + "_1");
        fresh.setKind("WAIT");
        fresh.setDelaySeconds(5);
        form.getNodes().addAll(List.of(condition, fresh));

        service.save(form, AccessGuard.system());

        // The node the editor still references is updated in place: run rows keep matching
        // its id after a re-save.
        assertThat(kept.getId()).isEqualTo(50L);
        assertThat(kept.getPosX()).isEqualTo(88);
        assertThat(kept.getPosY()).isEqualTo(99);
        assertThat(kept.getConditionExpr()).isEqualTo("rowsWritten > 0");
        @SuppressWarnings("unchecked")
        ArgumentCaptor<Iterable<EtlWorkflowNode>> deleted =
                ArgumentCaptor.forClass(Iterable.class);
        verify(nodes).deleteAll(deleted.capture());
        assertThat(deleted.getValue()).containsExactly(removed);
        verify(nodes, times(2)).save(any());
    }

    @Test
    void notifyWebhookUrlsAreKeptClearedAndReEncryptedOnSave() {
        com.qqmu.jync.util.CryptoUtil crypto =
                mock(com.qqmu.jync.util.CryptoUtil.class);
        com.qqmu.jync.service.alert.AlertConfigService alertConfigs =
                mock(com.qqmu.jync.service.alert.AlertConfigService.class);
        org.springframework.test.util.ReflectionTestUtils.setField(service, "crypto", crypto);
        org.springframework.test.util.ReflectionTestUtils.setField(service, "alertConfigs",
                alertConfigs);
        when(crypto.encrypt("https://hooks.example/a")).thenReturn("enc-a");

        // The stored workflow has one notify node (id 50) whose URL was saved earlier; the
        // editor resubmits it under key "n50" with a null field, which must keep the secret.
        EtlWorkflow existing = new EtlWorkflow();
        existing.setId(1L);
        existing.setName("wf");
        when(workflows.findById(1L)).thenReturn(Optional.of(existing));
        EtlWorkflowNode old = new EtlWorkflowNode();
        old.setId(50L);
        old.setWorkflowId(1L);
        old.setKind(EtlWorkflowNodeKind.NOTIFY);
        old.setTaskId(EtlWorkflowNode.NO_TASK);
        old.setNotifyWebhookUrlEnc("enc-old");
        when(nodes.findByWorkflowIdOrderByIdAsc(1L)).thenReturn(List.of(old));

        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setId(1L);
        form.setName("wf");
        form.getNodes().add(notifyNode("n50", "keep", null));
        form.getNodes().add(notifyNode("b", "clear", ""));
        form.getNodes().add(notifyNode("c", "fresh", "https://hooks.example/a"));

        service.save(form, AccessGuard.system());

        ArgumentCaptor<EtlWorkflowNode> savedNodes =
                ArgumentCaptor.forClass(EtlWorkflowNode.class);
        verify(nodes, times(3)).save(savedNodes.capture());
        assertThat(savedNodes.getAllValues())
                .extracting(EtlWorkflowNode::getNotifyWebhookUrlEnc)
                .containsExactly("enc-old", null, "enc-a");
        // A typed URL goes through the same validator as the alert settings webhook.
        verify(alertConfigs).validateWebhookUrl("https://hooks.example/a");
    }

    private static EtlWorkflowForm.Node notifyNode(String key, String message, String url) {
        EtlWorkflowForm.Node node = new EtlWorkflowForm.Node();
        node.setKey(key);
        node.setKind("NOTIFY");
        node.setNotifyMessage(message);
        node.setNotifyWebhookUrl(url);
        return node;
    }

    @Test
    void importedRetryBudgetsAreStored() {
        when(tasks.findAllByName("one")).thenReturn(List.of(task(1L, "one")));
        when(tasks.findById(1L)).thenReturn(Optional.of(task(1L, "one")));
        String json = "{\"name\":\"wf\",\"nodes\":[{\"key\":\"a\",\"task\":\"one\","
                + "\"x\":10,\"y\":20,\"retry\":7}],\"edges\":[]}";

        service.importJson(json, AccessGuard.system());

        ArgumentCaptor<EtlWorkflowNode> savedNode =
                ArgumentCaptor.forClass(EtlWorkflowNode.class);
        verify(nodes).save(savedNode.capture());
        assertThat(savedNode.getValue().getRetryCount()).isEqualTo(7);
    }

    private EtlTask task(Long id, String name) {
        EtlTask task = new EtlTask();
        task.setId(id);
        task.setName(name);
        task.setOwnerUsername("admin");
        return task;
    }

    private EtlWorkflowForm form(String first, String second) {
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("wf");
        EtlWorkflowForm.Node a = new EtlWorkflowForm.Node();
        a.setKey("a");
        a.setTaskId(1L);
        EtlWorkflowForm.Node b = new EtlWorkflowForm.Node();
        b.setKey("b");
        b.setTaskId(2L);
        form.getNodes().add(a);
        form.getNodes().add(b);
        if (first != null) {
            EtlWorkflowForm.Edge edge = new EtlWorkflowForm.Edge();
            edge.setFrom(first);
            edge.setTo(second);
            form.getEdges().add(edge);
        }
        return form;
    }

    @Test
    void clearNodeSchedulesHandsTheCronToTheWorkflow() {
        EtlTask one = task(1L, "one");
        one.setCronExpression("0 0 2 * * ?");
        one.setEnabled(true);
        when(tasks.findById(1L)).thenReturn(Optional.of(one));
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("wf");
        form.setClearNodeSchedules(true);
        EtlWorkflowForm.Node a = new EtlWorkflowForm.Node();
        a.setKey("a");
        a.setTaskId(1L);
        form.getNodes().add(a);

        service.save(form, AccessGuard.system());

        assertThat(one.getCronExpression()).isNull();
        verify(tasks).save(one);
    }

    @Test
    void withoutTheFlagTheTaskKeepsItsOwnCron() {
        EtlTask one = task(1L, "one");
        one.setCronExpression("0 0 2 * * ?");
        one.setEnabled(true);
        when(tasks.findById(1L)).thenReturn(Optional.of(one));
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("wf");
        EtlWorkflowForm.Node a = new EtlWorkflowForm.Node();
        a.setKey("a");
        a.setTaskId(1L);
        form.getNodes().add(a);

        service.save(form, AccessGuard.system());

        assertThat(one.getCronExpression()).isEqualTo("0 0 2 * * ?");
    }

    @Test
    void aCycleIsRefused() {
        when(tasks.findById(1L)).thenReturn(Optional.of(task(1L, "one")));
        when(tasks.findById(2L)).thenReturn(Optional.of(task(2L, "two")));
        EtlWorkflowForm form = form("a", "b");
        EtlWorkflowForm.Edge back = new EtlWorkflowForm.Edge();
        back.setFrom("b");
        back.setTo("a");
        form.getEdges().add(back);

        assertThatThrownBy(() -> service.save(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.workflow.cycle");
    }

    @Test
    void theSameTaskCannotBeTwoNodes() {
        when(tasks.findById(1L)).thenReturn(Optional.of(task(1L, "one")));
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("wf");
        EtlWorkflowForm.Node a = new EtlWorkflowForm.Node();
        a.setKey("a");
        a.setTaskId(1L);
        EtlWorkflowForm.Node b = new EtlWorkflowForm.Node();
        b.setKey("b");
        b.setTaskId(1L);
        form.getNodes().add(a);
        form.getNodes().add(b);

        assertThatThrownBy(() -> service.save(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.workflow.node.duplicate");
    }

    @Test
    void aBatchMemberCannotJoinAWorkflow() {
        EtlTask member = task(1L, "member");
        member.setBatchId(9L);
        when(tasks.findById(1L)).thenReturn(Optional.of(member));
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("wf");
        EtlWorkflowForm.Node a = new EtlWorkflowForm.Node();
        a.setKey("a");
        a.setTaskId(1L);
        form.getNodes().add(a);

        assertThatThrownBy(() -> service.save(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("error.etl.workflow.memberTask");
    }

    @Test
    void importRefusesANameSharedByTwoTasks() {
        EtlTask first = task(1L, "dup");
        EtlTask second = task(2L, "dup");
        when(tasks.findAllByName("dup")).thenReturn(java.util.List.of(first, second));

        assertThatThrownBy(() -> service.importJson(
                "{\"name\":\"wf\",\"nodes\":[{\"key\":\"n1\",\"task\":\"dup\"}],"
                        + "\"edges\":[]}", AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("error.etl.workflow.taskAmbiguous");
    }

    @Test
    void importRejectsAJsonNullDocumentWithTheLocalizedInvalidError() {
        assertThatThrownBy(() -> service.importJson("null", AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.workflow.json.invalid");
    }

    @Test
    void exportAndImportRoundTripKeepsTheGraph() {
        when(tasks.findById(1L)).thenReturn(Optional.of(task(1L, "one")));
        when(tasks.findById(2L)).thenReturn(Optional.of(task(2L, "two")));
        when(tasks.findAllByName("one")).thenReturn(java.util.List.of(task(1L, "one")));
        when(tasks.findAllByName("two")).thenReturn(java.util.List.of(task(2L, "two")));
        EtlWorkflowNode nodeA = new EtlWorkflowNode();
        nodeA.setId(11L);
        nodeA.setWorkflowId(1L);
        nodeA.setTaskId(1L);
        nodeA.setPosX(10);
        nodeA.setPosY(20);
        EtlWorkflowNode nodeB = new EtlWorkflowNode();
        nodeB.setId(12L);
        nodeB.setWorkflowId(1L);
        nodeB.setTaskId(2L);
        EtlWorkflowEdge edge = new EtlWorkflowEdge();
        edge.setFromNodeId(11L);
        edge.setToNodeId(12L);
        edge.setCondition(com.qqmu.jync.model.EtlWorkflowEdgeCondition.FAILURE);
        when(nodes.findByWorkflowIdOrderByIdAsc(1L)).thenReturn(java.util.List.of(nodeA, nodeB));
        when(edges.findByWorkflowIdOrderByIdAsc(1L)).thenReturn(java.util.List.of(edge));
        when(tasks.findNameOptionsByIdIn(any())).thenReturn(java.util.List.of(
                nameOption(1L, "one"), nameOption(2L, "two")));
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(1L);
        workflow.setName("wf");
        when(workflows.findById(1L)).thenReturn(Optional.of(workflow));

        String json = service.exportJson(1L);
        assertThat(json).contains("\"task\":\"one\"").contains("\"task\":\"two\"");

        assertThat(json).contains("\"from\":\"n1\"")
                .contains("\"to\":\"n2\"")
                .contains("\"condition\":\"FAILURE\"");

        EtlWorkflow imported = service.importJson(json, AccessGuard.system());
        assertThat(imported.getName()).isEqualTo("wf");
        ArgumentCaptor<EtlWorkflowNode> savedNodes =
                ArgumentCaptor.forClass(EtlWorkflowNode.class);
        verify(nodes, times(2)).save(savedNodes.capture());
        assertThat(savedNodes.getAllValues())
                .extracting(EtlWorkflowNode::getTaskId).containsExactly(1L, 2L);
        assertThat(savedNodes.getAllValues().get(0).getPosX()).isEqualTo(10);
        ArgumentCaptor<EtlWorkflowEdge> savedEdges =
                ArgumentCaptor.forClass(EtlWorkflowEdge.class);
        verify(edges).save(savedEdges.capture());
        assertThat(savedEdges.getValue().getFromNodeId())
                .isEqualTo(savedNodes.getAllValues().get(0).getId());
        assertThat(savedEdges.getValue().getCondition())
                .isEqualTo(com.qqmu.jync.model.EtlWorkflowEdgeCondition.FAILURE);
    }

    /**
     * A script connection id is per-deployment: exporting it raw made cross-instance
     * imports fail (or worse, bind a stranger's connection with the same id). The export
     * carries the connection name and the import resolves it like a TASK node's name.
     */
    @Test
    void aScriptNodeExportsItsConnectionNameAndImportsByNameAcrossInstances() {
        com.qqmu.jync.service.DatabaseConfigService configs =
                mock(com.qqmu.jync.service.DatabaseConfigService.class);
        org.springframework.test.util.ReflectionTestUtils.setField(
                service, "databaseConfigs", configs);
        com.qqmu.jync.model.DatabaseConfig here = new com.qqmu.jync.model.DatabaseConfig();
        here.setId(5L);
        here.setName("report-db");
        when(configs.findById(5L)).thenReturn(Optional.of(here));

        EtlWorkflowNode script = new EtlWorkflowNode();
        script.setId(21L);
        script.setWorkflowId(1L);
        script.setKind(com.qqmu.jync.model.EtlWorkflowNodeKind.SCRIPT);
        script.setScriptConnectionId(5L);
        script.setScriptSql("SELECT 1");
        when(nodes.findByWorkflowIdOrderByIdAsc(1L)).thenReturn(java.util.List.of(script));
        when(edges.findByWorkflowIdOrderByIdAsc(1L)).thenReturn(java.util.List.of());
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(1L);
        workflow.setName("wf");
        when(workflows.findById(1L)).thenReturn(Optional.of(workflow));

        String json = service.exportJson(1L);
        assertThat(json).contains("\"scriptConnection\":\"report-db\"");

        // Another deployment: same connection name, different id.
        com.qqmu.jync.model.DatabaseConfig there = new com.qqmu.jync.model.DatabaseConfig();
        there.setId(77L);
        there.setName("report-db");
        when(configs.findAll()).thenReturn(java.util.List.of(there));
        when(configs.findById(5L)).thenReturn(Optional.empty());
        when(configs.findById(77L)).thenReturn(Optional.of(there));

        service.importJson(json, AccessGuard.system());

        ArgumentCaptor<EtlWorkflowNode> saved = ArgumentCaptor.forClass(EtlWorkflowNode.class);
        verify(nodes).save(saved.capture());
        assertThat(saved.getValue().getScriptConnectionId()).isEqualTo(77L);
    }

    @Test
    void headerLinesAcceptCarriageReturnOnlySeparatorsAndRejectBadNames() {
        EtlWorkflowService.validateHeaderLines("X-A: 1\rX-B: 2");

        assertThatThrownBy(() -> EtlWorkflowService.validateHeaderLines("Bad Header: 1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.workflow.http.headersInvalid");
    }

    @Test
    void waitQueryAndHttpSettingsArePersistedAndExported() {
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("extras");
        form.setConcurrencyPolicy("QUEUE");
        EtlWorkflowForm.Node wait = new EtlWorkflowForm.Node();
        wait.setKey("w");
        wait.setKind("WAIT");
        wait.setDelaySeconds(15);
        EtlWorkflowForm.Node query = new EtlWorkflowForm.Node();
        query.setKey("q");
        query.setKind("QUERY");
        query.setScriptConnectionId(5L);
        query.setScriptSql("SELECT 1");
        query.setQueryOutputName("cnt");
        EtlWorkflowForm.Node http = new EtlWorkflowForm.Node();
        http.setKey("h");
        http.setKind("HTTP");
        http.setHttpMethod("POST");
        http.setHttpUrl("https://example.com/cb");
        http.setHttpExpectStatus("200,201");
        http.setHttpExtractName("id");
        http.setHttpExtractPath("data.id");
        http.setHttpAssertPath("status");
        http.setHttpAssertValue("ok");
        EtlWorkflowForm.Node notify = new EtlWorkflowForm.Node();
        notify.setKey("n");
        notify.setKind("NOTIFY");
        notify.setNotifyMessage("done");
        notify.setNotifyFormat("DING_TALK");
        form.getNodes().addAll(List.of(wait, query, http, notify));

        EtlWorkflow saved = service.save(form, AccessGuard.system());

        assertThat(saved.getConcurrencyPolicy())
                .isEqualTo(com.qqmu.jync.model.EtlWorkflowConcurrencyPolicy.QUEUE);
        ArgumentCaptor<EtlWorkflowNode> cap = ArgumentCaptor.forClass(EtlWorkflowNode.class);
        verify(nodes, times(4)).save(cap.capture());
        assertThat(cap.getAllValues()).anySatisfy(n -> {
            assertThat(n.getKind()).isEqualTo(EtlWorkflowNodeKind.WAIT);
            assertThat(n.getDelaySeconds()).isEqualTo(15);
        });
        assertThat(cap.getAllValues()).anySatisfy(n -> {
            assertThat(n.getKind()).isEqualTo(EtlWorkflowNodeKind.QUERY);
            assertThat(n.getQueryOutputName()).isEqualTo("cnt");
        });
        assertThat(cap.getAllValues()).anySatisfy(n -> {
            assertThat(n.getKind()).isEqualTo(EtlWorkflowNodeKind.HTTP);
            assertThat(n.getHttpExpectStatus()).isEqualTo("200,201");
            assertThat(n.getHttpExtractName()).isEqualTo("id");
            assertThat(n.getHttpAssertValue()).isEqualTo("ok");
        });
        assertThat(cap.getAllValues()).anySatisfy(n -> {
            assertThat(n.getKind()).isEqualTo(EtlWorkflowNodeKind.NOTIFY);
            assertThat(n.getNotifyFormat()).isEqualTo("DING_TALK");
        });
        when(workflows.findById(saved.getId())).thenReturn(Optional.of(saved));
        when(nodes.findByWorkflowIdOrderByIdAsc(saved.getId()))
                .thenReturn(cap.getAllValues());
        when(edges.findByWorkflowIdOrderByIdAsc(saved.getId())).thenReturn(List.of());
        assertThat(service.exportJson(saved.getId()))
                .contains("\"concurrencyPolicy\":\"QUEUE\"")
                .contains("\"delaySeconds\":15")
                .contains("\"queryOutputName\":\"cnt\"")
                .contains("\"notifyFormat\":\"DING_TALK\"")
                .contains("\"httpExpectStatus\":\"200,201\"");
    }

    @Test
    void aQueryNodeRefusesNonSelectSql() {
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("bad-query");
        EtlWorkflowForm.Node query = new EtlWorkflowForm.Node();
        query.setKey("q");
        query.setKind("QUERY");
        query.setScriptConnectionId(5L);
        query.setScriptSql("DELETE FROM t");
        form.getNodes().add(query);

        assertThatThrownBy(() -> service.save(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.workflow.query.sql");
    }

    @Test
    void duplicateCopiesTheGraphDisabledAndNeverCopiesSecrets() {
        EtlWorkflow source = new EtlWorkflow();
        source.setId(3L);
        source.setName("daily");
        source.setCronExpression("0 0 2 * * ?");
        source.setEnabled(true);
        when(workflows.findById(3L)).thenReturn(Optional.of(source));
        EtlWorkflowNode node = new EtlWorkflowNode();
        node.setId(11L);
        node.setWorkflowId(3L);
        node.setKind(EtlWorkflowNodeKind.CONDITION);
        node.setTaskId(EtlWorkflowNode.NO_TASK);
        node.setConditionExpr("rowsWritten > 0");
        node.setNotifyWebhookUrlEnc("secret");
        when(nodes.findByWorkflowIdOrderByIdAsc(3L)).thenReturn(List.of(node));
        when(edges.findByWorkflowIdOrderByIdAsc(3L)).thenReturn(List.of());
        when(workflows.findByName(any())).thenReturn(Optional.empty());

        EtlWorkflow copy = service.duplicate(3L, AccessGuard.system());

        assertThat(copy.getName()).isEqualTo("daily (copy)");
        assertThat(copy.getEnabled()).isFalse();
        assertThat(copy.getCronExpression()).isEqualTo("0 0 2 * * ?");
        ArgumentCaptor<EtlWorkflowNode> cap = ArgumentCaptor.forClass(EtlWorkflowNode.class);
        verify(nodes).save(cap.capture());
        assertThat(cap.getValue().getKind()).isEqualTo(EtlWorkflowNodeKind.CONDITION);
        assertThat(cap.getValue().getNotifyWebhookUrlEnc()).isNull();
    }

    @Test
    void setEnabledRequiresAValidCronAndClearsQueuedMarkersWhenDisabling() {
        EtlWorkflow workflow = new EtlWorkflow();
        workflow.setId(4L);
        workflow.setName("wf");
        workflow.setEnabled(false);
        when(workflows.findById(4L)).thenReturn(Optional.of(workflow));
        when(nodes.findByWorkflowIdOrderByIdAsc(4L)).thenReturn(List.of(new EtlWorkflowNode()));

        assertThatThrownBy(() -> service.setEnabled(4L, true, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.cron.required");
        workflow.setCronExpression("0 0 2 * * ?");
        workflow.setQueuedAt(Instant.now());
        workflow.setQueuedTrigger("SCHEDULE");
        assertThat(service.setEnabled(4L, true, AccessGuard.system()).getEnabled()).isTrue();
        workflow.setConcurrencyPolicy(
                com.qqmu.jync.model.EtlWorkflowConcurrencyPolicy.QUEUE);
        workflow.setQueuedAt(Instant.now());
        service.setEnabled(4L, false, AccessGuard.system());
        assertThat(workflow.getQueuedAt()).isNull();
        assertThat(workflow.getEnabled()).isFalse();
    }

    @Test
    void cronLongerThanTheColumnIsRefusedOnSaveAndEnable() {
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("wf");
        form.setCronExpression("x".repeat(129));
        assertThatThrownBy(() -> service.save(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.cron.tooLong");

        EtlWorkflow legacy = new EtlWorkflow();
        legacy.setId(4L);
        legacy.setName("wf");
        legacy.setCronExpression("x".repeat(129));
        when(workflows.findById(4L)).thenReturn(Optional.of(legacy));
        assertThatThrownBy(() -> service.setEnabled(4L, true, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.cron.tooLong");
    }

    @Test
    void overLongExpectedHttpStatusesAreRejectedBeforePersisting() {
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("wf");
        EtlWorkflowForm.Node http = new EtlWorkflowForm.Node();
        http.setKey("h");
        http.setKind("HTTP");
        http.setHttpMethod("POST");
        http.setHttpUrl("https://example.com/hook");
        http.setHttpExpectStatus("200,".repeat(30) + "200");
        form.getNodes().add(http);

        assertThatThrownBy(() -> service.save(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.workflow.http.statusInvalid");
    }


    @Test
    void waitUntilEmailAndBypassFieldsArePersistedAndExported() {
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("poll-email");
        EtlWorkflowForm.Node poll = new EtlWorkflowForm.Node();
        poll.setKey("p");
        poll.setKind("WAIT_UNTIL");
        poll.setScriptConnectionId(5L);
        poll.setScriptSql("SELECT status FROM t WHERE id = 1");
        poll.setConditionExpr("var.value == 'READY'");
        poll.setDelaySeconds(5);
        poll.setTimeoutSeconds(120);
        EtlWorkflowForm.Node notify = new EtlWorkflowForm.Node();
        notify.setKey("n");
        notify.setKind("NOTIFY");
        notify.setNotifyMessage("done");
        notify.setNotifyChannel("EMAIL");
        EtlWorkflowForm.Node cond = new EtlWorkflowForm.Node();
        cond.setKey("c");
        cond.setKind("CONDITION");
        cond.setConditionExpr("rowsWritten > 0");
        cond.setBypassed(true);
        form.getNodes().addAll(List.of(poll, notify, cond));

        EtlWorkflow saved = service.save(form, AccessGuard.system());

        ArgumentCaptor<EtlWorkflowNode> cap = ArgumentCaptor.forClass(EtlWorkflowNode.class);
        verify(nodes, times(3)).save(cap.capture());
        assertThat(cap.getAllValues()).anySatisfy(n -> {
            assertThat(n.getKind()).isEqualTo(EtlWorkflowNodeKind.WAIT_UNTIL);
            assertThat(n.getTimeoutSeconds()).isEqualTo(120);
            assertThat(n.getDelaySeconds()).isEqualTo(5);
            assertThat(n.getScriptSql()).contains("SELECT status");
            assertThat(n.getConditionExpr()).isEqualTo("var.value == 'READY'");
        });
        assertThat(cap.getAllValues()).anySatisfy(n -> {
            assertThat(n.getKind()).isEqualTo(EtlWorkflowNodeKind.NOTIFY);
            assertThat(n.getNotifyChannel()).isEqualTo("EMAIL");
        });
        assertThat(cap.getAllValues()).anySatisfy(n -> {
            assertThat(n.getKind()).isEqualTo(EtlWorkflowNodeKind.CONDITION);
            assertThat(n.getBypassed()).isTrue();
        });
        when(workflows.findById(saved.getId())).thenReturn(Optional.of(saved));
        when(nodes.findByWorkflowIdOrderByIdAsc(saved.getId())).thenReturn(cap.getAllValues());
        when(edges.findByWorkflowIdOrderByIdAsc(saved.getId())).thenReturn(List.of());
        assertThat(service.exportJson(saved.getId()))
                .contains("\"kind\":\"WAIT_UNTIL\"")
                .contains("\"timeoutSeconds\":120")
                .contains("\"notifyChannel\":\"EMAIL\"")
                .contains("\"bypassed\":true");
    }

    @Test
    void setVarSettingsArePersistedExportedAndImported() {
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("vars");
        EtlWorkflowForm.Node set = new EtlWorkflowForm.Node();
        set.setKey("s");
        set.setKind("SET_VAR");
        set.setVariableName("target");
        set.setVariableValue("orders-${var.orderId}");
        set.setRetry(5);
        form.getNodes().add(set);

        EtlWorkflow saved = service.save(form, AccessGuard.system());

        ArgumentCaptor<EtlWorkflowNode> cap = ArgumentCaptor.forClass(EtlWorkflowNode.class);
        verify(nodes).save(cap.capture());
        EtlWorkflowNode entity = cap.getValue();
        assertThat(entity.getKind()).isEqualTo(EtlWorkflowNodeKind.SET_VAR);
        assertThat(entity.getVarName()).isEqualTo("target");
        assertThat(entity.getVarValue()).isEqualTo("orders-${var.orderId}");
        assertThat(entity.getRetryCount()).isZero();
        when(workflows.findById(saved.getId())).thenReturn(Optional.of(saved));
        when(nodes.findByWorkflowIdOrderByIdAsc(saved.getId())).thenReturn(List.of(entity));
        when(edges.findByWorkflowIdOrderByIdAsc(saved.getId())).thenReturn(List.of());
        assertThat(service.exportJson(saved.getId()))
                .contains("\"kind\":\"SET_VAR\"")
                .contains("\"variableName\":\"target\"")
                .contains("\"variableValue\":\"orders-${var.orderId}\"");

        String json = "{\"name\":\"imported-vars\",\"nodes\":[{\"key\":\"n1\","
                + "\"kind\":\"SET_VAR\",\"x\":0,\"y\":0,\"retry\":0,"
                + "\"variableName\":\"target\",\"variableValue\":\"${workflow}\"}],"
                + "\"edges\":[]}";
        service.importJson(json, AccessGuard.system());
        ArgumentCaptor<EtlWorkflowNode> imported =
                ArgumentCaptor.forClass(EtlWorkflowNode.class);
        verify(nodes, times(2)).save(imported.capture());
        assertThat(imported.getAllValues().get(1).getVarName()).isEqualTo("target");
        assertThat(imported.getAllValues().get(1).getVarValue()).isEqualTo("${workflow}");
    }

    @Test
    void aSetVarNodeRejectsInvalidNameOrBlankValue() {
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("bad-vars");
        EtlWorkflowForm.Node set = new EtlWorkflowForm.Node();
        set.setKey("s");
        set.setKind("SET_VAR");
        set.setVariableName("1bad");
        set.setVariableValue("x");
        form.getNodes().add(set);
        assertThatThrownBy(() -> service.save(form, AccessGuard.system()))
                .hasMessage("error.etl.workflow.var.name");

        set.setVariableName("target");
        set.setVariableValue("  ");
        assertThatThrownBy(() -> service.save(form, AccessGuard.system()))
                .hasMessage("error.etl.workflow.var.value");

        set.setVariableValue("x".repeat(4_001));
        assertThatThrownBy(() -> service.save(form, AccessGuard.system()))
                .hasMessage("error.etl.workflow.var.tooLong");
    }

    @Test
    void anUnknownNodeKindIsRejectedInsteadOfBecomingATask() {
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("bad-kind");
        EtlWorkflowForm.Node node = new EtlWorkflowForm.Node();
        node.setKey("k");
        node.setKind("NOT_A_KIND");
        form.getNodes().add(node);

        assertThatThrownBy(() -> service.save(form, AccessGuard.system()))
                .hasMessage("error.etl.workflow.node.kind:NOT_A_KIND");
    }

    @Test
    void aWaitUntilNodeRefusesNonSelectSqlAndMissingTimeout() {
        EtlWorkflowForm form = new EtlWorkflowForm();
        form.setName("bad-poll");
        EtlWorkflowForm.Node poll = new EtlWorkflowForm.Node();
        poll.setKey("p");
        poll.setKind("WAIT_UNTIL");
        poll.setScriptConnectionId(5L);
        poll.setScriptSql("DELETE FROM t");
        poll.setConditionExpr("var.value == '1'");
        poll.setDelaySeconds(5);
        poll.setTimeoutSeconds(10);
        form.getNodes().add(poll);
        assertThatThrownBy(() -> service.save(form, AccessGuard.system()))
                .hasMessage("error.etl.workflow.poll.sql");
        poll.setScriptSql("SELECT 1");
        poll.setTimeoutSeconds(null);
        assertThatThrownBy(() -> service.save(form, AccessGuard.system()))
                .hasMessage("error.etl.workflow.poll.timeout");
    }


    private static EtlTaskRepository.NameOption nameOption(Long id, String name) {
        return new EtlTaskRepository.NameOption() {
            @Override
            public Long getId() {
                return id;
            }

            @Override
            public String getName() {
                return name;
            }
        };
    }
}
