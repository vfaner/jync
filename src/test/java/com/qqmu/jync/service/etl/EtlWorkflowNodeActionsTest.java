package com.qqmu.jync.service.etl;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.sql.Statement;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import com.qqmu.jync.config.SyncProperties;

/** The workflow cancel path must reach a live SCRIPT statement without throwing. */
class EtlWorkflowNodeActionsTest {

    @Test
    void cancelScriptCancelsTheStatementOfThatNodeRun() throws Exception {
        EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                null, null, null, null, null, new SyncProperties());
        Statement statement = mock(Statement.class);
        running(actions).put(7L, statement);

        actions.cancelScript(7L);

        verify(statement).cancel();
    }

    @Test
    void aCancelFailureIsSwallowedAndAnUnknownNodeRunIsANoOp() throws Exception {
        EtlWorkflowNodeActions actions = new EtlWorkflowNodeActions(
                null, null, null, null, null, new SyncProperties());
        Statement statement = mock(Statement.class);
        doThrow(new java.sql.SQLException("driver refuses")).when(statement).cancel();
        running(actions).put(7L, statement);

        actions.cancelScript(7L);
        actions.cancelScript(999L);
        actions.cancelScript(null);
    }

    @SuppressWarnings("unchecked")
    private static Map<Long, Statement> running(EtlWorkflowNodeActions actions) {
        return (Map<Long, Statement>) ReflectionTestUtils.getField(actions, "running");
    }
}
