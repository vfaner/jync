package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.EtlWorkflowForm;
import com.qqmu.jync.model.EtlWorkflowNode;
import com.qqmu.jync.model.EtlWorkflowNodeKind;

class EtlWorkflowControllerKindCountsTest {

    @Test
    void waitUntilNodesAreIncludedInTheSaveAuditSummary() {
        EtlWorkflowForm.Node wait = new EtlWorkflowForm.Node();
        wait.setKind("WAIT");
        EtlWorkflowForm.Node waitUntil = new EtlWorkflowForm.Node();
        waitUntil.setKind("WAIT_UNTIL");
        EtlWorkflowForm.Node task = new EtlWorkflowForm.Node();
        task.setKind("TASK");

        String[] counts = EtlWorkflowController.kindCounts(List.of(wait, waitUntil, task));

        assertThat(counts[0]).as("total").isEqualTo("3");
        assertThat(counts[1]).as("task").isEqualTo("1");
        assertThat(counts[6]).as("wait").isEqualTo("2");
    }

    @Test
    void setVarNodesAreIncludedInTheSaveAuditSummary() {
        EtlWorkflowForm.Node setVar = new EtlWorkflowForm.Node();
        setVar.setKind("SET_VAR");
        EtlWorkflowForm.Node task = new EtlWorkflowForm.Node();
        task.setKind("TASK");

        String[] counts = EtlWorkflowController.kindCounts(List.of(setVar, task));

        assertThat(counts[0]).as("total").isEqualTo("2");
        assertThat(counts[8]).as("variable").isEqualTo("1");
    }

    @Test
    void waitUntilEntitiesAreCountedForDuplicateAndImportAuditsToo() {
        EtlWorkflowNode wait = new EtlWorkflowNode();
        wait.setKind(EtlWorkflowNodeKind.WAIT);
        EtlWorkflowNode waitUntil = new EtlWorkflowNode();
        waitUntil.setKind(EtlWorkflowNodeKind.WAIT_UNTIL);

        String[] counts = EtlWorkflowController.kindCountsOf(List.of(wait, waitUntil));

        assertThat(counts[0]).as("total").isEqualTo("2");
        assertThat(counts[6]).as("wait").isEqualTo("2");
    }
}
