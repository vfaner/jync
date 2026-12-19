package com.qqmu.jync.controller;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.EtlWorkflowEdgeCondition;

class EtlWorkflowControllerEdgeTakenTest {

    @Test
    void alwaysEdgesAreTakenAfterEveryTerminalPredecessorIncludingBlocked() {
        assertThat(EtlWorkflowController.edgeTaken("SUCCESS", EtlWorkflowEdgeCondition.ALWAYS))
                .isTrue();
        assertThat(EtlWorkflowController.edgeTaken("FAILED", EtlWorkflowEdgeCondition.ALWAYS))
                .isTrue();
        assertThat(EtlWorkflowController.edgeTaken("CONDITION_FALSE",
                EtlWorkflowEdgeCondition.ALWAYS)).isTrue();
        // The runner runs an ALWAYS successor of a BLOCKED node; the monitor must highlight it.
        assertThat(EtlWorkflowController.edgeTaken("BLOCKED", EtlWorkflowEdgeCondition.ALWAYS))
                .isTrue();
        assertThat(EtlWorkflowController.edgeTaken("BYPASSED", EtlWorkflowEdgeCondition.ALWAYS))
                .isTrue();
        assertThat(EtlWorkflowController.edgeTaken("WAITING", EtlWorkflowEdgeCondition.ALWAYS))
                .isFalse();
        assertThat(EtlWorkflowController.edgeTaken("RUNNING", EtlWorkflowEdgeCondition.ALWAYS))
                .isFalse();
        assertThat(EtlWorkflowController.edgeTaken("NONE", EtlWorkflowEdgeCondition.ALWAYS))
                .isFalse();
        assertThat(EtlWorkflowController.edgeTaken("SKIPPED", EtlWorkflowEdgeCondition.ALWAYS))
                .isFalse();
        assertThat(EtlWorkflowController.edgeTaken("CANCELED", EtlWorkflowEdgeCondition.ALWAYS))
                .isFalse();
    }

    @Test
    void successAndFailureEdgesStillFollowTheirGateStatus() {
        assertThat(EtlWorkflowController.edgeTaken("SUCCESS", EtlWorkflowEdgeCondition.SUCCESS))
                .isTrue();
        assertThat(EtlWorkflowController.edgeTaken("REUSED", EtlWorkflowEdgeCondition.SUCCESS))
                .isTrue();
        assertThat(EtlWorkflowController.edgeTaken("FAILED", EtlWorkflowEdgeCondition.SUCCESS))
                .isFalse();
        assertThat(EtlWorkflowController.edgeTaken("CONDITION_FALSE",
                EtlWorkflowEdgeCondition.FAILURE)).isTrue();
        assertThat(EtlWorkflowController.edgeTaken("FAILED", EtlWorkflowEdgeCondition.FAILURE))
                .isTrue();
        assertThat(EtlWorkflowController.edgeTaken("BLOCKED", EtlWorkflowEdgeCondition.FAILURE))
                .isFalse();
    }
}
