package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;

import org.junit.jupiter.api.Test;

class WorkflowConditionTest {

    private static final Map<String, Long> METRICS = Map.of(
            "rowsread", 10L, "rowswritten", 5L, "durationms", 1_500L,
            "nodessucceeded", 2L, "nodesfailed", 1L, "nodestotal", 3L);

    @Test
    void comparisonsUseTheAggregatedMetrics() {
        assertThat(WorkflowCondition.evaluate("rowsWritten > 0", METRICS)).isTrue();
        assertThat(WorkflowCondition.evaluate(" rowsWritten >= 5 ", METRICS)).isTrue();
        assertThat(WorkflowCondition.evaluate("rowsWritten = 5", METRICS)).isTrue();
        assertThat(WorkflowCondition.evaluate("rowsWritten == 4", METRICS)).isFalse();
        assertThat(WorkflowCondition.evaluate("rowsWritten != 4", METRICS)).isTrue();
        assertThat(WorkflowCondition.evaluate("nodesFailed < 2", METRICS)).isTrue();
        assertThat(WorkflowCondition.evaluate("durationMs > 2000", METRICS)).isFalse();
    }

    @Test
    void aMetricMissingFromTheMapReadsAsZero() {
        assertThat(WorkflowCondition.evaluate("rowsWritten > 0", Map.of())).isFalse();
        assertThat(WorkflowCondition.evaluate("rowsWritten == 0", Map.of())).isTrue();
    }

    @Test
    void malformedOrUnknownExpressionsAreRefusedWithAnI18nKey() {
        assertThatThrownBy(() -> WorkflowCondition.evaluate("", METRICS))
                .hasMessage("error.etl.workflow.condition.required");
        assertThatThrownBy(() -> WorkflowCondition.evaluate("rowsWritten", METRICS))
                .hasMessage("error.etl.workflow.condition.invalid");
        assertThatThrownBy(() -> WorkflowCondition.evaluate(
                "Runtime.getRuntime() > 0", METRICS))
                .hasMessage("error.etl.workflow.condition.invalid");
        assertThatThrownBy(() -> WorkflowCondition.evaluate("tableRows > 0", METRICS))
                .hasMessageStartingWith("error.etl.workflow.condition.metric:");
    }

    @Test
    void validateAcceptsTheDocumentedShape() {
        WorkflowCondition.validate("rowsRead <= 100");
        assertThatThrownBy(() -> WorkflowCondition.validate("nonsense"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
