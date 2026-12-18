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

    @Test
    void andBindsTighterThanOr() {
        // (false AND false) OR true -> true; false AND (false OR true) -> false
        assertThat(WorkflowCondition.evaluate(
                "nodesFailed > 5 AND rowsWritten > 100 OR nodesSucceeded == 2", METRICS))
                .isTrue();
        assertThat(WorkflowCondition.evaluate(
                "rowsWritten > 100 AND nodesFailed > 5 OR nodesSucceeded == 99", METRICS))
                .isFalse();
        assertThat(WorkflowCondition.evaluate(
                "rowsWritten == 5 AND nodesTotal == 3", METRICS)).isTrue();
        assertThat(WorkflowCondition.evaluate(
                "rowsWritten == 5 && nodesTotal == 4", METRICS)).isFalse();
        assertThat(WorkflowCondition.evaluate(
                "rowsWritten == 99||nodesTotal == 3", METRICS)).isTrue();
    }

    @Test
    void keywordsAreCaseInsensitiveButMustStandAlone() {
        assertThat(WorkflowCondition.evaluate(
                "rowsWritten == 5 and nodesTotal == 3", METRICS)).isTrue();
        assertThat(WorkflowCondition.evaluate(
                "rowsWritten == 5 Or nodesTotal == 99", METRICS)).isTrue();
        // No spaces around the keyword: "and" is not an operator, so the atom is malformed.
        assertThatThrownBy(() -> WorkflowCondition.evaluate(
                "rowsWritten == 5and nodesTotal == 3", METRICS))
                .hasMessage("error.etl.workflow.condition.invalid");
    }

    @Test
    void aDanglingOperatorOrMalformedTailIsRefusedEvenWhenTheResultIsDecided() {
        // No short-circuit: the first atom already decides the outcome, but validate()
        // must still see the broken tail.
        assertThatThrownBy(() -> WorkflowCondition.validate("rowsWritten > 100 AND garbage"))
                .hasMessage("error.etl.workflow.condition.invalid");
        assertThatThrownBy(() -> WorkflowCondition.validate("rowsWritten > 100 OR"))
                .hasMessage("error.etl.workflow.condition.invalid");
        assertThatThrownBy(() -> WorkflowCondition.validate("tableRows > 0 OR rowsRead > 0"))
                .hasMessageStartingWith("error.etl.workflow.condition.metric:");
    }

    @Test
    void parenthesesOverridePrecedence() {
        assertThat(WorkflowCondition.evaluate(
                "rowsRead > 0 AND (nodesFailed > 0 OR nodesSucceeded == 2)", METRICS))
                .isTrue();
        assertThat(WorkflowCondition.evaluate(
                "(rowsWritten == 5 OR rowsRead == 0) AND nodesFailed == 0", METRICS))
                .isFalse();
        assertThatThrownBy(() -> WorkflowCondition.validate("(rowsWritten > 0"))
                .hasMessage("error.etl.workflow.condition.invalid");
    }

    @Test
    void variablesCompareAsNumbersOrDefaultToText() {
        Map<String, String> vars = Map.of("var.value", "ok", "var.count", "12");
        assertThat(WorkflowCondition.evaluate(
                "var.value == \"ok\" AND var.count > 10", METRICS, vars)).isTrue();
        assertThat(WorkflowCondition.evaluate(
                "var.value == 'no'", METRICS, vars)).isFalse();
        assertThat(WorkflowCondition.evaluate(
                "var.missing != \"x\"", METRICS, vars)).isTrue();
        assertThatThrownBy(() -> WorkflowCondition.validate("unknownVar > 0"))
                .hasMessageStartingWith("error.etl.workflow.condition.metric:");
    }

    @Test
    void httpMetricsAndTimeMetricsAreAvailable() {
        Map<String, Long> metrics = Map.of("httpstatus", 200L, "httpelapsedms", 25L,
                "scriptrows", 9L, "hour", 3L);
        assertThat(WorkflowCondition.evaluate(
                "httpStatus == 200 AND httpElapsedMs < 50 AND scriptRows == 9 AND hour == 3",
                metrics)).isTrue();
    }

}
