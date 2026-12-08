package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.EtlWorkflowRun;
import com.qqmu.jync.model.EtlWorkflowRunStatus;

class WorkflowRunTrendTest {

    private static final Instant SINCE = Instant.parse("2026-12-01T00:00:00Z");
    private static final long DAY = Duration.ofDays(1).toMillis();

    @Test
    void bucketsAverageDurationsAndFailureRates() {
        EtlWorkflowRun first = run(EtlWorkflowRunStatus.SUCCESS,
                SINCE.plus(Duration.ofHours(1)), 10_000L);
        EtlWorkflowRun second = run(EtlWorkflowRunStatus.FAILED,
                SINCE.plus(Duration.ofHours(2)), 20_000L);
        EtlWorkflowRun third = run(EtlWorkflowRunStatus.SUCCESS,
                SINCE.plus(Duration.ofDays(1)).plus(Duration.ofHours(3)), 4_000L);
        EtlWorkflowRun running = run(EtlWorkflowRunStatus.RUNNING,
                SINCE.plus(Duration.ofDays(1)).plus(Duration.ofHours(5)), null);

        Instant now = SINCE.plus(Duration.ofDays(2));
        WorkflowRunTrend.View view = WorkflowRunTrend.bucketed(
                List.of(first, second, third, running), SINCE, now, DAY);

        assertThat(view.durations()).containsExactly(15_000L, 4_000L);
        assertThat(view.failures()).containsExactly(50L, 0L);
        assertThat(view.outcomes()).containsExactly(true, false, true, null);
        assertThat(view.allDurations()).containsExactly(10_000L, 20_000L, 4_000L);
        assertThat(view.from()).isEqualTo(SINCE);
        assertThat(view.to()).isEqualTo(now);
    }

    @Test
    void anEmptyWindowReportsGapsInsteadOfZero() {
        WorkflowRunTrend.View view = WorkflowRunTrend.bucketed(
                List.of(), SINCE, SINCE.plus(Duration.ofDays(2)), DAY);

        assertThat(view.durations()).containsExactly(null, null);
        assertThat(view.failures()).containsExactly(null, null);
        assertThat(view.outcomes()).isEmpty();
        assertThat(view.allDurations()).isEmpty();
    }

    @Test
    void theBucketCountIsBoundedForAnAbsurdWindow() {
        WorkflowRunTrend.View view = WorkflowRunTrend.bucketed(
                List.of(), SINCE, SINCE.plus(Duration.ofDays(10_000)), Duration.ofHours(1)
                        .toMillis());

        assertThat(view.durations()).hasSize(1000);
    }

    private static EtlWorkflowRun run(EtlWorkflowRunStatus status, Instant startedAt,
                                      Long durationMs) {
        EtlWorkflowRun run = new EtlWorkflowRun();
        run.setStatus(status);
        run.setStartedAt(startedAt);
        if (durationMs != null) {
            run.setFinishedAt(startedAt.plusMillis(durationMs));
        }
        return run;
    }
}
