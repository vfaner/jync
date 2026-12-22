package com.qqmu.jync.service.etl;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import com.qqmu.jync.model.EtlWorkflowRun;
import com.qqmu.jync.model.EtlWorkflowRunStatus;

/**
 * Buckets workflow runs into fixed time slices for the long-window trend chart.
 *
 * <p>Plotting one point per run works for "last 20", but a 90-day window can hold thousands
 * of scheduler runs; a point cap would silently drop the older part of the window. Each
 * bucket instead reports the average duration of its finished runs and its failure rate;
 * a bucket with no finished run is {@code null}, which the SVG renders as a gap rather than
 * a fake zero.
 */
public final class WorkflowRunTrend {

    /**
     * @param durations    average duration per bucket (null when the bucket has no timed run)
     * @param failures     failure percentage per bucket (null when nothing finished there)
     * @param outcomes     per-run outcomes for the summary (null = running/canceled)
     * @param allDurations per-run durations for the summary
     */
    public record View(List<Long> durations, List<Long> failures, List<Boolean> outcomes,
                       List<Long> allDurations, Instant from, Instant to) {
    }

    private WorkflowRunTrend() {
    }

    public static View bucketed(List<EtlWorkflowRun> runs, Instant since, Instant now,
                                long bucketMillis) {
        long bucket = Math.max(1L, bucketMillis);
        long span = Math.max(0L, now.toEpochMilli() - since.toEpochMilli());
        int count = (int) Math.max(1L, Math.min(1000L, (span + bucket - 1) / bucket));
        long[] durationSum = new long[count];
        int[] durationRuns = new int[count];
        int[] successes = new int[count];
        int[] failures = new int[count];
        List<Boolean> outcomes = new ArrayList<>();
        List<Long> allDurations = new ArrayList<>();
        for (EtlWorkflowRun run : runs) {
            Long duration = duration(run);
            Boolean outcome = outcome(run);
            outcomes.add(outcome);
            // Only finished runs with an outcome count toward the summary average; a canceled
            // or still-running row would otherwise skew it.
            if (duration != null && outcome != null) {
                allDurations.add(duration);
            }
            if (run.getStartedAt() == null) {
                continue;
            }
            long offset = run.getStartedAt().toEpochMilli() - since.toEpochMilli();
            int index = (int) Math.max(0L, Math.min(count - 1L,
                    offset / bucket));
            if (duration != null) {
                durationSum[index] += duration;
                durationRuns[index]++;
            }
            if (Boolean.TRUE.equals(outcome)) {
                successes[index]++;
            } else if (Boolean.FALSE.equals(outcome)) {
                failures[index]++;
            }
        }
        List<Long> durations = new ArrayList<>(count);
        List<Long> failureRates = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            durations.add(durationRuns[i] == 0 ? null : durationSum[i] / durationRuns[i]);
            int finished = successes[i] + failures[i];
            failureRates.add(finished == 0 ? null
                    : Math.round(failures[i] * 100.0 / finished));
        }
        // The first two lists intentionally carry nulls (a bucket with no data); List.copyOf
        // rejects them, and unmodifiableList keeps the same read-only contract.
        return new View(Collections.unmodifiableList(new ArrayList<>(durations)),
                Collections.unmodifiableList(new ArrayList<>(failureRates)),
                Collections.unmodifiableList(new ArrayList<>(outcomes)),
                Collections.unmodifiableList(new ArrayList<>(allDurations)), since, now);
    }

    private static Long duration(EtlWorkflowRun run) {
        if (run.getStartedAt() == null || run.getFinishedAt() == null) {
            return null;
        }
        return Math.max(0L, Duration.between(run.getStartedAt(), run.getFinishedAt())
                .toMillis());
    }

    private static Boolean outcome(EtlWorkflowRun run) {
        EtlWorkflowRunStatus status = run.getStatus();
        if (status == EtlWorkflowRunStatus.SUCCESS) {
            return Boolean.TRUE;
        }
        if (status == EtlWorkflowRunStatus.FAILED) {
            return Boolean.FALSE;
        }
        // RUNNING has no outcome yet; CANCELED is not a failure of the workflow.
        return null;
    }
}
