package com.qqmu.jync.service.etl;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Tiny dependency-free SVG polyline builder for the ETL detail pages. Values are rendered in
 * chronological order; the caller supplies runs oldest-first. A missing value is skipped rather
 * than drawn as zero, so a failed run with no duration does not look like a real zero point.
 */
public final class EtlTrendChart {

    private static final int WIDTH = 600;
    private static final int HEIGHT = 120;

    private EtlTrendChart() {
    }

    /** Detail-page range: null means the bounded "last 20 runs" view. */
    public static Instant since(String range) {
        if (range == null) {
            return null;
        }
        return switch (range) {
            case "7d" -> Instant.now().minus(Duration.ofDays(7));
            case "30d" -> Instant.now().minus(Duration.ofDays(30));
            case "90d" -> Instant.now().minus(Duration.ofDays(90));
            default -> null;
        };
    }

    public static String points(List<Long> values) {
        if (values == null || values.isEmpty()) {
            return "";
        }
        long max = values.stream().filter(v -> v != null && v > 0)
                .mapToLong(Long::longValue).max().orElse(0L);
        return points(values, max);
    }

    /**
     * Same as {@link #points(List)} with a fixed scale, for series whose range is known
     * (a failure rate is always 0–100, and scaling it by its own maximum would make a 3%
     * outlier look like a full-height spike).
     */
    public static String points(List<Long> values, long fixedMax) {
        if (values == null || values.isEmpty() || fixedMax <= 0) {
            return "";
        }
        StringBuilder points = new StringBuilder();
        int n = values.size();
        for (int i = 0; i < n; i++) {
            Long value = values.get(i);
            if (value == null) {
                continue;
            }
            double x = n == 1 ? WIDTH / 2.0 : i * (WIDTH / (double) (n - 1));
            double y = HEIGHT - Math.max(0L, value) * HEIGHT / (double) fixedMax;
            if (points.length() > 0) {
                points.append(' ');
            }
            points.append(Math.round(x)).append(',').append(Math.round(y));
        }
        return points.toString();
    }

    /** The filled polygon under {@link #points}; empty when there is no line to fill. */
    public static String area(List<Long> values) {
        return area(values, max(values));
    }

    public static String area(List<Long> values, long fixedMax) {
        String points = points(values, fixedMax);
        return points.isEmpty() ? "" : points + " " + WIDTH + "," + HEIGHT + " 0," + HEIGHT;
    }

    /**
     * Success/failure summary over finished runs. {@code successes} and {@code durations}
     * are parallel lists in the same order; a null duration (still running) is ignored by the
     * average. {@code outcomes} uses true = success, false = failure, null = not counted
     * (running, canceled or skipped).
     */
    public static Summary summary(List<Boolean> outcomes, List<Long> durations) {
        int success = 0;
        int failed = 0;
        long durationSum = 0;
        int durationCount = 0;
        for (Boolean outcome : outcomes) {
            if (Boolean.TRUE.equals(outcome)) {
                success++;
            } else if (Boolean.FALSE.equals(outcome)) {
                failed++;
            }
        }
        if (durations != null) {
            for (Long duration : durations) {
                if (duration != null && duration >= 0) {
                    durationSum += duration;
                    durationCount++;
                }
            }
        }
        int finished = success + failed;
        int rate = finished == 0 ? 0 : (int) Math.round(success * 100.0 / finished);
        long average = durationCount == 0 ? 0 : durationSum / durationCount;
        return new Summary(finished, success, failed, rate, average);
    }

    /** Totals for the summary strip above the trend charts. */
    public record Summary(int total, int success, int failed, int successRate,
                          long averageDurationMs) {
    }

    public static long max(List<Long> values) {
        if (values == null) {
            return 0L;
        }
        return values.stream().filter(v -> v != null && v > 0)
                .mapToLong(Long::longValue).max().orElse(0L);
    }
}
