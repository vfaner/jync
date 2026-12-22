package com.qqmu.jync.service.sync;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * In-memory, per-table record of which incremental polling write path actually ran and why a
 * faster path was not used. Mirrors {@link FullLoadPathStats} for the incremental data phase
 * and feeds both diagnostics logs and the Prometheus scrape.
 */
public final class IncrementalPathStats {

    public enum Path {
        SAME_INSTANCE_SERVER("same-instance-server"),
        COPY_PASSTHROUGH("copy-passthrough"),
        STAGING_BULK("staging-bulk"),
        PARALLEL_COPY("parallel-copy"),
        PARALLEL_BATCH("parallel-batch"),
        DIRECT_BATCH("direct-batch");

        private final String code;

        Path(String code) {
            this.code = code;
        }

        public String code() {
            return code;
        }
    }

    public enum Reason {
        SAME_INSTANCE_DISABLED,
        CROSS_INSTANCE,
        UNSUPPORTED_DATABASE,
        NO_PRIMARY_KEY,
        TARGET_NOT_ENABLED,
        BELOW_THRESHOLD,
        COPY_NOT_ELIGIBLE,
        STAGING_FALLBACK,
        STANDARD_PATH;

        public String code() {
            return name();
        }

        public String messageKey() {
            return "incremental.path.reason." + name();
        }
    }

    /** Latest decision for one table plus the outcome figures of that cycle. */
    public record Decision(Path path, Reason reason, Instant updatedAt, long rowsRead,
                           long rowsChanged, long durationNanos) {
        public Decision(Path path, Reason reason, Instant updatedAt) {
            this(path, reason, updatedAt, 0L, 0L, 0L);
        }
    }

    /** Cumulative figures per selected path, keyed by {@link Path#code()}. */
    public record PathTotals(long batches, long rowsRead, long rowsChanged, long durationNanos) {
    }

    /** Cumulative parallel COPY phase timings, keyed by setup/copy/merge. */
    public record PhaseTotals(long runs, long durationNanos) {
    }

    /** Minimum last-window size that makes an opt-in parallel threshold worth suggesting. */
    private static final long PARALLEL_HINT_MIN_ROWS = 20_000L;

    /** A UI/config suggestion derived from the last observed incremental windows. */
    public record ThresholdSuggestion(long observedRows, int suggestedMinRows) {
    }

    private static final Map<Long, Map<String, Decision>> BY_PROJECT = new ConcurrentHashMap<>();
    private static final Map<String, PathTotals> TOTALS = new ConcurrentHashMap<>();
    private static final Map<String, Long> REASON_TOTALS = new ConcurrentHashMap<>();
    private static final Map<String, PhaseTotals> COPY_PHASES = new ConcurrentHashMap<>();
    private static final LongAdder PARALLEL_FALLBACK = new LongAdder();
    private static final LongAdder PARALLEL_BLOCKED = new LongAdder();
    private static final int RECENT_WINDOW_LIMIT = 8;
    private static final Map<Long, Deque<Long>> RECENT_WINDOWS = new ConcurrentHashMap<>();

    private IncrementalPathStats() {
    }

    public static void record(Long projectId, String table, Path path, Reason reason) {
        record(projectId, table, path, reason, 0L, 0L, 0L);
    }

    public static void record(Long projectId, String table, Path path, Reason reason,
                              long rowsRead, long rowsChanged, long durationNanos) {
        if (table == null || table.isBlank() || path == null) {
            return;
        }
        long read = Math.max(0L, rowsRead);
        long changed = Math.max(0L, rowsChanged);
        long nanos = Math.max(0L, durationNanos);
        Long scope = projectId == null ? -1L : projectId;
        String key = table.trim().toUpperCase(Locale.ROOT);
        Decision next = new Decision(path, reason, Instant.now(), read, changed, nanos);
        BY_PROJECT.computeIfAbsent(scope, ignored -> new ConcurrentHashMap<>())
                .put(key, next);
        TOTALS.compute(path.code(), (ignored, previous) -> previous == null
                ? new PathTotals(1L, read, changed, nanos)
                : new PathTotals(previous.batches() + 1L,
                previous.rowsRead() + read, previous.rowsChanged() + changed,
                previous.durationNanos() + nanos));
        if (reason != null) {
            REASON_TOTALS.merge(reason.code(), 1L, Long::sum);
        }
        if (read > 0) {
            Deque<Long> recent = RECENT_WINDOWS.computeIfAbsent(scope,
                    ignored -> new ArrayDeque<>());
            synchronized (recent) {
                recent.addLast(read);
                while (recent.size() > RECENT_WINDOW_LIMIT) {
                    recent.removeFirst();
                }
            }
        }
    }

    /** Last few non-empty incremental window sizes for a project, oldest first. */
    public static List<Long> recentWindowRows(Long projectId) {
        Long scope = projectId == null ? -1L : projectId;
        Deque<Long> recent = RECENT_WINDOWS.get(scope);
        if (recent == null) {
            return List.of();
        }
        synchronized (recent) {
            return List.copyOf(new ArrayList<>(recent));
        }
    }

    public static Map<String, Decision> snapshot(Long projectId) {
        Long scope = projectId == null ? -1L : projectId;
        Map<String, Decision> decisions = BY_PROJECT.get(scope);
        return decisions == null ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(decisions));
    }

    public static Map<String, Long> pathCounts() {
        Map<String, Long> counts = new LinkedHashMap<>();
        BY_PROJECT.values().forEach(decisions -> decisions.values().forEach(decision ->
                counts.merge(decision.path().code(), 1L, Long::sum)));
        return Collections.unmodifiableMap(counts);
    }

    public static Map<String, Long> reasonCounts() {
        Map<String, Long> counts = new LinkedHashMap<>();
        BY_PROJECT.values().forEach(decisions -> decisions.values().forEach(decision -> {
            if (decision.reason() != null) {
                counts.merge(decision.reason().code(), 1L, Long::sum);
            }
        }));
        return Collections.unmodifiableMap(counts);
    }

    /** Cumulative figures keyed by stable path code, sorted for stable metrics output. */
    public static Map<String, PathTotals> pathTotals() {
        return Collections.unmodifiableMap(new TreeMap<>(TOTALS));
    }

    public static void recordCopyPhase(String phase, long durationNanos) {
        if (phase == null || phase.isBlank()) {
            return;
        }
        long nanos = Math.max(0L, durationNanos);
        COPY_PHASES.compute(phase, (ignored, previous) -> previous == null
                ? new PhaseTotals(1L, nanos)
                : new PhaseTotals(previous.runs() + 1L, previous.durationNanos() + nanos));
    }

    public static Map<String, PhaseTotals> copyPhaseTotals() {
        return Collections.unmodifiableMap(new TreeMap<>(COPY_PHASES));
    }

    /** Cumulative fallback decisions keyed by stable reason code. */
    public static Map<String, Long> reasonTotals() {
        return Collections.unmodifiableMap(new TreeMap<>(REASON_TOTALS));
    }

    /**
     * When a target has parallel incremental windows disabled (threshold 0) and the latest
     * observed windows are large enough that parallel COPY/batch has a measurable chance to
     * help, returns a conservative threshold to suggest. The suggestion is advisory only;
     * live configuration is never changed automatically.
     */
    /** A parallel incremental attempt failed and was replayed sequentially. */
    public static void recordParallelFallback() {
        PARALLEL_FALLBACK.increment();
    }

    public static long parallelFallbackCount() {
        return PARALLEL_FALLBACK.sum();
    }

    /** A parallel incremental attempt was skipped because the table is in backoff. */
    public static void recordParallelBlocked() {
        PARALLEL_BLOCKED.increment();
    }

    public static long parallelBlockedCount() {
        return PARALLEL_BLOCKED.sum();
    }

    public static ThresholdSuggestion parallelThresholdSuggestion(Long projectId,
                                                                  int currentThreshold) {
        if (currentThreshold > 0) {
            return null;
        }
        long maxRows = snapshot(projectId).values().stream()
                .mapToLong(Decision::rowsRead)
                .max()
                .orElse(0L);
        if (maxRows < PARALLEL_HINT_MIN_ROWS) {
            return null;
        }
        long half = (maxRows / 2L / 1_000L) * 1_000L;
        int suggested = (int) Math.min(Integer.MAX_VALUE, Math.max(10_000L, half));
        return new ThresholdSuggestion(maxRows, suggested);
    }

    public static void evictProject(Long projectId) {
        if (projectId != null) {
            BY_PROJECT.remove(projectId);
            RECENT_WINDOWS.remove(projectId);
        }
    }

    public static void clear() {
        BY_PROJECT.clear();
        TOTALS.clear();
        REASON_TOTALS.clear();
        COPY_PHASES.clear();
        PARALLEL_FALLBACK.reset();
        PARALLEL_BLOCKED.reset();
        RECENT_WINDOWS.clear();
    }
}
