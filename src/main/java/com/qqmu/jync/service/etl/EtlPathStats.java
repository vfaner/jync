package com.qqmu.jync.service.etl;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory record of which write path each ETL task actually used and, when the fast path
 * did not run, why. Mirrors {@code IncrementalPathStats} so Prometheus and the ETL pages can
 * expose the same path/fallback vocabulary for sync and ETL runs.
 */
public final class EtlPathStats {

    public enum Path {
        PG_COPY("pg-copy"),
        MSSQL_BULK_COPY("mssql-bulk-copy"),
        MYSQL_LOAD_DATA("mysql-load-data"),
        MYSQL_STAGING_UPSERT("mysql-staging-upsert"),
        IOTDB_MULTI_ROW("iotdb-multi-row"),
        NATIVE_UPSERT("native-upsert"),
        EMULATED_UPSERT("emulated-upsert"),
        BATCH_INSERT("batch-insert");

        private final String code;

        Path(String code) {
            this.code = code;
        }

        public String code() {
            return code;
        }
    }

    public enum Reason {
        FALLBACK(true),
        RESUMABLE(false),
        WRITE_MODE(false),
        STREAM_LOB(false),
        BINARY_COLUMNS(false),
        DRIVER_UNAVAILABLE(false),
        BULK_DISABLED(false),
        TARGET_UNSUPPORTED(false),
        STAGING_UNAVAILABLE(true),
        STANDARD_PATH(false);

        private final boolean fallback;

        Reason(boolean fallback) {
            this.fallback = fallback;
        }

        public String code() {
            return name();
        }

        public boolean isFallback() {
            return fallback;
        }
    }

    public record Decision(Path path, Reason reason, Instant updatedAt, long rowsRead,
                           long rowsWritten, long durationNanos) {
    }

    public record PathTotals(long runs, long rowsRead, long rowsWritten, long durationNanos) {
    }

    /** Mutable selection owned by one EtlRunner invocation; fallback may replace the path. */
    public static final class Selection {
        private Path path;
        private Reason reason;

        public void select(Path path, Reason reason) {
            this.path = path;
            this.reason = reason;
        }

        public void fallback(Path path, Reason reason) {
            this.path = path;
            this.reason = reason;
        }

        public Path path() {
            return path;
        }

        public Reason reason() {
            return reason;
        }
    }

    private static final Map<Long, Decision> BY_TASK = new ConcurrentHashMap<>();
    private static final Map<String, PathTotals> TOTALS = new ConcurrentHashMap<>();
    private static final Map<String, Long> REASON_TOTALS = new ConcurrentHashMap<>();

    private EtlPathStats() {
    }

    public static void record(Long taskId, Path path, Reason reason, long rowsRead,
                              long rowsWritten, long durationNanos) {
        if (taskId == null || path == null) {
            return;
        }
        long read = Math.max(0L, rowsRead);
        long written = Math.max(0L, rowsWritten);
        long nanos = Math.max(0L, durationNanos);
        BY_TASK.put(taskId, new Decision(path, reason, Instant.now(), read, written, nanos));
        TOTALS.compute(path.code(), (ignored, previous) -> previous == null
                ? new PathTotals(1L, read, written, nanos)
                : new PathTotals(previous.runs() + 1L, previous.rowsRead() + read,
                previous.rowsWritten() + written, previous.durationNanos() + nanos));
        if (reason != null && reason.isFallback()) {
            REASON_TOTALS.merge(reason.code(), 1L, Long::sum);
        }
    }

    public static Decision snapshot(Long taskId) {
        return taskId == null ? null : BY_TASK.get(taskId);
    }

    public static Map<String, Long> pathCounts() {
        Map<String, Long> counts = new LinkedHashMap<>();
        BY_TASK.values().forEach(decision ->
                counts.merge(decision.path().code(), 1L, Long::sum));
        return Collections.unmodifiableMap(counts);
    }

    public static Map<String, Long> reasonCounts() {
        Map<String, Long> counts = new LinkedHashMap<>();
        BY_TASK.values().forEach(decision -> {
            if (decision.reason() != null) {
                counts.merge(decision.reason().code(), 1L, Long::sum);
            }
        });
        return Collections.unmodifiableMap(counts);
    }

    public static Map<String, PathTotals> pathTotals() {
        return Collections.unmodifiableMap(new TreeMap<>(TOTALS));
    }

    public static Map<String, Long> reasonTotals() {
        return Collections.unmodifiableMap(new TreeMap<>(REASON_TOTALS));
    }

    public static void evictTask(Long taskId) {
        if (taskId != null) {
            BY_TASK.remove(taskId);
        }
    }

    public static void clear() {
        BY_TASK.clear();
        TOTALS.clear();
        REASON_TOTALS.clear();
    }
}
