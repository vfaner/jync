package com.qqmu.jync.service.sync;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory, per-table record of which full-load write path actually ran and, when a faster
 * path was skipped, why. The latest decision per project/table is kept for diagnostics
 * (logs and the Prometheus scrape); the counters make it easy to see whether the fast paths
 * are being hit across the node's tables without grepping the log file.
 *
 * <p>Not persisted: a restart forgets old decisions, and the next full load repopulates them.
 * The aggregate counts are derived from each table's latest decision, so the per-page calls
 * of a chunked load do not inflate them and a table that changes path moves between counters.
 */
public final class FullLoadPathStats {

    /** Selected full-load write path; the code is the stable Prometheus/log identifier. */
    public enum Path {
        SAME_INSTANCE_SERVER("same-instance-server"),
        COPY_PASSTHROUGH("copy-passthrough"),
        JDBC_COPY("jdbc-copy");

        private final String code;

        Path(String code) {
            this.code = code;
        }

        public String code() {
            return code;
        }
    }

    /**
     * Why a faster path was skipped. Enum names are the stable machine codes; human-readable
     * text lives under {@code fullload.path.reason.<CODE>} in the i18n message bundles.
     */
    public enum Reason {
        NO_PRIMARY_KEY,
        PG_COPY_DISABLED,
        UNSUPPORTED_DATABASE,
        COPY_DRIVER_UNAVAILABLE,
        COLUMN_CLEANSER,
        COPY_PLAN_UNSUPPORTED,
        STAGING_UNAVAILABLE,
        COPY_PARAM_UNSUPPORTED,
        COPY_SQL_UNSUPPORTED,
        COPY_PRE_COMMIT_FALLBACK,
        SERVER_SIDE_TYPE_MISMATCH,
        SERVER_SIDE_DISABLED,
        CROSS_INSTANCE,
        ENDPOINT_UNKNOWN,
        TEXT_PRIMARY_KEY,
        SAME_TABLE,
        SERVER_SIDE_BLOCKED,
        INSTANCE_MISMATCH,
        SERVER_SIDE_PRE_COMMIT_FALLBACK,
        STANDARD_PATH;

        public String code() {
            return name();
        }

        public String messageKey() {
            return "fullload.path.reason." + name();
        }
    }

    /**
     * Latest decision for one table. {@code reason} explains why a higher path was skipped or
     * why a fast path fell back; {@code writer} names the concrete wire writer inside the
     * broad path (for example {@code jdbc-batch}, {@code mysql-load-data}, {@code copy-binary}),
     * and {@code fallback} is true only when a fast path was attempted and failed before commit.
     */
    public record Decision(Path path, Reason reason, Instant updatedAt, String writer,
                           boolean fallback) {
        public Decision(Path path, Reason reason, Instant updatedAt) {
            this(path, reason, updatedAt, null, false);
        }
    }

    private static final Map<Long, Map<String, Decision>> BY_PROJECT = new ConcurrentHashMap<>();

    private FullLoadPathStats() {
    }

    public static void record(Long projectId, String table, Path path, Reason reason) {
        record(projectId, table, path, reason, null, false);
    }

    public static void record(Long projectId, String table, Path path, Reason reason,
                              String writer, boolean fallback) {
        if (table == null || table.isBlank() || path == null) {
            return;
        }
        Long scope = projectId == null ? -1L : projectId;
        String key = table.trim().toUpperCase(Locale.ROOT);
        Decision next = new Decision(path, reason, Instant.now(), writer, fallback);
        BY_PROJECT.computeIfAbsent(scope, ignored -> new ConcurrentHashMap<>())
                .compute(key, (ignored, previous) -> {
                    if (previous != null && previous.path() == next.path()
                            && Objects.equals(previous.reason(), next.reason())
                            && Objects.equals(previous.writer(), next.writer())
                            && previous.fallback() == next.fallback()) {
                        return previous;
                    }
                    return next;
                });
    }

    /** The latest decision for one project/table, or null when that table has none. */
    public static Decision find(Long projectId, String table) {
        if (table == null || table.isBlank()) {
            return null;
        }
        Map<String, Decision> decisions = BY_PROJECT.get(projectId == null ? -1L : projectId);
        return decisions == null ? null
                : decisions.get(table.trim().toUpperCase(Locale.ROOT));
    }

    /** Chinese label for a concrete writer code, for operator-facing logs/change-log text. */
    public static String writerChinese(String writer) {
        if (writer == null) {
            return "未知写入方式";
        }
        return switch (writer) {
            case "insert-select" -> "同实例服务端直写（INSERT…SELECT）";
            case "insert-select-upsert" -> "同实例服务端直写（INSERT…SELECT + UPSERT）";
            case "insert-select-returning" -> "同实例服务端直写（INSERT…SELECT…RETURNING）";
            case "merge-returning" -> "同实例服务端合并写入（MERGE…RETURNING）";
            case "on-duplicate-key" -> "同实例服务端直写（ON DUPLICATE KEY UPDATE）";
            case "empty-direct-insert" -> "同实例空表直接写入（INSERT…SELECT）";
            case "sqlserver-output" -> "SQL Server 同实例 OUTPUT 直写";
            case "pg-copy-csv" -> "PostgreSQL COPY 直通（CSV）";
            case "pg-copy-binary" -> "PostgreSQL COPY 直通（二进制）";
            case "sqlserver-bulkcopy" -> "SQL Server BulkCopy 批量写入";
            case "mysql-load-data" -> "MySQL LOAD DATA 批量装载";
            case "oracle-direct-path" -> "Oracle/崖山直接路径写入（APPEND_VALUES）";
            case "staging-merge" -> "临时 staging 表 + 批量合并";
            case "emulated-upsert" -> "标准模拟 UPSERT";
            case "jdbc-batch" -> "标准批量写入（JDBC）";
            default -> writer;
        };
    }

    /** True when the concrete writer is the generic JDBC path, not a database-specific one. */
    public static boolean isStandardWriter(String writer) {
        return writer == null || writer.isBlank()
                || "jdbc-batch".equals(writer) || "emulated-upsert".equals(writer);
    }

    /** Stable English suffix stored in change_log.details; localized by the renderer. */
    public static String changeLogSuffix(Decision decision) {
        if (decision == null || decision.path() == null) {
            return "";
        }
        StringBuilder suffix = new StringBuilder(" [write-path=")
                .append(decision.path().code())
                .append(";writer=").append(decision.writer() == null ? "" : decision.writer())
                .append(";fallback=").append(decision.fallback() ? 1 : 0);
        // A skipped preferred path only explains a generic JDBC writer; when the actual
        // writer is itself database-specific (COPY/BulkCopy/LOAD DATA/APPEND_VALUES/staging),
        // that reason is just history and must not read as "no fast path".
        if (decision.reason() != null && !decision.fallback()
                && isStandardWriter(decision.writer())) {
            suffix.append(";reason=").append(decision.reason().name());
        }
        return suffix.append(']').toString();
    }

    /** Latest decision per table for one project, keyed by upper-cased table name. */
    public static Map<String, Decision> snapshot(Long projectId) {
        Long scope = projectId == null ? -1L : projectId;
        Map<String, Decision> decisions = BY_PROJECT.get(scope);
        return decisions == null ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(decisions));
    }

    /** Number of tables whose latest decision is each path, keyed by stable path code. */
    public static Map<String, Long> pathCounts() {
        Map<String, Long> counts = new LinkedHashMap<>();
        BY_PROJECT.values().forEach(decisions -> decisions.values().forEach(decision ->
                counts.merge(decision.path().code(), 1L, Long::sum)));
        return Collections.unmodifiableMap(counts);
    }

    /** Number of tables whose latest decision carries each reason, keyed by stable code. */
    public static Map<String, Long> reasonCounts() {
        Map<String, Long> counts = new LinkedHashMap<>();
        BY_PROJECT.values().forEach(decisions -> decisions.values().forEach(decision -> {
            if (decision.reason() != null) {
                counts.merge(decision.reason().code(), 1L, Long::sum);
            }
        }));
        return Collections.unmodifiableMap(counts);
    }

    public static void evictProject(Long projectId) {
        if (projectId != null) {
            BY_PROJECT.remove(projectId);
        }
    }

    /** Clears all in-memory decisions and counters (tests and shutdown). */
    public static void clear() {
        BY_PROJECT.clear();
    }
}
