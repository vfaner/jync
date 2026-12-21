package com.qqmu.jync.service.sync;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory registry of tables this node is currently full-loading. The status view uses it
 * to tell a table that is actually being read/written from one merely queued behind the
 * worker/table concurrency limit (both otherwise look like "全量中").
 *
 * <p>The same registry also exposes a lightweight live row counter for single-stream full
 * loads. Those have no chunk checkpoints, so without it the page stayed at "装载中 / 0 rows /
 * never synced" for the whole table while rows were already arriving in the target. The
 * counter is intentionally in memory: it is a UI hint, and the persisted progress row is
 * still written after the load commits.
 */
public final class FullLoadActivity {

    /** Snapshot of one in-flight streamed full load for the status page. */
    public record StreamProgress(String tableName, long rowsCopied, Instant updatedAt) {
    }

    private static final Map<Long, Set<String>> ACTIVE = new ConcurrentHashMap<>();
    private static final Map<Long, ConcurrentHashMap<String, LiveLoad>> LIVE = new ConcurrentHashMap<>();
    private static final ThreadLocal<LiveLoad> CURRENT_STREAM = new ThreadLocal<>();

    private FullLoadActivity() {
    }

    public static void begin(Long projectId, String table) {
        if (projectId == null || table == null || table.isBlank()) {
            return;
        }
        ACTIVE.computeIfAbsent(projectId, ignored -> ConcurrentHashMap.newKeySet())
                .add(key(table));
    }

    public static void end(Long projectId, String table) {
        CURRENT_STREAM.remove();
        if (projectId == null || table == null) {
            return;
        }
        Set<String> active = ACTIVE.get(projectId);
        if (active == null) {
            return;
        }
        active.remove(key(table));
        if (active.isEmpty()) {
            ACTIVE.remove(projectId, active);
        }
    }

    /** Upper-cased names of tables this node is loading for the project, or empty. */
    public static Set<String> active(Long projectId) {
        if (projectId == null) {
            return Set.of();
        }
        Set<String> active = ACTIVE.get(projectId);
        return active == null ? Set.of() : new LinkedHashSet<>(active);
    }

    /**
     * Starts live row tracking for the current thread's single-stream full load. Chunked
     * loads publish through {@link #recordRangeRows} after each committed chunk instead.
     */
    public static void enterStream(Long projectId, String table) {
        if (projectId == null || table == null || table.isBlank()) {
            return;
        }
        LiveLoad live = new LiveLoad(table);
        LIVE.computeIfAbsent(projectId, ignored -> new ConcurrentHashMap<>())
                .put(key(table), live);
        CURRENT_STREAM.set(live);
    }

    /** Records rows read by the current streamed full load (called from row copy loops). */
    public static void recordStreamRows(long rows) {
        LiveLoad live = CURRENT_STREAM.get();
        if (live != null) {
            live.update(0, rows);
        }
    }

    /**
     * Records the cumulative rows committed so far by one chunked-load range. The live
     * entry is created lazily so before the first checkpoint the page keeps its existing
     * "waiting for first checkpoint" wording, and survives the checkpoint deletion at load
     * end (still shown while deferred indexes are built and the progress row is persisted).
     */
    public static void recordRangeRows(Long projectId, String table, int rangeIndex, long rows) {
        if (projectId == null || table == null || table.isBlank()) {
            return;
        }
        LiveLoad live = LIVE.computeIfAbsent(projectId, ignored -> new ConcurrentHashMap<>())
                .computeIfAbsent(key(table), ignored -> new LiveLoad(table));
        live.update(rangeIndex, rows);
    }

    /** Drops the live entry once the completed load's progress row has been persisted. */
    public static void removeLive(Long projectId, String table) {
        if (projectId == null || table == null) {
            return;
        }
        Map<String, LiveLoad> byTable = LIVE.get(projectId);
        if (byTable == null) {
            return;
        }
        byTable.remove(key(table));
        if (byTable.isEmpty()) {
            LIVE.remove(projectId, byTable);
        }
    }

    /** Drops every live entry of a project (reset / import replaces all of its state). */
    public static void removeProject(Long projectId) {
        if (projectId != null) {
            LIVE.remove(projectId);
        }
    }

    /** Live streamed-load snapshots, keyed by upper-cased table name. */
    public static Map<String, StreamProgress> liveStreams(Long projectId) {
        if (projectId == null) {
            return Map.of();
        }
        Map<String, LiveLoad> byTable = LIVE.get(projectId);
        if (byTable == null || byTable.isEmpty()) {
            return Map.of();
        }
        Map<String, StreamProgress> snapshot = new LinkedHashMap<>();
        byTable.forEach((key, live) -> snapshot.put(key,
                new StreamProgress(live.tableName, live.totalRows,
                        Instant.ofEpochMilli(live.updatedAtMs))));
        return snapshot;
    }

    static void clear() {
        ACTIVE.clear();
        LIVE.clear();
        CURRENT_STREAM.remove();
    }

    private static String key(String table) {
        return table.trim().toUpperCase(Locale.ROOT);
    }

    private static final class LiveLoad {
        private final String tableName;
        private final ConcurrentHashMap<Integer, Long> rangeRows = new ConcurrentHashMap<>();
        private volatile long totalRows;
        private volatile long updatedAtMs = System.currentTimeMillis();
        private volatile long stampedAtMs = updatedAtMs;

        private LiveLoad(String tableName) {
            this.tableName = tableName;
        }

        private void update(int rangeIndex, long currentRows) {
            rangeRows.compute(rangeIndex, (range, previous) ->
                    previous == null ? currentRows : Math.max(previous, currentRows));
            long total = 0L;
            for (Long value : rangeRows.values()) {
                total += value == null ? 0L : value;
            }
            if (total >= totalRows) {
                totalRows = total;
                long now = System.currentTimeMillis();
                // Keep the displayed timestamp fresh without allocating on every page of rows.
                if (now - stampedAtMs >= 200L) {
                    stampedAtMs = now;
                    updatedAtMs = now;
                }
            }
        }
    }
}
