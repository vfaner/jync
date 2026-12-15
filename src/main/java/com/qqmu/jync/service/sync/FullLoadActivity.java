package com.qqmu.jync.service.sync;

import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory registry of tables this node is currently full-loading. The status view uses it
 * to tell a table that is actually being read/written from one merely queued behind the
 * worker/table concurrency limit (both otherwise look like "全量中").
 */
public final class FullLoadActivity {

    private static final Map<Long, Set<String>> ACTIVE = new ConcurrentHashMap<>();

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

    static void clear() {
        ACTIVE.clear();
    }

    private static String key(String table) {
        return table.trim().toUpperCase(Locale.ROOT);
    }
}
