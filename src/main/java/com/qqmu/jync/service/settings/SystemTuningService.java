package com.qqmu.jync.service.settings;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.SystemSetting;
import com.qqmu.jync.repository.SystemSettingRepository;
import com.qqmu.jync.service.auth.AccessGuard;

import lombok.extern.slf4j.Slf4j;

/**
 * Administrator-editable overrides for a closed set of hot system performance knobs.
 *
 * <p>This is intentionally not "any {@code sync.*} property". The whitelist is limited to
 * batch/fetch sizes, chunking and retry count — values the engine re-reads for each new cycle
 * or load and that cannot delete data or change sync semantics. Security, TLS, credentials,
 * retention, comparison limits, pool sizes, thread counts and CDC transaction limits stay in
 * {@code application.yml}.
 *
 * <p>Overrides live in the existing {@code system_setting} table, so they survive a restart and
 * are exported with the configuration package. The base value is the bound
 * {@link SyncProperties} value captured at startup; a missing or invalid row falls back to it.
 * A scheduled refresh applies rows written by another node (or by a configuration import), so
 * the cluster converges without a message bus.
 */
@Service
@Slf4j
public class SystemTuningService {

    public enum Kind { INT, LONG, BOOLEAN }

    public enum Tunable {
        BATCH_SIZE("sync.batch-size", Kind.INT, 1, 20_000),
        FULL_LOAD_BATCH_SIZE("sync.full-load-batch-size", Kind.INT, 1, 20_000),
        FETCH_SIZE("sync.fetch-size", Kind.INT, 1, 100_000),
        FULL_LOAD_FETCH_SIZE("sync.full-load-fetch-size", Kind.INT, 1, 100_000),
        CHUNK_SIZE("sync.chunk-size", Kind.INT, 1_000, 1_000_000),
        CHUNK_TARGET_BYTES("sync.chunk-target-bytes", Kind.LONG,
                1_048_576L, 1_073_741_824L),
        ADAPTIVE_CHUNK_SIZE("sync.adaptive-chunk-size", Kind.BOOLEAN, 0, 1),
        MIN_ADAPTIVE_CHUNK_SIZE("sync.min-adaptive-chunk-size", Kind.INT, 100, 100_000),
        /** Small-table full-load fast path thresholds; 0 disables the respective guard. */
        SMALL_TABLE_FAST_PATH_ROWS("sync.small-table-fast-path-rows", Kind.LONG,
                0, 10_000_000L),
        SMALL_TABLE_FAST_PATH_MAX_BYTES("sync.small-table-fast-path-max-bytes", Kind.LONG,
                0, 4L * 1024 * 1024 * 1024),
        /** Same-instance server-side full-load page limits; 0 removes the cap. */
        SAME_INSTANCE_CHUNK_MAX_ROWS("sync.same-instance-chunk-max-rows", Kind.INT,
                0, 1_000_000),
        SAME_INSTANCE_CHUNK_TARGET_BYTES("sync.same-instance-chunk-target-bytes", Kind.LONG,
                0, 1024L * 1024 * 1024),
        /** Non-empty target full load: staging + set-based merge row threshold. */
        BULK_MERGE_MIN_ROWS("sync.bulk-merge-min-rows", Kind.LONG, 0, 10_000_000L),
        /** Polling source-metadata cache interval; 0 re-reads every cycle. */
        STRUCTURE_INTERVAL_MS("sync.structure-interval-ms", Kind.LONG, 0, 86_400_000L),
        MAX_RETRIES("sync.max-retries", Kind.INT, 0, 10),
        /** Intra-table chunk workers; the project form can override per project. */
        FULL_LOAD_PARALLELISM("sync.full-load-parallelism", Kind.INT, 1, 8),
        /** Tables the data phase may process at once; 1 keeps sequential order. */
        MAX_CONCURRENT_TABLES("sync.max-concurrent-tables", Kind.INT, 1, 8),
        /**
         * Per-database connection pool. Raising table concurrency or intra-table
         * parallelism without raising this only moves the queue into pool waits, so the
         * AI assistant recommends them together (pool >= 1 + tables x parallelism + spare).
         */
        MAX_POOL_SIZE("sync.max-pool-size", Kind.INT, 1, 100),
        /**
         * Fan-out targets per project, primary included. A deployment with a genuine
         * one-to-many topology (1 → 25) can raise it without a code change; each target
         * costs one worker, one target pool seat and one queue/consumer group.
         */
        FANOUT_MAX_TARGETS("sync.fanout.max-targets", Kind.INT, 2, 100),
        /**
         * CDC JDBC target: apply one transaction's independent tables concurrently on worker
         * connections (one source slot, one position). Takes effect for CDC consumers started
         * or restarted after the change.
         */
        CDC_PARALLEL_APPLY("sync.cdc.jdbc-parallel-apply", Kind.BOOLEAN, 0, 1),
        CDC_PARALLEL_APPLY_WORKERS("sync.cdc.jdbc-parallel-apply-workers", Kind.INT, 1, 8),
        /** CDC target commit batch rows; 0 falls back to sync.batch-size. */
        CDC_APPLY_BATCH_SIZE("sync.cdc.apply-batch-size", Kind.INT, 0, 20_000),
        /** Incremental parallel window threshold; 0 disables parallel windows globally. */
        INCREMENTAL_PARALLEL_MIN_ROWS("sync.incremental-parallel-min-rows", Kind.INT,
                0, 10_000_000),
        /** Incremental COPY OUT -> COPY IN staging threshold; 0 disables the path. */
        INCREMENTAL_PG_COPY_MIN_ROWS("sync.incremental-pg-copy-min-rows", Kind.INT,
                0, 10_000_000),
        /** Incremental staging bulk threshold (targets enabled by the target-types list). */
        INCREMENTAL_BULK_MIN_ROWS("sync.incremental-bulk-min-rows", Kind.INT,
                0, 10_000_000),
        /** ETL batch member worker count; 1 keeps sequential order, 2..8 parallel. */
        ETL_BATCH_PARALLELISM("sync.etl.batch-parallelism", Kind.INT, 1, 8);

        private final String property;
        private final Kind kind;
        private final long min;
        private final long max;

        Tunable(String property, Kind kind, long min, long max) {
            this.property = property;
            this.kind = kind;
            this.min = min;
            this.max = max;
        }

        public String property() {
            return property;
        }

        public Kind kind() {
            return kind;
        }

        public long min() {
            return min;
        }

        public long max() {
            return max;
        }

        static Tunable byKey(String key) {
            if (key == null) {
                return null;
            }
            String trimmed = key.trim();
            for (Tunable tunable : values()) {
                if (tunable.property.equals(trimmed)
                        || tunable.property.equals("sync." + trimmed)) {
                    return tunable;
                }
            }
            return null;
        }

        String read(SyncProperties properties) {
            return switch (this) {
                case BATCH_SIZE -> String.valueOf(properties.getBatchSize());
                case FULL_LOAD_BATCH_SIZE -> String.valueOf(properties.getFullLoadBatchSize());
                case FETCH_SIZE -> String.valueOf(properties.getFetchSize());
                case FULL_LOAD_FETCH_SIZE -> String.valueOf(properties.getFullLoadFetchSize());
                case CHUNK_SIZE -> String.valueOf(properties.getChunkSize());
                case CHUNK_TARGET_BYTES -> String.valueOf(properties.getChunkTargetBytes());
                case ADAPTIVE_CHUNK_SIZE -> String.valueOf(properties.isAdaptiveChunkSize());
                case MIN_ADAPTIVE_CHUNK_SIZE ->
                        String.valueOf(properties.getMinAdaptiveChunkSize());
                case SMALL_TABLE_FAST_PATH_ROWS ->
                        String.valueOf(properties.getSmallTableFastPathRows());
                case SMALL_TABLE_FAST_PATH_MAX_BYTES ->
                        String.valueOf(properties.getSmallTableFastPathMaxBytes());
                case SAME_INSTANCE_CHUNK_MAX_ROWS ->
                        String.valueOf(properties.getSameInstanceChunkMaxRows());
                case SAME_INSTANCE_CHUNK_TARGET_BYTES ->
                        String.valueOf(properties.getSameInstanceChunkTargetBytes());
                case BULK_MERGE_MIN_ROWS -> String.valueOf(properties.getBulkMergeMinRows());
                case STRUCTURE_INTERVAL_MS ->
                        String.valueOf(properties.getStructureIntervalMs());
                case MAX_RETRIES -> String.valueOf(properties.getMaxRetries());
                case FULL_LOAD_PARALLELISM ->
                        String.valueOf(properties.getFullLoadParallelism());
                case MAX_CONCURRENT_TABLES ->
                        String.valueOf(properties.getMaxConcurrentTables());
                case MAX_POOL_SIZE -> String.valueOf(properties.getMaxPoolSize());
                case FANOUT_MAX_TARGETS ->
                        String.valueOf(properties.getFanout().getMaxTargets());
                case CDC_PARALLEL_APPLY ->
                        String.valueOf(properties.getCdc().isJdbcParallelApply());
                case CDC_PARALLEL_APPLY_WORKERS ->
                        String.valueOf(properties.getCdc().getJdbcParallelApplyWorkers());
                case CDC_APPLY_BATCH_SIZE ->
                        String.valueOf(properties.getCdc().getApplyBatchSize());
                case INCREMENTAL_PARALLEL_MIN_ROWS ->
                        String.valueOf(properties.getIncrementalParallelMinRows());
                case INCREMENTAL_PG_COPY_MIN_ROWS ->
                        String.valueOf(properties.getIncrementalPgCopyMinRows());
                case INCREMENTAL_BULK_MIN_ROWS ->
                        String.valueOf(properties.getIncrementalBulkMinRows());
                case ETL_BATCH_PARALLELISM ->
                        String.valueOf(properties.getEtl().getBatchParallelism());
            };
        }

        void write(SyncProperties properties, String value) {
            switch (this) {
                case BATCH_SIZE -> properties.setBatchSize(Integer.parseInt(value));
                case FULL_LOAD_BATCH_SIZE ->
                        properties.setFullLoadBatchSize(Integer.parseInt(value));
                case FETCH_SIZE -> properties.setFetchSize(Integer.parseInt(value));
                case FULL_LOAD_FETCH_SIZE ->
                        properties.setFullLoadFetchSize(Integer.parseInt(value));
                case CHUNK_SIZE -> properties.setChunkSize(Integer.parseInt(value));
                case CHUNK_TARGET_BYTES -> properties.setChunkTargetBytes(Long.parseLong(value));
                case ADAPTIVE_CHUNK_SIZE -> properties.setAdaptiveChunkSize(
                        Boolean.parseBoolean(value));
                case MIN_ADAPTIVE_CHUNK_SIZE ->
                        properties.setMinAdaptiveChunkSize(Integer.parseInt(value));
                case SMALL_TABLE_FAST_PATH_ROWS ->
                        properties.setSmallTableFastPathRows(Long.parseLong(value));
                case SMALL_TABLE_FAST_PATH_MAX_BYTES ->
                        properties.setSmallTableFastPathMaxBytes(Long.parseLong(value));
                case SAME_INSTANCE_CHUNK_MAX_ROWS ->
                        properties.setSameInstanceChunkMaxRows(Integer.parseInt(value));
                case SAME_INSTANCE_CHUNK_TARGET_BYTES ->
                        properties.setSameInstanceChunkTargetBytes(Long.parseLong(value));
                case BULK_MERGE_MIN_ROWS ->
                        properties.setBulkMergeMinRows(Long.parseLong(value));
                case STRUCTURE_INTERVAL_MS ->
                        properties.setStructureIntervalMs(Long.parseLong(value));
                case MAX_RETRIES -> properties.setMaxRetries(Integer.parseInt(value));
                case FULL_LOAD_PARALLELISM ->
                        properties.setFullLoadParallelism(Integer.parseInt(value));
                case MAX_CONCURRENT_TABLES ->
                        properties.setMaxConcurrentTables(Integer.parseInt(value));
                case MAX_POOL_SIZE -> properties.setMaxPoolSize(Integer.parseInt(value));

                case FANOUT_MAX_TARGETS -> properties.getFanout()
                        .setMaxTargets(Integer.parseInt(value));
                case CDC_PARALLEL_APPLY -> properties.getCdc()
                        .setJdbcParallelApply(Boolean.parseBoolean(value));
                case CDC_PARALLEL_APPLY_WORKERS -> properties.getCdc()
                        .setJdbcParallelApplyWorkers(Integer.parseInt(value));
                case CDC_APPLY_BATCH_SIZE -> properties.getCdc()
                        .setApplyBatchSize(Integer.parseInt(value));
                case INCREMENTAL_PARALLEL_MIN_ROWS ->
                        properties.setIncrementalParallelMinRows(Integer.parseInt(value));
                case INCREMENTAL_PG_COPY_MIN_ROWS ->
                        properties.setIncrementalPgCopyMinRows(Integer.parseInt(value));
                case INCREMENTAL_BULK_MIN_ROWS ->
                        properties.setIncrementalBulkMinRows(Integer.parseInt(value));
                case ETL_BATCH_PARALLELISM ->
                        properties.getEtl().setBatchParallelism(Integer.parseInt(value));
            }
        }

        /** Returns the normalized text or throws an i18n-keyed refusal. */
        String normalize(String raw) {
            if (raw == null || raw.isBlank()) {
                throw new IllegalArgumentException("error.system.param.invalid");
            }
            if (kind == Kind.BOOLEAN) {
                return SystemSettingService.parseBoolean(raw)
                        .map(String::valueOf)
                        .orElseThrow(() -> new IllegalArgumentException(
                                "error.system.param.invalid"));
            }
            long value;
            try {
                value = kind == Kind.INT
                        ? Integer.parseInt(raw.trim())
                        : Long.parseLong(raw.trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("error.system.param.invalid");
            }
            if (value < min || value > max) {
                throw new IllegalArgumentException("error.system.param.range");
            }
            return String.valueOf(value);
        }
    }

    /** One row of the admin read tool. */
    public record Item(String key, String value, String base, boolean overridden,
                       String type, Long min, Long max) {
    }

    /** One old/new row on the confirmation card. */
    public record Change(Tunable tunable, String before, String after,
                         boolean beforeIsDefault, boolean afterIsDefault) {
        public String key() {
            return tunable.property();
        }
    }

    /** One effective per-target override row shown on the system settings page. */
    public record TargetOverride(String key, String kind, String databaseType,
                                 String value, String base) {
    }

    /** Result of setting or clearing one per-target override. */
    public record TargetChange(String key, String before, String after, boolean reset) {
    }

    public static final String PARALLEL_TARGET_PREFIX =
            "sync.incremental-parallel-min-rows-by-target.";
    public static final String BULK_TARGET_PREFIX =
            "sync.incremental-bulk-min-rows-by-target.";

    private final SyncProperties properties;
    private final SystemSettingRepository repository;
    private final SystemSettingService settings;
    private final Map<String, String> base = new LinkedHashMap<>();
    private final Map<String, String> applied = new LinkedHashMap<>();
    /** Explicit YAML per-target overrides; these are the fallback map applied at runtime. */
    private final Map<String, Integer> baseParallelTargets = new LinkedHashMap<>();
    private final Map<String, Integer> baseBulkTargets = new LinkedHashMap<>();
    /** Effective YAML baseline per target, including the global/enabled-types fallbacks. */
    private final Map<String, Integer> defaultParallelTargets = new LinkedHashMap<>();
    private final Map<String, Integer> defaultBulkTargets = new LinkedHashMap<>();
    private final Map<String, String> appliedTargets = new LinkedHashMap<>();
    private final Set<String> invalidWarned = ConcurrentHashMap.newKeySet();

    public SystemTuningService(SyncProperties properties, SystemSettingRepository repository,
                               SystemSettingService settings) {
        this.properties = properties;
        this.repository = repository;
        this.settings = settings;
        for (Tunable tunable : Tunable.values()) {
            base.put(tunable.property, tunable.read(properties));
        }
        copyTargetBase(properties.getIncrementalParallelMinRowsByTarget(), baseParallelTargets);
        copyTargetBase(properties.getIncrementalBulkMinRowsByTarget(), baseBulkTargets);
        // A reset must show the value the target actually falls back to: the explicit YAML
        // per-target override when present, otherwise the global threshold for targets enabled
        // by incremental-bulk-target-types, otherwise 0.
        for (DatabaseType type : DatabaseType.values()) {
            defaultParallelTargets.put(type.name(),
                    Math.max(0, properties.incrementalParallelMinRowsFor(type)));
            defaultBulkTargets.put(type.name(),
                    Math.max(0, properties.incrementalBulkMinRowsFor(type)));
        }
    }

    private static void copyTargetBase(Map<String, Integer> source, Map<String, Integer> target) {
        if (source == null) {
            return;
        }
        for (Map.Entry<String, Integer> entry : source.entrySet()) {
            DatabaseType type = targetType(entry.getKey());
            if (type != null && entry.getValue() != null) {
                target.put(type.name(), Math.max(0, entry.getValue()));
            }
        }
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        try {
            refresh();
        } catch (RuntimeException e) {
            // A missing/unreachable settings row must not fail startup; the YAML base stays.
            log.warn("Could not load system tuning overrides at startup: {}", e.toString());
        }
    }

    /**
     * Multi-node / configuration-import convergence. Rows are re-read every 30 seconds; a
     * local save applies immediately through {@link #apply}.
     */
    @Scheduled(initialDelay = 30_000L, fixedDelay = 30_000L)
    public synchronized void refresh() {
        Map<String, String> next = readOverrides();
        Map<String, String> nextTargets = readTargetOverrides();
        if (next.equals(applied) && nextTargets.equals(appliedTargets)) {
            return;
        }
        applyOverrides(next, nextTargets);
    }

    public synchronized List<Item> items() {
        Map<String, String> overrides = readOverrides();
        List<Item> out = new ArrayList<>();
        for (Tunable tunable : Tunable.values()) {
            boolean overridden = overrides.containsKey(tunable.property);
            out.add(new Item(tunable.property,
                    overridden ? overrides.get(tunable.property) : base.get(tunable.property),
                    base.get(tunable.property), overridden, tunable.kind.name(),
                    tunable.kind == Kind.BOOLEAN ? null : tunable.min,
                    tunable.kind == Kind.BOOLEAN ? null : tunable.max));
        }
        return out;
    }

    /**
     * Per-target incremental threshold overrides currently in effect. Only overridden targets
     * are returned: the effective global values are already in {@link #items()} and the form
     * lists every target type for adding one.
     */
    public synchronized List<TargetOverride> targetOverrides() {
        Map<String, String> parallel = readTargetOverrides(PARALLEL_TARGET_PREFIX);
        Map<String, String> bulk = readTargetOverrides(BULK_TARGET_PREFIX);
        List<TargetOverride> out = new ArrayList<>();
        for (Map.Entry<String, String> entry : parallel.entrySet()) {
            out.add(new TargetOverride(PARALLEL_TARGET_PREFIX + entry.getKey(), "parallel",
                    entry.getKey(), entry.getValue(),
                    String.valueOf(defaultParallelTargets.getOrDefault(entry.getKey(), 0))));
        }
        for (Map.Entry<String, String> entry : bulk.entrySet()) {
            out.add(new TargetOverride(BULK_TARGET_PREFIX + entry.getKey(), "bulk",
                    entry.getKey(), entry.getValue(),
                    String.valueOf(defaultBulkTargets.getOrDefault(entry.getKey(), 0))));
        }
        return out;
    }

    /**
     * Sets (or clears, when {@code rawValue} is blank) a per-target incremental threshold.
     * Admin-only; validates the target/product name and numeric range, persists the row and
     * applies it to the live properties immediately.
     */
    @Transactional
    public synchronized TargetChange applyTarget(String kind, String databaseType,
                                                 String rawValue, AccessGuard actor) {
        if (actor == null || !actor.isAdmin()) {
            throw new AccessDeniedException(AccessGuard.DENIED_KEY);
        }
        String normalizedKind = kind == null ? "" : kind.trim().toLowerCase(java.util.Locale.ROOT);
        String prefix;
        if ("parallel".equals(normalizedKind)) {
            prefix = PARALLEL_TARGET_PREFIX;
        } else if ("bulk".equals(normalizedKind)) {
            prefix = BULK_TARGET_PREFIX;
        } else {
            throw new IllegalArgumentException("error.system.param.invalid");
        }
        DatabaseType type = targetType(databaseType);
        if (type == null) {
            throw new IllegalArgumentException("error.system.param.invalid");
        }
        String key = prefix + type.name();
        Map<String, String> before = readTargetOverrides(prefix);
        int currentEffective = "parallel".equals(normalizedKind)
                ? properties.incrementalParallelMinRowsFor(type)
                : properties.incrementalBulkMinRowsFor(type);
        String beforeValue = before.getOrDefault(type.name(),
                String.valueOf(Math.max(0, currentEffective)));
        boolean reset = rawValue == null || rawValue.isBlank();
        String after;
        if (reset) {
            if (before.containsKey(type.name())) {
                settings.removeValue(key);
            }
            after = null;
        } else {
            long parsed;
            try {
                parsed = Long.parseLong(rawValue.trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("error.system.param.invalid");
            }
            if (parsed < 0 || parsed > 10_000_000L) {
                throw new IllegalArgumentException("error.system.param.range");
            }
            after = String.valueOf(parsed);
            settings.putValue(key, after);
        }
        applyOverrides(readOverrides(), readTargetOverrides());
        if (reset) {
            after = String.valueOf(Math.max(0, "parallel".equals(normalizedKind)
                    ? properties.incrementalParallelMinRowsFor(type)
                    : properties.incrementalBulkMinRowsFor(type)));
        }
        return new TargetChange(key, beforeValue, after, reset);
    }

    /**
     * Validation and card preview. Nothing is written; the same method runs again at click
     * time against the fresh values.
     */
    public synchronized List<Change> preview(Map<String, String> set, List<String> reset) {
        Map<String, String> setting = set == null ? Map.of() : set;
        List<String> clearing = reset == null ? List.of() : reset;
        if (setting.isEmpty() && clearing.isEmpty()) {
            throw new IllegalArgumentException("error.system.param.empty");
        }
        Set<String> seen = new LinkedHashSet<>();
        for (String key : setting.keySet()) {
            if (!seen.add(canonical(key))) {
                throw new IllegalArgumentException("error.system.param.conflict");
            }
        }
        for (String key : clearing) {
            if (!seen.add(canonical(key))) {
                throw new IllegalArgumentException("error.system.param.conflict");
            }
        }
        if (seen.size() > Tunable.values().length) {
            throw new IllegalArgumentException("error.system.param.tooMany");
        }

        Map<String, String> overrides = readOverrides();
        List<Change> changes = new ArrayList<>();
        for (Map.Entry<String, String> entry : setting.entrySet()) {
            Tunable tunable = require(entry.getKey());
            String after = tunable.normalize(entry.getValue());
            String before = effective(tunable, overrides);
            changes.add(new Change(tunable, before, after,
                    !overrides.containsKey(tunable.property), false));
        }
        for (String raw : clearing) {
            Tunable tunable = require(raw);
            String before = effective(tunable, overrides);
            if (!overrides.containsKey(tunable.property)) {
                continue;
            }
            changes.add(new Change(tunable, before, base.get(tunable.property), false, true));
        }
        if (changes.isEmpty()) {
            throw new IllegalArgumentException("error.system.param.unchanged");
        }
        return changes;
    }

    /**
     * Clears every runtime override in the whitelist, restoring all parameters to the
     * {@code application.yml} base captured at startup. Returns one Change per override that
     * was actually cleared (empty when nothing was overridden), so the caller can audit them.
     */
    @Transactional
    public synchronized List<Change> resetAll(AccessGuard actor) {
        if (actor == null || !actor.isAdmin()) {
            throw new AccessDeniedException(AccessGuard.DENIED_KEY);
        }
        Map<String, String> overrides = readOverrides();
        List<Change> changes = new ArrayList<>();
        if (overrides.isEmpty()) {
            return changes;
        }
        for (Tunable tunable : Tunable.values()) {
            String before = overrides.get(tunable.property);
            if (before == null) {
                continue;
            }
            settings.removeValue(tunable.property);
            changes.add(new Change(tunable, before, base.get(tunable.property), false, true));
        }
        applyOverrides(readOverrides(), readTargetOverrides());
        return changes;
    }

    /** Applies the card's changes; admin-only, re-validated against the current values. */
    @Transactional
    public synchronized void apply(Map<String, String> set, List<String> reset,
                                   AccessGuard actor) {
        if (actor == null || !actor.isAdmin()) {
            throw new AccessDeniedException(AccessGuard.DENIED_KEY);
        }
        // Preview first: a rejected range must not leave a partial write behind.
        List<Change> changes = preview(set, reset);
        for (Change change : changes) {
            if (change.afterIsDefault()) {
                settings.removeValue(change.key());
            } else {
                settings.putValue(change.key(), change.after());
            }
        }
        applyOverrides(readOverrides(), readTargetOverrides());
    }

    private Map<String, String> readOverrides() {
        Map<String, String> out = new LinkedHashMap<>();
        for (SystemSetting row : repository.findAll()) {
            Tunable tunable = Tunable.byKey(row.getKey());
            if (tunable == null) {
                continue;
            }
            try {
                out.put(tunable.property, tunable.normalize(row.getValue()));
            } catch (IllegalArgumentException e) {
                // A hand-edited or imported row must not break startup; fall back to YAML.
                // Warn once per distinct bad value instead of every 30-second refresh.
                warnInvalid(row.getKey(), row.getValue());
            }
        }
        return out;
    }

    private Map<String, String> readTargetOverrides() {
        Map<String, String> out = new LinkedHashMap<>();
        readTargetOverrides(PARALLEL_TARGET_PREFIX)
                .forEach((type, value) -> out.put(PARALLEL_TARGET_PREFIX + type, value));
        readTargetOverrides(BULK_TARGET_PREFIX)
                .forEach((type, value) -> out.put(BULK_TARGET_PREFIX + type, value));
        return out;
    }

    private Map<String, String> readTargetOverrides(String prefix) {
        Map<String, String> out = new LinkedHashMap<>();
        for (SystemSetting row : repository.findAll()) {
            String key = row.getKey();
            if (key == null || !key.startsWith(prefix)) {
                continue;
            }
            DatabaseType type = targetType(key.substring(prefix.length()));
            if (type == null) {
                warnInvalid(key, row.getValue());
                continue;
            }
            try {
                out.put(type.name(), normalizeTargetValue(row.getValue()));
            } catch (IllegalArgumentException e) {
                warnInvalid(key, row.getValue());
            }
        }
        return out;
    }

    private static String normalizeTargetValue(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("error.system.param.invalid");
        }
        long value;
        try {
            value = Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("error.system.param.invalid");
        }
        if (value < 0 || value > 10_000_000L) {
            throw new IllegalArgumentException("error.system.param.range");
        }
        return String.valueOf(value);
    }

    private void warnInvalid(String key, String value) {
        if (invalidWarned.add(key + "=" + value)) {
            log.warn("Ignoring invalid system tuning override {}={}", key, value);
        }
    }

    private void applyOverrides(Map<String, String> overrides, Map<String, String> targets) {
        for (Tunable tunable : Tunable.values()) {
            String value = overrides.getOrDefault(tunable.property, base.get(tunable.property));
            try {
                tunable.write(properties, value);
            } catch (RuntimeException e) {
                // Defensive: normalize() should have made this impossible.
                log.warn("Could not apply system tuning {}={}; keeping base", tunable.property,
                        value);
                tunable.write(properties, base.get(tunable.property));
                overrides.remove(tunable.property);
            }
        }
        Map<String, Integer> parallel = new LinkedHashMap<>(baseParallelTargets);
        Map<String, Integer> bulk = new LinkedHashMap<>(baseBulkTargets);
        List<String> badTargetKeys = new ArrayList<>();
        for (Map.Entry<String, String> entry : targets.entrySet()) {
            String key = entry.getKey();
            String typeName = key.startsWith(PARALLEL_TARGET_PREFIX)
                    ? key.substring(PARALLEL_TARGET_PREFIX.length())
                    : key.startsWith(BULK_TARGET_PREFIX)
                    ? key.substring(BULK_TARGET_PREFIX.length()) : key;
            DatabaseType type = targetType(typeName);
            if (type == null) {
                badTargetKeys.add(key);
                continue;
            }
            try {
                int value = Integer.parseInt(normalizeTargetValue(entry.getValue()));
                if (key.startsWith(PARALLEL_TARGET_PREFIX)) {
                    parallel.put(type.name(), value);
                } else {
                    bulk.put(type.name(), value);
                }
            } catch (IllegalArgumentException e) {
                badTargetKeys.add(key);
            }
        }
        badTargetKeys.forEach(targets::remove);
        properties.setIncrementalParallelMinRowsByTarget(parallel);
        properties.setIncrementalBulkMinRowsByTarget(bulk);
        if (!applied.equals(overrides) || !appliedTargets.equals(targets)) {
            log.info("Applied system tuning overrides: {} targets={}", overrides, targets);
        }
        applied.clear();
        applied.putAll(overrides);
        appliedTargets.clear();
        appliedTargets.putAll(targets);
    }

    private static DatabaseType targetType(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String trimmed = raw.trim();
        for (DatabaseType type : DatabaseType.values()) {
            if (type.name().equalsIgnoreCase(trimmed)) {
                return type;
            }
        }
        return null;
    }

    private String effective(Tunable tunable, Map<String, String> overrides) {
        return overrides.getOrDefault(tunable.property, base.get(tunable.property));
    }

    private Tunable require(String key) {
        Tunable tunable = Tunable.byKey(key);
        if (tunable == null) {
            throw new IllegalArgumentException("error.system.param.notAllowed");
        }
        return tunable;
    }

    private String canonical(String key) {
        return require(key).property;
    }

}
