package com.qqmu.jync.dto;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.TargetIdentifierCase;
import com.qqmu.jync.dto.meta.TableMeta;

import lombok.Getter;
import lombok.Setter;

/**
 * Per-project sync settings, persisted as JSON on {@link com.qqmu.jync.model.Project}.
 *
 * <p>The object sets have two readings, told apart by {@link #objectSelectionExplicit}:
 * a legacy config (never saved through the picker, or written by an older version) treats an
 * empty set as "all objects discovered in the source", because that is the only sensible
 * default for a project whose selection was never expressed. Once the form has persisted a
 * selection, the empty set means "none of this kind" — unchecking everything is a choice,
 * and the cycle simply finds nothing to sync.
 */
@Getter
@Setter
// Tolerate unknown JSON keys on the class itself: the app-wide mapper is lenient
// (JacksonConfig), but this DTO must also survive a plain ObjectMapper — e.g. when a
// newer version's sync_config carries keys this version does not know yet.
@JsonIgnoreProperties(ignoreUnknown = true)
public class SyncConfig {

    /** Selected table names. Empty means all — or none when {@link #objectSelectionExplicit}. */
    private Set<String> tables = new LinkedHashSet<>();

    /** Derived membership indexes of the three selections; never persisted. */
    @JsonIgnore
    private final SelectionIndex tablesLookup = new SelectionIndex();
    @JsonIgnore
    private final SelectionIndex viewsLookup = new SelectionIndex();
    @JsonIgnore
    private final SelectionIndex proceduresLookup = new SelectionIndex();

    /**
     * Runtime-only physical target table spellings adopted from an existing case variant.
     * Keyed by the configured target spelling (upper-cased); never persisted. A fresh
     * config per context/cycle re-resolves from the target catalog when needed.
     */
    @JsonIgnore
    @lombok.Getter(lombok.AccessLevel.NONE)
    private final Map<String, String> targetTablePhysicalNames = new ConcurrentHashMap<>();

    /** Selected view names. Empty means all — or none when {@link #objectSelectionExplicit}. */
    private Set<String> views = new LinkedHashSet<>();

    /** Selected procedure/function names. Empty means all — or none when {@link #objectSelectionExplicit}. */
    private Set<String> procedures = new LinkedHashSet<>();

    /**
     * True once the selection pickers have been saved, making an empty object set mean
     * "sync none of this kind" instead of the legacy "sync everything". Absent in configs
     * written before this field existed, which is exactly the legacy reading.
     */
    private boolean objectSelectionExplicit;

    private boolean syncStructure = true;
    private boolean syncData = true;
    private boolean syncIndexes = true;
    private boolean syncViews = true;
    private boolean syncProcedures = true;

    /** Apply DROP on the target when the object disappears from the source. */
    private boolean allowDrop = false;

    /** Propagate source row deletions. Requires a delete-detection strategy. */
    private boolean syncDeletes = false;

    /** Poll interval override in milliseconds; null falls back to the global default. */
    private Long pollIntervalMs;

    /** Optional Quartz cron expression; takes precedence over the poll interval. */
    private String cronExpression;

    /**
     * Rows per JDBC batch of this project's initial/full load; null falls back to the global
     * {@code sync.full-load-batch-size}. Incremental windows and CDC replay are not affected.
     */
    private Integer batchSize;

    /**
     * Parallel workers for this project's chunked full load; null falls back to the global
     * {@code sync.full-load-parallelism}. The effective value is further capped by the
     * connection pool. Any table with a primary key can be split: an integral leading column
     * arithmetically into ranges, other key shapes on boundaries sampled from the source.
     */
    private Integer fullLoadParallelism;

    /**
     * Minimum incremental window row count before the project splits the window into primary
     * key ranges and copies them with parallel workers; null follows the global/target default
     * ({@code sync.incremental-parallel-min-rows[-by-target]}) and 0 disables parallel windows
     * for this project.
     */
    private Integer incrementalParallelMinRows;

    /**
     * Explicit cursor column per table, e.g. {@code {"orders": "updated_at"}}.
     * Overrides auto-detection, which is a heuristic and can pick the wrong column.
     */
    private Map<String, String> cursorColumns = new HashMap<>();

    /**
     * Ordered project-level cursor column preference, e.g.
     * {@code ["update_stamp", "update_time"]}. The first column that exists on a table and
     * has a usable type wins; otherwise resolution falls through to the existing heuristics.
     * A per-table {@link #cursorColumns} entry still takes precedence. Only the polling path
     * consults this list; log-CDC consumers never read it.
     */
    private List<String> cursorColumnPriority = new ArrayList<>();

    /**
     * When true, source tables that appear after the switch was enabled are added to this
     * project automatically (the first cycle after enabling snapshots the current table
     * list, so existing unselected tables are not swept in).
     */
    private boolean autoSyncNewTables;
    /**
     * CDC only: execute a skipped {@code ALTER TABLE ... ADD COLUMN} automatically when
     * every added column is nullable and has no identity/key/generated clause. Off by
     * default; all other DDL (type changes, drops, renames, constraints) stays a manual
     * change-log task. Fan-out projects keep manual execution in this version.
     */
    private boolean cdcAutoAddColumns;

    /**
     * Oracle/Dameng target: quote the source's exact identifier spelling instead of folding
     * bare names to upper case. Off by default so existing uppercase targets keep working.
     * Turning it on for an existing project requires recreating the target objects.
     */
    private boolean preserveTargetIdentifierCase;

    /**
     * Target table/column/index identifier case policy. Null keeps the legacy behavior:
     * {@link #preserveTargetIdentifierCase}=true means KEEP, false follows the target
     * dialect's default (AUTO).
     */
    private TargetIdentifierCase targetIdentifierCase;

    /**
     * Effective target identifier case policy, including legacy configs that only stored
     * {@link #preserveTargetIdentifierCase}.
     */
    @JsonIgnore
    public TargetIdentifierCase effectiveTargetIdentifierCase() {
        if (targetIdentifierCase != null) {
            return targetIdentifierCase;
        }
        return preserveTargetIdentifierCase ? TargetIdentifierCase.KEEP
                : TargetIdentifierCase.AUTO;
    }

    /** Converts one target table/column identifier according to the effective policy. */
    public String targetIdentifierName(String name) {
        return effectiveTargetIdentifierCase().apply(name);
    }

    /** Target column name after applying the project's identifier case policy. */
    public String targetColumnName(String sourceColumn) {
        return targetIdentifierName(sourceColumn);
    }

    /**
     * Detects source columns that would collide after the target case conversion (or
     * already collide case-insensitively in Jync's target lookup maps). Such a table
     * cannot be materialized safely: the DDL would fail or one column would shadow the other.
     */
    public List<String> targetColumnConflicts(Collection<TableMeta> tables) {
        if (tables == null || tables.isEmpty()) {
            return List.of();
        }
        List<String> conflicts = new ArrayList<>();
        for (TableMeta table : tables) {
            if (table == null || !includesTable(table.getName())
                    || table.getColumns() == null || table.getColumns().isEmpty()) {
                continue;
            }
            LinkedHashMap<String, String> firstByUpper = new LinkedHashMap<>();
            List<String> collided = new ArrayList<>();
            String targetTable = targetTableName(table.getName());
            for (var column : table.getColumns()) {
                if (column == null || column.getName() == null) {
                    continue;
                }
                String target = targetColumnName(column.getName());
                String key = target.toUpperCase(Locale.ROOT);
                if (firstByUpper.putIfAbsent(key, column.getName()) != null
                        && !collided.contains(column.getName())) {
                    collided.add(column.getName());
                }
            }
            if (!collided.isEmpty()) {
                conflicts.add("Table \"" + table.getName() + "\" (target \"" + targetTable
                        + "\"): column(s) " + collided + " collide after target identifier"
                        + " case conversion");
            }
        }
        return conflicts;
    }

    /** Source tables known when auto-sync was enabled, plus every table it auto-added. */
    private List<String> autoSyncKnownTables;
    /** Tables the operator removed from auto-sync; they are never added again. */
    private List<String> autoSyncIgnoredTables = new ArrayList<>();

    /**
     * Additional target connections for a fan-out project (the primary target stays in
     * {@code project.targetDbId}). Empty means an ordinary single-target project.
     */
    private List<Long> fanoutTargetDbIds = new ArrayList<>();

    /**
     * Kafka event targets that receive the same captured changes as the JDBC targets. They
     * are additional sinks, never the project's primary target; an empty list keeps the
     * project on the ordinary fan-out behaviour.
     */
    private List<Long> fanoutKafkaTargetIds = new ArrayList<>();

    /**
     * Where this project buffers fan-out events: {@code SPOOL} (default when blank),
     * {@code REDIS}, or blank to follow {@code sync.fanout.transport}. Chosen per project so
     * an HA deployment can use Redis while a single-node one keeps the local spool.
     */
    private String fanoutTransport;

    /**
     * The configured Redis target used as the event transport when
     * {@link #fanoutTransport} is {@code REDIS}. Reusing a Redis target keeps the connection
     * details (and the encrypted password) in the same place as the cache projection — no
     * separate server-side URI to maintain for a jar-only deployment.
     */
    private Long fanoutRedisTargetId;

    /** Table name mapping source -> target; unmapped tables keep their name. */
    private Map<String, String> tableNameMapping = new HashMap<>();

    /**
     * Ordered string-cleansing rules, applied to matching columns just before the value
     * is written to the target. Empty means every value is copied verbatim.
     */
    private List<ColumnRule> columnRules = new ArrayList<>();

    /** User-edited DDL overrides, keyed by {@code TYPE:NAME}, for objects that cannot be auto-converted. */
    private Map<String, String> ddlOverrides = new HashMap<>();

    /** Temporarily disable target foreign keys during data load. */
    private boolean disableTargetConstraints = true;

    /** Truncate the target table before the initial full load. */
    private boolean truncateBeforeInitialLoad = false;

    /**
     * Non-empty-target staging merge for the initial full load (PostgreSQL / MySQL target).
     * Null inherits the deployment default {@code sync.bulk-merge-baseline}; a project-level
     * value lets one task opt in (or out) without changing every other task.
     */
    private Boolean bulkMergeBaseline;

    /**
     * Change-capture strategy (v1.5.0). Null in configs written by older versions —
     * always read through {@link #getCaptureStrategyOrDefault()}, never the raw getter.
     */
    private CaptureStrategy captureStrategy;

    // --- Kafka source (rendered only when the project's source kind is KAFKA) ---------------
    /** Literal topic name to consume; null/blank means the project is not configured yet. */
    private String kafkaSourceTopic;

    /** Consumer group; null/blank falls back to {@code jync-project-<id>}. */
    private String kafkaSourceConsumerGroup;

    /** EARLIEST or LATEST, applied only when the group has no committed offset. */
    private String kafkaSourceOffsetReset;

    /** Optional RocketMQ tag expression (blank = all tags). */
    private String kafkaSourceTags;

    /**
     * Idle poll interval in milliseconds for the polling log-CDC engines
     * (Oracle LogMiner / PostgreSQL logical slot / SQL Server CDC). Null falls back to
     * the engine default (LogMiner 1000 / PG 500 / SQL Server 1000). The push-based
     * MySQL binlog engine never polls and ignores this value. The consumer clamps it to
     * the 50ms safety floor.
     */
    private Long cdcIdlePollMs;

    /**
     * PG-family logical decoding output plugin for this project: {@code test_decoding},
     * {@code pgoutput} (native PostgreSQL), {@code syslogical_output} (KingbaseES), or null
     * to use the source-appropriate default: the global {@code sync.cdc.pg.plugin} on
     * native PostgreSQL, and automatic syslogical_output/test_decoding selection on
     * KingbaseES (an existing slot keeps its plugin). The slot's plugin is fixed at
     * creation, so changing this value requires a baseline rebuild.
     */
    private String pgPlugin;

    /**
     * PostgreSQL logical CDC transport for this project: {@code true} streams through
     * {@code START_REPLICATION}, {@code false} polls {@code pg_logical_slot_peek_changes},
     * or null to use {@code sync.cdc.pg.streaming}. Streaming requires the pgoutput plugin
     * and a native PostgreSQL source.
     */
    private Boolean pgStreaming;

    /**
     * PostgreSQL logical CDC batch commit for this project: {@code true} folds source
     * transactions of one batch into one target commit, {@code false} commits per source
     * transaction, or null to use {@code sync.cdc.pg.group-commit}.
     */
    private Boolean pgGroupCommit;

    /**
     * DM only: when the miner sees unarchived changes, switch the source archive log itself
     * (ALTER SYSTEM SWITCH LOGFILE, throttled) so CDC latency drops to one poll interval.
     * DM's LogMiner can only read archived files; without this the latency is the source's
     * own archive-switch cadence. Requires ALTER SYSTEM for the mining account.
     */
    private boolean dmSwitchArchiveOnDemand;

    /**
     * Cache-projection contract, present only while the project's target kind is Redis.
     * Legacy and database configs leave it null; the Redis save path fills the defaults.
     */
    private RedisProjectionConfig redisProjection;

    /** EARLIEST unless explicitly LATEST; only consulted when the group has no offset. */
    @JsonIgnore
    public String getKafkaSourceOffsetResetOrDefault() {
        return kafkaSourceOffsetReset != null
                && "LATEST".equalsIgnoreCase(kafkaSourceOffsetReset.trim())
                ? "LATEST" : "EARLIEST";
    }

    /** Null-safe accessor: legacy configs (field absent) behave exactly like v1.4.0. */
    @JsonIgnore // derived value: keep it out of the persisted JSON, which stores captureStrategy only
    public CaptureStrategy getCaptureStrategyOrDefault() {
        return captureStrategy == null ? CaptureStrategy.POLLING : captureStrategy;
    }

    public boolean includesTable(String tableName) {
        return includes(tables, tableName, tablesLookup);
    }

    public boolean includesView(String viewName) {
        return includes(views, viewName, viewsLookup);
    }

    public boolean includesProcedure(String procName) {
        return includes(procedures, procName, proceduresLookup);
    }

    /** Empty set: all for a legacy config, none once an explicit selection was saved. */
    private boolean includes(Set<String> selection, String name, SelectionIndex index) {
        if (selection.isEmpty()) {
            return !objectSelectionExplicit;
        }
        return index.contains(selection, name);
    }

    /**
     * Case-insensitive membership index of one selection set, built on its first lookup and
     * reused afterwards. {@code includes*} sits on CDC's per-event path (every binlog
     * TABLE_MAP event) and on every metadata discovery pass, where scanning the selection
     * with {@code equalsIgnoreCase} made a pass O(selection²).
     *
     * <p>The selection is a configuration snapshot: it is replaced through its setter or
     * grown before the first lookup. Identity plus size catches both re-assignment (even to
     * a same-sized set) and in-place additions; a same-sized in-place substitution is not
     * detected, which no production path performs.
     */
    private static final class SelectionIndex {

        /** Guard fields and the built set travel together, so a reader sees one state. */
        private record Snapshot(Set<String> source, int sourceSize, Set<String> lower) {
        }

        private volatile Snapshot snapshot;

        boolean contains(Set<String> selection, String name) {
            if (name == null) {
                return false;
            }
            Snapshot current = snapshot;
            if (current == null || current.source() != selection
                    || current.sourceSize() != selection.size()) {
                Set<String> built = new HashSet<>(Math.max(4, selection.size() * 2));
                for (String value : selection) {
                    if (value != null) {
                        built.add(value.toLowerCase(Locale.ROOT));
                    }
                }
                // One volatile write publishes the whole index. Racing builders may both
                // build, but every reader answers from the consistent snapshot it holds.
                current = new Snapshot(selection, selection.size(), built);
                snapshot = current;
            }
            return current.lower().contains(lowerAsciiOrFold(name));
        }

        /**
         * Lower-case for the case-insensitive index without allocating for the common
         * already-lower-case identifier (MySQL/PostgreSQL unquoted table names).
         */
        private static String lowerAsciiOrFold(String name) {
            for (int i = 0; i < name.length(); i++) {
                char c = name.charAt(i);
                if (c >= 128 || (c >= 'A' && c <= 'Z')) {
                    return name.toLowerCase(Locale.ROOT);
                }
            }
            return name;
        }
    }

    /**
     * True when the saved selection explicitly names no object at all, so a sync cycle could
     * only ever be a no-op. A legacy empty selection does not qualify: it still means "all",
     * which is always something to sync.
     */
    public boolean hasNoSyncObjects() {
        return objectSelectionExplicit
                && tables.isEmpty() && views.isEmpty() && procedures.isEmpty();
    }

    /**
     * True when a polling cycle has no enabled category left to write: table structure and
     * data are both off (or no table is selected), and views/routines are off (or none is
     * selected). Index work only rides on table structure, so {@link #syncIndexes} alone
     * cannot produce a statement.
     *
     * <p>Only meaningful for the polling strategies ({@link CaptureStrategy#POLLING},
     * {@link CaptureStrategy#FULL_COMPARE}). A CDC consumer replays row events filtered by
     * the selected tables alone and ignores these switches after the initial baseline, so
     * callers must not use this to block a CDC start.
     */
    public boolean hasNoPollingWork() {
        boolean tableWork = (syncStructure || syncData) && mayContainObjects(tables);
        boolean viewWork = syncViews && mayContainObjects(views);
        boolean procedureWork = syncProcedures && mayContainObjects(procedures);
        return !tableWork && !viewWork && !procedureWork;
    }

    /** Legacy empty means "all discovered", so work may exist; explicit empty means none. */
    private boolean mayContainObjects(Set<String> selection) {
        return !objectSelectionExplicit || !selection.isEmpty();
    }

    /** Explicit mapping value as configured by the operator, before case conversion. */
    public String explicitTargetTableName(String sourceTable) {
        for (Map.Entry<String, String> e : tableNameMapping.entrySet()) {
            if (e.getKey().equalsIgnoreCase(sourceTable)
                    && e.getValue() != null && !e.getValue().isBlank()) {
                return e.getValue();
            }
        }
        return sourceTable;
    }

    /**
     * The target table name after the project's mapping and identifier-case policy, before
     * any runtime adoption of an existing physical case variant.
     */
    public String configuredTargetTableName(String sourceTable) {
        return targetIdentifierName(explicitTargetTableName(sourceTable));
    }

    public String targetTableName(String sourceTable) {
        String configured = configuredTargetTableName(sourceTable);
        if (configured == null) {
            return null;
        }
        String physical = targetTablePhysicalNames.get(configured.toUpperCase(Locale.ROOT));
        return physical != null ? physical : configured;
    }

    /** Adopts an existing physical target spelling that differs only by case from configured. */
    public void rememberPhysicalTargetTableName(String configuredTarget, String physicalName) {
        if (configuredTarget == null || physicalName == null || physicalName.isBlank()) {
            return;
        }
        targetTablePhysicalNames.put(configuredTarget.toUpperCase(Locale.ROOT), physicalName);
    }

    /** Runtime-only physical target spelling, or null when none was adopted. */
    public String adoptedPhysicalTargetTableName(String sourceTable) {
        String configured = configuredTargetTableName(sourceTable);
        return configured == null ? null
                : targetTablePhysicalNames.get(configured.toUpperCase(Locale.ROOT));
    }

    /** Drops a previously adopted physical spelling so the configured name is used again. */
    public void forgetPhysicalTargetTableName(String configuredTarget) {
        if (configuredTarget != null) {
            targetTablePhysicalNames.remove(configuredTarget.toUpperCase(Locale.ROOT));
        }
    }

    /**
     * Finds source tables that would be synced into the same target table.
     *
     * <p>Two mappings such as {@code A -> X} and {@code B -> X} make both sources write the
     * same target: rows interleave, cursors advance against the wrong table, and truncation
     * wipes one source's data — a configuration that must be refused rather than run.
     *
     * @param knownSourceTables the source tables actually present (or selected). When null or
     *                         empty, only the explicitly mapped source names are checked,
     *                         which still catches two mappings to one target.
     * @return human-readable conflict descriptions; an empty list means no collision
     */
    public List<String> tableMappingConflicts(Collection<String> knownSourceTables) {
        // Effective target per distinct source name, preserving the first spelling seen.
        LinkedHashMap<String, String> targetBySource = new LinkedHashMap<>();
        if (knownSourceTables != null && !knownSourceTables.isEmpty()) {
            for (String source : knownSourceTables) {
                if (source != null && !source.isBlank()) {
                    targetBySource.putIfAbsent(source.trim(), targetTableName(source.trim()));
                }
            }
        } else {
            for (String source : tableNameMapping.keySet()) {
                if (source != null && !source.isBlank()) {
                    targetBySource.putIfAbsent(source.trim(), targetTableName(source.trim()));
                }
            }
        }

        // Target name (upper-case) -> every source spelling that resolves to it. Identifiers
        // are compared case-insensitistically, matching targetTableName: this is deliberately
        // conservative, since a target that folds name case (MySQL on Windows, H2) would
        // collide even where a case-sensitive database would not.
        LinkedHashMap<String, List<String>> sourcesByTarget = new LinkedHashMap<>();
        for (Map.Entry<String, String> e : targetBySource.entrySet()) {
            sourcesByTarget
                    .computeIfAbsent(e.getValue().toUpperCase(Locale.ROOT), k -> new ArrayList<>())
                    .add(e.getKey());
        }

        List<String> conflicts = new ArrayList<>();
        for (Map.Entry<String, List<String>> e : sourcesByTarget.entrySet()) {
            if (e.getValue().size() > 1) {
                String target = targetTableName(e.getValue().get(0));
                conflicts.add("Source tables " + quoteJoined(e.getValue())
                        + " all sync to the same target table \"" + target + "\"");
            }
        }
        return conflicts;
    }

    private static String quoteJoined(List<String> names) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < names.size(); i++) {
            if (i > 0) {
                sb.append(i == names.size() - 1 ? " and " : ", ");
            }
            sb.append('"').append(names.get(i)).append('"');
        }
        return sb.toString();
    }

    /** Null-safe: an explicit JSON null is treated as no project-level preference. */
    public List<String> getCursorColumnPriority() {
        return cursorColumnPriority == null ? List.of() : cursorColumnPriority;
    }

    public String cursorColumnFor(String table) {
        for (Map.Entry<String, String> e : cursorColumns.entrySet()) {
            if (e.getKey().equalsIgnoreCase(table)) {
                return e.getValue();
            }
        }
        return null;
    }

    public String ddlOverride(String type, String name) {
        return ddlOverrides.get(type + ":" + name);
    }
}
