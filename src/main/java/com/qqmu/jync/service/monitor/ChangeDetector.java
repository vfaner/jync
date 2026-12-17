package com.qqmu.jync.service.monitor;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;

import org.springframework.stereotype.Service;

import com.qqmu.jync.dto.ChangeEvent;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.DatabaseMeta;
import com.qqmu.jync.dto.meta.IndexMeta;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.service.metadata.MetadataSnapshotService;

import lombok.extern.slf4j.Slf4j;

/**
 * Diffs live source metadata against the stored snapshot and emits the DDL work to do.
 *
 * <p>The diff is deliberately conservative: DROP events are only produced when the project
 * opts in, because an object missing from a metadata read can also mean a permissions change
 * or a transient error, and dropping a target table is not recoverable.
 */
@Service
@Slf4j
public class ChangeDetector {

    private final MetadataSnapshotService snapshotService;

    /**
     * One suppression warning per project and object kind per process: a revoked grant that
     * keeps a drop from propagating is a lasting condition, and polling projects would repeat
     * the line every cycle.
     */
    private final Set<String> warnedUnverifiableDrops = ConcurrentHashMap.newKeySet();

    public ChangeDetector(MetadataSnapshotService snapshotService) {
        this.snapshotService = snapshotService;
    }

    /**
     * Compares the source's current shape with the last snapshot, assuming the source's
     * listing is complete. Product readers that know their account's privileges should use
     * {@link #detect(Long, DatabaseMeta, SyncConfig, BooleanSupplier)} instead.
     *
     * @return events ordered so dependencies are created before the objects that use them
     */
    public List<ChangeEvent> detect(Long projectId, DatabaseMeta current, SyncConfig config) {
        return detect(projectId, current, config, () -> true);
    }

    /**
     * Compares the source's current shape with the last snapshot.
     *
     * <p>With drops allowed, an object the snapshot remembers but this read no longer returns
     * is only treated as dropped when {@code sourceListingComplete} says the account can see
     * the whole schema. On MySQL and Oracle the listing is filtered by the account's grants,
     * so a revoked grant is indistinguishable from a drop; propagating it would delete a real
     * target object, which cannot be undone. The probe is asked at most once per detection
     * and only when a drop candidate exists, so a healthy cycle issues no query for it.
     *
     * @param sourceListingComplete whether the source's listing covers every object in the
     *                              schema (see {@code MetadataReader#schemaListingIsComplete})
     * @return events ordered so dependencies are created before the objects that use them
     */
    public List<ChangeEvent> detect(Long projectId, DatabaseMeta current, SyncConfig config,
                                    BooleanSupplier sourceListingComplete) {
        BooleanSupplier listingComplete = memoized(sourceListingComplete);
        List<ChangeEvent> events = new ArrayList<>();

        if (config.isSyncStructure()) {
            detectTableChanges(projectId, current, config, listingComplete, events);
        }
        if (config.isSyncViews()) {
            detectViewChanges(projectId, current, config, listingComplete, events);
        }
        if (config.isSyncProcedures()) {
            detectProcedureChanges(projectId, current, config, listingComplete, events);
        }

        events.sort((a, b) -> Integer.compare(a.getPriority(), b.getPriority()));
        if (!events.isEmpty()) {
            log.info("Detected {} structural change(s) for project {}", events.size(), projectId);
        }
        return events;
    }

    private void detectTableChanges(Long projectId, DatabaseMeta current, SyncConfig config,
                                    BooleanSupplier listingComplete, List<ChangeEvent> events) {
        Map<String, TableMeta> snapshots =
                snapshotService.loadAll(projectId, ObjectType.TABLE, TableMeta.class);
        Set<String> seen = new LinkedHashSet<>();

        for (TableMeta table : current.getTables()) {
            if (!config.includesTable(table.getName())) {
                continue;
            }
            String key = table.getName().toUpperCase();
            // The reader's listing cross-check already decided this one: the schema's table
            // names came back non-empty and this table was not among them. Zero columns here
            // mean a real drop, not a read failure, so it must NOT be marked seen — the DROP
            // pass below owns it (and applies it only when allowDrop is on).
            if (current.getAbsentTables().contains(key)) {
                continue;
            }
            seen.add(key);
            // A table the reader filled in with no columns was not really read: JDBC returns
            // empty result sets and throws nothing for a table that no longer exists (still
            // named in the saved selection) or whose column dictionary the account cannot see.
            // Diffing that empty shape against the snapshot reports every stored column and
            // index as removed, and with allowDrop on the target loses its shape one DDL
            // statement at a time. Treat it like the unreadable-table contract above: marked
            // seen (it was requested, so drop detection must not fire), snapshot untouched,
            // and the diff resumes by itself once columns are readable again.
            if (table.getColumns() == null || table.getColumns().isEmpty()) {
                log.debug("Skipping table {}: no columns were reported (the table no longer"
                        + " exists at the source or is not readable)", table.getName());
                continue;
            }
            TableMeta previous = snapshots.get(key);

            if (previous == null) {
                events.add(ChangeEvent.of(ObjectType.TABLE, ChangeType.CREATE, table.getName(),
                        "New table with " + table.getColumns().size() + " column(s)", table));
                // The table's indexes come with the CREATE, so no separate index events.
                continue;
            }

            diffColumns(table, previous, events);
            // A comment edit changes no type, so the column diff above cannot see it. Table
            // comments are not part of any signature at all: without this event a comment
            // changed at the source never reaches the target.
            if (commentChanged(table.getRemarks(), previous.getRemarks())) {
                events.add(ChangeEvent.of(ObjectType.TABLE, ChangeType.ALTER, table.getName(),
                        "Table comment changed", table));
            }
            if (config.isSyncIndexes()) {
                diffIndexes(table, previous, config, events);
            }
        }

        // Tables that vanished from the source. A table the reader listed but failed to load
        // this pass is in current.getUnreadableTables(), not in seen: it exists, it just could
        // not be read, so it must never be dropped (a permissions change or a transient error
        // is unrecoverable once the target table and snapshot are gone).
        if (config.isAllowDrop()) {
            // An EMPTY enumeration is ambiguous: it matches both "every table was dropped"
            // and "the schema was renamed / grants were revoked / the dictionary hiccuped".
            // With snapshots on record the latter is the catastrophic reading, so suppress
            // every DROP this pass rather than erase the whole target. An explicitly empty
            // selection is not ambiguous at all — nothing was read because nothing is wanted,
            // so the warning below must not fire for it.
            if (!(config.isObjectSelectionExplicit() && config.getTables().isEmpty())
                    && current.getTables().isEmpty() && current.getUnreadableTables().isEmpty()
                    && !snapshots.isEmpty()) {
                log.warn("Project {}: source table enumeration came back empty while {} table(s)"
                        + " are snapshotted — suppressing drops this cycle (check the configured"
                        + " schema and account grants).", projectId, snapshots.size());
            } else {
                List<TableMeta> gone = new ArrayList<>();
                for (Map.Entry<String, TableMeta> e : snapshots.entrySet()) {
                    if (!seen.contains(e.getKey())
                            && !current.getUnreadableTables().contains(e.getKey())
                            && config.includesTable(e.getValue().getName())) {
                        gone.add(e.getValue());
                    }
                }
                if (!gone.isEmpty()
                        && sourceListingProvesDrop(projectId, ObjectType.TABLE, listingComplete)) {
                    for (TableMeta table : gone) {
                        events.add(ChangeEvent.of(ObjectType.TABLE, ChangeType.DROP,
                                table.getName(), "Table no longer exists in source", table));
                    }
                }
            }
        }
    }

    /**
     * Whether a listing entry that disappeared may be read as a source-side drop.
     *
     * <p>Only a complete listing makes absence conclusive; otherwise a revoked grant is the
     * other, indistinguishable explanation and the target object is kept. Warned once per
     * project and object kind so a lasting revocation does not repeat the line every cycle.
     */
    private boolean sourceListingProvesDrop(Long projectId, ObjectType type,
                                            BooleanSupplier listingComplete) {
        if (listingComplete.getAsBoolean()) {
            return true;
        }
        if (warnedUnverifiableDrops.add(projectId + ":" + type)) {
            log.warn("Project {}: some source {} objects are missing from the listing, but this"
                    + " account cannot see every object in the schema, so a revoked grant looks"
                    + " exactly like a drop. Their target copies are kept. Grant schema-wide"
                    + " SELECT (or sync as the schema owner) to let source-side drops propagate.",
                    projectId, type.name().toLowerCase(Locale.ROOT));
        }
        return false;
    }

    /** Single-threaded per detection: the probe runs on the first ask and is reused after. */
    private static BooleanSupplier memoized(BooleanSupplier probe) {
        boolean[] asked = new boolean[1];
        boolean[] answer = new boolean[1];
        return () -> {
            if (!asked[0]) {
                answer[0] = probe.getAsBoolean();
                asked[0] = true;
            }
            return answer[0];
        };
    }

    /**
     * MySQL's {@code COLUMN_TYPE} carries ENUM/SET labels and spatial subtypes that the JDBC
     * signature does not. It is ignored when the stored snapshot predates the field (null),
     * so upgrading does not reissue every ENUM column; once a snapshot has it, a label
     * change is a real structural change.
     */
    private static boolean typeDeclarationChanged(ColumnMeta current, ColumnMeta previous) {
        String before = previous.getTypeDeclaration();
        if (before == null || before.isBlank()) {
            return false;
        }
        String now = current.getTypeDeclaration();
        return now != null && !now.equals(before);
    }

    /**
     * Column-level charset/collation changes are structural on MySQL: a column's collation
     * decides unique-index equality. Snapshots written before this field was read have no
     * old collation; on that first upgrade diff, flag only columns overriding their table
     * default, because those are exactly the ones the old DDL could not copy.
     */
    private static boolean columnCollationChanged(TableMeta table, ColumnMeta current,
                                                  ColumnMeta previous) {
        String now = current.getCollation();
        if (now == null || now.isBlank()) {
            return false;
        }
        String before = previous.getCollation();
        if (before == null || before.isBlank()) {
            String tableDefault = table.getCollation();
            return tableDefault != null && !tableDefault.isBlank()
                    && !now.equalsIgnoreCase(tableDefault);
        }
        return !now.equalsIgnoreCase(before);
    }

    private void diffColumns(TableMeta current, TableMeta previous, List<ChangeEvent> events) {
        Map<String, ColumnMeta> currentCols = current.columnsByUpperName();
        Map<String, ColumnMeta> previousCols = previous.columnsByUpperName();

        for (Map.Entry<String, ColumnMeta> e : currentCols.entrySet()) {
            ColumnMeta col = e.getValue();
            ColumnMeta old = previousCols.get(e.getKey());
            if (old == null) {
                ChangeEvent event = ChangeEvent.of(ObjectType.COLUMN, ChangeType.CREATE,
                        current.getName(), "New column " + col.getName() + " " + col.getTypeName(), col);
                event.setDetailName(col.getName());
                event.setSourceTable(current);
                events.add(event);
            } else {
                boolean collationChanged = columnCollationChanged(current, col, old);
                if (!col.signature().equals(old.signature())
                        || typeDeclarationChanged(col, old)
                        || collationChanged) {
                    String before = old.toString()
                            + (collationChanged ? " COLLATE "
                                    + (old.getCollation() == null ? "(none)" : old.getCollation()) : "");
                    String after = col.toString()
                            + (collationChanged ? " COLLATE "
                                    + (col.getCollation() == null ? "(none)" : col.getCollation()) : "");
                    ChangeEvent event = ChangeEvent.of(ObjectType.COLUMN, ChangeType.ALTER,
                            current.getName(),
                            "Column " + col.getName() + " changed: " + before + " -> " + after, col);
                    event.setDetailName(col.getName());
                    event.setSourceTable(current);
                    events.add(event);
                } else if (commentChanged(col.getRemarks(), old.getRemarks())) {
                    ChangeEvent event = ChangeEvent.of(ObjectType.COLUMN, ChangeType.ALTER,
                            current.getName(), "Column " + col.getName() + " comment changed", col);
                    event.setDetailName(col.getName());
                    event.setSourceTable(current);
                    events.add(event);
                }
            }
        }

        // Dropped columns are reported but only applied when the project allows drops; the
        // engine re-checks that flag, so emitting the event here is safe.
        for (Map.Entry<String, ColumnMeta> e : previousCols.entrySet()) {
            if (!currentCols.containsKey(e.getKey())) {
                ChangeEvent event = ChangeEvent.of(ObjectType.COLUMN, ChangeType.DROP,
                        current.getName(), "Column " + e.getValue().getName() + " removed from source",
                        e.getValue());
                event.setDetailName(e.getValue().getName());
                events.add(event);
            }
        }
    }

    private void diffIndexes(TableMeta current, TableMeta previous, SyncConfig config,
                             List<ChangeEvent> events) {
        Map<String, IndexMeta> currentIdx = byUpperName(current.secondaryIndexes());
        Map<String, IndexMeta> previousIdx = byUpperName(previous.secondaryIndexes());

        for (Map.Entry<String, IndexMeta> e : currentIdx.entrySet()) {
            IndexMeta index = e.getValue();
            IndexMeta old = previousIdx.get(e.getKey());
            if (old == null) {
                ChangeEvent event = ChangeEvent.of(ObjectType.INDEX, ChangeType.CREATE,
                        current.getName(), "New index " + index, index);
                event.setDetailName(index.getName());
                event.setSourceTable(current);
                events.add(event);
            } else if (!index.signature().equals(old.signature())) {
                // An index cannot be altered in place; the engine drops and recreates it.
                ChangeEvent event = ChangeEvent.of(ObjectType.INDEX, ChangeType.ALTER,
                        current.getName(), "Index " + index.getName() + " redefined", index);
                event.setDetailName(index.getName());
                event.setSourceTable(current);
                events.add(event);
            }
        }

        if (config.isAllowDrop()) {
            for (Map.Entry<String, IndexMeta> e : previousIdx.entrySet()) {
                if (!currentIdx.containsKey(e.getKey())) {
                    ChangeEvent event = ChangeEvent.of(ObjectType.INDEX, ChangeType.DROP,
                            current.getName(), "Index " + e.getValue().getName() + " removed",
                            e.getValue());
                    event.setDetailName(e.getValue().getName());
                    events.add(event);
                }
            }
        }
    }

    /**
     * Compares comments null-safely and treats "absent" and "blank" as the same thing: a
     * driver that reports {@code ""} for a comment-less column must not cause an ALTER on
     * every cycle against a snapshot that recorded {@code null}.
     */
    private static boolean commentChanged(String current, String previous) {
        return !normalizeComment(current).equals(normalizeComment(previous));
    }

    private static String normalizeComment(String comment) {
        return comment == null ? "" : comment.trim();
    }

    private Map<String, IndexMeta> byUpperName(List<IndexMeta> indexes) {
        Map<String, IndexMeta> map = new java.util.LinkedHashMap<>();
        for (IndexMeta i : indexes) {
            if (i.getName() != null) {
                map.put(i.getName().toUpperCase(), i);
            }
        }
        return map;
    }

    private void detectViewChanges(Long projectId, DatabaseMeta current, SyncConfig config,
                                   BooleanSupplier listingComplete, List<ChangeEvent> events) {
        Map<String, ViewMeta> snapshots =
                snapshotService.loadAll(projectId, ObjectType.VIEW, ViewMeta.class);
        Set<String> seen = new LinkedHashSet<>();

        for (ViewMeta view : current.getViews()) {
            if (!config.includesView(view.getName())) {
                continue;
            }
            String key = view.getName().toUpperCase();
            // Marked as seen BEFORE the definition check: the view demonstrably still exists,
            // so an unreadable body (a permissions hiccup, a transient dictionary error) must
            // not let the drop detection below conclude it vanished and destroy the target
            // view. Its stored snapshot stays untouched, so the signature diff fires again
            // once the body is readable.
            seen.add(key);
            // A view whose body could not be read cannot be recreated; skip it rather than
            // emit a CREATE that would fail with a null definition.
            if (view.getDefinition() == null || view.getDefinition().isBlank()) {
                log.debug("Skipping view {}: definition unavailable from source", view.getName());
                continue;
            }
            ViewMeta previous = snapshots.get(key);
            if (previous == null) {
                events.add(ChangeEvent.of(ObjectType.VIEW, ChangeType.CREATE, view.getName(),
                        "New view", view));
            } else if (!view.signature().equals(previous.signature())) {
                events.add(ChangeEvent.of(ObjectType.VIEW, ChangeType.ALTER, view.getName(),
                        "View definition changed", view));
            }
        }

        if (config.isAllowDrop()) {
            // Same empty-enumeration guard as tables.
            if (!(config.isObjectSelectionExplicit() && config.getViews().isEmpty())
                    && current.getViews().isEmpty() && current.getUnreadableViews().isEmpty()
                    && !snapshots.isEmpty()) {
                log.warn("Project {}: source view enumeration came back empty while {} view(s)"
                        + " are snapshotted — suppressing drops this cycle.",
                        projectId, snapshots.size());
            } else {
                List<ViewMeta> gone = new ArrayList<>();
                for (Map.Entry<String, ViewMeta> e : snapshots.entrySet()) {
                    if (!seen.contains(e.getKey())
                            && !current.getUnreadableViews().contains(e.getKey())
                            && config.includesView(e.getValue().getName())) {
                        gone.add(e.getValue());
                    }
                }
                if (!gone.isEmpty()
                        && sourceListingProvesDrop(projectId, ObjectType.VIEW, listingComplete)) {
                    for (ViewMeta view : gone) {
                        events.add(ChangeEvent.of(ObjectType.VIEW, ChangeType.DROP,
                                view.getName(), "View no longer exists in source", view));
                    }
                }
            }
        }
    }

    private void detectProcedureChanges(Long projectId, DatabaseMeta current, SyncConfig config,
                                        BooleanSupplier listingComplete,
                                        List<ChangeEvent> events) {
        Map<String, ProcedureMeta> snapshots =
                snapshotService.loadAll(projectId, ObjectType.PROCEDURE, ProcedureMeta.class);
        Set<String> seen = new LinkedHashSet<>();

        for (ProcedureMeta proc : current.getProcedures()) {
            if (!config.includesProcedure(proc.getName())) {
                continue;
            }
            String key = proc.getName().toUpperCase();
            // Seen before the body check, for the same reason as views: an unreadable body
            // means "cannot recreate right now", never "was dropped at the source".
            seen.add(key);
            if (proc.getDefinition() == null || proc.getDefinition().isBlank()) {
                log.debug("Skipping routine {}: source body unavailable (the account may lack "
                        + "rights to read routine source)", proc.getName());
                continue;
            }
            ProcedureMeta previous = snapshots.get(key);
            if (previous == null) {
                events.add(ChangeEvent.of(ObjectType.PROCEDURE, ChangeType.CREATE, proc.getName(),
                        "New " + proc.getRoutineType().toLowerCase(), proc));
            } else if (!proc.signature().equals(previous.signature())) {
                events.add(ChangeEvent.of(ObjectType.PROCEDURE, ChangeType.ALTER, proc.getName(),
                        proc.getRoutineType() + " body changed", proc));
            }
        }

        if (config.isAllowDrop()) {
            // Same empty-enumeration guard as tables/views.
            if (!(config.isObjectSelectionExplicit() && config.getProcedures().isEmpty())
                    && current.getProcedures().isEmpty() && current.getUnreadableProcedures().isEmpty()
                    && !snapshots.isEmpty()) {
                log.warn("Project {}: source routine enumeration came back empty while {} routine(s)"
                        + " are snapshotted — suppressing drops this cycle.",
                        projectId, snapshots.size());
            } else {
                List<ProcedureMeta> gone = new ArrayList<>();
                for (Map.Entry<String, ProcedureMeta> e : snapshots.entrySet()) {
                    if (!seen.contains(e.getKey())
                            && !current.getUnreadableProcedures().contains(e.getKey())
                            && config.includesProcedure(e.getValue().getName())) {
                        gone.add(e.getValue());
                    }
                }
                if (!gone.isEmpty()
                        && sourceListingProvesDrop(projectId, ObjectType.PROCEDURE, listingComplete)) {
                    for (ProcedureMeta proc : gone) {
                        events.add(ChangeEvent.of(ObjectType.PROCEDURE, ChangeType.DROP,
                                proc.getName(), "Routine no longer exists in source", proc));
                    }
                }
            }
        }
    }
}
