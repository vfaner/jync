package com.qqmu.jync.service.sync;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.stereotype.Service;

import com.qqmu.jync.dto.ChangeEvent;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.IndexMeta;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.ProcedureMeta.ParamMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.service.converter.DdlHeader;
import com.qqmu.jync.service.converter.RoutineTypeMapper;
import com.qqmu.jync.service.converter.SqlBodyConverter;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.SqlDialect;
import com.qqmu.jync.service.converter.SqlSchemaRewriter;
import com.qqmu.jync.util.JdbcUtil;
import com.qqmu.jync.util.TargetTableVerifier;

import lombok.extern.slf4j.Slf4j;

/**
 * Applies structural changes to the target database.
 *
 * <p>Each change is applied independently: one failing object does not abort the rest, since
 * a single unconvertible stored procedure should not block table and data synchronization.
 * Failures are returned as messages for the caller to record in the change log.
 */
@Service
@Slf4j
public class StructureSyncService {

    private final SqlBodyConverter bodyConverter;

    private final RoutineTypeMapper routineTypeMapper;

    /**
     * Secondary indexes whose creation failed while a table was being created, keyed
     * {@code projectId|sourceTableName}.
     *
     * <p>Why this exists: the table snapshot is saved after a successful applyTable even when an
     * index failed (an index is performance, not correctness, so data sync must proceed), and
     * once saved no later source-vs-snapshot diff ever mentions that index — without this queue
     * a transient lock/timeout failure was silently permanent. The engine retries the queue once
     * per cycle through {@link #retryPendingIndexes}. In-memory by design: a restart loses the
     * queue, and the table then simply runs without that index until re-created or re-detected.
     */
    private final Map<String, List<PendingIndex>> pendingIndexes = new ConcurrentHashMap<>();

    /**
     * Existing target tables whose source comments have already been reconciled once in this
     * process. New tables get comments in the create path; this set covers tables created by an
     * older Jync version, without issuing COMMENT DDL on every polling cycle.
     */
    private final Set<String> commentsInitialized = ConcurrentHashMap.newKeySet();

    /**
     * A queued index plus the table it belongs to. The retry runs in a later cycle with no
     * structural event in hand, and MySQL needs the table's shape to know which of its
     * columns became LONGTEXT and therefore need a key length.
     */
    private record PendingIndex(IndexMeta index, TableMeta sourceTable) {
    }

    /** Test convenience: routine types are mapped with a default {@link RoutineTypeMapper}. */
    StructureSyncService(SqlBodyConverter bodyConverter) {
        this(bodyConverter, new RoutineTypeMapper());
    }

    @org.springframework.beans.factory.annotation.Autowired
    public StructureSyncService(SqlBodyConverter bodyConverter,
                                RoutineTypeMapper routineTypeMapper) {
        this.bodyConverter = bodyConverter;
        this.routineTypeMapper = routineTypeMapper;
    }

    /**
     * Retries index creations that failed in earlier cycles; returns human-readable details of
     * the ones that recovered, so the engine can file change-log entries.
     */
    public List<String> retryPendingIndexes(Connection targetConn, SyncContext ctx) {
        if (pendingIndexes.isEmpty()) {
            return List.of();
        }
        long projectId = ctx.projectId();
        List<String> recovered = new ArrayList<>();
        DdlExecutor executor = new DdlExecutor(targetConn);
        Iterator<Map.Entry<String, List<PendingIndex>>> entries =
                pendingIndexes.entrySet().iterator();
        while (entries.hasNext()) {
            Map.Entry<String, List<PendingIndex>> entry = entries.next();
            String sourceTable = tableOfKey(entry.getKey());
            if (projectOfKey(entry.getKey()) != projectId) {
                continue;
            }
            // Snapshot + remove: queueFailedIndex can run on another project's cycle thread
            // while this loop walks the list, and ArrayList iteration is not safe under that.
            List<PendingIndex> snapshot;
            synchronized (entry.getValue()) {
                snapshot = new ArrayList<>(entry.getValue());
            }
            for (PendingIndex failed : snapshot) {
                String skipReason = indexSkipReason(failed.index(), ctx.getTargetDialect(),
                        ctx.effectiveSourceType());
                if (skipReason != null) {
                    log.warn("Dropping queued index {} on {}: {}", failed.index().getName(),
                            sourceTable, skipReason);
                    synchronized (entry.getValue()) {
                        entry.getValue().remove(failed);
                    }
                    continue;
                }
                String indexSql = ctx.getTargetDialect().getCreateIndexSql(failed.index(),
                        ctx.getTargetSchema(), ctx.getConfig().targetTableName(sourceTable),
                        failed.sourceTable(), ctx.effectiveSourceType());
                if (indexSql == null) {
                    // Retrying cannot help: the dialect refuses this index by design.
                    synchronized (entry.getValue()) {
                        entry.getValue().remove(failed);
                    }
                    continue;
                }
                try {
                    // The index may have been created by hand (or by another cycle) while it
                    // sat in the queue. "Already exists" is not a recovery to report; only a
                    // real CREATE belongs in the change log.
                    if (executor.executeIdempotentCreate(indexSql)) {
                        recovered.add("Created previously-failed index "
                                + failed.index().getName() + " on " + sourceTable);
                    }
                    synchronized (entry.getValue()) {
                        entry.getValue().remove(failed);
                    }
                } catch (SQLException e) {
                    log.warn("Retry of index {} on {} still failing: {}",
                            failed.index().getName(), sourceTable, e.getMessage());
                }
            }
            boolean empty;
            synchronized (entry.getValue()) {
                empty = entry.getValue().isEmpty();
            }
            if (empty) {
                // Outside the list lock: the map iterator takes bin locks internally, and
                // queueFailedIndex already nests list-inside-bin.
                entries.remove();
            }
        }
        return recovered;
    }

    /**
     * Builds the non-unique secondary indexes that were held back when a newly created table
     * took its initial full load. Called after the load has committed (before the cursor is
     * advanced, so a crash in this window repeats the load instead of losing the indexes), and
     * also when the table's data sync is skipped — no load is coming, so the indexes are owed
     * now rather than deferred forever.
     *
     * <p>Idempotent: a resumed load, a table whose indexes were created up front, or a second
     * call after a partial success simply reports what it actually created. A failing index is
     * queued like any other index failure — data is already safely in the target.
     *
     * @return number of indexes actually created by this call
     */
    public int createDeferredIndexes(Connection targetConn, SyncContext ctx, TableMeta sourceTable) {
        if ((!ctx.isDeferSecondaryIndexes() && !ctx.isDeferUniqueIndexesBaseline())
                || !ctx.getConfig().isSyncIndexes()) {
            return 0;
        }
        String targetTable = ctx.getConfig().targetTableName(sourceTable.getName());
        DdlExecutor executor = new DdlExecutor(targetConn);
        int created = 0;
        for (IndexMeta index : sourceTable.secondaryIndexes()) {
            if (index.getColumns().isEmpty()
                    || (!index.isUnique() && !ctx.isDeferSecondaryIndexes())
                    || (index.isUnique() && !ctx.isDeferUniqueIndexesBaseline())) {
                continue;
            }
            String skipReason = indexSkipReason(index, ctx.getTargetDialect(),
                    ctx.effectiveSourceType());
            if (skipReason != null) {
                log.warn("Skipping deferred index {} on {}: {}", index.getName(), targetTable,
                        skipReason);
                continue;
            }
            String indexSql = ctx.getTargetDialect().getCreateIndexSql(index,
                    ctx.getTargetSchema(), targetTable, sourceTable, ctx.effectiveSourceType());
            if (indexSql == null) {
                continue;
            }
            try {
                if (executor.executeIdempotentCreate(indexSql)) {
                    created++;
                }
            } catch (SQLException e) {
                log.warn("Could not create deferred index {} on {}: {}",
                        index.getName(), targetTable, e.getMessage());
                queueFailedIndex(ctx.projectId(), sourceTable, index);
            }
        }
        if (created > 0) {
            log.info("Created {} deferred secondary index(es) on {} after the initial load",
                    created, targetTable);
        }
        return created;
    }

    /** Records an index that could not be created with its table, de-duplicated by index name. */
    private void queueFailedIndex(long projectId, TableMeta sourceTable, IndexMeta index) {
        String key = pendingKey(projectId, sourceTable.getName());
        pendingIndexes.compute(key, (k, existing) -> {
            List<PendingIndex> list = existing == null ? new ArrayList<>() : existing;
            synchronized (list) {
                for (PendingIndex queued : list) {
                    if (queued.index().getName().equalsIgnoreCase(index.getName())) {
                        return list;
                    }
                }
                list.add(new PendingIndex(index, sourceTable));
            }
            return list;
        });
    }

    /**
     * Whether this table still has an index creation queued for retry.
     *
     * <p>The queue is in memory, so the table snapshot must not be certified as converged while
     * it is non-empty: after a restart the queue is gone, and a saved snapshot would tell the
     * detector the index landed — leaving the target permanently without it.
     */
    public boolean hasPendingIndexes(long projectId, String sourceTable) {
        List<PendingIndex> queued = pendingIndexes.get(pendingKey(projectId, sourceTable));
        return queued != null && !queued.isEmpty();
    }

    /**
     * Why an index cannot be recreated faithfully, or null when it can.
     *
     * <p>A partial unique index copied as a full one is <em>stricter</em> than the source and
     * rejects rows the source allows; an expression index has no column list to rebuild.
     * Skipping with a warning is safer than silently narrowing the source's data domain.
     */
    private static String indexSkipReason(IndexMeta index, SqlDialect dialect,
                                          com.qqmu.jync.model.DatabaseType sourceType) {
        if (index.isDefinitionUnavailable()) {
            return "its filtered-index definition is not visible to the sync account";
        }
        if (index.isExpression()) {
            return "it is an expression index and cannot be recreated from column metadata";
        }
        if (index.getPredicate() != null && !index.getPredicate().isBlank()
                && (dialect == null || !dialect.supportsPartialIndexes(sourceType))) {
            return "it is a partial index and the target dialect cannot express its WHERE clause";
        }
        String method = index.getAccessMethod();
        if (method != null && !method.isBlank() && !"btree".equalsIgnoreCase(method.trim())
                && (dialect == null || !dialect.supportsIndexAccessMethod(method.trim()))) {
            return "it uses the " + method + " access method, which the target dialect cannot"
                    + " recreate";
        }
        if (index.isNullsNotDistinct()
                && (dialect == null || !dialect.supportsNullsNotDistinctIndexes())) {
            return "it is a NULLS NOT DISTINCT unique index, which the target dialect cannot"
                    + " express";
        }
        return null;
    }

    /** Drops the retry queue for a project (project deleted or reset). */
    public void evictProject(long projectId) {
        String prefix = projectId + "|";
        pendingIndexes.keySet().removeIf(key -> key.startsWith(prefix));
        commentsInitialized.removeIf(key -> key.startsWith(prefix));
    }

    private static String pendingKey(long projectId, String sourceTable) {
        return projectId + "|" + sourceTable;
    }

    private static long projectOfKey(String key) {
        return Long.parseLong(key.substring(0, key.indexOf('|')));
    }

    private static String tableOfKey(String key) {
        return key.substring(key.indexOf('|') + 1);
    }

    /** Result of applying one structural change. */
    public static class ApplyOutcome {
        public final boolean applied;
        public final String detail;
        public final String error;
        /** Operator-facing notes (e.g. an index skipped because the target cannot express it). */
        public final java.util.List<String> notices;
        /**
         * True when the target can never apply this event as defined (for example an index
         * whose expression/partial definition it cannot express). The snapshot may then be
         * saved: retrying the same event every cycle cannot change the outcome.
         */
        public final boolean settled;

        private ApplyOutcome(boolean applied, String detail, String error, boolean settled,
                             java.util.List<String> notices) {
            this.applied = applied;
            this.detail = detail;
            this.error = error;
            this.settled = settled;
            this.notices = notices == null ? java.util.List.of()
                    : java.util.List.copyOf(notices);
        }

        static ApplyOutcome ok(String detail) {
            return new ApplyOutcome(true, detail, null, true, java.util.List.of());
        }

        static ApplyOutcome ok(String detail, java.util.List<String> notices) {
            return new ApplyOutcome(true, detail, null, true, notices);
        }

        static ApplyOutcome skipped(String reason) {
            return new ApplyOutcome(false, reason, null, false, java.util.List.of());
        }

        /** A permanent target limitation: skip, but let the snapshot advance. */
        static ApplyOutcome skippedPermanently(String reason) {
            return new ApplyOutcome(false, reason, null, true, java.util.List.of());
        }

        static ApplyOutcome failed(String error) {
            return new ApplyOutcome(false, null, error, false, java.util.List.of());
        }
    }

    /**
     * Applies one detected change to the target.
     *
     * @param ctx the resolved source/target context for the project
     */
    public ApplyOutcome apply(Connection targetConn, ChangeEvent event, SyncContext ctx) {
        DdlExecutor executor = new DdlExecutor(targetConn);
        try {
            if ((event.getObjectType() == ObjectType.TABLE
                    || event.getObjectType() == ObjectType.COLUMN
                    || event.getObjectType() == ObjectType.INDEX)
                    && event.getObjectName() != null) {
                TargetTableCaseResolver.pinOne(targetConn, ctx, event.getObjectName());
            }
            switch (event.getObjectType()) {
                case TABLE:
                    return applyTable(targetConn, executor, event, ctx);
                case COLUMN:
                    return applyColumn(executor, event, ctx);
                case INDEX:
                    return applyIndex(executor, event, ctx);
                case VIEW:
                    return applyView(executor, event, ctx);
                case PROCEDURE:
                case FUNCTION:
                    return applyProcedure(executor, event, ctx);
                default:
                    return ApplyOutcome.skipped("Unsupported object type " + event.getObjectType());
            }
        } catch (SQLException e) {
            log.warn("Failed to apply {} on {}: {}", event.getChangeType(), event.getObjectName(),
                    e.getMessage());
            return ApplyOutcome.failed(e.getMessage());
        } catch (RuntimeException e) {
            log.warn("Failed to apply {} on {}: {}", event.getChangeType(), event.getObjectName(),
                    e.getMessage());
            return ApplyOutcome.failed(String.valueOf(e.getMessage()));
        }
    }

    /**
     * MySQL error 1273 is an unknown collation and 1253 an unknown character set. The
     * driver message is checked as well because the exception reaches here wrapped by
     * {@link DdlExecutor} with its code preserved but its message prefixed.
     */
    static boolean isUnknownCharset(SQLException e) {
        return DdlExecutor.isUnknownCharset(e);
    }

    private ApplyOutcome applyTable(Connection targetConn, DdlExecutor executor,
                                    ChangeEvent event, SyncContext ctx) throws SQLException {
        TableMeta table = (TableMeta) event.getPayload();
        SqlDialect dialect = ctx.getTargetDialect();
        String targetTable = ctx.getConfig().targetTableName(table.getName());

        if (event.getChangeType() == ChangeType.DROP) {
            if (!ctx.getConfig().isAllowDrop()) {
                return ApplyOutcome.skipped("DROP not permitted by project settings");
            }
            executor.execute(dialect.getDropTableSql(ctx.getTargetSchema(), targetTable), true);
            // The table is gone, so an index queued for it can never be created: retrying it
            // every cycle would fail forever, and while the entry sits in the queue the engine
            // refuses to retire the table's snapshot — the DROP would be re-detected, re-run
            // and re-logged every cycle without ever converging.
            pendingIndexes.remove(pendingKey(ctx.projectId(), table.getName()));
            return ApplyOutcome.ok("Dropped table " + targetTable);
        }

        // A case-sensitive target can hold "orders" and "ORDERS" side by side. When the
        // target already contains the same table under the other spelling (a quoted
        // lower-case object from an older run/tool, or a product that folds quoted names),
        // adopt that physical object instead of creating a twin or retrying forever.
        boolean knownExistingCaseVariant =
                ctx.getConfig().adoptedPhysicalTargetTableName(table.getName()) != null;
        if (knownExistingCaseVariant) {
            targetTable = ctx.getConfig().targetTableName(table.getName());
        }

        // Tables have no override: the review/override feature only covers views and routines,
        // and saveOverride rejects every other kind, so a TABLE key can never be created.
        boolean created;
        if (knownExistingCaseVariant) {
            created = false;
        } else {
            String createSql = dialect.getCreateTableSql(table, ctx.getTargetSchema(), targetTable,
                    ctx.effectiveSourceType());
            // Tolerate "already exists": the target may have been created by a previous run
            // that crashed before its snapshot was written, or pre-created by hand.
            try {
                created = executor.executeIdempotentCreate(createSql);
            } catch (SQLException e) {
                if (!isUnknownCharset(e)) {
                    throw e;
                }
                // The source collation exists on the source server but not on this target (for
                // example utf8mb4_0900_ai_ci from MySQL 8.0 into a 5.7 target). Creating the
                // table with the old utf8mb4 default is better than blocking the whole table;
                // the retry is the exact same DDL minus the inherited charset/collation.
                log.warn("Target does not know the source charset/collation for table {}: {};"
                        + " retrying with utf8mb4", targetTable, e.getMessage());
                created = executor.executeIdempotentCreate(
                        dialect.getCreateTableSqlWithoutCharset(table, ctx.getTargetSchema(),
                                targetTable, ctx.effectiveSourceType()));
            }
        }

        // 表本来就在，并不意味着它装得下源端的行：手工预建、或者上一版跑出来的表都可能少列
        // （实测：源库后来加了 gender，目标的 TEACHER 还是老结构）。缺列是纯增量差异，补上
        // 不动任何已存在的数据；不补的话这张表会永远卡住 —— 结构同步只会 CREATE（对已存在的
        // 表不生效），数据侧每轮报一次 missing column，快照又被失败扣住，谁都不会好转。
        //
        // 但这一条修理只属于结构同步的开关：数据侧在目标表被手工删掉时会发一条 CREATE 兜底，
        // 而目标表清单读不出来时（降级成逐表 CREATE）它必然打在已存在的表上。结构同步关掉的
        // 项目里，「Jync 不改目标表结构」是用户明确选过的语义，补列/改注释/补身份序列一个都不
        // 能做；列真的缺了，让形状预检把错误报出来，由用户决定。
        boolean mayAlterExisting = ctx.getConfig().isSyncStructure();
        List<String> addedColumns = created || !mayAlterExisting ? List.of()
                : addMissingColumns(targetConn, ctx, targetTable, table, false);

        // A comment edited at the source reaches the target only through an explicit ALTER:
        // CREATE TABLE ... COMMENT is a no-op once the table exists, and the comment is not
        // part of any column signature. The detector emits an ALTER event for that case, and
        // this makes the event's DDL do something. Cosmetic by nature, so a failure here is
        // reported but must not block data sync (the snapshot would then be withheld and the
        // same failing ALTER retried forever).
        List<String> explainNotices = new ArrayList<>();
        if (!created && mayAlterExisting) {
            String tableCommentNote = applyTableComment(executor, dialect, ctx, targetTable, table);
            if (tableCommentNote != null) {
                explainNotices.add(tableCommentNote);
            }
        }

        // Version-gated companions: sequence + trigger emulating an identity column on
        // pre-12c Oracle. A failure here blocks the table (its autoincrement contract is
        // unfulfilled), so let the SQLException surface to apply()'s failure handling.
        // Same rule as the repairs above: companions for a table this call created always
        // run; for an existing table they are an alteration, so the switch decides.
        if (created || mayAlterExisting) {
            for (String extra : dialect.getPostCreateTableDdl(table, ctx.getTargetSchema(),
                    targetTable, ctx.effectiveSourceType())) {
                executor.executeIdempotentCreate(extra);
            }
        }
        if (created) {
            // Comments are metadata-only and must not block a table that is otherwise ready
            // to receive its first rows. A driver that lacks COMMENT ON support logs here.
            try {
                for (String extra : dialect.getCreatedTableCommentDdl(table,
                        ctx.getTargetSchema(), targetTable, ctx.effectiveSourceType())) {
                    executor.executeIdempotentCreate(extra);
                }
            } catch (SQLException | RuntimeException e) {
                log.warn("Could not apply comments to newly created target table {}: {}",
                        targetTable, e.getMessage());
                explainNotices.add("table/column comments not applied: " + e.getMessage());
            }
            List<String> omitted = dialect.omittedDefaultNotices(table,
                    ctx.effectiveSourceType(), null);
            if (!omitted.isEmpty()) {
                explainNotices.addAll(omitted);
            }
        } else if (!addedColumns.isEmpty()) {
            List<String> omitted = dialect.omittedDefaultNotices(table,
                    ctx.effectiveSourceType(), addedColumns);
            if (!omitted.isEmpty()) {
                explainNotices.addAll(omitted);
            }
        }

        int indexCount = 0;
        int deferred = 0;
        java.util.List<String> skippedIndexes = new java.util.ArrayList<>();
        if (ctx.getConfig().isSyncIndexes()) {
            // A brand-new table is empty and is about to take its initial full load in this
            // same cycle. Non-unique indexes are pure write cost while the rows arrive, so
            // hold them back until the load has committed (see createDeferredIndexes).
            boolean deferSecondary = ctx.isDeferSecondaryIndexes() && created
                    && ctx.getConfig().isSyncData();
            boolean deferUnique = ctx.isDeferUniqueIndexesBaseline() && created
                    && ctx.getConfig().isSyncData();
            boolean anyQueued = false;
            for (IndexMeta index : table.secondaryIndexes()) {
                if (index.getColumns().isEmpty()) {
                    continue;
                }
                if ((deferSecondary && !index.isUnique())
                        || (deferUnique && index.isUnique())) {
                    deferred++;
                    continue;
                }
                String skipReason = indexSkipReason(index, dialect,
                        ctx.effectiveSourceType());
                if (skipReason != null) {
                    log.warn("Skipping index {} on {}: {}", index.getName(), targetTable, skipReason);
                    skippedIndexes.add("Index " + index.getName() + " skipped: " + skipReason);
                    continue;
                }
                String indexSql = dialect.getCreateIndexSql(index, ctx.getTargetSchema(),
                        targetTable, table, ctx.effectiveSourceType());
                if (indexSql == null) {
                    // The dialect already explained why; data sync takes priority over it,
                    // but the missing index should still be visible to the operator.
                    log.warn("Skipping index {} on {}: the target cannot create it as defined",
                            index.getName(), targetTable);
                    skippedIndexes.add("Index " + index.getName()
                            + " skipped: the target cannot create it as defined");
                    continue;
                }
                try {
                    // Only a real creation belongs in the detail: on an existing table the
                    // idempotent call returns false for every index that was already there,
                    // and counting those made a no-op look like "added N indexes".
                    if (executor.executeIdempotentCreate(indexSql)) {
                        indexCount++;
                    }
                } catch (SQLException e) {
                    // A failed index is a performance problem, not a correctness one, so data
                    // sync proceeds — but queue it for retry instead of giving up permanently.
                    log.warn("Could not create index {} on {}: {}", index.getName(), targetTable,
                            e.getMessage());
                    queueFailedIndex(ctx.projectId(), table, index);
                    anyQueued = true;
                }
            }
            if (!anyQueued) {
                // Every index is now present: anything still queued is stale (e.g. the index
                // was renamed and recreated).
                pendingIndexes.remove(pendingKey(ctx.projectId(), table.getName()));
            }
        } else {
            // Index sync is off, so the retry path is closed too (SyncEngine gates it on the
            // same switch). An entry queued while it was still on would never be consumed —
            // and hasPendingIndexes would keep the table's snapshot deleted, making the next
            // cycle re-detect the table as new and re-issue its CREATE forever.
            pendingIndexes.remove(pendingKey(ctx.projectId(), table.getName()));
        }
        String detail = (created ? "Created table " : "Table already present: ") + targetTable
                + (addedColumns.isEmpty() ? "" : ", added column(s) " + String.join(", ", addedColumns))
                + (indexCount > 0 ? " with " + indexCount + " index(es)" : "")
                + (deferred > 0 ? ", " + deferred
                        + " secondary index(es) deferred until the initial load completes" : "");
        detail = appendNotices(detail, explainNotices);
        return ApplyOutcome.ok(detail, skippedIndexes);
    }

    /** Appends operator-facing notes to a change-log detail, keeping it bounded. */
    public static String appendNotices(String detail, List<String> notices) {
        if (notices == null || notices.isEmpty()) {
            return detail;
        }
        int limit = 5;
        String joined = notices.stream().limit(limit)
                .collect(java.util.stream.Collectors.joining("; "));
        if (notices.size() > limit) {
            joined += "; ... (" + notices.size() + " total)";
        }
        return detail + "; " + joined;
    }

    /**
     * Adds the source columns the target table does not have; returns the names it added.
     *
     * <p>Purely additive: existing columns keep their type and nothing is dropped, so a table
     * that carries extra business columns of its own keeps them. A missing column is the one
     * shape difference that can be repaired without a human decision, which is why it is done
     * here instead of being reported. Wrong types and a {@code GENERATED ALWAYS} identity
     * column are not touched — those still come back as a shape-check error for the user.
     *
     * @throws SQLException when an ADD fails. The caller must not swallow it: a table whose
     *     missing mandatory column could not be added still cannot take the source's rows, and
     *     reporting success would have the engine save the snapshot and lose the retry record.
     */
    public List<String> addMissingColumns(Connection targetConn, SyncContext ctx,
                                          String targetTable, TableMeta table,
                                          boolean nullableOnly)
            throws SQLException {
        SqlDialect dialect = ctx.getTargetDialect();
        List<ColumnMeta> missing = filterAddable(TargetTableVerifier.missingColumns(targetConn,
                ctx.getTargetSchema(), targetTable, table, ctx.effectiveTargetType(),
                ctx.targetPreservesIdentifierCase(targetTable)), nullableOnly);
        if (missing.isEmpty()) {
            return List.of();
        }
        DdlExecutor executor = new DdlExecutor(targetConn);
        List<String> added = new ArrayList<>();
        for (ColumnMeta column : missing) {
            // Idempotent: two cycles can race to add the same column, and "already there" is
            // the desired end state just as it is for a table.
            executor.executeIdempotentCreateWithCharsetFallback(
                    dialect.getAddColumnSql(ctx.getTargetSchema(), targetTable, column,
                            ctx.effectiveSourceType(), table),
                    () -> dialect.getAddColumnSqlWithoutCharset(ctx.getTargetSchema(),
                            targetTable, column, ctx.effectiveSourceType(), table));
            runPostColumnDdl(executor, dialect, targetTable, column, ctx);
            added.add(column.getName());
        }
        log.info("Added missing column(s) {} to target table {} (project {})",
                String.join(", ", added), targetTable, ctx.projectId());
        return added;
    }

    /**
     * The safe subset: nullable, non-key, non-identity columns. When any missing column is
     * mandatory the whole table is left alone — existing rows have nothing to fill it with,
     * and a half-applied diff is worse than a clear error.
     */
    static List<ColumnMeta> filterAddable(List<ColumnMeta> missing, boolean nullableOnly) {
        if (!nullableOnly) {
            return missing;
        }
        for (ColumnMeta column : missing) {
            if (!column.isNullable() || column.isPrimaryKey() || column.isAutoIncrement()) {
                return List.of();
            }
        }
        return missing;
    }

    /**
     * One-time backfill for target tables that predate comment support. Runs at most once per
     * table per process; later comment edits still travel through the normal change events.
     */
    public void ensureExistingTableComments(Connection targetConn, TableMeta table,
                                            SyncContext ctx) {
        if (!ctx.getConfig().isSyncStructure() || !hasAnyComment(table)) {
            return;
        }
        String key = ctx.projectId() + "|" + ctx.getConfig().targetTableName(table.getName())
                .toUpperCase(java.util.Locale.ROOT);
        if (!commentsInitialized.add(key)) {
            return;
        }
        SqlDialect dialect = ctx.getTargetDialect();
        String targetTable = ctx.getConfig().targetTableName(table.getName());
        List<String> ddl = new ArrayList<>(dialect.getCreatedTableCommentDdl(
                table, ctx.getTargetSchema(), targetTable, ctx.effectiveSourceType()));
        if (table.getRemarks() == null || table.getRemarks().isBlank()) {
            String clear = dialect.getAlterTableCommentSql(ctx.getTargetSchema(), targetTable, null);
            if (clear != null) {
                ddl.add(clear);
            }
        }
        try {
            DdlExecutor executor = new DdlExecutor(targetConn);
            for (String sql : ddl) {
                executor.executeIdempotentCreate(sql);
            }
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not backfill comments on existing target table {}: {}",
                    targetTable, e.getMessage());
        }
    }

    private static boolean hasAnyComment(TableMeta table) {
        if (table.getRemarks() != null && !table.getRemarks().isBlank()) {
            return true;
        }
        for (ColumnMeta column : table.getColumns()) {
            if (column.getRemarks() != null && !column.getRemarks().isBlank()) {
                return true;
            }
        }
        return false;
    }

    /** Sets the existing target table's comment to match the source (null/blank clears it). */
    private String applyTableComment(DdlExecutor executor, SqlDialect dialect, SyncContext ctx,
                                     String targetTable, TableMeta table) {
        String sql;
        try {
            sql = dialect.getAlterTableCommentSql(ctx.getTargetSchema(), targetTable,
                    table.getRemarks());
            if (sql == null) {
                return null;
            }
            executor.execute(sql, false);
            return null;
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not update the comment of target table {}: {}",
                    targetTable, e.getMessage());
            return "table comment not updated: " + e.getMessage();
        }
    }

    /**
     * Runs the dialect's ADD/MODIFY companions (pre-12c Oracle identity emulation).
     * Returns an operator-facing note when the metadata-only column comment fails; that
     * failure never blocks the column change itself.
     */
    private String runPostColumnDdl(DdlExecutor executor, SqlDialect dialect, String targetTable,
                                    ColumnMeta column, SyncContext ctx) throws SQLException {
        for (String extra : dialect.getPostColumnChangeDdl(
                ctx.getTargetSchema(), targetTable, column, ctx.effectiveSourceType())) {
            executor.executeIdempotentCreate(extra);
        }
        try {
            for (String extra : dialect.getColumnCommentDdl(
                    ctx.getTargetSchema(), targetTable, column, ctx.effectiveSourceType())) {
                executor.executeIdempotentCreate(extra);
            }
            return null;
        } catch (SQLException | RuntimeException e) {
            // A comment is metadata-only. A target limit or a missing COMMENT privilege must
            // not block the column change itself and retry the whole table every cycle.
            log.warn("Could not apply the comment of target column {}.{}: {}",
                    targetTable, column.getName(), e.getMessage());
            return "column " + column.getName() + " comment not applied: " + e.getMessage();
        }
    }

    private ApplyOutcome applyColumn(DdlExecutor executor, ChangeEvent event, SyncContext ctx)
            throws SQLException {
        ColumnMeta column = (ColumnMeta) event.getPayload();
        SqlDialect dialect = ctx.getTargetDialect();
        String targetTable = ctx.getConfig().targetTableName(event.getObjectName());

        switch (event.getChangeType()) {
            case CREATE:
                // The source table travels with the event so a target with a whole-table
                // constraint (MySQL's row-size budget) keeps the type this table's plan
                // picked for the column rather than re-mapping it in isolation.
                executor.executeIdempotentCreateWithCharsetFallback(
                        dialect.getAddColumnSql(ctx.getTargetSchema(), targetTable, column,
                                ctx.effectiveSourceType(), event.getSourceTable()),
                        () -> dialect.getAddColumnSqlWithoutCharset(ctx.getTargetSchema(),
                                targetTable, column, ctx.effectiveSourceType(),
                                event.getSourceTable()));
                List<String> columnNotices = new ArrayList<>();
                String commentNote = runPostColumnDdl(executor, dialect, targetTable, column, ctx);
                if (commentNote != null) {
                    columnNotices.add(commentNote);
                }
                TableMeta plan = event.getSourceTable();
                if (plan == null) {
                    plan = new TableMeta();
                    plan.setColumns(List.of(column));
                }
                columnNotices.addAll(dialect.omittedDefaultNotices(plan,
                        ctx.effectiveSourceType(), List.of(column.getName())));
                return ApplyOutcome.ok(appendNotices("Added column " + column.getName()
                        + " to " + targetTable, columnNotices));
            case ALTER:
                if (!dialect.supportsAlterColumnType()) {
                    return ApplyOutcome.skipped("Target dialect cannot alter column types in place");
                }
                // A comment-only edit reissues the column definition: re-mapping the source
                // type here would undo the narrowing and blow the row-size budget.
                executor.executeWithCharsetFallback(
                        dialect.getModifyColumnSql(ctx.getTargetSchema(), targetTable, column,
                                ctx.effectiveSourceType(), event.getSourceTable()),
                        () -> dialect.getModifyColumnSqlWithoutCharset(ctx.getTargetSchema(),
                                targetTable, column, ctx.effectiveSourceType(),
                                event.getSourceTable()));
                String modifyCommentNote = runPostColumnDdl(executor, dialect, targetTable, column, ctx);
                return ApplyOutcome.ok(appendNotices("Modified column " + column.getName()
                        + " on " + targetTable,
                        modifyCommentNote == null ? List.of() : List.of(modifyCommentNote)));
            case DROP:
                if (!ctx.getConfig().isAllowDrop()) {
                    return ApplyOutcome.skipped("Column DROP not permitted by project settings");
                }
                executor.execute(dialect.getDropColumnSql(
                        ctx.getTargetSchema(), targetTable, column.getName()), true);
                return ApplyOutcome.ok("Dropped column " + column.getName() + " from " + targetTable);
            default:
                return ApplyOutcome.skipped("Unsupported column change " + event.getChangeType());
        }
    }

    private ApplyOutcome applyIndex(DdlExecutor executor, ChangeEvent event, SyncContext ctx)
            throws SQLException {
        IndexMeta index = (IndexMeta) event.getPayload();
        SqlDialect dialect = ctx.getTargetDialect();
        String targetTable = ctx.getConfig().targetTableName(event.getObjectName());

        if (event.getChangeType() == ChangeType.DROP) {
            if (!ctx.getConfig().isAllowDrop()) {
                return ApplyOutcome.skipped("Index DROP not permitted by project settings");
            }
            executor.execute(dialect.getDropIndexSql(index, ctx.getTargetSchema(), targetTable), true);
            return ApplyOutcome.ok("Dropped index " + index.getName());
        }

        String skipReason = indexSkipReason(index, dialect, ctx.effectiveSourceType());
        if (skipReason != null) {
            // Index events reach here directly (table scans use the loop above). Without this
            // guard a cross-family target would create a full unique index from a partial one.
            log.warn("Skipping index {} on {}: {}", index.getName(), targetTable, skipReason);
            return ApplyOutcome.skippedPermanently(
                    "Index " + index.getName() + " skipped: " + skipReason);
        }
        String indexSql = dialect.getCreateIndexSql(index, ctx.getTargetSchema(), targetTable,
                event.getSourceTable(), ctx.effectiveSourceType());
        if (indexSql == null) {
            // Checked before the DROP of an ALTER so an unusable definition is not first
            // dropped and then found impossible to recreate.
            // The dialect refusing the index is a permanent target limitation, not a
            // transient failure: retrying it every cycle would never converge.
            return ApplyOutcome.skippedPermanently("Index " + index.getName()
                    + " skipped: the target cannot create it as defined;"
                    + " data sync takes priority");
        }
        if (event.getChangeType() == ChangeType.ALTER) {
            // An index definition cannot be changed in place; drop then recreate.
            executor.execute(dialect.getDropIndexSql(index, ctx.getTargetSchema(), targetTable), true);
        }
        executor.executeIdempotentCreate(indexSql);
        return ApplyOutcome.ok((event.getChangeType() == ChangeType.ALTER ? "Recreated" : "Created")
                + " index " + index.getName() + " on " + targetTable);
    }

    private ApplyOutcome applyView(DdlExecutor executor, ChangeEvent event, SyncContext ctx)
            throws SQLException {
        ViewMeta view = (ViewMeta) event.getPayload();
        SqlDialect dialect = ctx.getTargetDialect();

        if (event.getChangeType() == ChangeType.DROP) {
            if (!ctx.getConfig().isAllowDrop()) {
                return ApplyOutcome.skipped("View DROP not permitted by project settings");
            }
            executor.execute(dialect.getDropViewSql(ctx.getTargetSchema(), view.getName(),
                    view.isMaterialized()), true);
            return ApplyOutcome.ok("Dropped "
                    + (view.isMaterialized() ? "materialized view " : "view ") + view.getName());
        }

        String override = ctx.getConfig().ddlOverride("VIEW", view.getName());
        List<String> statements;
        if (override != null && !override.isBlank()) {
            String overrideSchema = DdlHeader.schema(override);
            String targetSchema = ctx.getTargetSchema();
            if (overrideSchema != null && targetSchema != null
                    && !overrideSchema.equalsIgnoreCase(targetSchema)) {
                // Same hazard as the routine path: the statement runs verbatim on the target
                // connection, and schemas are server-level — a header naming another schema
                // writes the view there, possibly the source schema itself.
                return ApplyOutcome.failed("DDL override for VIEW " + view.getName()
                        + " creates it in schema '" + overrideSchema
                        + "', but this project writes to '" + targetSchema
                        + "'. Remove the schema prefix or change it to the target schema.");
            }
            String expectedTarget = dialect.resolveTargetIdentifier(view.getName());
            String mismatch = overrideNameMismatch(override, view.getName(), dialect);
            if (mismatch != null) {
                // The statement runs verbatim: a header naming another view would drop and
                // recreate that view while this change is recorded as applied.
                return ApplyOutcome.failed("DDL override for VIEW " + view.getName()
                        + " creates '" + mismatch + "', not '" + expectedTarget
                        + "'. Key the override to the object it creates.");
            }
            statements = viewOverrideStatements(dialect, override, targetSchema, view);
        } else {
            // Normalize to a bare SELECT, then translate it into the target's dialect.
            ViewMeta translated = new ViewMeta();
            translated.setName(view.getName());
            translated.setSchema(ctx.getTargetSchema());
            translated.setMaterialized(view.isMaterialized());
            String body = bodyConverter.extractViewBody(view.getDefinition());
            SqlBodyConverter.ConversionResult conversion = bodyConverter.convert(body,
                    ctx.effectiveSourceType(), ctx.effectiveTargetType());
            if (conversion.blocked()) {
                // Emitting the DDL would create an object that compiles but returns different
                // data; refuse and say precisely what to change instead.
                return ApplyOutcome.failed("Automatic conversion of view " + view.getName()
                        + " is not safe: " + String.join("; ", conversion.blockingReasons())
                        + ". Fix the source object or provide a DDL override.");
            }
            // The source dictionary spells the source schema out (public.reg_record) while the
            // copied table lives in the project's target schema; without this rewrite the
            // target view is created against a schema that does not hold it.
            String sourceSchema = view.getSchema() != null && !view.getSchema().isBlank()
                    ? view.getSchema() : ctx.getSourceSchema();
            translated.setDefinition(SqlSchemaRewriter.rewrite(conversion.sql(),
                    sourceSchema, ctx.getTargetSchema(), dialect,
                    mysqlBackslashEscapes(ctx), sqlServerSource(ctx)));
            statements = dialect.getCreateViewSql(translated, ctx.getTargetSchema(),
                    ctx.effectiveSourceType());
        }
        if (statements.isEmpty()) {
            return ApplyOutcome.skipped("No view definition available to apply");
        }
        executor.executeReplaceSequence(statements);
        return ApplyOutcome.ok((event.getChangeType() == ChangeType.CREATE ? "Created" : "Replaced")
                + " view " + view.getName());
    }

    /** MySQL's default backslash escapes change how a single-quoted literal is scanned. */
    private static boolean mysqlBackslashEscapes(SyncContext ctx) {
        DatabaseType source = ctx.effectiveSourceType();
        return source != null && source.getFamily() == DatabaseType.DialectFamily.MYSQL;
    }

    /** SQL Server allows database.schema.object; its middle segment is the schema. */
    private static boolean sqlServerSource(SyncContext ctx) {
        DatabaseType source = ctx.effectiveSourceType();
        return source != null && source.getFamily() == DatabaseType.DialectFamily.SQLSERVER;
    }

    private ApplyOutcome applyProcedure(DdlExecutor executor, ChangeEvent event, SyncContext ctx)
            throws SQLException {
        ProcedureMeta proc = (ProcedureMeta) event.getPayload();
        SqlDialect dialect = ctx.getTargetDialect();

        if (event.getChangeType() == ChangeType.DROP) {
            if (!ctx.getConfig().isAllowDrop()) {
                return ApplyOutcome.skipped("Routine DROP not permitted by project settings");
            }
            executor.execute(dialect.getDropProcedureSql(ctx.getTargetSchema(), proc.getName(),
                    proc.isFunction()), true);
            return ApplyOutcome.ok("Dropped " + proc.getRoutineType() + " " + proc.getName());
        }

        String override = ctx.getConfig().ddlOverride("PROCEDURE", proc.getName());
        boolean usingOverride = override != null && !override.isBlank();
        List<String> statements;
        if (usingOverride) {
            String overrideSchema = DdlHeader.schema(override);
            String targetSchema = ctx.getTargetSchema();
            if (overrideSchema != null && targetSchema != null
                    && !overrideSchema.equalsIgnoreCase(targetSchema)) {
                // The statement runs verbatim, and schemas are server-level: this would create
                // the routine in another schema on the target server — possibly the source
                // schema itself when both connections share a server. Nothing good can come
                // from running it; say both names so the operator can fix the override.
                return ApplyOutcome.failed("DDL override for " + proc.getRoutineType() + " "
                        + proc.getName() + " creates it in schema '" + overrideSchema
                        + "', but this project writes to '" + targetSchema
                        + "'. Remove the schema prefix or change it to the target schema.");
            }
            String expectedTarget = dialect.resolveTargetIdentifier(proc.getName());
            String mismatch = overrideNameMismatch(override, proc.getName(), dialect);
            if (mismatch != null) {
                // Same hazard as the view path: the drop and the CREATE follow the header, so a
                // different name destroys that routine and leaves this one uncreated.
                return ApplyOutcome.failed("DDL override for " + proc.getRoutineType() + " "
                        + proc.getName() + " creates '" + mismatch + "', not '"
                        + expectedTarget + "'. Key the override to the object it creates.");
            }
            statements = routineOverrideStatements(dialect, override, targetSchema, proc);
        } else {
            // Old configs (or a hand-edited selection) can still name an Oracle package member
            // ("PKG.PROC"): package routines were listed under their stripped short name. The
            // source reader cannot read them as standalone routines and the target has no
            // package container, so say precisely what to do instead of failing later with an
            // empty body.
            if (proc.getName() != null && proc.getName().indexOf('.') >= 0) {
                return ApplyOutcome.failed("Routine " + proc.getName() + " is a member of an"
                        + " Oracle package; package members cannot be converted to standalone"
                        + " routines automatically. Create the target routine manually (or via a"
                        + " DDL override keyed to this name) or remove it from the selection.");
            }
            ProcedureMeta translated = new ProcedureMeta();
            translated.setName(proc.getName());
            translated.setSchema(ctx.getTargetSchema());
            translated.setRoutineType(proc.getRoutineType());

            // Map parameter types: vendor spellings -> target dialect using routineTypeMapper
            List<ParamMeta> mappedParams = new ArrayList<>();
            for (ParamMeta param : proc.getParameters()) {
                String typeName = param.getTypeName();
                Integer size = param.getSize();
                RoutineTypeMapper.Mapping mapped = routineTypeMapper.map(typeName, size,
                        ctx.effectiveSourceType(), dialect);

                if (dialect.family() != ctx.effectiveSourceType().getFamily() && !mapped.resolved()) {
                    // Cross-family parameter type with no recognized mapping: keep the raw name
                    // verbatim, and warn the user if this is problematic for the target.
                    log.warn("Routine {} parameter {} uses unrecognized type {} for cross-family"
                                    + " conversion; the target dialect may reject it",
                            proc.getName(), param.getName(), typeName);
                }
                ParamMeta copy = new ParamMeta();
                copy.setName(param.getName());
                copy.setMode(param.getMode());
                copy.setTypeName(mapped.typeName());
                copy.setSize(size);
                copy.setOrdinalPosition(param.getOrdinalPosition());
                mappedParams.add(copy);
            }
            translated.setParameters(mappedParams);

            // Map return type for functions; fail if it cannot be resolved
            if (translated.isFunction()) {
                String returnType = proc.getReturnType();
                RoutineTypeMapper.Mapping mappedReturn = routineTypeMapper.map(
                        returnType, null, ctx.effectiveSourceType(), dialect);

                if (!mappedReturn.resolved()) {
                    return ApplyOutcome.failed("Function " + proc.getName()
                            + " has an unresolvable return type '" + returnType
                            + "'; provide a DDL override or fix the source object.");
                }
                translated.setReturnType(mappedReturn.typeName());
            }

            SqlBodyConverter.ConversionResult conversion = bodyConverter.convertProcedure(
                    proc.getDefinition(), ctx.effectiveSourceType(),
                    ctx.effectiveTargetType());
            if (conversion.blocked()) {
                return ApplyOutcome.failed("Automatic conversion of " + proc.getRoutineType()
                        + " " + proc.getName() + " is not safe: "
                        + String.join("; ", conversion.blockingReasons())
                        + ". Fix the source object or provide a DDL override.");
            }
            String sourceSchema = proc.getSchema() != null && !proc.getSchema().isBlank()
                    ? proc.getSchema() : ctx.getSourceSchema();
            translated.setDefinition(SqlSchemaRewriter.rewrite(conversion.sql(),
                    sourceSchema, ctx.getTargetSchema(), dialect,
                    mysqlBackslashEscapes(ctx), sqlServerSource(ctx)));
            statements = dialect.getCreateProcedureSql(translated, ctx.getTargetSchema(),
                    ctx.effectiveSourceType());
        }
        if (statements.isEmpty()) {
            return ApplyOutcome.skipped("No routine body available to apply");
        }
        try {
            executor.executeReplaceSequence(statements);
        } catch (SQLException e) {
            // Nothing was converted on the override path — it ran the user's statement verbatim.
            // Saying "automatic conversion" there sends them looking for a converter bug that
            // does not exist; the override itself is what failed.
            if (usingOverride) {
                return ApplyOutcome.failed("DDL override for " + proc.getRoutineType() + " "
                        + proc.getName() + " failed (" + e.getMessage()
                        + "). Fix the override, or clear it to let Jync generate the DDL.");
            }
            // Procedural syntax often cannot be translated automatically. Report precisely so
            // the user can paste a corrected body as a DDL override.
            return ApplyOutcome.failed("Automatic conversion of " + proc.getRoutineType() + " "
                    + proc.getName() + " failed (" + e.getMessage()
                    + "). Provide a manual DDL override for this routine.");
        }
        return ApplyOutcome.ok((event.getChangeType() == ChangeType.CREATE ? "Created" : "Replaced")
                + " " + proc.getRoutineType() + " " + proc.getName());
    }

    /**
     * The statements a saved view override expands to.
     *
     * <p>A view is a plain SQL statement, so a pasted/model-supplied trailing semicolon is a
     * terminator, not syntax: Oracle rejects it on DDL submitted through JDBC. Dialects that
     * cannot replace a view get the same preparatory drop the automatic path emits; without it
     * a retried override fails with "already exists" every cycle once the view is present.
     */
    static List<String> viewOverrideStatements(SqlDialect dialect, String override,
                                               String targetSchema, ViewMeta view) {
        String statement = JdbcUtil.stripTrailingSemicolon(override);
        // A plain CREATE VIEW cannot replace an existing view even on a dialect that supports
        // OR REPLACE; leaving it alone meant "already exists" on every cycle.
        if (!dialect.dropsBeforeViewCreate() && DdlHeader.replacesInPlace(statement)) {
            return List.of(statement);
        }
        // The event's name, never the header's: apply refuses a mismatch before getting here,
        // and the drop must not reintroduce the hazard if that check is ever bypassed.
        String name = view.getName();
        if (name == null || name.isBlank()) {
            name = DdlHeader.name(override);
        }
        return List.of(dialect.getDropViewSql(targetSchema, name, view.isMaterialized()),
                statement);
    }

    /** The name the override actually creates when it does not match the event's object. */
    private static String overrideNameMismatch(String override, String expected,
                                               SqlDialect dialect) {
        String declared = DdlHeader.name(override);
        if (declared == null || declared.isBlank() || expected == null) {
            return null;
        }
        String targetExpected = dialect == null
                ? expected : dialect.resolveTargetIdentifier(expected);
        if (declared.equals(targetExpected)) {
            return null;
        }
        boolean caseSensitive = dialect != null
                && (dialect.preservesIdentifierCase()
                        || dialect.quotedIdentifiersCaseSensitive());
        if (!caseSensitive && declared.equalsIgnoreCase(targetExpected)) {
            return null;
        }
        return declared;
    }

    /**
     * The statements a saved routine override expands to.
     *
     * <p>Dialects that cannot replace a routine get the same drop the automatic path emits.
     * Without it a retried override fails with "already exists" on every cycle once its object
     * is present, and the change never retires from the queue. The override text itself is not
     * rewritten — only the preparatory drop is added.
     */
    static List<String> routineOverrideStatements(SqlDialect dialect, String override,
                                                  String targetSchema, ProcedureMeta proc) {
        // SQL Developer writes PL/SQL as the block, then a lone "/" line. That line is a client
        // command, not SQL, and Oracle answers it with ORA-00911. The block's own END; stays:
        // this is the slash stripper, not stripTrailingSemicolon.
        String statement = JdbcUtil.stripTrailingSlash(override);
        // Same as the view path: without OR REPLACE the routine exists check fails every cycle.
        if (!dialect.dropsBeforeRoutineCreate() && DdlHeader.replacesInPlace(statement)) {
            return List.of(statement);
        }
        String name = proc.getName();
        if (name == null || name.isBlank()) {
            name = DdlHeader.name(override);
        }
        return List.of(dialect.getDropProcedureSql(targetSchema, name, proc.isFunction()), statement);
    }

    /** Tables referenced by foreign keys must exist first; sorts by dependency depth. */
    public List<TableMeta> sortByDependency(List<TableMeta> tables) {
        List<TableMeta> sorted = new ArrayList<>(tables);
        // Tables with no outgoing foreign keys first, then by number of dependencies. A full
        // topological sort is unnecessary for CREATE ordering because this path does not emit
        // FK clauses; this ordering only improves the odds for targets that infer constraints.
        sorted.sort((a, b) -> Integer.compare(
                a.getForeignKeys() == null ? 0 : a.getForeignKeys().size(),
                b.getForeignKeys() == null ? 0 : b.getForeignKeys().size()));
        return sorted;
    }

    /**
     * Foreign-key waves for the opt-in concurrent data phase. Every table in a wave may run
     * at the same time; a child is held until all of its selected parents have finished.
     *
     * <p>A missing/blank referenced table (older drivers, a parent outside the project) is
     * treated as no dependency. A cycle — which a valid schema cannot have, but a catalog
     * with partial metadata can look like — falls back to one table per wave so the data
     * phase degrades to sequential rather than starting a child early.
     */
    public List<List<TableMeta>> dependencyLevels(List<TableMeta> tables) {
        Map<String, TableMeta> byName = new java.util.LinkedHashMap<>();
        for (TableMeta table : tables) {
            byName.put(table.getName().toUpperCase(java.util.Locale.ROOT), table);
        }
        Map<String, Integer> indegree = new java.util.HashMap<>();
        Map<String, List<TableMeta>> children = new java.util.HashMap<>();
        for (TableMeta table : tables) {
            indegree.put(table.getName().toUpperCase(java.util.Locale.ROOT), 0);
        }
        for (TableMeta table : tables) {
            if (table.getForeignKeys() == null) {
                continue;
            }
            for (TableMeta.ForeignKeyMeta fk : table.getForeignKeys()) {
                String parent = fk.getReferencedTable() == null
                        ? null : fk.getReferencedTable().toUpperCase(java.util.Locale.ROOT);
                String child = table.getName().toUpperCase(java.util.Locale.ROOT);
                if (parent == null || parent.equals(child) || !byName.containsKey(parent)) {
                    continue;
                }
                indegree.merge(child, 1, Integer::sum);
                children.computeIfAbsent(parent, ignored -> new ArrayList<>()).add(table);
            }
        }
        List<List<TableMeta>> levels = new ArrayList<>();
        java.util.Set<String> placed = new java.util.HashSet<>();
        List<TableMeta> current = new ArrayList<>();
        for (TableMeta table : tables) {
            if (indegree.get(table.getName().toUpperCase(java.util.Locale.ROOT)) == 0) {
                current.add(table);
            }
        }
        while (!current.isEmpty()) {
            levels.add(List.copyOf(current));
            List<TableMeta> next = new ArrayList<>();
            for (TableMeta table : current) {
                String name = table.getName().toUpperCase(java.util.Locale.ROOT);
                placed.add(name);
                for (TableMeta child : children.getOrDefault(name, List.of())) {
                    String childName = child.getName().toUpperCase(java.util.Locale.ROOT);
                    int left = indegree.merge(childName, -1, Integer::sum);
                    if (left == 0) {
                        next.add(child);
                    }
                }
            }
            current = next;
        }
        // Cycle fallback: no valid FK graph should get here, but never run a child before its
        // parent just because the metadata was incomplete.
        for (TableMeta table : tables) {
            if (!placed.contains(table.getName().toUpperCase(java.util.Locale.ROOT))) {
                levels.add(List.of(table));
            }
        }
        return levels;
    }

    /** Maps object type to the change-log entry type, folding FUNCTION into PROCEDURE. */
    public ObjectType logType(ObjectType type) {
        return type == ObjectType.FUNCTION ? ObjectType.PROCEDURE : type;
    }
}
