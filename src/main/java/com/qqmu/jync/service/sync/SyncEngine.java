package com.qqmu.jync.service.sync;

import static com.qqmu.jync.util.CollectionUtil.containsIgnoreCase;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.BooleanSupplier;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.ChangeEvent;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.dto.TableContentAudit;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.DatabaseMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.connection.PoolContentionException;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.monitor.ChangeDetector;
import com.qqmu.jync.service.monitor.CursorStrategy;
import com.qqmu.jync.service.monitor.CursorStrategyResolver;
import com.qqmu.jync.service.task.FullLoadCapacity;
import com.qqmu.jync.util.TargetTableVerifier;

import lombok.extern.slf4j.Slf4j;

/**
 * Orchestrates one full sync cycle: detect structural changes, apply them, then move data.
 *
 * <p>Ordering matters. Structure is applied before data, so a newly added column exists before
 * the rows that populate it arrive. Within data sync, each table's cursor is persisted only
 * after that table's rows are committed to the target — see {@link DataSyncService} for why
 * that ordering is what makes concurrent source writes safe.
 */
@Service
@Slf4j
public class SyncEngine {

    private final DataSourceManager dataSourceManager;
    private final ChangeDetector changeDetector;
    private final CursorStrategyResolver cursorResolver;
    private final StructureSyncService structureSync;
    private final DataSyncService dataSync;
    private final SyncStateWriter stateWriter;
    private final SyncProperties properties;

    /**
     * Durable record of SQL Server tables whose constraints this app disabled. Optional so
     * hand-built engines in tests keep their constructor; production gets the bean.
     */
    @Autowired(required = false)
    private ConstraintStateStore constraintStates;
    /**
     * Null only on the hand-built engine of the older unit tests. Production wiring always
     * supplies it; a test that wants the audit uses the full constructor and a mock.
     */
    private final ContentAuditService contentAudit;
    private final AutoSyncService autoSync;

    /**
     * Last full structural metadata read per project, reused between
     * {@code sync.structure-interval-ms} windows. Row data still runs every cycle; only the
     * catalog-wide read (tables/columns/indexes/comments/views/routines) is throttled.
     */
    private record CachedSourceMeta(DatabaseMeta meta, String fingerprint, long at) {
    }

    private final java.util.Map<Long, CachedSourceMeta> sourceMetaCache =
            new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * When the auto-sync catalog table listing last ran, keyed project|schema|source.
     * The listing is one catalog round trip; running it before the metadata cache on every
     * 2s poll bypassed structure-interval throttling entirely.
     */
    private final Map<String, Long> autoSyncScannedAt = new ConcurrentHashMap<>();

    /** Round-robin position for the row-count audit cap (project id -> next table index). */
    private final java.util.Map<Long, Integer> rowAuditRotation =
            new java.util.concurrent.ConcurrentHashMap<>();
    /** This cycle's audit allowance (project id -> table names); absent = unlimited. */
    private final java.util.Map<Long, java.util.Set<String>> rowAuditThisCycle =
            new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * When each table's row counts were last audited, keyed by {@code projectId:tableName}.
     *
     * <p>Held in memory on purpose. Losing it on restart costs one extra audit per table, which
     * is a good moment to run one anyway.
     */
    private final Map<String, Long> lastRowCountAudit = new ConcurrentHashMap<>();

    /**
     * The surplus each table was last seen holding, keyed like {@code lastRowCountAudit}.
     *
     * <p>One report per episode: the first audit that sees the target holding rows the source
     * deleted says so, later audits of the same still-growing surplus stay quiet, and the entry
     * is dropped when the surplus clears so a later episode reports again.
     */
    private final Map<String, Long> lastRowCountSurplus = new ConcurrentHashMap<>();

    /**
     * Tables already confirmed column-compatible with their source, keyed
     * {@code projectId:targetSchema:targetTableName} (upper-cased).
     *
     * <p>In-memory on purpose: the check is one round of {@code DatabaseMetaData.getColumns}
     * per table, so it runs at most once per {@link #SHAPE_REVERIFY_MS} instead of once per
     * poll. A table fixed manually after being flagged is picked up at the next re-verify (or
     * by resetting the project, which evicts the key). The verdict is also dropped when that
     * table's data sync fails ({@link #forgetVerifiedShape}): the target may have been altered
     * after the check, and a stale verdict would keep the repair path from running again.
     */
    private final Map<String, Long> verifiedTables = new ConcurrentHashMap<>();

    /**
     * How long a shape verdict stays valid. A running project must notice columns the source
     * gained later; re-reading one table's columns every poll was the reason for the cache,
     * every ten minutes keeps that cost small without waiting for a restart.
     */
    /** Default ten minutes; tests shorten it through this system property. */
    static long shapeReverifyMs() {
        return Long.getLong("jync.sync.shape-reverify-ms", 10 * 60_000L);
    }

    /**
     * Project/table pairs already warned about exceeding the FULL_COMPARE row cap.
     *
     * <p>An explicit FULL_COMPARE choice bypasses the resolver's cap, and the data phase then
     * re-reads the whole table every poll interval. The first such cycle says so at WARN;
     * repeating it every poll would bury the log, and staying silent would leave the source
     * load unexplained. In-memory on purpose: a restart is a fine moment to say it again.
     */
    private final Set<String> warnedOversizedFullCompare = ConcurrentHashMap.newKeySet();

    /**
     * Project/table pairs already told that deletion detection cannot run for them.
     *
     * <p>The comparison reads both key sets in memory, so a table over the row cap (or one
     * with no size estimate) is skipped. Silent skipping means "同步删除" quietly does nothing
     * on exactly the tables people care about; per-poll repetition would bury the log. One
     * WARN and one change-log entry per process, then the note stays in the audit trail.
     */
    private final Set<String> warnedDeletionSkips = ConcurrentHashMap.newKeySet();

    @Autowired
    public SyncEngine(DataSourceManager dataSourceManager,
                      ChangeDetector changeDetector,
                      CursorStrategyResolver cursorResolver,
                      StructureSyncService structureSync,
                      DataSyncService dataSync,
                      SyncStateWriter stateWriter,
                      SyncProperties properties,
                      ContentAuditService contentAudit,
                      AutoSyncService autoSync) {
        this.dataSourceManager = dataSourceManager;
        this.changeDetector = changeDetector;
        this.cursorResolver = cursorResolver;
        this.structureSync = structureSync;
        this.dataSync = dataSync;
        this.stateWriter = stateWriter;
        this.properties = properties;
        this.contentAudit = contentAudit;
        this.autoSync = autoSync;
    }

    /** Hand-built test contexts keep the pre-auto-sync constructor. */
    SyncEngine(DataSourceManager dataSourceManager,
               ChangeDetector changeDetector,
               CursorStrategyResolver cursorResolver,
               StructureSyncService structureSync,
               DataSyncService dataSync,
               SyncStateWriter stateWriter,
               SyncProperties properties,
               ContentAuditService contentAudit) {
        this(dataSourceManager, changeDetector, cursorResolver, structureSync, dataSync,
                stateWriter, properties, contentAudit, null);
    }

    /**
     * Construction without the content audit, kept for the many engine tests that assert on
     * other behavior and would otherwise pay for a real audit on every successful table.
     */
    SyncEngine(DataSourceManager dataSourceManager,
               ChangeDetector changeDetector,
               CursorStrategyResolver cursorResolver,
               StructureSyncService structureSync,
               DataSyncService dataSync,
               SyncStateWriter stateWriter,
               SyncProperties properties) {
        this(dataSourceManager, changeDetector, cursorResolver, structureSync, dataSync,
                stateWriter, properties, null, null);
    }

    /**
     * Overrides the lease renewer carried on the context for this cycle, then runs it. Mainly
     * used by tests simulating a lost lease; production passes the renewer in via the context.
     */
    public SyncResult runCycle(SyncContext ctx, BooleanSupplier lockRenewer) {
        return runCycle(ctx.toBuilder().lockRenewer(lockRenewer).build());
    }

    /**
     * Runs one complete cycle.
     *
     * <p>The caller must already hold the project's sync lock. The lease is renewed at each
     * structural event and after every committed data batch (via the renewer on the context);
     * a failed renewal aborts the cycle before further writes. Exceptions are folded into the
     * result rather than propagated, so one failing project reports its error instead of
     * taking down the scheduler.
     */
    public SyncResult runCycle(SyncContext ctx) {
        SyncResult result = new SyncResult();

        try (Connection sourceConn = dataSourceManager.getConnectionOrDefer(ctx.getSourceConfig());
             Connection targetConn = dataSourceManager.getConnectionOrDefer(ctx.getTargetConfig())) {

            DatabaseMeta sourceMeta = readSourceMetadata(sourceConn, ctx);

            // A CDC baseline is all-or-nothing: marking it done after a selected table's
            // metadata could not be read would leave that table empty forever (the stream
            // skips everything before the new anchor). Fail here so the position stays
            // not-done and the operator can retry after fixing the source error.
            if (ctx.isCdcBaselineRun()) {
                List<String> unreadable = unreadableSelectedTables(sourceMeta, ctx.getConfig());
                if (!unreadable.isEmpty()) {
                    String msg = "CDC baseline cannot complete: source metadata for selected"
                            + " table(s) " + String.join(", ", unreadable)
                            + " could not be read. Fix the source connection/permissions and"
                            + " retry; the baseline stays not-done.";
                    log.error("Project '{}': {}", ctx.projectName(), msg);
                    result.addError(msg);
                    stateWriter.recordLog(ctx.projectId(), ObjectType.PROJECT,
                            ctx.projectName(), ChangeType.ERROR, msg, false, 0);
                    // The cached snapshot carries the same unreadable table; drop it so a
                    // retry after the source recovers actually re-reads the catalog.
                    sourceMetaCache.remove(ctx.projectId());
                    return result;
                }
            }

            // 定向修复:只处理点名的表。空集合表示"没有需要修复的表",不能落进
            // "null = 全部"的语义里,所以直接返回。读到的元数据也可能超出名单
            // (读库实现按清单过滤,但手工构造的上下文不保证),这里再按名单收一次。
            boolean repairRun = ctx.getRepairTables() != null;
            if (repairRun) {
                if (ctx.getRepairTables().isEmpty()) {
                    log.info("Project '{}': targeted repair requested with no tables to repair",
                            ctx.projectName());
                    return result;
                }
                sourceMeta.setTables(sourceMeta.getTables().stream()
                        .filter(t -> containsIgnoreCase(ctx.getRepairTables(), t.getName()))
                        .collect(java.util.stream.Collectors.toList()));
                if (sourceMeta.getTables().isEmpty()) {
                    // The named table is gone from the source (or the account cannot see it).
                    // Reporting success would claim a reload that wrote nothing.
                    String msg = "Table reload/repair found no selected table in the source: "
                            + ctx.getRepairTables();
                    log.error("Project '{}': {}", ctx.projectName(), msg);
                    result.addError(msg);
                    stateWriter.recordLog(ctx.projectId(), ObjectType.PROJECT,
                            ctx.projectName(), ChangeType.ERROR, msg, false, 0);
                    return result;
                }
            }

            // Validate the name mapping against the tables that actually exist: the save-time
            // check cannot see an unmapped source table whose name another table maps onto
            // (e.g. A -> B while B exists). Such a pair writes one shared target, so the cycle
            // stops here, before any structure or data change is attempted.
            List<String> mappingConflicts = ctx.getConfig().tableMappingConflicts(
                    sourceMeta.getTables().stream().map(TableMeta::getName).toList());
            List<String> columnConflicts = ctx.getConfig()
                    .targetColumnConflicts(sourceMeta.getTables());
            if (!mappingConflicts.isEmpty() || !columnConflicts.isEmpty()) {
                for (String conflict : mappingConflicts) {
                    log.error("Project '{}': {}", ctx.projectName(), conflict);
                    result.addError(conflict);
                    stateWriter.recordLog(ctx.projectId(), ObjectType.TABLE, ctx.projectName(),
                            ChangeType.ERROR, conflict, false, 0);
                }
                for (String conflict : columnConflicts) {
                    log.error("Project '{}': {}", ctx.projectName(), conflict);
                    result.addError(conflict);
                    stateWriter.recordLog(ctx.projectId(), ObjectType.TABLE, ctx.projectName(),
                            ChangeType.ERROR, conflict, false, 0);
                }
                return result;
            }

            // A target name that cannot exist is refused here, before any DDL or row write:
            // left to the target, the failure arrives mid-load and names neither the mapping
            // that produced the name nor the limit it broke. Offending tables are dropped from
            // this cycle's metadata, so neither the structure phase nor the data phase touches
            // them.
            List<IdentifierPreflight.Violation> identifierViolations = IdentifierPreflight.check(
                    ctx.effectiveTargetType(), ctx.getTargetDialect(),
                    sourceMeta.getTables().stream()
                            .filter(t -> ctx.getConfig().includesTable(t.getName())).toList(),
                    ctx.getConfig()::targetTableName, ctx.getConfig()::targetColumnName);
            if (!identifierViolations.isEmpty()) {
                Set<String> offendingNames = new HashSet<>();
                for (IdentifierPreflight.Violation violation : identifierViolations) {
                    log.error("Project '{}': {}", ctx.projectName(), violation.getMessage());
                    result.addError(violation.getMessage());
                    stateWriter.recordLog(ctx.projectId(), ObjectType.TABLE,
                            violation.getTableName(), ChangeType.ERROR, violation.getMessage(),
                            false, 0);
                    offendingNames.add(violation.getTableName());
                    // The table is being taken out of this cycle's metadata, and change
                    // detection reads "snapshotted but no longer listed" as a source-side
                    // drop: with allowDrop on, the target table was DROPped and its snapshot
                    // deleted in the same cycle that reported the name too long — and since
                    // the name stays too long, nothing ever recreated it. "Refused, not
                    // gone" is exactly what the unreadable set records.
                    sourceMeta.addUnreadableTable(violation.getTableName());
                }
                sourceMeta.setTables(sourceMeta.getTables().stream()
                        .filter(t -> !offendingNames.contains(t.getName()))
                        .collect(java.util.stream.Collectors.toList()));
            }

            // Nothing selected means no table may be touched — including the retry of an
            // index that failed before the selection was narrowed. Without this guard a
            // "sync nothing" project would still issue DDL against its target each cycle.
            boolean noTableSelected = ctx.getConfig().isObjectSelectionExplicit()
                    && ctx.getConfig().getTables().isEmpty();
            // 定向修复不跑结构差分:那一轮会消费掉源端的 DDL 并写进快照,而本次周期
            // 只针对被删的目标表重建,其他表的 DDL 该留给下一轮正常周期处理。重试失败
            // 索引同样不在这一轮的范围里(修复只读点名的表,列表之外的表不该被碰)。
            if (!repairRun && !noTableSelected && ctx.getConfig().isSyncStructure()
                    && ctx.getConfig().isSyncIndexes()) {
                retryFailedIndexes(targetConn, ctx);
            }

            Set<String> blockedTables = Set.of();
            if (!repairRun && (ctx.getConfig().isSyncStructure()
                    || ctx.getConfig().isSyncViews()
                    || ctx.getConfig().isSyncProcedures())) {
                blockedTables = applyStructuralChanges(sourceMeta, sourceConn, targetConn, ctx,
                        result);
            }

            warnOversizedFullCompareTables(sourceMeta, ctx);

            if (ctx.getConfig().isSyncData()) {
                ContentAuditService.CycleBudget auditBudget = contentAudit == null
                        ? null : contentAudit.newCycleBudget();
                syncData(sourceMeta, sourceConn, targetConn, ctx, result, blockedTables,
                        auditBudget);
            }

        } catch (PoolContentionException e) {
            // Another task's workers hold every seat of the shared pool. Nothing was
            // attempted: defer to the next fire without an ERROR row and without counting
            // a failure, so a busy neighbour does not put the task on the failure ladder.
            log.info("Sync cycle for project '{}' deferred: {}", ctx.projectName(), e.getMessage());
            result.setDeferred(true);
        } catch (SQLException e) {
            log.error("Sync cycle failed for project '{}': {}", ctx.projectName(), e.getMessage());
            result.addError("Connection or query failure: " + e.getMessage());
            stateWriter.recordLog(ctx.projectId(), ObjectType.PROJECT, ctx.projectName(),
                    ChangeType.ERROR, e.getMessage(), false, 0);
        } catch (LockLostException e) {
            log.error("Project '{}': {}", ctx.projectName(), e.getMessage());
            // The task row is the new lease holder's to write now: flagging this lets the
            // runner skip recordOutcome instead of climbing the failure ladder for a round
            // whose lease was only ever ours for the first half.
            result.setLockLost(true);
            result.addError(e.getMessage());
            stateWriter.recordLog(ctx.projectId(), ObjectType.PROJECT, ctx.projectName(),
                    ChangeType.ERROR, e.getMessage(), false, 0);
        } catch (StopRequestedException e) {
            // A stop-requested abort (final review FIX 2): the load stopped at a chunk
            // boundary because its thread was interrupted (CDC) or because the polling
            // runner's stop signal was seen at the lease check (the UI's stop button) — a
            // legitimate stop, not a failure. Folded into the result (unsuccessful, so the
            // CDC baseline reruns on the next start) but with NO ERROR change-log row:
            // shutdown/disable must exit quietly. The interrupt flag, when there is one,
            // stays set for the CDC layers above to consult.
            log.info("Sync cycle for project '{}' aborted by a stop request: {}",
                    ctx.projectName(), e.getMessage());
            result.addError(e.getMessage());
        } catch (RuntimeException e) {
            log.error("Sync cycle failed for project '{}'", ctx.projectName(), e);
            result.addError(String.valueOf(e.getMessage()));
            stateWriter.recordLog(ctx.projectId(), ObjectType.PROJECT, ctx.projectName(),
                    ChangeType.ERROR, String.valueOf(e.getMessage()), false, 0);
        }

        // The runner stamps duration over the whole execute() span (bookkeeping included);
        // setting it here too just overwrote the same field with a near-identical value.
        return result;
    }

    /**
     * Whether this cycle's data phase loads with the target's foreign keys enforced.
     *
     * <p>The engine derives load order from each table's outgoing foreign keys, so the
     * dictionary is only worth reading when a child loaded before its parent would actually be
     * rejected: the user can keep the target's constraints on, or the dialect may have no
     * toggle at all (Oracle and its look-alikes, PostgreSQL), which leaves them on regardless
     * of the switch.
     */

    private static boolean dataPhaseNeedsForeignKeys(SyncContext ctx) {
        if (!ctx.getConfig().isSyncData()) {
            return false;
        }
        return !ctx.getConfig().isDisableTargetConstraints()
                || !ctx.getTargetDialect().supportsConstraintToggle();
    }

    private static String autoSyncScanKey(SyncContext ctx) {
        DatabaseConfig source = ctx.getSourceConfig();
        String sourceKey = source == null ? ""
                : source.getId() + ":" + source.getHost() + ":" + source.getPort() + ":"
                        + source.getDatabaseName() + ":" + source.getCustomUrl();
        return ctx.projectId() + "|" + ctx.getSourceSchema() + "|" + sourceKey;
    }

    DatabaseMeta readSourceMetadata(Connection sourceConn, SyncContext ctx)
            throws SQLException {
        return readSourceMetadata(sourceConn, ctx, true);
    }

    /**
     * @param reconcileAutoSync false for a read-only rehearsal (precheck): discovering a new
     *     table must not mutate the saved selection or write a change-log row there
     */
    DatabaseMeta readSourceMetadata(Connection sourceConn, SyncContext ctx,
                                    boolean reconcileAutoSync)
            throws SQLException {
        // Auto-sync is a polling-path feature in this version. Log-CDC projects reconcile
        // through their consumer's per-table baseline, not through a polling metadata read.
        if (reconcileAutoSync && autoSync != null && ctx.getConfig().isAutoSyncNewTables()
                && ctx.getRepairTables() == null
                && !ctx.getConfig().getCaptureStrategyOrDefault().isLogCdc()) {
            long scanNow = System.currentTimeMillis();
            long scanInterval = properties.getStructureIntervalMs();
            String scanKey = autoSyncScanKey(ctx);
            Long lastScan = autoSyncScannedAt.get(scanKey);
            if (scanInterval <= 0 || lastScan == null || scanNow - lastScan >= scanInterval) {
                autoSync.reconcile(ctx.getProject(), ctx.getConfig(),
                        ctx.getSourceReader().listTableNames(sourceConn, ctx.getSourceSchema()),
                        name -> {
                            try {
                                TableMeta table = ctx.getSourceReader()
                                        .readTable(sourceConn, ctx.getSourceSchema(), name);
                                return table != null && table.hasPrimaryKey();
                            } catch (SQLException e) {
                                // Throwing lets AutoSyncService skip this candidate without
                                // permanently ignoring it; the next cycle retries.
                                throw new IllegalStateException("cannot read metadata for " + name
                                        + ": " + e.getMessage(), e);
                            }
                        });
                autoSyncScannedAt.put(scanKey, scanNow);
                if (autoSyncScannedAt.size() > 256) {
                    long keepMs = Math.max(scanInterval > 0 ? scanInterval * 4 : 0L, 300_000L);
                    autoSyncScannedAt.entrySet().removeIf(e -> scanNow - e.getValue() > keepMs);
                }
            }
        }
        List<String> tables;
        List<String> views;
        List<String> procs;
        if (ctx.getRepairTables() != null) {
            // 修复名单取代项目的表选择;视图与存储过程属于结构差分,本轮不处理。
            tables = List.copyOf(ctx.getRepairTables());
            views = List.of();
            procs = List.of();
        } else {
            tables = selection(ctx.getConfig().getTables(),
                    ctx.getConfig().isObjectSelectionExplicit());
            views = selection(ctx.getConfig().getViews(),
                    ctx.getConfig().isObjectSelectionExplicit());
            procs = selection(ctx.getConfig().getProcedures(),
                    ctx.getConfig().isObjectSelectionExplicit());
        }

        // Structure sync off means change detection never runs, so the index and comment
        // dictionaries have no consumer this cycle: skip them rather than fetch and discard
        // them on every poll. The foreign-key dictionary is not in that group — the data phase
        // orders tables parent-first from it, and that order only becomes visible when the
        // target loads with its constraints enforced. Columns, the primary key and the cursor
        // probes are always read — the data phase needs those.
        boolean repairRun = ctx.getRepairTables() != null;
        boolean foreignKeys = dataPhaseNeedsForeignKeys(ctx);
        String sourceIdentity = ctx.getSourceConfig() == null ? ""
                : ctx.getSourceConfig().getId() + ":" + ctx.getSourceConfig().getHost() + ":"
                    + ctx.getSourceConfig().getPort() + ":"
                    + ctx.getSourceConfig().getDatabaseName() + ":"
                    + ctx.getSourceConfig().getCustomUrl();
        String fingerprint = ctx.getSourceReader().getClass().getName() + "|"
                + sourceIdentity + "|"
                + ctx.getSourceSchema() + "|" + ctx.getConfig().isSyncStructure() + "|"
                + ctx.getConfig().isSyncViews() + "|" + ctx.getConfig().isSyncProcedures()
                + "|" + foreignKeys + "|" + tables + "|" + views + "|" + procs;
        long structureInterval = properties.getStructureIntervalMs();
        Long cacheKey = ctx.projectId();
        long nowMs = System.currentTimeMillis();
        DatabaseMeta meta = null;
        if (!repairRun && reconcileAutoSync && structureInterval > 0 && cacheKey != null) {
            CachedSourceMeta cached = sourceMetaCache.get(cacheKey);
            if (cached != null && cached.fingerprint().equals(fingerprint)
                    && nowMs - cached.at() < structureInterval) {
                // The full structural read is the expensive part of a poll (hundreds of
                // catalog round trips on a wide schema). Column/PK data is in the snapshot
                // and row estimates are refreshed below, every cycle. Hand out a private
                // copy: runCycle filters tables and marks unreadables on the returned meta.
                meta = cached.meta().copy();
            }
        }
        if (meta == null) {
            if (ctx.getConfig().isSyncStructure()) {
                meta = ctx.getSourceReader().readAll(sourceConn, ctx.getSourceSchema(),
                        tables, views, procs,
                        ctx.getConfig().isSyncViews(), ctx.getConfig().isSyncProcedures());
            } else if (foreignKeys) {
                meta = ctx.getSourceReader().readAllForDataWithForeignKeys(sourceConn,
                        ctx.getSourceSchema(), tables, views, procs,
                        ctx.getConfig().isSyncViews(), ctx.getConfig().isSyncProcedures());
            } else {
                meta = ctx.getSourceReader().readAllForData(sourceConn, ctx.getSourceSchema(),
                        tables, views, procs,
                        ctx.getConfig().isSyncViews(), ctx.getConfig().isSyncProcedures());
            }
            if (!repairRun && reconcileAutoSync && structureInterval > 0 && cacheKey != null) {
                sourceMetaCache.put(cacheKey, new CachedSourceMeta(meta.copy(), fingerprint,
                        System.currentTimeMillis()));
            }
        }

        // Row estimates are a catalog round trip per table per cycle, so collect them here
        // only when a consumer reads every table's number. Deletion detection caps its key
        // scan by table size, and an explicit FULL_COMPARE project warns about (and banners)
        // the tables it re-reads each cycle — both need the whole set. Everything else reaches
        // the estimate only through the automatic-strategy fallback, which asks about the one
        // table that has no cursor candidate at all; that table fetches its own estimate in
        // syncOneTable. Collecting for every table there is pure cost: a 2000-table project
        // over a 20 ms link would spend 40 s per cycle on numbers nobody reads.
        boolean everyEstimate = ctx.getConfig().isSyncData()
                && rowEstimatesAreReadForEveryTable(ctx.getConfig());
        // One schema-wide catalog query (cached for five minutes) replaces one estimate query
        // per table. That N+1 was 700 round trips per cycle on a large project; only products
        // that do not expose table statistics still fall back to the per-table call.
        Map<String, MetadataReader.TableStat> schemaStats = Map.of();
        if (ctx.getConfig().isSyncData()
                && (everyEstimate || properties.isSmallTablesFirst())
                && ctx.getSourceReader().reportsTableStats()) {
            schemaStats = schemaStatsFor(sourceConn, ctx);
            for (TableMeta table : meta.getTables()) {
                MetadataReader.TableStat stat =
                        schemaStats.get(table.getName().toUpperCase(java.util.Locale.ROOT));
                if (stat != null && stat.rows() != null) {
                    table.setApproximateRowCount(stat.rows());
                }
            }
        }
        if (everyEstimate) {
            for (TableMeta table : meta.getTables()) {
                if (table.getApproximateRowCount() != null) {
                    continue;
                }
                try {
                    table.setApproximateRowCount(ctx.getSourceReader()
                            .estimateRowCount(sourceConn, ctx.getSourceSchema(), table.getName()));
                } catch (SQLException e) {
                    log.debug("Row estimate failed for {}: {}", table.getName(), e.getMessage());
                }
            }
        }
        return meta;
    }

    /**
     * Selected tables whose metadata reader could not load them this pass. An explicit
     * selection is matched case-insensitively (catalog names are upper-cased); an empty
     * selection means "all tables", so any unreadable table is relevant.
     */
    static List<String> unreadableSelectedTables(DatabaseMeta meta, SyncConfig config) {
        if (meta == null || meta.getUnreadableTables() == null
                || meta.getUnreadableTables().isEmpty()) {
            return List.of();
        }
        if (config == null || config.getTables() == null || config.getTables().isEmpty()) {
            return List.copyOf(meta.getUnreadableTables());
        }
        List<String> out = new ArrayList<>();
        for (String name : config.getTables()) {
            if (name != null && meta.getUnreadableTables()
                    .contains(name.trim().toUpperCase(Locale.ROOT))) {
                out.add(name);
            }
        }
        return List.copyOf(out);
    }

    private Map<String, MetadataReader.TableStat> schemaStatsFor(Connection sourceConn,
                                                                  SyncContext ctx) {
        Map<String, MetadataReader.TableStat> stats =
                dataSync.schemaTableStats(sourceConn, ctx);
        // Hand-built engine tests may use a DataSyncService mock with no stub.
        return stats == null ? Map.of() : stats;
    }

    /**
     * Whether this task's data phase reads the row estimate of <em>every</em> table.
     *
     * <p>Deletion detection asks "is this table small enough to scan its whole key set", and
     * an explicit full-comparison task warns and banners from the same numbers — so those two
     * configurations need the set up front. A polling task with delete detection off reads
     * the estimate only at the strategy fallback (see {@link #syncOneTable}).
     */
    private static boolean rowEstimatesAreReadForEveryTable(SyncConfig config) {
        return config.isSyncDeletes()
                || config.getCaptureStrategyOrDefault() == CaptureStrategy.FULL_COMPARE;
    }

    /**
     * {@code null} = read every object the source discovers (legacy empty selection);
     * empty list = read none (the user unchecked everything and saved).
     */
    private static List<String> selection(Set<String> names, boolean explicit) {
        if (!names.isEmpty()) {
            return new ArrayList<>(names);
        }
        return explicit ? List.of() : null;
    }

    /** Retries secondary indexes that failed during table creation in earlier cycles. */
    private void retryFailedIndexes(Connection targetConn, SyncContext ctx) {
        ctx.requireLease();
        for (String detail : structureSync.retryPendingIndexes(targetConn, ctx)) {
            log.info("Project '{}': {}", ctx.projectName(), detail);
            stateWriter.recordLog(ctx.projectId(), ObjectType.INDEX,
                    detail.contains(" on ") ? detail.substring(detail.indexOf(" on ") + 4)
                            : ctx.projectName(),
                    ChangeType.CREATE, detail, true, 0);
        }
    }

    /**
     * Applies each detected structural change, snapshotting per object as it succeeds.
     *
     * <p>Views and routines snapshot object-by-object, so a run that dies halfway keeps the
     * objects it already applied and re-detects only the remainder.
     *
     * <p>Table-shaped events (TABLE/COLUMN/INDEX) are different: a table's snapshot describes
     * its whole shape, so saving it while another event for the same table failed or was
     * skipped would tell the detector the entire change set landed — and the unapplied part
     * would never be retried. Those snapshot writes are therefore deferred until the batch is
     * done, and withheld for any table that did not fully converge; the withheld diff is what
     * keeps the change detectable for the next cycle.
     *
     * @return the tables whose snapshot updates were withheld. The data phase must not refresh
     *         their snapshots either, or the retry record would be lost after all.
     */
    private Set<String> applyStructuralChanges(DatabaseMeta sourceMeta, Connection sourceConn,
                                               Connection targetConn, SyncContext ctx,
                                               SyncResult result) {
        // Drops are only propagated when the source account can see the whole schema; the
        // reader probes that once, and only if this detection found something missing.
        List<ChangeEvent> events = changeDetector.detect(ctx.projectId(), sourceMeta,
                ctx.getConfig(), () -> ctx.getSourceReader()
                        .schemaListingIsComplete(sourceConn, ctx.getSourceSchema()));
        if (events.isEmpty()) {
            return Set.of();
        }

        // Case-insensitive on purpose: the same table can be named by different events, and
        // the block must hold no matter which spelling arrives first.
        Set<String> blockedTables = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, Runnable> deferredTableSnapshots = new LinkedHashMap<>();
        // A permanently skipped index still deserves one INFO row, but only once its table
        // actually converges: recording it while another change for that table failed would
        // re-log the same skip on every retry cycle.
        Map<String, List<String>> settledIndexNotices = new LinkedHashMap<>();

        for (ChangeEvent event : events) {
            // A long DDL batch (many events for many new tables) can outlive the lease. Renew
            // before applying each event; a lost lease aborts via LockLostException. Events
            // already applied have their non-table snapshots saved; the table-shaped ones are
            // still deferred and therefore simply re-detect and replay next time.
            ctx.requireLease();
            long eventStart = System.currentTimeMillis();
            StructureSyncService.ApplyOutcome outcome = structureSync.apply(targetConn, event, ctx);

            if (outcome.error != null) {
                result.addError(event + ": " + outcome.error);
                stateWriter.recordLog(ctx.projectId(), structureSync.logType(event.getObjectType()),
                        event.getObjectName(), event.getChangeType(), outcome.error, false,
                        System.currentTimeMillis() - eventStart);
                if (affectsTableShape(event)) {
                    blockedTables.add(event.getObjectName());
                }
                continue;
            }
            if (!outcome.applied) {
                log.debug("Skipped {}: {}", event, outcome.detail);
                if (!outcome.settled) {
                    if (affectsTableShape(event)) {
                        blockedTables.add(event.getObjectName());
                    }
                    continue;
                }
                // A permanent target limitation (an index expression/partial definition the
                // target cannot express) is not retryable; advance the snapshot so the same
                // event does not return every cycle. Record an INFO row once the table has
                // converged so the operator can see why the index is missing.
                if (event.getObjectType() == ObjectType.INDEX) {
                    settledIndexNotices
                            .computeIfAbsent(event.getObjectName(), ignored -> new ArrayList<>())
                            .add(outcome.detail);
                }
                if (affectsTableShape(event)) {
                    // An INDEX/COLUMN snapshot describes the WHOLE table, so it must be
                    // deferred with applied changes: saving it here would also mark a
                    // different change on the same table that failed this cycle as done.
                    deferredTableSnapshots.putIfAbsent(event.getObjectName(),
                            () -> updateSnapshotFor(ctx.projectId(), event, sourceMeta));
                } else {
                    updateSnapshotFor(ctx.projectId(), event, sourceMeta);
                }
                continue;
            }

            // A CREATE that found the target table already present is not a new table: the
            // log used to say 新建 while the detail said 表已存在, and every cycle that
            // re-detected the table wrote another misleading row. Only a real addition
            // (missing columns or indexes actually created) is worth recording, and it is an
            // ALTER of the existing table, not a CREATE.
            boolean existingTable = isIdempotentTableCreate(event, outcome);
            boolean alteredExisting = existingTable && existingTableChanged(outcome.detail);
            if (existingTable && !alteredExisting
                    && structureSync.hasPendingIndexes(ctx.projectId(), event.getObjectName())) {
                // The snapshot is deliberately withheld while an index retry is queued, so the
                // detector keeps seeing this table as new. Name both halves of the loop here;
                // the retry itself logs "Retry of index ... still failing" with the driver text.
                log.warn("Target table {} already exists, but an index retry is still queued: "
                        + "its snapshot stays withheld, so the table is re-checked every cycle "
                        + "until that index is created", event.getObjectName());
            }
            if (!existingTable || alteredExisting) {
                result.setStructureChanges(result.getStructureChanges() + 1);
                stateWriter.recordLog(ctx.projectId(),
                        structureSync.logType(event.getObjectType()), event.getObjectName(),
                        alteredExisting ? ChangeType.ALTER : event.getChangeType(),
                        outcome.detail, true, System.currentTimeMillis() - eventStart);
            }
            for (String notice : outcome.notices) {
                // Skipped indexes attached to a table are reported separately from the table's
                // own CREATE/ALTER row; otherwise the target silently lacks the index.
                stateWriter.recordLog(ctx.projectId(), ObjectType.INDEX, event.getObjectName(),
                        ChangeType.INFO, notice, true, 0);
            }
            if (builtTargetTable(event, outcome)) {
                resetProgressOfCreatedTable(ctx, event.getObjectName());
            }
            if (event.getObjectType() == ObjectType.TABLE
                    && event.getChangeType() == ChangeType.DROP) {
                // The source table is gone and its target was dropped: keeping its progress
                // would permanently inflate the project's cumulative row count and leave
                // stale resume points if a table with the same name is created later.
                stateWriter.discardTableState(ctx.projectId(), event.getObjectName());
            }

            if (affectsTableShape(event)) {
                if (structureSync.hasPendingIndexes(ctx.projectId(), event.getObjectName())) {
                    // The shape landed but an index did not. The retry queue is in memory, so
                    // the snapshot is the only record that survives a restart; saving it now
                    // would make the missing index undetectable forever.
                    blockedTables.add(event.getObjectName());
                } else {
                    deferredTableSnapshots.putIfAbsent(event.getObjectName(),
                            () -> updateSnapshotFor(ctx.projectId(), event, sourceMeta));
                }
            } else {
                updateSnapshotFor(ctx.projectId(), event, sourceMeta);
            }
        }

        deferredTableSnapshots.forEach((tableName, save) -> {
            if (blockedTables.contains(tableName)) {
                log.debug("Withholding the snapshot update for {}: a structural change failed"
                        + " or was skipped this cycle, so it must stay detectable", tableName);
            } else {
                save.run();
            }
        });
        settledIndexNotices.forEach((tableName, notices) -> {
            if (blockedTables.contains(tableName)) {
                // The table will be re-detected next cycle; emit the notice once it settles
                // so the log does not grow one identical INFO row per retry.
                return;
            }
            for (String notice : notices) {
                stateWriter.recordLog(ctx.projectId(), ObjectType.INDEX, tableName,
                        ChangeType.INFO, notice, true, 0L);
            }
        });
        return blockedTables;
    }

    /** A CREATE TABLE that the target answered with "already present" (an idempotent no-op). */
    private static boolean isIdempotentTableCreate(ChangeEvent event,
                                                   StructureSyncService.ApplyOutcome outcome) {
        return event.getObjectType() == ObjectType.TABLE
                && event.getChangeType() == ChangeType.CREATE
                && outcome.detail != null
                && outcome.detail.startsWith("Table already present: ");
    }

    /** Whether an "already present" CREATE really added columns or indexes to the table. */
    private static boolean existingTableChanged(String detail) {
        if (detail == null) {
            return false;
        }
        return detail.contains(", added column(s) ") || detail.contains(" index(es)");
    }

    /**
     * A target table this phase just built holds nothing, so any stored cursor describes rows
     * that do not exist. Reset it here, at creation time, rather than leaving it to the data
     * phase: a cycle that stops between the phases (lease lost, stop requested) or runs
     * structure only still saves the snapshot, so the CREATE is never re-detected — and the
     * next data phase would resume above the old watermark of an empty table.
     */
    private void resetProgressOfCreatedTable(SyncContext ctx, String tableName) {
        stateWriter.forceReload(stateWriter.loadOrCreateProgress(ctx.projectId(), tableName));
    }

    /**
     * Whether an applied event is the CREATE TABLE that built the target table itself.
     *
     * <p>The data phase reads the target listing after this phase ran, so a table created here
     * is indistinguishable from one that was already there — unless the phase says so. Its
     * stored progress belongs to a previous life of that table and must be reset.
     */
    private static boolean builtTargetTable(ChangeEvent event,
                                            StructureSyncService.ApplyOutcome outcome) {
        return event.getObjectType() == ObjectType.TABLE
                && event.getChangeType() == ChangeType.CREATE
                && outcome.detail != null && outcome.detail.startsWith("Created table");
    }

    /** True for events whose outcome changes what the owning table's snapshot should say. */
    private static boolean affectsTableShape(ChangeEvent event) {
        switch (event.getObjectType()) {
            case TABLE:
            case COLUMN:
            case INDEX:
                return true;
            default:
                return false;
        }
    }

    /**
     * Records the new source shape for an applied change.
     *
     * <p>Column and index events refresh the whole table snapshot, since snapshots are stored
     * per table and a partial update would make the next diff incorrect.
     */
    private void updateSnapshotFor(Long projectId, ChangeEvent event, DatabaseMeta sourceMeta) {
        boolean dropped = event.getChangeType() == ChangeType.DROP;
        switch (event.getObjectType()) {
            case TABLE:
                if (dropped) {
                    stateWriter.deleteSnapshot(projectId, ObjectType.TABLE, event.getObjectName());
                } else {
                    stateWriter.saveSnapshot(projectId, ObjectType.TABLE, event.getObjectName(),
                            event.getPayload());
                }
                break;
            case COLUMN:
            case INDEX: {
                TableMeta table = sourceMeta.table(event.getObjectName());
                if (table != null) {
                    stateWriter.saveSnapshot(projectId, ObjectType.TABLE, table.getName(), table);
                }
                break;
            }
            case VIEW:
                if (dropped) {
                    stateWriter.deleteSnapshot(projectId, ObjectType.VIEW, event.getObjectName());
                } else {
                    stateWriter.saveSnapshot(projectId, ObjectType.VIEW, event.getObjectName(),
                            event.getPayload());
                }
                break;
            case PROCEDURE:
            case FUNCTION:
                if (dropped) {
                    stateWriter.deleteSnapshot(projectId, ObjectType.PROCEDURE,
                            event.getObjectName());
                } else {
                    stateWriter.saveSnapshot(projectId, ObjectType.PROCEDURE,
                            event.getObjectName(), event.getPayload());
                }
                break;
            default:
                break;
        }
    }

    /**
     * Key under which a target table is recorded in the per-cycle existence set.
     *
     * <p>A case-preserving target keeps {@code orders} and {@code Orders} as two different
     * tables. Folding both to upper case made the listing say "Orders exists" when only
     * {@code orders} did, so the missing one never got its CREATE and every cycle failed the
     * shape check. Case-folding targets (MySQL on the common lower_case_table_names=1 setup,
     * Oracle, SQL Server) keep the case-insensitive key.
     */
    private static String targetTableKey(SyncContext ctx, String name) {
        return ctx.targetTableKey(name);
    }

    /**
     * Ensures the target table is present before data sync runs.
     *
     * <p>This is a safety net for when the target table has been manually dropped or the
     * metadata snapshot is out of sync with reality. Rather than failing the data sync with a
     * "table doesn't exist" error, we try an idempotent CREATE — if the table already exists the
     * database returns immediately, otherwise it gets built from the source definition using the
     * same DDL generator that structure sync uses (types, keys, indexes all correct).
     *
     * <p>When the cycle already listed the target's tables, a name found in that listing skips
     * the CREATE outright: without the listing every table of every poll paid one doomed CREATE
     * TABLE (plus one CREATE INDEX per secondary index) that existed only to be rejected by the
     * target with "already exists". A table absent from the listing takes the CREATE path and is
     * added to the set, so the listing stays true for the rest of the cycle.
     *
     * @return the table definition to use for the rest of the cycle — the full re-read when this
     *     call had to build it, so later steps see its indexes — and whether this call created
     *     the table; null on failure.
     */
    private EnsuredTarget ensureTargetTableExists(TableMeta table, Connection sourceConn,
                                                  Connection targetConn,
                                                  SyncContext ctx, SyncResult result,
                                                  Set<String> knownTargetTables) {
        String targetTable = ctx.getConfig().targetTableName(table.getName());
        if (knownTargetTables != null
                && knownTargetTables.contains(targetTableKey(ctx, targetTable))) {
            // 名字在清单里只证明"有这张表"，不证明形状对：手工预建的表可能缺列或类型不对。
            return verifyShapeIfNeeded(table, targetConn, ctx, result, targetTable)
                    ? new EnsuredTarget(table, false) : null;
        }
        table = completeDefinitionForCreate(table, sourceConn, ctx);
        ChangeEvent createEvent = ChangeEvent.of(ObjectType.TABLE, ChangeType.CREATE,
                table.getName(), "Auto-created before data sync (target table missing)", table);
        StructureSyncService.ApplyOutcome outcome =
                structureSync.apply(targetConn, createEvent, ctx);
        // apply() may have adopted an existing case variant and pinned its physical spelling.
        targetTable = ctx.getConfig().targetTableName(table.getName());

        // ApplyOutcome.applied：ok→true, skipped→false（detail是原因）, failed→false（error是原因）
        if (!outcome.applied && outcome.error != null) {
            String msg = "Failed to create target table " + targetTable + ": " + outcome.error;
            stateWriter.recordLog(ctx.projectId(), ObjectType.TABLE, table.getName(),
                    ChangeType.ERROR, msg, false, 0);
            result.addError(table.getName() + ": " + outcome.error);
            return null;
        }

        // 只在真的创建了的时候记日志、更新快照。
        // executeIdempotentCreate 在表已存在时会返回 "Table already present: ..."，那种情况跳过记录。
        boolean created = outcome.applied && outcome.detail != null
                && outcome.detail.startsWith("Created table");
        if (created) {
            log.info("Auto-created missing target table {}", targetTable);
            stateWriter.recordLog(ctx.projectId(), ObjectType.TABLE, table.getName(),
                    ChangeType.CREATE, outcome.detail, true, 0);
            // An index that failed during creation is only queued in memory; the snapshot is
            // what keeps it detectable after a restart, so it waits until the queue is empty.
            if (!structureSync.hasPendingIndexes(ctx.projectId(), table.getName())) {
                stateWriter.saveSnapshot(ctx.projectId(), ObjectType.TABLE, table.getName(), table);
            }
            verifiedTables.put(verifiedKey(ctx, targetTable), System.currentTimeMillis());
        } else if (outcome.applied && outcome.detail != null
                && outcome.detail.startsWith("Table already present")) {
            // 表已存在但不是我们这轮建的：核对列形状，不合规就拦住数据同步。
            if (!verifyShapeIfNeeded(table, targetConn, ctx, result, targetTable)) {
                return null;
            }
        }
        // 不管这轮是新建的还是本来就在（清单读取失败时才走到这），都登记进清单，
        // 后面的表若再引用它就不必重复发 CREATE。
        if (knownTargetTables != null) {
            knownTargetTables.add(targetTableKey(ctx, targetTable));
        }
        return new EnsuredTarget(table, created);
    }

    /** The definition the data phase must use, and whether this cycle built the target table. */
    private record EnsuredTarget(TableMeta table, boolean created) {
    }

    /**
     * The definition handed to an auto-CREATE.
     *
     * <p>A structure-off cycle reads tables without their index, foreign-key and comment
     * detail; building the target from that shape would silently create the table without the
     * indexes and comments structure sync normally adds — and snapshot it as converged. Re-read
     * the one table that is actually about to be created (rare: only when the target table has
     * vanished), so the CREATE is identical to what structure sync would have issued.
     */
    TableMeta completeDefinitionForCreate(TableMeta table, Connection sourceConn,
                                          SyncContext ctx) {
        if (ctx.getConfig().isSyncStructure()) {
            return table;
        }
        try {
            TableMeta full = ctx.getSourceReader().readTable(sourceConn, ctx.getSourceSchema(),
                    table.getName());
            return full != null ? full : table;
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not re-read the full definition of '{}'; creating it from the"
                    + " reduced metadata: {}", table.getName(), e.getMessage());
            return table;
        }
    }

    /**
     * Verifies that an existing target table's columns can receive the source table, unless
     * a verdict for that pair is still inside its re-verify window.
     *
     * @return false (with an error logged and added to the result) when the shape is
     *     incompatible; true when compatible or the metadata query itself could not run
     *     (the check is a safety net, so a driver that cannot answer must not block sync).
     */
    private boolean verifyShapeIfNeeded(TableMeta table, Connection targetConn, SyncContext ctx,
                                        SyncResult result, String targetTable) {
        String key = verifiedKey(ctx, targetTable);
        Long verifiedAt = verifiedTables.get(key);
        if (verifiedAt != null
                && System.currentTimeMillis() - verifiedAt < shapeReverifyMs()) {
            return true;
        }
        String schema = ctx.getTargetSchema();
        if (schema != null && schema.isBlank()) {
            schema = null;
        }
        String reason;
        try {
            reason = TargetTableVerifier.verify(targetConn, schema, targetTable, table,
                    ctx.effectiveTargetType(), ctx.targetPreservesIdentifierCase(targetTable));
        } catch (SQLException e) {
            log.debug("Could not verify target table {} columns: {}", targetTable, e.getMessage());
            return true;
        }
        if (reason != null) {
            reason = repairMissingColumns(targetConn, ctx, table, targetTable, schema, reason);
        }
        if (reason != null) {
            log.error("Project '{}': {}", ctx.projectName(), reason);
            stateWriter.recordLog(ctx.projectId(), ObjectType.TABLE, table.getName(),
                    ChangeType.ERROR, reason, false, 0);
            result.addError(table.getName() + ": " + reason);
            return false;
        }
        warnAboutExtraNotNullColumns(targetConn, ctx, table, targetTable, schema);
        verifiedTables.put(key, System.currentTimeMillis());
        return true;
    }

    /**
     * Names target columns that no insert can fill — as a warning, never a block.
     *
     * <p>A {@code BEFORE INSERT} trigger can fill such a column (a DBA-maintained audit
     * column is the usual shape), and that deployment syncs fine today. Blocking would stop
     * working syncs to catch broken ones, so the hint rides along in the log — once per table
     * per process, because this runs right before the verdict is cached — and the inserts
     * themselves stay the judge.
     */
    private void warnAboutExtraNotNullColumns(Connection targetConn, SyncContext ctx,
                                              TableMeta table, String targetTable, String schema) {
        try {
            List<String> extras = TargetTableVerifier.extraNotNullColumnsWithoutDefault(
                    targetConn, schema, targetTable, table, ctx.effectiveTargetType(),
                    ctx.targetPreservesIdentifierCase(targetTable));
            if (!extras.isEmpty()) {
                log.warn("Project '{}': target table {} has column(s) {} declared NOT NULL with"
                        + " no default that the source does not provide; inserts that omit them"
                        + " fail unless a trigger fills them. Drop them, give them a default, or"
                        + " add them to the source table.",
                        ctx.projectName(), targetTable, String.join(", ", extras));
            }
        } catch (SQLException e) {
            log.debug("Could not inspect extra columns of target table {}: {}",
                    targetTable, e.getMessage());
        }
    }

    /**
     * Adds the source columns a pre-existing target table lacks, then re-checks the shape.
     *
     * <p>Without this the shape check is a dead end for a table the structure phase never sees:
     * the structural diff compares the source against its snapshot, so a target table altered
     * behind Jync's back (or created by an older version) shows no diff, and the data phase
     * reported the same missing column every cycle while the advice it printed — "let structure
     * sync recreate it" — was something structure sync never did: it only issues CREATE, which
     * an existing table rejects.
     *
     * <p>Only additive repairs are attempted. A wrong type or a {@code GENERATED ALWAYS}
     * identity column keeps its reason and stays the user's call. With structure sync off
     * nothing is touched at all: the point of that switch is that Jync does not modify the
     * target's schema.
     *
     * @return null when the table is now compatible, otherwise the remaining reason
     */
    private String repairMissingColumns(Connection targetConn, SyncContext ctx, TableMeta table,
                                        String targetTable, String schema, String reason) {
        boolean structureOn = ctx.getConfig().isSyncStructure();
        if (!structureOn && !ctx.getConfig().isCdcAutoAddColumns()) {
            // Structure sync off AND the auto-add switch off: "Jync does not alter the target
            // schema" is the semantics the operator chose; the shape error stays theirs.
            return reason;
        }
        try {
            // With structure sync the full column diff may be applied (it is the switch that
            // owns schema changes); with only the auto-add switch, stay in the safe subset.
            List<String> added = structureSync.addMissingColumns(targetConn, ctx, targetTable,
                    table, !structureOn);
            if (added.isEmpty()) {
                // 没有缺列可补（类型不符、身份列不合规之类），原判不变。
                return reason;
            }
            List<String> defaultNotices = ctx.getTargetDialect().omittedDefaultNotices(
                    table, ctx.effectiveSourceType(), added);
            stateWriter.recordLog(ctx.projectId(), ObjectType.COLUMN, table.getName(),
                    ChangeType.CREATE, StructureSyncService.appendNotices(
                            "Added missing column(s) " + String.join(", ", added)
                                    + " to " + targetTable, defaultNotices), true, 0);
        } catch (SQLException e) {
            log.warn("Project '{}': could not add the missing column(s) of {}: {}",
                    ctx.projectName(), targetTable, e.getMessage());
            return reason + " (adding the missing column(s) failed: " + e.getMessage() + ")";
        }
        return describeShapeBlocker(targetConn, schema, table, targetTable, ctx);
    }

    /** Re-reads the verdict after a repair attempt; null means the table is usable now. */
    private String describeShapeBlocker(Connection targetConn, String schema, TableMeta table,
                                        String targetTable, SyncContext ctx) {
        try {
            return TargetTableVerifier.verify(targetConn, schema, targetTable, table,
                    ctx.effectiveTargetType(), ctx.targetPreservesIdentifierCase(targetTable));
        } catch (SQLException e) {
            // 复核不了就以「可用」论处：这是安全网，驱动答不上来不该拦住同步。
            log.debug("Could not re-verify target table {} columns: {}", targetTable,
                    e.getMessage());
            return null;
        }
    }

    /**
     * A verdict is about one concrete target table, so the target schema is part of the key:
     * the same table name in another schema is another table. Without it, pointing the project
     * at a different schema reuses a verdict the verifier never issued for that table, and the
     * shape check — the repair path included — is skipped there until the process restarts.
     */
    private static String verifiedKey(SyncContext ctx, String targetTable) {
        String schema = ctx.getTargetSchema();
        String schemaPart = schema == null || schema.isBlank()
                ? "" : schema.toUpperCase(Locale.ROOT);
        // A verdict belongs to one concrete target endpoint, not just a project id: editing
        // the target connection in place must not reuse a ten-minute-old shape verdict for
        // the new database.
        DatabaseConfig target = ctx.getTargetConfig();
        String endpoint = target == null ? "none"
                : target.getId() + "@"
                        + (target.getUpdatedAt() == null ? "" : target.getUpdatedAt().toString())
                        + "@" + String.valueOf(target.getHost())
                        + ":" + String.valueOf(target.getPort())
                        + "/" + String.valueOf(target.getDatabaseName())
                        + "/" + Integer.toHexString(String.valueOf(target.getCustomUrl()).hashCode());
        return ctx.projectId() + ":" + endpoint + ":" + schemaPart + ":"
                + ctx.targetTableKey(targetTable);
    }

    /**
     * Drops the cached shape verdict for a table whose data sync just failed.
     *
     * <p>The verdict says "verified once", not "verified now": an administrator migration that
     * drops a column afterwards leaves it true only in the cache. Without this eviction the
     * table fails on the same JDBC error every cycle and the missing-column repair — the point
     * of the shape check when structure sync is on — never runs again until restart. The cost
     * is one extra {@code getColumns} on the next cycle, and only for a table that is already
     * failing.
     */
    private void forgetVerifiedShape(SyncContext ctx, TableMeta table) {
        verifiedTables.remove(verifiedKey(ctx,
                ctx.getConfig().targetTableName(table.getName())));
    }

    /**
     * Names, once per process, every selected keyed table whose FULL_COMPARE cycle is too
     * much: over the row cap, or too heavy for the task's current poll interval.
     *
     * <p>Advisory only: scheduling and the data phase are untouched. Keyless tables are
     * skipped because recurring FULL_COMPARE on them is skipped after the one-time seed.
     */
    private void warnOversizedFullCompareTables(DatabaseMeta sourceMeta, SyncContext ctx) {
        if (!ctx.getConfig().isSyncData()
                || ctx.getConfig().getCaptureStrategyOrDefault().isLogCdc()) {
            // These advisories describe recurring polling cycles; a log-CDC baseline or a
            // structure-only project never runs them.
            return;
        }
        boolean projectFullCompare = ctx.getConfig().getCaptureStrategyOrDefault()
                == CaptureStrategy.FULL_COMPARE;
        long limit = properties.getFullCompareMaxRows();
        long intervalMs = FullCompareLoadEstimator.effectiveIntervalMs(
                ctx.getConfig(), properties.getPollInterval());
        for (TableMeta table : sourceMeta.getTables()) {
            if (!ctx.getConfig().includesTable(table.getName())
                    || !table.hasPrimaryKey()
                    || table.getApproximateRowCount() == null) {
                continue;
            }
            long rows = table.getApproximateRowCount();
            CursorStrategy resolved = projectFullCompare ? null
                    : cursorResolver.resolve(table, ctx.getConfig());
            if (resolved != null && resolved.getKind() == CursorStrategy.Kind.IDENTITY) {
                warnUnverifiedAutoIdentity(ctx, table, resolved);
            }
            boolean fullCompare = projectFullCompare
                    || (resolved != null
                        && resolved.getKind() == CursorStrategy.Kind.FULL_COMPARE);
            boolean rowScn = resolved != null
                    && resolved.getKind() == CursorStrategy.Kind.ROW_SCN;
            if (rowScn) {
                String key = ctx.projectId() + ":"
                        + table.getName().toUpperCase(java.util.Locale.ROOT) + ":rowscn";
                if (warnedOversizedFullCompare.add(key)) {
                    log.warn("Project '{}' polls table '{}' ({} rows) through ORA_ROWSCN:"
                                    + " every cycle runs MAX(ORA_ROWSCN) and an unindexable"
                                    + " window, i.e. two full scans. A TIMESTAMP cursor or log"
                                    + " CDC avoids that load.",
                            ctx.projectName(), table.getName(), rows);
                }
                continue;
            }
            if (!fullCompare) {
                continue;
            }
            boolean overCap = rows > limit;
            if (!overCap && !FullCompareLoadEstimator.isHeavy(rows, intervalMs)) {
                continue;
            }
            // The reason is part of the key: a table first named as merely heavy should be
            // named again if it later crosses the cap.
            String key = ctx.projectId() + ":"
                    + table.getName().toUpperCase(java.util.Locale.ROOT)
                    + (overCap ? ":over" : ":heavy");
            if (!warnedOversizedFullCompare.add(key)) {
                continue;
            }
            long recommendedMs = FullCompareLoadEstimator.recommendedIntervalMs(rows);
            if (overCap) {
                log.warn("Project '{}' uses FULL_COMPARE and table '{}' has about {} rows,"
                                + " over the {} row cap; at the current {} ms interval each"
                                + " cycle reads the whole table. Suggested interval: at least"
                                + " {} ms. Use incremental polling or log CDC, or raise"
                                + " sync.full-compare-max-rows if that load is intended.",
                        ctx.projectName(), table.getName(), rows, limit, intervalMs,
                        recommendedMs);
            } else {
                log.warn("Project '{}' uses FULL_COMPARE and table '{}' has about {} rows;"
                                + " at the current {} ms interval each cycle reads and writes"
                                + " the whole table. Suggested interval: at least {} ms."
                                + " Consider incremental polling or log CDC.",
                        ctx.projectName(), table.getName(), rows, intervalMs, recommendedMs);
            }
        }
    }

    /**
     * Warns once when the auto-resolver took a single numeric primary key as the incremental
     * cursor but the column is not flagged auto-increment. The key is only guaranteed
     * monotonic when the database generates it; an application-assigned/non-monotonic id
     * misses rows inserted below the watermark until the row-count audit reloads the table.
     * Advisory only: auto-selection stays for compatibility (Oracle sequences are not
     * reported as auto-increment), and an explicit cursor column in the project silences it.
     */
    private void warnUnverifiedAutoIdentity(SyncContext ctx, TableMeta table,
                                            CursorStrategy strategy) {
        List<String> pk = table.getPrimaryKeys();
        if (pk == null || pk.size() != 1 || strategy.getColumn() == null
                || !pk.get(0).equalsIgnoreCase(strategy.getColumn())) {
            return;                  // not the single-PK identity fallback
        }
        String configured = ctx.getConfig() == null ? null
                : ctx.getConfig().cursorColumnFor(table.getName());
        if (configured != null && !configured.isBlank()) {
            return;                  // explicitly chosen by the operator
        }
        ColumnMeta column = table.getColumns().stream()
                .filter(c -> c.getName() != null
                        && c.getName().equalsIgnoreCase(strategy.getColumn()))
                .findFirst().orElse(null);
        if (column == null || column.isAutoIncrement()) {
            return;
        }
        String key = ctx.projectId() + ":"
                + table.getName().toUpperCase(java.util.Locale.ROOT) + ":identity";
        if (warnedOversizedFullCompare.add(key)) {
            log.warn("Project '{}' uses the single numeric primary key '{}' of table '{}' as"
                            + " its incremental cursor, but the column is not flagged"
                            + " auto-increment. If the source assigns non-monotonic ids, rows"
                            + " inserted below the watermark are missed until the row-count"
                            + " audit reloads the table. Verify monotonicity, set an explicit"
                            + " cursor column, or use log-based CDC.",
                    ctx.projectName(), strategy.getColumn(), table.getName());
        }
    }

    /**
     * Says once per table why "同步删除" cannot run for it.
     *
     * <p>{@link DataSyncService#deletionDetectionSkipReason} answers with the reason or null;
     * the first non-null answer becomes a WARN and one change-log entry, so the skip is
     * visible both in the log and on the audit page without repeating every poll.
     */

    /**
     * The per-table deletion scan, shared by the normal path and the "row reload skipped but
     * deletes still apply" path. Deletes are matched by primary key, not by the cursor, so a
     * table whose cursor cannot drive an incremental window still knows which target rows the
     * source no longer has.
     */
    private int syncDeletionsForTable(Connection sourceConn, Connection targetConn,
                                      TableMeta table, SyncContext ctx,
                                      DataSyncService.TableSyncResult tableResult,
                                      SyncResult result) {
        if (ctx.isCdcRepairRun() || !ctx.getConfig().isSyncDeletes()) {
            return 0;
        }
        warnIfDeletionsAreSkipped(ctx, table);
        try {
            int deleted = dataSync.syncDeletions(sourceConn, targetConn, table, ctx);
            if (deleted > 0) {
                // The per-table result is what advanceCursor reads, and its "deletes count as
                // a delivered change" branch is the only way a delete-only cycle moves the
                // table's 上次同步. The aggregate cannot stand in for it.
                tableResult.countDeletes(deleted);
            }
            return deleted;
        } catch (SQLException e) {
            log.warn("Deletion sync failed for {}: {}", table.getName(), e.getMessage());
            result.addError(table.getName() + " (deletes): " + e.getMessage());
            return 0;
        }
    }

    private void warnIfDeletionsAreSkipped(SyncContext ctx, TableMeta table) {
        String reason = dataSync.deletionDetectionSkipReason(table, ctx.getConfig());
        if (reason == null) {
            return;
        }
        String key = ctx.projectId() + ":" + table.getName().toUpperCase(java.util.Locale.ROOT);
        if (!warnedDeletionSkips.add(key)) {
            return;
        }
        String detail = "Deletion sync for " + table.getName() + " is skipped: " + reason
                + ". Rows deleted at the source stay on the target. Raise"
                + " sync.full-compare-max-rows if the table is small enough for an in-memory"
                + " comparison, raise sync.delete-compare-max-rows to compare it one key page"
                + " at a time (one extra full scan of the target per cycle), or use log-based"
                + " CDC, which carries deletes.";
        log.warn("Project '{}': {}", ctx.projectName(), detail);
        // INFO, success=true: nothing failed — the operator's configuration just cannot
        // deliver deletes for this table, and that belongs on the record.
        stateWriter.recordLog(ctx.projectId(), ObjectType.DATA, table.getName(),
                ChangeType.INFO, detail, true, 0);
    }

    /** Synchronizes rows for every selected table, one table at a time. */
    private void syncData(DatabaseMeta sourceMeta, Connection sourceConn, Connection targetConn,
                          SyncContext ctx, SyncResult result, Set<String> blockedTables,
                          ContentAuditService.CycleBudget auditBudget)
            throws SQLException {
        // CDC 项目的数据只允许从基线全量 + binlog 回放两条路进目标库:常规轮询周期若也
        // 跑数据阶段,会和流式回放双写同一张表,DELETE 语义直接冲突(B6/B8)。
        CaptureStrategy strategy = ctx.getConfig().getCaptureStrategyOrDefault();
        // 定向修复是第三条允许写数据的路径:它重建并重灌的正是被删掉的那张表,不写就
        // 没有任何东西能把丢失的行补回来。名单之外的走查仍被 readSourceMetadata 挡在外面。
        if (strategy.isLogCdc() && !ctx.isCdcBaselineRun() && !ctx.isCdcRepairRun()) {
            log.info("Project {} uses {} capture; skipping polling data phase",
                    ctx.getProject() == null ? "?" : ctx.getProject().getId(), strategy);
            return;
        }
        // Scoped to the tables this cycle actually writes, so persistent per-table toggles
        // (SQL Server) cannot touch unrelated tables in a shared target database.
        List<String> toggledTables = ctx.getConfig().isDisableTargetConstraints()
                ? sourceMeta.getTables().stream()
                        .filter(t -> ctx.getConfig().includesTable(t.getName()))
                        .map(t -> ctx.getConfig().targetTableName(t.getName()))
                        .collect(java.util.stream.Collectors.toList())
                : List.of();
        List<String> disableStatements = ctx.getConfig().isDisableTargetConstraints()
                ? ctx.getTargetDialect().getConstraintToggleStatements(
                        ctx.getTargetSchema(), toggledTables, true)
                : List.of();
        // SQL Server's NOCHECK is persistent table state: record what is about to be disabled
        // BEFORE doing it. If that record cannot be written, do not disable at all — an
        // unrecorded crash would leave foreign keys off with no way to know which tables.
        boolean persistentToggle = ctx.effectiveTargetType() == DatabaseType.SQLSERVER
                && !toggledTables.isEmpty() && !disableStatements.isEmpty();
        if (persistentToggle && constraintStates != null) {
            try {
                constraintStates.begin(ctx.projectId(),
                        ctx.getTargetConfig() == null ? null : ctx.getTargetConfig().getId(),
                        ctx.getTargetSchema(), toggledTables);
            } catch (RuntimeException e) {
                log.error("Could not record disabled constraints for project '{}'; keeping"
                        + " foreign-key enforcement on for this cycle: {}",
                        ctx.projectName(), e.toString());
                disableStatements = List.of();
            }
        }
        boolean constraintsDisabled = !disableStatements.isEmpty();
        // The handles the loop actually uses. A table whose statement is cancelled replaces
        // them (see reopenIfClosed), so they are variables rather than the parameters. The
        // cycle's own try-with-resources closes only the original borrows, so any replacement
        // is tracked here and closed when the data phase ends.
        Connection source = sourceConn;
        Connection target = targetConn;
        List<Connection> replacements = new ArrayList<>();
        for (String sql : disableStatements) {
            // Per table, best effort: one table the target refuses must not leave the rest
            // with foreign keys enforced during the load.
            new DdlExecutor(target).executeQuietly(sql);
        }

        // 目标端表清单每周期只读一次：命中的表跳过每轮一次的幂等 CREATE（那是一批注定被
        // 目标库拒绝的 DDL 往返）。清单本身读不出来时置空，退回到逐表 CREATE 的老路。
        // 读取必须留在下面的 try 之内：它只声明 SQLException，驱动抛出的未检查异常若在
        // try 之外穿出，恢复约束的 finally 就永远不执行，连接会带着 NOCHECK 回到池里。
        Set<String> knownTargetTables = null;
        Throwable primaryFailure = null;
        try {
            try {
                knownTargetTables = java.util.concurrent.ConcurrentHashMap.newKeySet();
                List<String> listedTargets = ctx.getTargetReader()
                        .listTableNames(target, ctx.getTargetSchema());
                TargetTableCaseResolver.pinFromListing(ctx, listedTargets,
                        sourceMeta.getTables().stream().map(TableMeta::getName).toList());
                for (String name : listedTargets) {
                    knownTargetTables.add(ctx.existingTargetTableKey(name));
                }
            } catch (SQLException e) {
                log.debug("Could not list target tables for project '{}'; falling back to per-table"
                        + " idempotent CREATE: {}", ctx.projectName(), e.getMessage());
                knownTargetTables = null;
            }

            // One batched read of the cycle's cursor state instead of one SELECT per table;
            // the structure phase (and its created-table progress resets) already ran.
            java.util.Map<String, SyncProgress> progressByTable =
                    new java.util.concurrent.ConcurrentHashMap<>();
            java.util.Map<String, SyncProgress> loaded =
                    stateWriter.loadProgressByTable(ctx.projectId());
            if (loaded != null) {
                progressByTable.putAll(loaded);
            }

            stateWriter.beginCycle();
            List<TableMeta> orderedTables =
                    orderedTablesForData(sourceMeta.getTables(), ctx);
            java.util.Set<String> ambiguousCaseNames =
                    caseAmbiguousTableNames(sourceMeta.getTables(), ctx);
            int maxAudits = properties.getRowCountAuditMaxTablesPerCycle();
            if (maxAudits > 0 && ctx.projectId() != null && !orderedTables.isEmpty()) {
                int size = orderedTables.size();
                int start = Math.floorMod(
                        rowAuditRotation.getOrDefault(ctx.projectId(), 0), size);
                java.util.Set<String> names = new java.util.HashSet<>();
                for (int i = 0; i < Math.min(maxAudits, size); i++) {
                    names.add(orderedTables.get((start + i) % size).getName());
                }
                rowAuditThisCycle.put(ctx.projectId(), names);
                rowAuditRotation.put(ctx.projectId(), (start + names.size()) % size);
            } else if (ctx.projectId() != null) {
                rowAuditThisCycle.remove(ctx.projectId());
            }
            int concurrentTables = effectiveTableConcurrency(ctx);
            List<TableMeta> selectedForConcurrency = sourceMeta.getTables().stream()
                    .filter(t -> ctx.getConfig().includesTable(t.getName()))
                    .toList();
            if (concurrentTables > 1 && !hasUnresolvedForeignKeys(selectedForConcurrency)
                    && syncTablesConcurrently(selectedForConcurrency, ctx, result, blockedTables,
                            knownTargetTables, auditBudget, concurrentTables, progressByTable,
                            ambiguousCaseNames)) {
                return;
            }
            // Parent-first order is derived from the source foreign-key dictionary; a data-only
            // cycle reads that dictionary only when the target loads with its constraints
            // enforced (see readSourceMetadata). Otherwise every table has zero foreign keys
            // and this sort degrades to the source listing order, which is harmless there.
            for (TableMeta table : orderedTables) {
                // A previous table may have taken its connection with it, and the next table
                // would then fail in milliseconds with "Connection is closed" rather than a
                // reason of its own.
                source = reopenIfClosed(source, ctx.getSourceConfig(), "source", ctx,
                        replacements);
                Connection previousTarget = target;
                target = reopenIfClosed(target, ctx.getTargetConfig(), "target", ctx,
                        replacements);
                if (target != previousTarget && constraintsDisabled && !persistentToggle) {
                    // Session-scoped toggles (MySQL FOREIGN_KEY_CHECKS=0) belong to the old
                    // handle; the replacement must re-disable before the next table, or it
                    // silently runs with constraints enforced.
                    for (String sql : disableStatements) {
                        new DdlExecutor(target).executeQuietly(sql);
                    }
                }
                // Backstop for tables that write nothing (empty result) yet still take time:
                // deep write paths renew at every commit, but a table with no commits reaches
                // none, so renew once per table as well. A failed renewal throws and aborts the
                // whole cycle; processed tables keep their advanced cursors and the rest are
                // picked up by whichever instance holds the lock next.
                ctx.requireLease();
                try {
                    syncOneTable(table, source, target, ctx, result, blockedTables,
                            knownTargetTables, auditBudget, progressByTable, ambiguousCaseNames);
                } catch (StopRequestedException | LockLostException | PoolContentionException e) {
                    // Not a table failure: the whole cycle must stop here (a pool that ran
                    // dry mid-table defers the run, it does not fail the table).
                    FullLoadActivity.removeLive(ctx.projectId(), table.getName());
                    throw e;
                } catch (RuntimeException e) {
                    // A mapping or dialect defect on one table must not stop every table after
                    // it. On a hundred-table database one bad table would otherwise turn into a
                    // whole-project outage. Structure sync already isolates per-object failures;
                    // the data phase gets the same contract.
                    String msg = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
                    log.error("Data sync failed for table '{}' in project '{}': {}",
                            table.getName(), ctx.projectName(), msg, e);
                    result.addError(table.getName() + ": " + msg);
                    stateWriter.recordLog(ctx.projectId(), ObjectType.DATA, table.getName(),
                            ChangeType.ERROR, msg, false, 0);
                    forgetVerifiedShape(ctx, table);
                    FullLoadActivity.removeLive(ctx.projectId(), table.getName());
                }
            }
        } catch (SQLException | RuntimeException | Error e) {
            primaryFailure = e;
            throw e;
        } finally {
            // A metadata-DB failure while flushing cursor advances must not skip the
            // constraint restore and connection cleanup below: leaving foreign-key checks
            // disabled on a pooled connection is far worse than replaying a window.
            RuntimeException advanceFailure = null;
            try {
                // One commit for the whole data phase's cursor advances (workers flush their
                // own in syncTableTask); safe here exactly as the per-row commits were.
                stateWriter.flushAdvances();
            } catch (RuntimeException e) {
                advanceFailure = e;
            }
            try {
                if (constraintsDisabled) {
                    // Restore enforcement, even when a table failed part-way through, and table
                    // by table: a driver abandons the rest of a multi-statement batch on the
                    // first failure, so one bad table must not leave every later table with
                    // checks off. The target may be the very connection that was retired, and
                    // the toggles are persistent table state rather than session state, so a
                    // fresh handle can and must still restore them.
                    try {
                        target = reopenIfClosed(target, ctx.getTargetConfig(), "target", ctx,
                                replacements);
                    } catch (SQLException | RuntimeException e) {
                        log.error("Could not open a target connection to restore constraints for"
                                + " project '{}': {}", ctx.projectName(), e.getMessage());
                    }
                    // This must not be quiet: a failed re-enable would return the connection to
                    // the pool with checks still off, so the next borrower (this app's next
                    // cycle, or any other client of the pool) would silently skip foreign-key
                    // enforcement.
                    DdlExecutor executor = new DdlExecutor(target);
                    String failed = null;
                    for (String sql : ctx.getTargetDialect().getConstraintToggleStatements(
                            ctx.getTargetSchema(), toggledTables, false)) {
                        try {
                            executor.execute(sql, false);
                        } catch (SQLException e) {
                            log.error("Could not re-enable target constraints for project '{}':"
                                    + " {}", ctx.projectName(), e.getMessage());
                            failed = e.getMessage();
                        }
                    }
                    if (failed != null) {
                        log.error("Aborting the physical connection so it cannot be recycled with"
                                + " constraint checks still disabled");
                        abortPhysicalConnection(target);
                    } else if (persistentToggle && constraintStates != null) {
                        // Only now is it safe to forget the tables: every restore statement ran.
                        try {
                            constraintStates.clear(ctx.projectId());
                        } catch (RuntimeException e) {
                            // The healer will re-run an idempotent restore; keeping the marker is
                            // safer than losing the only record of what was disabled.
                            log.warn("Could not clear the disabled-constraint marker for project"
                                    + " '{}': {}", ctx.projectName(), e.toString());
                        }
                    }
                }
            } finally {
                // Only the cycle's own try-with-resources owns the original borrows; these are
                // ours.
                for (Connection replacement : replacements) {
                    try {
                        replacement.close();
                    } catch (SQLException | RuntimeException e) {
                        log.debug("A replacement connection did not close cleanly: {}",
                                e.getMessage());
                    }
                }
            }
            if (advanceFailure != null) {
                if (primaryFailure != null) {
                    // Never replace the stop/lease-loss/SQL failure that aborted the phase:
                    // callers classify that exception to decide how the cycle is reported.
                    primaryFailure.addSuppressed(advanceFailure);
                } else {
                    throw advanceFailure;
                }
            }
        }
    }

    /** A foreign key with no referenced table cannot be ordered safely. */
    private static boolean hasUnresolvedForeignKeys(List<TableMeta> tables) {
        for (TableMeta table : tables) {
            if (table.getForeignKeys() == null) {
                continue;
            }
            for (TableMeta.ForeignKeyMeta fk : table.getForeignKeys()) {
                if (fk.getReferencedTable() == null || fk.getReferencedTable().isBlank()) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Sequential data order. Small-table-first is applied only when every selected table has
     * a reliable estimate; a missing number means the old dependency-only order is safer
     * than moving an unknown table ahead of a presumed parent.
     */
    List<TableMeta> orderedTablesForData(List<TableMeta> allTables, SyncContext ctx) {
        List<TableMeta> selected = allTables.stream()
                .filter(table -> ctx.getConfig().includesTable(table.getName()))
                .toList();
        if (hasUnresolvedForeignKeys(selected)) {
            return structureSync.sortByDependency(selected);
        }
        List<List<TableMeta>> levels = structureSync.dependencyLevels(selected);
        if (levels == null || levels.isEmpty()) {
            // Hand-built test doubles / a reader that could not produce a graph: the
            // dependency-only order is the safe fallback, not an empty data phase.
            return structureSync.sortByDependency(selected);
        }
        // Topological waves are needed even when small-table estimates are missing: the
        // legacy count-based sort puts a child with one FK alongside its parent with one FK,
        // and the source listing order can then load the child first. Sorting inside a wave
        // only changes order between tables that do not depend on each other.
        List<TableMeta> ordered = new ArrayList<>();
        for (List<TableMeta> level : levels) {
            ordered.addAll(properties.isSmallTablesFirst() ? sortedBySize(level) : level);
        }
        return ordered;
    }

    private static List<TableMeta> sortedBySize(List<TableMeta> tables) {
        List<TableMeta> copy = new ArrayList<>(tables);
        copy.sort(java.util.Comparator
                .comparing((TableMeta t) -> t.getApproximateRowCount() == null
                        ? Long.MAX_VALUE : t.getApproximateRowCount())
                .thenComparing(TableMeta::getName, String.CASE_INSENSITIVE_ORDER));
        return copy;
    }

    /**
     * Opt-in table-level concurrency. The global setting is a ceiling, further reduced by
     * the connection pool and the per-table full-load worker count; a configuration that
     * cannot fit two tables safely stays sequential instead of racing for pool seats.
     */
    private int effectiveTableConcurrency(SyncContext ctx) {
        int configured = Math.min(8, Math.max(1, properties.getMaxConcurrentTables()));
        if (configured <= 1 || ctx.getConnectionProvider() == null) {
            return 1;
        }
        int tableParallelism = ctx.getConfig().getFullLoadParallelism() == null
                ? properties.getFullLoadParallelism()
                : ctx.getConfig().getFullLoadParallelism();
        int perTable = 1 + Math.max(1, tableParallelism);
        int sourcePool = FullLoadCapacity.poolSize(properties, ctx.getSourceConfig());
        int targetPool = FullLoadCapacity.poolSize(properties, ctx.getTargetConfig());
        boolean shared = ctx.getSourceConfig() != null && ctx.getTargetConfig() != null
                && ctx.getSourceConfig().getId() != null
                && ctx.getSourceConfig().getId().equals(ctx.getTargetConfig().getId());
        // Distinct endpoints have one pool per side; a shared config has both sides plus
        // both sides of every worker in the same pool. Per-connection poolSize overrides
        // must be honored, not just the global sync.max-pool-size.
        int byPool = shared
                ? Math.max(0, (Math.min(sourcePool, targetPool) - 2) / (2 * perTable))
                : Math.max(0, Math.min((sourcePool - 1) / perTable,
                        (targetPool - 1) / perTable));
        return Math.max(1, Math.min(configured, byPool));
    }

    private boolean syncTablesConcurrently(List<TableMeta> allTables, SyncContext ctx,
                                           SyncResult result, Set<String> blockedTables,
                                           Set<String> knownTargetTables,
                                           ContentAuditService.CycleBudget auditBudget,
                                           int concurrency,
                                           java.util.Map<String, SyncProgress> progressByTable,
                                           Set<String> ambiguousCaseNames)
            throws SQLException {
        List<TableMeta> selected = allTables.stream()
                .filter(table -> ctx.getConfig().includesTable(table.getName()))
                .toList();
        List<List<TableMeta>> levels = new ArrayList<>();
        for (List<TableMeta> level : structureSync.dependencyLevels(selected)) {
            levels.add(properties.isSmallTablesFirst() ? sortedBySize(level) : level);
        }
        if (levels.isEmpty()) {
            // A mock or a reader that could not produce a graph: fall back to the caller's
            // sequential loop rather than silently reporting success with no table processed.
            return false;
        }
        log.info("Project '{}': data phase runs up to {} tables concurrently across {}"
                + " dependency waves", ctx.projectName(), concurrency, levels.size());
        ExecutorService pool = Executors.newFixedThreadPool(concurrency, runnable -> {
            Thread thread = new Thread(runnable, "table-sync-" + ctx.projectId());
            thread.setDaemon(true);
            return thread;
        });
        try {
            for (List<TableMeta> level : levels) {
                List<Future<TableOutcome>> futures = new ArrayList<>(level.size());
                for (TableMeta table : level) {
                    futures.add(pool.submit(() -> syncTableTask(table, ctx, blockedTables,
                            knownTargetTables, auditBudget, progressByTable,
                            ambiguousCaseNames)));
                }
                for (Future<TableOutcome> future : futures) {
                    TableOutcome outcome;
                    try {
                        outcome = future.get();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new StopRequestedException(
                                "Concurrent table sync interrupted for project " + ctx.projectId());
                    } catch (ExecutionException e) {
                        Throwable cause = e.getCause();
                        if (cause instanceof RuntimeException runtime) {
                            throw runtime;
                        }
                        throw new IllegalStateException("Concurrent table sync failed", cause);
                    }
                    result.mergeFrom(outcome.result());
                    if (outcome.fatal() != null) {
                        throw outcome.fatal();
                    }
                }
            }
        } finally {
            DataSyncService.stopWorkers(pool);
        }
        return true;
    }

    /** One table on its own pair of pooled connections; safe to run beside another table. */
    private TableOutcome syncTableTask(TableMeta table, SyncContext ctx,
                                       Set<String> blockedTables, Set<String> knownTargetTables,
                                       ContentAuditService.CycleBudget auditBudget,
                                       java.util.Map<String, SyncProgress> progressByTable,
                                       Set<String> ambiguousCaseNames) {
        SyncResult local = new SyncResult();
        try (Connection source = ctx.getConnectionProvider().openWaiting(ctx.getSourceConfig());
             Connection target = ctx.getConnectionProvider().openWaiting(ctx.getTargetConfig())) {
            String targetTable = ctx.getConfig().targetTableName(table.getName());
            boolean constraintsToggled =
                    DataSyncService.disableWorkerConstraints(target, ctx, targetTable);
            try {
                ctx.requireLease();
                syncOneTable(table, source, target, ctx, local, blockedTables,
                        knownTargetTables, auditBudget, progressByTable, ambiguousCaseNames);
                stateWriter.flushAdvances();
                return new TableOutcome(local, null);
            } finally {
                if (constraintsToggled) {
                    DataSyncService.restoreWorkerConstraints(target, ctx, targetTable);
                }
            }
        } catch (StopRequestedException | LockLostException | PoolContentionException e) {
            stateWriter.discardPendingAdvances();
            FullLoadActivity.removeLive(ctx.projectId(), table.getName());
            return new TableOutcome(local, e);
        } catch (SQLException | RuntimeException e) {
            stateWriter.discardPendingAdvances();
            String msg = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            log.error("Data sync failed for table '{}' in project '{}': {}",
                    table.getName(), ctx.projectName(), msg, e);
            local.addError(table.getName() + ": " + msg);
            stateWriter.recordLog(ctx.projectId(), ObjectType.DATA, table.getName(),
                    ChangeType.ERROR, msg, false, 0);
            forgetVerifiedShape(ctx, table);
            FullLoadActivity.removeLive(ctx.projectId(), table.getName());
            return new TableOutcome(local, null);
        }
    }

    private record TableOutcome(SyncResult result, RuntimeException fatal) {
    }

    /**
     * Returns the handle to use for this side of the cycle, reopening it if the pool retired it.
     *
     * <p>A failed statement can take its connection with it: HikariCP evicts any connection
     * whose statement threw a {@link java.sql.SQLTimeoutException} — which is what a copy that
     * runs past {@code sync.query-timeout-seconds} produces — or SQLState {@code 08}, and every
     * later call on the borrowed handle then answers with {@code "Connection is closed"}. The
     * cycle holds one handle per side for every table, so without this replacement one slow
     * table files an ERROR row for each table after it: a real five-minute failure buried under
     * a burst of identical connection errors, all cleared by the next cycle's fresh borrow.
     *
     * <p>A replacement is borrowed here rather than by the cycle, so it is added to
     * {@code replacements} for the caller to close when the data phase ends.
     */
    private Connection reopenIfClosed(Connection conn, DatabaseConfig config, String side,
                                      SyncContext ctx, List<Connection> replacements)
            throws SQLException {
        boolean closed;
        try {
            closed = conn.isClosed();
        } catch (SQLException | RuntimeException e) {
            // A handle too broken to answer isClosed cannot be used either.
            closed = true;
        }
        if (!closed) {
            return conn;
        }
        log.warn("Project '{}': the {} connection was closed during the cycle; opening a new one"
                + " for the remaining tables", ctx.projectName(), side);
        try {
            conn.close();
        } catch (SQLException | RuntimeException ignored) {
            // Already released by the pool; nothing left to close.
        }
        Connection replacement = dataSourceManager.getConnectionOrDefer(config);
        replacements.add(replacement);
        return replacement;
    }

    /**
     * Kills the underlying physical connection of a pooled handle ({@code Connection.abort},
     * JDBC 4.1). A pooled proxy's {@code close()} would normally recycle it; an aborted
     * handle is detected dead on recycle and evicted instead of being handed out again.
     */
    private void abortPhysicalConnection(Connection conn) {
        try {
            conn.abort(Runnable::run);
        } catch (SQLException | RuntimeException abortError) {
            log.error("Aborting the poisoned connection also failed: {}",
                    abortError.getMessage());
        }
    }

    /**
     * Whether a stored watermark now belongs to a different effective cursor column. A
     * project-level priority change is applied lazily this way: only tables whose resolution
     * actually moved reload, and only when their turn in the cycle arrives. Log-CDC and
     * non-incremental strategies never trigger it.
     */
    static boolean cursorColumnChanged(SyncProgress progress, CursorStrategy strategy,
                                       SyncConfig config) {
        boolean priorityConfigured = config.getCursorColumnPriority() != null
                && !config.getCursorColumnPriority().isEmpty();
        return !config.getCaptureStrategyOrDefault().isLogCdc()
                && strategy.isIncremental()
                && progress.getLastSyncValue() != null
                // A null cursorColumn is a legacy row from before the column was recorded.
                // Without a project priority there is nothing to distinguish it from the old
                // behavior, so leave it alone; once the user chooses a priority, re-baseline
                // rather than risk comparing two different value domains.
                && (progress.getCursorColumn() == null
                        ? priorityConfigured
                        : !progress.getCursorColumn().equalsIgnoreCase(strategy.getColumn()));
    }

    /** Selected source tables whose names collide ignoring case. */
    private static Set<String> caseAmbiguousTableNames(List<TableMeta> tables, SyncContext ctx) {
        if (tables == null || tables.size() < 2) {
            return Set.of();
        }
        List<String> selected = new ArrayList<>();
        for (TableMeta table : tables) {
            if (table != null && table.getName() != null
                    && (ctx.getConfig() == null || ctx.getConfig().includesTable(table.getName()))) {
                selected.add(table.getName());
            }
        }
        Set<String> ambiguous = new HashSet<>();
        for (int i = 0; i < selected.size(); i++) {
            for (int j = i + 1; j < selected.size(); j++) {
                if (selected.get(i).equalsIgnoreCase(selected.get(j))) {
                    ambiguous.add(selected.get(i));
                    ambiguous.add(selected.get(j));
                }
            }
        }
        return ambiguous;
    }

    private void syncOneTable(TableMeta table, Connection sourceConn, Connection targetConn,
                              SyncContext ctx, SyncResult result, Set<String> blockedTables,
                              Set<String> knownTargetTables,
                              ContentAuditService.CycleBudget auditBudget,
                              java.util.Map<String, SyncProgress> progressByTable,
                              Set<String> ambiguousCaseNames) {
        long tableStart = System.currentTimeMillis();
        // The cycle's batched read; only a table first seen mid-cycle hits the repository.
        SyncProgress progress = progressByTable.get(table.getName());
        if (progress == null && !ambiguousCaseNames.contains(table.getName())) {
            // Case-sensitive miss: stored row and source metadata normally agree, but on a
            // case-sensitive store an odd casing must reuse the row, not create a second one.
            // Skip this fallback when the source has two selected tables differing only by
            // case: aliasing their progress would make one inherit the other's
            // initialLoadDone flag and cursor.
            SyncProgress ignoreCase = null;
            for (java.util.Map.Entry<String, SyncProgress> entry : progressByTable.entrySet()) {
                if (entry.getKey().equalsIgnoreCase(table.getName())) {
                    if (ignoreCase != null) {
                        ignoreCase = null;
                        break;
                    }
                    ignoreCase = entry.getValue();
                }
            }
            progress = ignoreCase;
            if (progress != null) {
                progressByTable.put(table.getName(), progress);
            }
        }
        if (progress == null) {
            progress = stateWriter.loadOrCreateProgress(ctx.projectId(), table.getName());
            progressByTable.put(table.getName(), progress);
        }
        CursorStrategy strategy = cursorResolver.resolve(table, ctx.getConfig());
        if (strategy.getKind() == CursorStrategy.Kind.NONE
                && table.getApproximateRowCount() == null) {
            // The resolver fell through every cursor candidate and stopped at the step whose
            // answer depends on the table's size — which this cycle did not fetch, because
            // nothing else reads it (see readSourceMetadata). Pay the catalog round trip for
            // this one table and let the resolver decide again: without it a small keyless
            // table is parked as "size unknown, too large to compare" and never re-read,
            // where before it was fully compared every cycle.
            try {
                table.setApproximateRowCount(ctx.getSourceReader()
                        .estimateRowCount(sourceConn, ctx.getSourceSchema(), table.getName()));
                strategy = cursorResolver.resolve(table, ctx.getConfig());
            } catch (SQLException e) {
                log.debug("Row estimate failed for {}: {}", table.getName(), e.getMessage());
            }
        }

        // A project-level cursor-priority change can move a table to a different column
        // without touching its stored progress. The old watermark belongs to the old column
        // and must never be compared against the new one, so re-baseline lazily here: only
        // tables whose effective column actually changed pay for a full reload, and only
        // when their turn comes. CDC never takes this path (its cursor list is ignored).
        if (cursorColumnChanged(progress, strategy, ctx.getConfig())) {
            log.info("Project '{}': cursor column of {} changed from {} to {}; reloading this table",
                    ctx.projectName(), table.getName(), progress.getCursorColumn(),
                    strategy.getColumn());
            // clearCursor, not forceReload: the target may be populated, and re-arming
            // initialLoadDone would also re-arm truncateBeforeInitialLoad and the keyless
            // full-load refusal. This is the same contract the per-table override uses.
            progress = stateWriter.clearCursor(progress);
        }

        // 目标表可能被手动删除了，或者快照与实际状态不同步。
        // 在开始数据同步前确认一下，缺失就用源表结构建一张，避免后续 upsert 整批失败。
        // The returned definition is the one the CREATE actually used: a structure-off cycle
        // read the reduced shape, so the deferred-index step below would otherwise see no
        // indexes and silently build none.
        EnsuredTarget ensured = ensureTargetTableExists(table, sourceConn, targetConn, ctx, result,
                knownTargetTables);
        if (ensured == null) {
            return;
        }
        table = ensured.table();
        if (!ensured.created()) {
            // One-time backfill for targets created before comment sync existed. The service
            // keeps a per-process set, so this is not repeated on every poll.
            structureSync.ensureExistingTableComments(targetConn, table, ctx);
        }
        // 修复周期里,目标表可能仍存在(重建后被空表顶替,或者删除与修复之间被手工
        // 重建):它上面的游标一律不可信,必须从零重灌,和 polling 重建表后的行为一致。
        if (ensured.created() || ctx.isCdcRepairRun()) {
            // The target table Jync just built holds nothing, so the stored progress describes
            // a target that no longer exists: rows below the cursor are missing and an
            // incremental window never looks back. Start this table over as a first load —
            // which also files its rows as inserts instead of falling into the phase heuristic
            // reserved for revisions.
            log.info("Resetting the progress of {} so it is loaded from scratch ({})",
                    ctx.getConfig().targetTableName(table.getName()),
                    ensured.created() ? "the target table was created this cycle"
                            : "targeted repair");
            progress = stateWriter.forceReload(progress);
        }

        boolean firstLoad = progress.getInitialLoadDone() == null || !progress.getInitialLoadDone();
        // A manual one-table reload must produce the source's current contents, not a union
        // with rows deleted at the source since the last load. The automatic repair path
        // leaves the flag false: its target table was just recreated empty.
        if (firstLoad && (ctx.getConfig().isTruncateBeforeInitialLoad()
                || ctx.isForceTruncateBeforeLoad())) {
            try {
                dataSync.truncateTarget(targetConn, table, ctx);
            } catch (SQLException e) {
                // 清空失败就不能继续装数据：旧行会和新数据混在一起，用户要求清掉的内容
                // 悄悄留下了。游标不动，下一轮重试整张表。
                String msg = "Truncate before initial load failed: " + e.getMessage();
                log.error("{}: {}", table.getName(), msg);
                result.addError(table.getName() + ": " + msg);
                stateWriter.recordLog(ctx.projectId(), ObjectType.DATA, table.getName(),
                        ChangeType.ERROR, msg, false, 0);
                return;
            }
        }

        if (firstLoad) {
            // Persist the statistics estimate before the load starts: waiting for
            // advanceCursor would leave the running load without a percentage until it
            // finished. Missing statistics stay null; no COUNT(*) is issued here.
            Long estimate = dataSync.statisticsRowEstimate(table, sourceConn, ctx);
            if (!java.util.Objects.equals(progress.getFullLoadTotalRows(), estimate)) {
                try {
                    SyncProgress updated = stateWriter.recordFullLoadEstimate(progress, estimate);
                    if (updated != null) {
                        progress = updated;
                    }
                } catch (RuntimeException e) {
                    // The estimate only feeds a progress bar; a metadata-store hiccup must
                    // not abort the actual load.
                    log.warn("Project '{}': could not store the full-load estimate for {}: {}",
                            ctx.projectName(), table.getName(), e.toString());
                }
            }
        }

        // 游标只能证明"我们读到哪儿了"，证明不了"目标真的收到了"。定期核对一次行数，
        // 目标少了就把游标清掉，让下一轮重新全量读一遍。
        // 用审计返回的实例继续：一旦它清了游标，修复是在自己的事务里提交的，
        // 只有返回的那个实例带着新版本号，旧引用再写就会撞乐观锁。
        AuditedProgress audited = auditRowCounts(table, sourceConn, targetConn, strategy,
                progress, ctx);
        progress = audited.progress();
        // The repair this cycle's audit performed, if any. It is reported exactly once: folded
        // into the entry that reports the reload it triggered, or — when there is no such entry
        // — on its own. Both paths null it out, which is what keeps one repair off the log twice.
        AuditRepair repair = audited.repair();

        DataSyncService.TableSyncResult tableResult = dataSync.syncTable(
                sourceConn, targetConn, table, strategy, progress, ctx);

        if (tableResult.isSkipped()) {
            // Nothing will report the reload, so the repair explains the vanished cursor itself.
            reportAuditRepair(ctx, table, repair);
            // Previously this was a debug-only line: a table silently standing still looked
            // identical to a table with nothing to do. Carry it on the result so the run
            // summary and the sync-now response name the table and the reason.
            log.info("Skipping data sync for {}: {}", table.getName(), tableResult.getSkipReason());
            // No load is coming for this table, so the indexes held back "until the load"
            // must be built now: a skipped table would otherwise keep a created table with
            // its secondary indexes missing for as long as the skip lasts. Only while the
            // first load is still outstanding: once it completed the indexes were settled,
            // and probing again every cycle would issue a failing CREATE INDEX per index.
            if (firstLoad) {
                structureSync.createDeferredIndexes(targetConn, ctx, table);
            }
            result.addSkipped(table.getName(), tableResult.getSkipReason());
            if (tableResult.isDeletionSyncStillValid()) {
                // The skip suppressed only the row reload (the cursor column has no value to
                // drive a window). Deletes are matched by primary key, not by the cursor, so
                // they must keep propagating — otherwise source deletions would silently
                // stay on the target for as long as the table idles.
                int deleted = syncDeletionsForTable(sourceConn, targetConn, table, ctx,
                        tableResult, result);
                if (deleted > 0) {
                    result.setRowsDeleted(result.getRowsDeleted() + deleted);
                    stateWriter.recordLog(ctx.projectId(), ObjectType.DATA, table.getName(),
                            ChangeType.DELETE, deleted + " row(s) removed to match source",
                            true, 0, deleted);
                    // This branch returns before the common advanceCursor call. Without this
                    // one, a skip-only table applies deletes forever while 上次同步 stays
                    // frozen on the previous timestamp. Same optimistic-lock recovery as the
                    // common path: the row can be written by a concurrent reset/import.
                    stateWriter.queueAdvance(progress, tableResult, strategy);
                }
            }
            return;
        }

        if (!tableResult.isSuccess()) {
            // The failure is filed below; the repair that cleared the cursor needs its own line
            // or the next cycle's full load would look like it came from nowhere.
            reportAuditRepair(ctx, table, repair);
            result.addError(table.getName() + ": " + tableResult.getError());
            stateWriter.recordLog(ctx.projectId(), ObjectType.DATA, table.getName(),
                    ChangeType.ERROR, tableResult.getError(), false,
                    System.currentTimeMillis() - tableStart);
            // The cached "shape is fine" verdict may be why this failed: a column dropped on
            // the target after verification makes every write fail while the check is skipped.
            // Drop it so the next cycle re-checks (and, with structure sync on, re-attempts the
            // missing-column repair) instead of trusting a verdict reality has outgrown.
            forgetVerifiedShape(ctx, table);
            // The cursor is intentionally left untouched so this window is retried.
            return;
        }

        if (firstLoad || tableResult.getRowsChanged() > 0) {
            // Explicit-id writes leave a fresh SERIAL/IDENTITY (and Oracle's emulated
            // sequence) behind the data: PostgreSQL and SQL Server do not advance these
            // generators on explicit values, so a later application insert would reuse an
            // id that already exists. Advance to MAX(id) after the first load and after any
            // cycle that wrote rows. Best effort and non-fatal.
            dataSync.reseedIdentityAfterInitialLoad(sourceConn, targetConn, table, ctx,
                    firstLoad);
        }

        if (tableResult.getNotice() != null) {
            stateWriter.recordLog(ctx.projectId(), ObjectType.TABLE, table.getName(),
                    ChangeType.INFO, tableResult.getNotice(), true, 0L);
        }

        // 修复周期不做删除检测:上一轮周期记下的删除窗口属于那张已经不存在的目标表,
        // 拿它来比对只会在刚灌回来的数据上凭空删行。全量重灌已经覆盖了源端当前的行集。
        int deleted = syncDeletionsForTable(sourceConn, targetConn, table, ctx, tableResult,
                result);

        // Build the secondary indexes that were held back while the rows arrived. Repeated
        // after a resumed load (idempotent), and deliberately placed before the cursor is
        // advanced: a crash between the load and this point re-runs the idempotent load
        // instead of recording the table as done with its indexes still missing.
        if (tableResult.isInitialLoad()) {
            structureSync.createDeferredIndexes(targetConn, ctx, table);
        }

        // Advance the cursor only now that the target has committed the data. This ordering is
        // the core of the crash- and concurrency-safety argument.
        // Queued for the cycle's single progress commit; a version clash there is retried
        // row by row inside SyncStateWriter.flushAdvances.
        stateWriter.queueAdvance(progress, tableResult, strategy);
        if (tableResult.isInitialLoad()) {
            // Persist a completed full load immediately instead of at the end of the data
            // phase. With many large tables the phase can run for hours: without this the
            // finished table kept showing 装载中/0 rows while the next one loaded, and a
            // crash mid-phase rolled its progress back to "never loaded" so the whole table
            // was copied again on the next cycle. A keyless table additionally needs this
            // marker before it can ever be resumed (it refuses a reload into a non-empty
            // target). Incremental cycles still batch their advances in one commit.
            stateWriter.flushAdvances();
        }
        // A recurring FULL_COMPARE load is not initialLoad and may queue no advance when
        // nothing changed; clear its live stream entry here once the load itself is done.
        FullLoadActivity.removeLive(ctx.projectId(), table.getName());

        result.setTablesProcessed(result.getTablesProcessed() + 1);
        if (tableResult.isInitialLoad()) {
            result.setRowsCopied(result.getRowsCopied() + Math.max(0L,
                    tableResult.getRowsCopied()));
        }
        long changed = tableResult.getRowsChanged();
        // Gate on rows the target actually changed. A full-compare table re-upserts every row
        // on every cycle, and each of those upserts is a no-op when nothing moved — logging the
        // scan size instead would post an identical "51 row(s)" entry every couple of seconds.
        if (changed > 0) {
            long inserted = tableResult.getRowsInserted();
            long updated = tableResult.getRowsUpdated();
            // Rows the target changed without saying how. Attribute them by phase, which is the
            // best available guess: an initial load into an empty table is all inserts, and a
            // later window is more often revisions of rows already delivered.
            long unclassified = tableResult.getRowsChangedUnclassified();
            if (unclassified > 0) {
                if (tableResult.isInitialLoad()) {
                    inserted += unclassified;
                } else {
                    updated += unclassified;
                }
            }

            // One entry per kind of write that actually happened, so a cycle that inserts some
            // rows and revises others is not filed wholesale under whichever came first.
            long durationMs = System.currentTimeMillis() - tableStart;
            if (inserted > 0) {
                result.setRowsInserted(result.getRowsInserted() + inserted);
                result.addRowsInserted(table.getName(), inserted);
                recordDataLog(ctx, table, strategy, tableResult, ChangeType.INSERT, inserted,
                        durationMs, causeOf(repair));
                repair = null;
            }
            if (updated > 0) {
                result.setRowsUpdated(result.getRowsUpdated() + updated);
                recordDataLog(ctx, table, strategy, tableResult, ChangeType.UPDATE, updated,
                        durationMs, causeOf(repair));
                repair = null;
            }
        }
        // A repair whose reload changed nothing still has to be on the record: it is the only
        // trace of why the cursor was cleared.
        reportAuditRepair(ctx, table, repair);
        if (deleted > 0) {
            result.setRowsDeleted(result.getRowsDeleted() + deleted);
            stateWriter.recordLog(ctx.projectId(), ObjectType.DATA, table.getName(),
                    ChangeType.DELETE, deleted + " row(s) removed to match source", true, 0,
                    deleted);
        }

        // The cursor has advanced and every write of this table has committed, so the rows the
        // cursor claims to have delivered can now be read back on both sides. The audit is a
        // diagnostic: it never changes this table's result, and runContentAudit swallows its
        // failures for the same reason.
        // 修复周期跳过行数核对:它要对照游标声称已投递的窗口,而这张表的游标刚被清空、
        // 目标刚被重灌,核对没有可对照的对象。全量重灌本身就是最彻底的一次核对。
        if (!ctx.isCdcRepairRun()) {
            runContentAudit(sourceConn, targetConn, table, strategy, progress, ctx, auditBudget);
        }

        // Keep the table snapshot current even when only data moved, so a later structural
        // diff is not confused by a stale shape. Two guards:
        // - structure sync must be on. Refreshing while it is off would silently mark every
        //   source-side structural change as seen, so turning it on later would apply none
        //   of them — the diffs this refresh consumed are gone from the record.
        // - the table must not carry a failed or skipped structural event from this cycle.
        //   Its withheld snapshot is the retry record; writing the fresh shape here would
        //   undo exactly the protection applyStructuralChanges set up.
        // 修复周期不刷新快照:本轮根本没有做结构差分,把源表当前结构写进快照等于宣称
        // "两边结构已收敛",而下一轮正常周期本该去应用的那些 DDL 就不会有人再提了。
        if (!ctx.isCdcRepairRun() && ctx.getConfig().isSyncStructure()
                && !blockedTables.contains(table.getName())) {
            if (structureSync.hasPendingIndexes(ctx.projectId(), table.getName())) {
                // Same rule as the structure phase: while an index is queued, the snapshot must
                // not claim convergence. Deleting it also covers a table whose snapshot this
                // cycle already wrote (an auto-created table, whose deferred indexes are built
                // only after the load), so the next cycle re-detects and retries the index.
                stateWriter.deleteSnapshot(ctx.projectId(), ObjectType.TABLE, table.getName());
            } else {
                stateWriter.saveSnapshot(ctx.projectId(), ObjectType.TABLE, table.getName(), table);
            }
        }
    }

    /**
     * Runs the content audit for one table that just committed, on the boundary between the
     * data phase and the snapshot refresh.
     *
     * <p>The audit compares the rows the cursor now claims to have delivered. It is isolated
     * twice: the service folds query failures into its result, and the call is additionally
     * wrapped so an unexpected runtime failure of the audit itself cannot turn a successful
     * table into a failed cycle.
     */
    private void runContentAudit(Connection sourceConn, Connection targetConn, TableMeta table,
            CursorStrategy strategy, SyncProgress progress, SyncContext ctx,
            ContentAuditService.CycleBudget auditBudget) {
        if (contentAudit == null) {
            return;
        }
        try {
            TableContentAudit audit = contentAudit.maybeAudit(sourceConn, targetConn, table,
                    strategy, progress, ctx, auditBudget);
            contentAudit.record(ctx, audit);
        } catch (RuntimeException e) {
            log.warn("Content audit of {} failed: {}", table.getName(), e.getMessage());
        }
    }

    /**
     * Checks that the target really holds every row the cursor claims to have delivered, and
     * clears the cursor when it does not.
     *
     * <p>This exists because an incremental cursor is a claim, not a proof. An identity cursor
     * only ever looks for higher ids, so rows that appear at the source <em>below</em> it are
     * invisible forever — which is precisely what happens when a source table is truncated and
     * reseeded, since {@code TRUNCATE} resets {@code AUTO_INCREMENT} and the replacement rows
     * land underneath a watermark the target never received. Nothing in the sync can notice
     * that by reading the window, so the row counts have to be compared directly.
     *
     * <p>Clearing the cursor is the whole repair: the next pass sees no cursor, takes the
     * full-load path, and re-upserts the table. Failures here are logged and swallowed — an
     * audit that cannot run must not stop the sync it was meant to protect.
     *
     * <p>Returns the progress instance the cycle must continue with: a repair commits in its
     * own transaction and bumps the row's version, so the instance handed in here is stale
     * afterwards whenever the cursor was actually cleared. The repair itself comes back with it,
     * unwritten, so the cycle can file it once rather than twice.
     */
    private AuditedProgress auditRowCounts(TableMeta table, Connection sourceConn,
                                           Connection targetConn, CursorStrategy strategy,
                                           SyncProgress progress, SyncContext ctx) {
        long interval = properties.getRowCountAuditIntervalMs();
        if (interval <= 0) {
            return AuditedProgress.unrepaired(progress);
        }
        java.util.Set<String> thisCycle = ctx.projectId() == null
                ? null : rowAuditThisCycle.get(ctx.projectId());
        if (thisCycle != null && !thisCycle.contains(table.getName())) {
            // This cycle's audit allowance went to the rotated window of tables; every
            // table comes around on a later cycle.
            return AuditedProgress.unrepaired(progress);
        }
        // COUNT(*) is a full index scan on InnoDB, and the poll cycle is measured in seconds.
        // Throttling per table keeps the audit's cost proportional to its usefulness.
        String key = ctx.projectId() + ":" + table.getName();
        long now = System.currentTimeMillis();
        Long previous = lastRowCountAudit.get(key);
        if (previous != null && now - previous < interval) {
            return AuditedProgress.unrepaired(progress);
        }
        try {
            DataSyncService.RowCountAudit audit = dataSync.auditSyncedRowCounts(
                    sourceConn, targetConn, table, strategy, progress, ctx);
            // Stamp only after the audit actually ran: a pre-written stamp would throttle
            // away the retry for a whole interval when the check itself errored.
            lastRowCountAudit.put(key, now);
            if (audit == null) {
                return AuditedProgress.unrepaired(progress);
            }
            if (!audit.isTargetShort()) {
                // A target holding rows the source deleted is not a repair case — there is
                // nothing to copy back — but polling can never see those deletes, so the
                // audit is the only place that can say they exist.
                reportSurplus(key, table, audit, progress, ctx);
                return AuditedProgress.unrepaired(progress);
            }
            long missing = audit.getSourceRows() - audit.getTargetRows();
            if (!table.hasPrimaryKey()) {
                // A keyless table has no targeted repair, and clearing its cursor would
                // force a reload that a non-empty target refuses forever — the table would
                // wedge instead of healing. Report the drift but keep the cursor.
                log.warn("Row count audit found {} missing row(s) on keyless table {}; not"
                        + " clearing the cursor (a keyless reload into a non-empty target is"
                        + " refused). Reset the cursor manually after emptying the target.",
                        missing, table.getName());
                return AuditedProgress.unrepaired(progress);
            }
            // Read before clearing: clearCursor nulls this field on the same instance.
            String cursor = progress.getLastSyncValue();
            log.warn("Row count audit failed for {}: source has {} row(s) at or below cursor {}"
                            + " but target has {}",
                    table.getName(), audit.getSourceRows(), cursor, audit.getTargetRows());
            DataSyncService.RowDriftRepair targeted = null;
            try {
                // Cheapest way to make the rows visible: fetch them by key and keep the
                // cursor. A decline (no key, gap too wide, an unreadable cursor column) or a
                // failure falls through to the reload below, which is what always used to happen.
                targeted = dataSync.repairMissingRows(sourceConn, targetConn, table, strategy,
                        progress, audit, ctx);
            } catch (LockLostException | StopRequestedException e) {
                // Control flow, not a repair failure: the cycle is ending for a reason the
                // caller must see, so neither swallowing nor falling back is allowed here.
                throw e;
            } catch (SQLException | RuntimeException e) {
                // The audit must never fail the table it audits; the reload it was going to
                // trigger anyway is the fallback for any repair that cannot finish.
                log.warn("Targeted repair of {} could not run ({}); falling back to a full"
                        + " reload", table.getName(), e.getMessage());
            }
            if (targeted != null && targeted.isHandled()) {
                log.info("Row count audit repaired {}: {} missing row(s) re-copied by key; the"
                        + " cursor stays at {}", table.getName(), targeted.getRepairedRows(),
                        cursor);
                // There is no reload to fold the counts into, and nothing else in this cycle
                // will describe the repair, so it files its own entry — exactly one per repair.
                AuditRepair repaired = AuditRepair.byKey(missing, audit.getSourceRows(),
                        audit.getTargetRows(), targeted.getRepairedRows(), cursor);
                reportAuditRepair(ctx, table, repaired);
                return AuditedProgress.unrepaired(progress);
            }
            if (targeted != null && targeted.getReason() != null) {
                log.info("Targeted repair of {} declined ({}); forcing a full reload",
                        table.getName(), targeted.getReason());
            }
            progress = stateWriter.clearCursor(progress);
            // Deliberately not filed here: the reload that follows is this repair's visible
            // half, and filing both turned one backfilled row into two log lines.
            return new AuditedProgress(progress, AuditRepair.byReload(missing,
                    audit.getSourceRows(), audit.getTargetRows(), cursor));
        } catch (SQLException e) {
            // Worth knowing about, but not worth failing the table over.
            log.warn("Row count audit could not run for {}: {}", table.getName(), e.getMessage());
        }
        return AuditedProgress.unrepaired(progress);
    }

    /**
     * Files one INFO entry when the target holds rows the source has deleted inside the audited
     * range — the silent half of polling: the incremental window asks for changes above a
     * watermark, so nothing will ever carry a DELETE.
     *
     * <p>One entry per episode (the map remembers the surplus until it clears). When deletion
     * sync is enabled and this table is small enough to compare, the extra rows are about to
     * be removed by the same cycle, so nothing is reported.
     */
    private void reportSurplus(String key, TableMeta table,
                               DataSyncService.RowCountAudit audit, SyncProgress progress,
                               SyncContext ctx) {
        long surplus = audit.getTargetRows() - audit.getSourceRows();
        if (surplus <= 0) {
            lastRowCountSurplus.remove(key);
            return;
        }
        if (ctx.getConfig().isSyncDeletes()
                && dataSync.deletionDetectionSkipReason(table, ctx.getConfig()) == null) {
            lastRowCountSurplus.remove(key);
            return;
        }
        Long previous = lastRowCountSurplus.put(key, surplus);
        if (previous != null && previous > 0) {
            return;
        }
        String cursor = progress.getLastSyncValue();
        String detail = "Row count audit: target has " + surplus + " row(s) more than the source"
                + " (source " + audit.getSourceRows() + " vs target " + audit.getTargetRows()
                + " at or below cursor " + cursor + "). Timestamp / identity polling cannot see"
                + " physical deletes, so these rows stay on the target until deletion sync or"
                + " log-based CDC removes them.";
        log.warn("Project '{}': {}", ctx.projectName(), detail);
        stateWriter.recordLog(ctx.projectId(), ObjectType.DATA, table.getName(),
                ChangeType.INFO, detail, true, 0, (int) Math.min(surplus, Integer.MAX_VALUE));
    }

    /**
     * Files a row-count repair for a cycle whose data phase leaves no entry to carry it.
     *
     * <p>A repair is one event: normally the reload writes an entry that says what arrived, and
     * the repair's counts ride along as its cause. This standalone entry covers the cycles where
     * that entry never comes — the reload changed nothing, was skipped, or failed — so the
     * cleared cursor always has a reason on the record.
     */
    private void reportAuditRepair(SyncContext ctx, TableMeta table, AuditRepair repair) {
        if (repair == null) {
            return;
        }
        stateWriter.recordLog(ctx.projectId(), ObjectType.DATA, table.getName(),
                ChangeType.INFO, repair.entry(), true, 0,
                (int) Math.min(repair.missing(), Integer.MAX_VALUE));
    }

    private static String causeOf(AuditRepair repair) {
        return repair == null ? null : repair.cause();
    }

    /** The progress to continue with, plus the repair this cycle's audit performed (if any). */
    private record AuditedProgress(SyncProgress progress, AuditRepair repair) {
        static AuditedProgress unrepaired(SyncProgress progress) {
            return new AuditedProgress(progress, null);
        }
    }

    /**
     * A row-count repair: what the audit found when it cleared the cursor.
     *
     * <p>Kept as data rather than written out immediately so the cycle can report the repair once
     * — as the cause of the entry that reports the reload, or on its own when there is none.
     */
    private record AuditRepair(long missing, long sourceRows, long targetRows, String cursor,
                               long repairedRows, boolean targeted) {

        /** A repair that clears the cursor and lets the next pass reload the table. */
        static AuditRepair byReload(long missing, long sourceRows, long targetRows,
                                    String cursor) {
            return new AuditRepair(missing, sourceRows, targetRows, cursor, 0L, false);
        }

        /** A repair that copied the missing rows by key and kept the cursor where it was. */
        static AuditRepair byKey(long missing, long sourceRows, long targetRows,
                                 long repairedRows, String cursor) {
            return new AuditRepair(missing, sourceRows, targetRows, cursor, repairedRows, true);
        }

        /** The whole entry, for a cycle whose repair produced no data entry of its own. */
        String entry() {
            if (targeted()) {
                return "Row count audit: target was missing " + missing + " row(s) already"
                        + " marked as synced (" + counts() + "). " + repairedRows + " row(s)"
                        + " re-copied by key; the cursor was kept and no reload was needed.";
            }
            return "Row count audit: target is missing " + missing + " row(s) already marked as"
                    + " synced (" + counts() + "). Cursor cleared; the table will be fully"
                    + " reloaded.";
        }

        /** The cause, appended to the entry that reports the reload this repair triggered. */
        String cause() {
            if (targeted()) {
                return " — row count audit: target was missing " + missing + " row(s) already"
                        + " marked as synced (" + counts() + "); " + repairedRows
                        + " row(s) re-copied by key, cursor kept";
            }
            return " — row count audit: target was missing " + missing + " row(s) already marked"
                    + " as synced (" + counts() + "); cursor cleared and the table reloaded";
        }

        private String counts() {
            return "source " + sourceRows + " vs target " + targetRows
                    + " at or below cursor " + cursor;
        }
    }

    /**
     * Writes one audit entry for rows of a single kind — inserted or updated.
     *
     * <p>Full-compare rescans a whole table to find a handful of changes, so the scan size is
     * stated alongside the change count whenever the two differ: "1 row(s) (51 scanned)" says
     * what the cycle achieved and what it cost, where "1 row(s)" alone would hide the latter.
     *
     * <p>{@code cause} (nullable) appends the reason this load happened at all, which is how a
     * row-count repair is reported without a second entry for the same event.
     */
    private void recordDataLog(SyncContext ctx, TableMeta table, CursorStrategy strategy,
                               DataSyncService.TableSyncResult tableResult, ChangeType changeType,
                               long rows, long durationMs, String cause) {
        String scanned = scanDetail(rows, tableResult.getRowsChanged(),
                tableResult.getRowsWritten(), tableResult.isInitialLoad());
        // A CDC baseline reuses this engine, so its rows were logged exactly like polling —
        // operators read "Incremental sync … identity strategy" and concluded the CDC
        // project had fallen back to polling. Name the phase for what it actually is.
        String phase;
        if (ctx.isCdcBaselineRun()) {
            phase = tableResult.isInitialLoad()
                    ? "CDC baseline full load: " : "CDC baseline catch-up: ";
        } else {
            phase = tableResult.isInitialLoad() ? "Initial load: " : "Incremental sync: ";
        }
        String verb = changeType == ChangeType.INSERT ? " inserted" : " updated";
        String pathSuffix = "";
        if (tableResult.isInitialLoad()) {
            FullLoadPathStats.Decision decision =
                    FullLoadPathStats.find(ctx.projectId(), table.getName());
            pathSuffix = FullLoadPathStats.changeLogSuffix(decision);
        }
        stateWriter.recordLog(ctx.projectId(), ObjectType.DATA, table.getName(), changeType,
                phase + rows + " row(s)" + verb + scanned + " via "
                        + strategyLabel(strategy) + " strategy"
                        + (strategy.getColumn() != null ? " on " + strategy.getColumn() : "")
                        + (cause != null ? cause : "") + pathSuffix,
                true, durationMs, affectedRows(rows));
    }

    /**
     * The lower-cased strategy name the details localizer parses. Not the machine's locale: on
     * a Turkish JVM "IDENTITY" lower-cases to a dotless "ıdentity", which the ASCII pattern
     * cannot match.
     */
    static String strategyLabel(CursorStrategy strategy) {
        return strategy.getKind().name().toLowerCase(Locale.ROOT);
    }

    /**
     * A row count for {@code ChangeLog.affected_rows}, which is an INTEGER column: saturate
     * rather than wrap a multi-billion-row count into a negative number in the audit log.
     */
    private static Integer affectedRows(long rows) {
        return rows > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) rows;
    }

    /**
     * The " (N scanned[, K already up to date])" detail, or empty when the scan changed as
     * many rows as it read.
     *
     * <p>An initial load can re-read rows the target already holds: a table recreated or
     * partly seeded in an earlier pass leaves rows whose values are identical, and the upsert
     * changes nothing for them (MySQL reports zero affected rows). Saying so keeps
     * "50 row(s) inserted (53 scanned)" from looking like a miscount next to a 53-row target.
     * Incremental windows and full-compare cycles rescan a margin or a whole table by design,
     * so the clause is initial-load only — there it would be per-cycle noise.
     */
    static String scanDetail(long rows, long changedRows, long scannedRows,
                             boolean initialLoad) {
        if (scannedRows <= rows) {
            return "";
        }
        String detail = scannedRows + " scanned";
        long upToDate = scannedRows - changedRows;
        if (initialLoad && upToDate > 0) {
            detail += ", " + upToDate + " already up to date";
        }
        return " (" + detail + ")";
    }

    /** Clears all progress and snapshots, forcing the next run to do a full reload. */
    public void resetProject(Long projectId) {
        stateWriter.resetProject(projectId);
        evictProjectCaches(projectId);
    }

    /**
     * Drops this project's in-memory throttle entries. They are all keyed
     * {@code projectId:...} and only ever grow otherwise — project deletion and table renames
     * would strand their entries for the life of the process. The two "already warned" sets
     * belong here for the same reason: a reset or a delete must not leave the project silent
     * on a note nobody has seen since.
     */
    public void evictProjectCaches(Long projectId) {
        String prefix = projectId + ":";
        lastRowCountAudit.keySet().removeIf(key -> key.startsWith(prefix));
        lastRowCountSurplus.keySet().removeIf(key -> key.startsWith(prefix));
        verifiedTables.keySet().removeIf(key -> key.startsWith(prefix));
        warnedOversizedFullCompare.removeIf(key -> key.startsWith(prefix));
        warnedDeletionSkips.removeIf(key -> key.startsWith(prefix));
        sourceMetaCache.remove(projectId);
        autoSyncScannedAt.keySet().removeIf(key -> key.startsWith(projectId + "|"));
        rowAuditRotation.remove(projectId);
        rowAuditThisCycle.remove(projectId);
        structureSync.evictProject(projectId);
        dataSync.evictProject(projectId);
        if (stateWriter != null) {
            stateWriter.evictProject(projectId);
        }
        if (contentAudit != null) {
            contentAudit.evictProject(projectId);
        }
    }
}
