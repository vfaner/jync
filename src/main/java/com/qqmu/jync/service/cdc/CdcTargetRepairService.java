package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.util.TargetTableVerifier;

import lombok.extern.slf4j.Slf4j;

/**
 * 目标表被删后的 CDC 定向修复:重建并重灌缺失的那几张表,从原 CDC 位点继续回放。
 *
 * <p>轮询任务一直会在目标表消失时幂等重建它({@code SyncEngine.ensureTargetTableExists}),
 * 用户也因此期望 CDC 有同样的行为;此前 CDC 只把"目标表不存在"当成瞬时故障,退避重连、
 * 重放同一笔事务、再次失败,面板上只有一个"已断开"。本服务把发生故障的那张表(以及本轮
 * 盘点出的其他缺失表)交给引擎跑一次受限周期:只读这些表、只建这些表、只全量重灌这些表,
 * 位点完全不动。
 *
 * <p><b>为什么不是基线重跑:</b>项目级重新基线会清空每一张表的游标并重灌全部已选表。一张
 * 表被删就把整个项目重灌一遍,与用户"和轮询一致"的预期不符,代价也完全不同。定向修复
 * 只碰缺失的表;名单之外的表、视图、存储过程、结构差分、删除检测都不在本轮之内(见
 * {@link SyncEngine} 对 {@code cdcRepairRun} 的处理)。
 *
 * <p><b>上限:</b>连续修复轮次按项目计数,任何一笔流式事务成功提交后清零。达到上限说明
 * 删表的原因仍在持续(触发器、权限、被反复重放的 DDL),继续重建只会掩盖问题,所以交给
 * 人工处理。
 */
@Slf4j
@Service
public class CdcTargetRepairService {

    /**
     * 变更日志里修复条目的固定前缀。告警收集器按它把"修复成功"变成一次醒目事件,而不是
     * 一句埋在日志里的 INFO。
     */
    public static final String REPAIR_LOG_MARKER = "cdc target table repair: ";

    public enum Status {
        /** 缺失的表已重建并重灌,流可以从原位点继续回放。 */
        REPAIRED,
        /** 修复已执行,但目标仍缺表,或引擎报告了错误。 */
        FAILED,
        /** 本轮因共享连接池繁忙而延后执行,不是故障,下一轮重试。 */
        DEFERRED,
        /** 连续修复次数达到上限,必须人工介入。 */
        CAP_REACHED,
        /** 配置里关闭了自动修复。 */
        DISABLED,
        /** 不是"目标表缺失",或项目形态不支持修复(Redis 目标、未开启数据同步等)。 */
        NOT_APPLICABLE
    }

    public record Outcome(Status status, List<String> repairedTables, String detail) {

        public boolean repaired() {
            return status == Status.REPAIRED;
        }

        static Outcome of(Status status, List<String> repairedTables, String detail) {
            return new Outcome(status, List.copyOf(repairedTables),
                    detail == null ? "" : detail);
        }
    }

    private final DataSourceManager dataSourceManager;
    private final SyncEngine syncEngine;
    private final SyncStateWriter stateWriter;
    private final CdcDdlTaskReconciler ddlTaskReconciler;
    private final SyncProperties properties;

    /**
     * 每个 (项目, 目标) 连续未成功提交的修复轮次。键包含目标连接: 一个多目标项目里
     * 健康目标的持续提交不能把另一个目标已到上限的修复预算一直清零。
     */
    private final ConcurrentHashMap<String, AtomicInteger> attempts = new ConcurrentHashMap<>();

    /** Idle target-table probe cadence shared by all CDC engines. */
    public static final long TARGET_CHECK_INTERVAL_MS = 30_000L;
    private final ConcurrentHashMap<String, Long> lastTargetCheckAt = new ConcurrentHashMap<>();

    /**
     * When each key last ran a repair. A commit only restores the budget once the target has
     * been quiet for this long: with an unconditional reset, a cause that drops the table
     * between commits (an external trigger, a competing job) interleaves repair→commit→repair
     * forever and the cap — the hand-off to a human — is never reached, while every repair
     * pays a full table reload.
     */
    private final ConcurrentHashMap<String, Long> lastRepairAt = new ConcurrentHashMap<>();
    static final long RESET_QUIET_MS = 10 * 60_000L;

    public CdcTargetRepairService(DataSourceManager dataSourceManager, SyncEngine syncEngine,
                                  SyncStateWriter stateWriter,
                                  CdcDdlTaskReconciler ddlTaskReconciler,
                                  SyncProperties properties) {
        this.dataSourceManager = dataSourceManager;
        this.syncEngine = syncEngine;
        this.stateWriter = stateWriter;
        this.ddlTaskReconciler = ddlTaskReconciler;
        this.properties = properties;
    }

    /**
     * Handles one stream failure. Never throws: every failure mode is an {@link Outcome} the
     * consumer can turn into either "continue replaying" or a parked, actionable ERROR.
     */
    public Outcome repair(SyncContext ctx, Throwable failure) {
        CdcTargetTableMissingException missing = findMissingTableFault(failure);
        if (missing == null
                && CdcFailureClassifier.classify(failure)
                        != CdcFailureClassifier.Kind.TARGET_TABLE_MISSING) {
            return Outcome.of(Status.NOT_APPLICABLE, List.of(),
                    "not a missing-target-table fault");
        }
        Outcome refused = validateRepairable(ctx);
        if (refused != null) {
            return refused;
        }

        List<String> repairTables;
        try {
            repairTables = collectMissingTables(ctx, missing);
        } catch (SQLException | RuntimeException e) {
            String detail = "could not enumerate the target tables: " + e.getMessage();
            log.error("Project {}: {}", ctx.projectId(), detail);
            return Outcome.of(Status.FAILED, List.of(), detail);
        }
        if (repairTables.isEmpty()) {
            // The classifier said "target table missing", but no exception named a table and
            // no selected table's target is missing right now. Only the first case can mean
            // the source dropped the table; claiming that for the second was misleading.
            return Outcome.of(Status.NOT_APPLICABLE, List.of(), missing == null
                    ? "no selected source table is missing its target right now"
                    : "the source no longer has the table named by the fault");
        }
        try {
            return executeRepair(ctx, repairTables);
        } catch (RuntimeException e) {
            String detail = "the repair cycle failed unexpectedly: " + e;
            log.error("Project {}: {}", ctx.projectId(), detail, e);
            return Outcome.of(Status.FAILED, repairTables, detail);
        }
    }

    /**
     * Rebuilds selected target tables that are currently absent, without requiring a
     * streaming apply failure to name them. Used during CDC baseline recovery: a target
     * table dropped while the long full load ran surfaces as a generic load failure, not as
     * the row-apply sentinel, so the baseline path asks this service to scan and repair the
     * missing tables before retrying.
     */
    public Outcome repairMissingTargets(SyncContext ctx) {
        Outcome refused = validateRepairable(ctx);
        if (refused != null) {
            return refused;
        }
        List<String> repairTables;
        try {
            repairTables = collectMissingTables(ctx, null);
        } catch (SQLException | RuntimeException e) {
            String detail = "could not enumerate the target tables: " + e.getMessage();
            log.error("Project {}: {}", ctx.projectId(), detail);
            return Outcome.of(Status.FAILED, List.of(), detail);
        }
        if (repairTables.isEmpty()) {
            return Outcome.of(Status.NOT_APPLICABLE, List.of(),
                    "no selected source table is missing its target right now");
        }
        try {
            return executeRepair(ctx, repairTables);
        } catch (RuntimeException e) {
            String detail = "the repair cycle failed unexpectedly: " + e;
            log.error("Project {}: {}", ctx.projectId(), detail, e);
            return Outcome.of(Status.FAILED, repairTables, detail);
        }
    }

    /** Outcome of one idle probe; {@code completed} is false when a dependency was unavailable. */
    private record TargetProbe(CdcTargetTableMissingException missing, boolean completed) {
    }

    /**
     * Probes the selected target tables and names the first absent one. Shared by every
     * CDC engine's idle loop; returns null when all exist or the check is unavailable.
     */
    public CdcTargetTableMissingException detectMissingTarget(SyncContext ctx) {
        return probeMissingTarget(ctx).missing();
    }

    private TargetProbe probeMissingTarget(SyncContext ctx) {
        if (ctx == null || ctx.getConfig() == null || ctx.getProject() == null
                || ctx.getTargetConfig() == null
                || ctx.getProject().getTargetKindOrDefault() != SyncTargetKind.JDBC
                || !ctx.getConfig().isSyncData() || dataSourceManager == null) {
            return new TargetProbe(null, false);
        }
        if (dataSourceManager.isPoolSaturated(ctx.getTargetConfig())) {
            // Never block the CDC stream waiting for a target-pool seat just to probe.
            return new TargetProbe(null, false);
        }
        Set<String> selected = ctx.getConfig().getTables();
        if (selected == null || selected.isEmpty()) {
            if (ctx.getConfig().isObjectSelectionExplicit()) {
                return new TargetProbe(null, true);     // explicitly no tables selected
            }
            // Legacy "all tables" projects store an empty selection; enumerate the source
            // catalogue so the idle probe covers them too instead of silently doing nothing.
            if (ctx.getSourceConfig() == null || ctx.getSourceReader() == null
                    || dataSourceManager.isPoolSaturated(ctx.getSourceConfig())) {
                return new TargetProbe(null, false);
            }
            try (Connection source = dataSourceManager.getConnection(ctx.getSourceConfig())) {
                selected = new java.util.LinkedHashSet<>();
                for (String name : ctx.getSourceReader()
                        .listTableNames(source, ctx.getSourceSchema())) {
                    if (name != null && ctx.getConfig().includesTable(name)) {
                        selected.add(name);
                    }
                }
            } catch (SQLException | RuntimeException e) {
                log.debug("Could not enumerate source tables for idle target check: {}",
                        e.toString());
                return new TargetProbe(null, false);
            }
            if (selected.isEmpty()) {
                return new TargetProbe(null, true);
            }
        }
        try (Connection target = dataSourceManager.getConnection(ctx.getTargetConfig())) {
            Set<String> listed = null;
            if (ctx.getTargetReader() != null) {
                try {
                    listed = new java.util.HashSet<>();
                    for (String name : ctx.getTargetReader()
                            .listTableNames(target, ctx.getTargetSchema())) {
                        if (name != null) {
                            listed.add(ctx.existingTargetTableKey(name));
                        }
                    }
                } catch (SQLException | RuntimeException listingFailed) {
                    listed = null;
                    log.debug("Could not list target tables while idle: {}",
                            listingFailed.toString());
                }
            }
            for (String sourceTable : selected) {
                if (sourceTable == null || sourceTable.isBlank()) {
                    continue;
                }
                String targetTable = ctx.getConfig().targetTableName(sourceTable);
                if (listed != null && !listed.isEmpty()) {
                    if (listed.contains(ctx.existingTargetTableKey(targetTable))) {
                        continue;
                    }
                } else if (TargetTableVerifier.tableExists(target, ctx.getTargetSchema(),
                        targetTable, ctx.effectiveTargetType(),
                        ctx.targetPreservesIdentifierCase(targetTable))) {
                    continue;
                }
                return new TargetProbe(new CdcTargetTableMissingException(sourceTable,
                        targetTable, ctx.getTargetSchema(), new SQLException(
                                "target table " + targetTable + " is missing"
                                        + " (detected while the CDC stream was idle)")), true);
            }
            return new TargetProbe(null, true);
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not check selected target tables while idle: {}", e.toString());
            return new TargetProbe(null, false);
        }
    }

    /** Same as {@link #detectMissingTarget(SyncContext)}, throttled per project/target. */
    public CdcTargetTableMissingException detectMissingTargetIfDue(SyncContext ctx) {
        if (ctx == null || ctx.getProject() == null) {
            return null;
        }
        if (ctx.getTargetConfig() != null && dataSourceManager != null
                && dataSourceManager.isPoolSaturated(ctx.getTargetConfig())) {
            return null;
        }
        String key = attemptKey(ctx);
        long now = System.currentTimeMillis();
        Long last = lastTargetCheckAt.get(key);
        if (last != null && now - last < TARGET_CHECK_INTERVAL_MS) {
            return null;
        }
        TargetProbe probe = probeMissingTarget(ctx);
        // Stamp only after a probe actually completed: a busy/saturated pool or a transient
        // metadata failure must not suppress the next attempt for a full interval.
        if (probe.completed()) {
            lastTargetCheckAt.put(key, now);
        }
        return probe.missing();
    }

    /** Shared eligibility gates for both fault-driven and baseline-driven repair. */
    private Outcome validateRepairable(SyncContext ctx) {
        if (ctx == null || ctx.getProject() == null || ctx.getConfig() == null) {
            return Outcome.of(Status.NOT_APPLICABLE, List.of(), "no project context");
        }
        if (ctx.getProject().getTargetKindOrDefault() != SyncTargetKind.JDBC) {
            return Outcome.of(Status.NOT_APPLICABLE, List.of(),
                    "targeted repair only applies to relational targets");
        }
        if (!ctx.getConfig().isSyncData()) {
            return Outcome.of(Status.NOT_APPLICABLE, List.of(),
                    "data sync is off, so a reload could not restore any rows");
        }
        if (!properties.getCdc().isTargetTableRepairEnabled()) {
            return Outcome.of(Status.DISABLED, List.of(),
                    "targeted repair is disabled (sync.cdc.target-table-repair-enabled=false)");
        }
        return null;
    }

    /** Runs the restricted reload cycle for already-collected missing tables. */
    private Outcome executeRepair(SyncContext ctx, List<String> repairTables) {
        int maxAttempts = Math.max(1, properties.getCdc().getTargetTableRepairMaxAttempts());
        long projectId = ctx.projectId();
        String attemptKey = attemptKey(ctx);
        AtomicInteger used = attempts.computeIfAbsent(attemptKey, id -> new AtomicInteger());
        if (used.get() >= maxAttempts) {
            return Outcome.of(Status.CAP_REACHED, List.of(),
                    "the target table was missing in " + used.get() + " consecutive repair"
                            + " cycles (limit " + maxAttempts + "), so the cause is still"
                            + " present; fix it, then restart the project or re-baseline");
        }

        used.incrementAndGet();
        Long previousRepairAt = lastRepairAt.put(attemptKey, System.currentTimeMillis());
        log.warn("Project {}: target table missing during CDC replay; recreating and reloading"
                + " {} table(s) without moving the CDC position: {}", projectId,
                repairTables.size(), repairTables);
        SyncResult result = syncEngine.runCycle(ctx.toBuilder()
                .repairTables(new LinkedHashSet<>(repairTables))
                .cdcRepairRun(true)
                .build());

        if (result != null && result.isDeferred()) {
            // The shared connection pool was busy, so nothing was attempted. Do not spend
            // the repair budget or park the project: the consumer backs off and retries.
            used.updateAndGet(value -> Math.max(0, value - 1));
            if (previousRepairAt == null) {
                lastRepairAt.remove(attemptKey);
            } else {
                lastRepairAt.put(attemptKey, previousRepairAt);
            }
            return Outcome.of(Status.DEFERRED, repairTables,
                    "the repair cycle was deferred by connection-pool contention");
        }
        if (result == null) {
            return Outcome.of(Status.FAILED, repairTables,
                    "the repair cycle returned no result");
        }
        if (!result.isSuccess()) {
            String detail = result.getErrors().isEmpty()
                    ? "the repair cycle did not succeed" : String.join("; ", result.getErrors());
            log.error("Project {}: targeted repair failed: {}", projectId, detail);
            return Outcome.of(Status.FAILED, repairTables, detail);
        }

        // 引擎报告成功不等于表回来了(例如目标把 CREATE 降级成 skip,或周期只做了一部分
        // 就提前返回)。表在,才允许消费者回到回放;不在就把原因交给人工。
        List<String> stillMissing = missingTargetTables(ctx, repairTables);
        if (!stillMissing.isEmpty()) {
            String detail = "the target still lacks " + stillMissing
                    + " after the repair cycle";
            log.error("Project {}: {}", projectId, detail);
            return Outcome.of(Status.FAILED, repairTables, detail);
        }

        // The rebuilt table now carries the source's current structure, and the reload closed
        // the data gap: every skipped-DDL task on these tables describes work this cycle has
        // already done. Leave them open and the log keeps asking for an ALTER whose column
        // already exists, while the column projection stays forced on across restarts.
        int closedTasks;
        try {
            closedTasks = ddlTaskReconciler.resolveAfterTargetRebuild(projectId, repairTables);
        } catch (RuntimeException e) {
            // Closing is bookkeeping; failing it must not turn a successful repair into an
            // outage. The tasks simply stay pending, exactly as they were.
            log.warn("Project {}: repaired the target table(s) but could not close their open"
                    + " DDL task(s): {}", projectId, e.toString());
            closedTasks = 0;
        }

        recordRepair(ctx, repairTables, result, closedTasks);
        return Outcome.of(Status.REPAIRED, repairTables,
                "recreated and reloaded " + repairTables);
    }

    /**
     * 一笔流式事务成功提交:若距上次修复已安静足够久,本次故障算过去,下一次删表重新获得
     * 完整预算;修复与提交交替出现(外部原因反复删表)时预算继续累计直至上限停车。
     */
    public void resetAttempts(Long projectId) {
        if (projectId != null) {
            String prefix = projectId + ":";
            resetQuietKeys(key -> key.startsWith(prefix));
        }
    }

    /**
     * Drops every repair-budget entry of one project unconditionally. Called on a fresh
     * consumer run (a human restart after CAP_REACHED must actually get a new budget even
     * inside the quiet window — resetAttempts' quiet rule is only for post-commit resets).
     */
    public void clearAttempts(Long projectId) {
        if (projectId == null) {
            return;
        }
        String prefix = projectId + ":";
        attempts.keySet().removeIf(key -> key.startsWith(prefix));
        lastRepairAt.keySet().removeIf(key -> key.startsWith(prefix));
        lastTargetCheckAt.keySet().removeIf(key -> key.startsWith(projectId + ":"));
    }

    /** 只重置某一个目标的预算；多目标项目里由该目标自己的成功提交调用。 */
    public void resetAttempts(Long projectId, Long targetDbId) {
        if (projectId != null) {
            String key = projectId + ":" + (targetDbId == null ? "default" : targetDbId);
            resetQuietKeys(key::equals);
        }
    }

    /** Drops the budget of keys whose last repair is older than the quiet window. */
    private void resetQuietKeys(java.util.function.Predicate<String> match) {
        long now = System.currentTimeMillis();
        for (String key : attempts.keySet()) {
            if (!match.test(key)) {
                continue;
            }
            Long last = lastRepairAt.get(key);
            if (last == null || now - last >= RESET_QUIET_MS) {
                attempts.remove(key);
                lastRepairAt.remove(key);
            }
        }
    }

    private static String attemptKey(SyncContext ctx) {
        Long targetId = ctx.getTargetConfig() == null
                ? null : ctx.getTargetConfig().getId();
        return ctx.projectId() + ":" + (targetId == null ? "default" : targetId);
    }

    /**
     * The tables this cycle should rebuild: every selected source table whose target is absent,
     * plus the one the fault named — always. The named table may have been recreated (empty) by
     * someone else between the failure and this call, and its rows are still missing, so it is
     * reloaded regardless of the probe.
     */
    private List<String> collectMissingTables(SyncContext ctx,
                                              CdcTargetTableMissingException fault)
            throws SQLException {
        Set<String> missing = new LinkedHashSet<>();
        try (Connection source = dataSourceManager.getConnection(ctx.getSourceConfig());
             Connection target = dataSourceManager.getConnection(ctx.getTargetConfig())) {
            List<String> sourceTables = ctx.getSourceReader()
                    .listTableNames(source, ctx.getSourceSchema());
            boolean faultTableWasListed = false;
            for (String sourceTable : sourceTables) {
                if (fault != null && sourceTable.equalsIgnoreCase(fault.sourceTable())) {
                    faultTableWasListed = true;
                }
                if (!ctx.getConfig().includesTable(sourceTable)) {
                    continue;
                }
                String targetTable = ctx.getConfig().targetTableName(sourceTable);
                if (!TargetTableVerifier.tableExists(target, ctx.getTargetSchema(), targetTable,
                        ctx.effectiveTargetType(), ctx.targetPreservesIdentifierCase(targetTable))) {
                    missing.add(sourceTable);
                }
            }
            if (fault != null && !faultTableWasListed) {
                // 源表已经不存在:没有东西可灌,修复无从谈起。
                return List.of();
            }
            if (fault != null && faultTableWasListed) {
                missing.add(sourceTableNamed(sourceTables, fault.sourceTable()));
            }
        }
        return new ArrayList<>(missing);
    }

    private List<String> missingTargetTables(SyncContext ctx, List<String> sourceTables) {
        List<String> stillMissing = new ArrayList<>();
        try (Connection target = dataSourceManager.getConnection(ctx.getTargetConfig())) {
            for (String sourceTable : sourceTables) {
                String targetTable = ctx.getConfig().targetTableName(sourceTable);
                if (!TargetTableVerifier.tableExists(target, ctx.getTargetSchema(), targetTable,
                        ctx.effectiveTargetType(), ctx.targetPreservesIdentifierCase(targetTable))) {
                    stillMissing.add(targetTable);
                }
            }
        } catch (SQLException e) {
            log.debug("Could not re-check repaired target tables: {}", e.getMessage());
            // 验证不了就不宣称成功,也不宣称失败之外的表已到位:交给消费者按失败处理。
            return sourceTables;
        }
        return stillMissing;
    }

    private static String sourceTableNamed(List<String> sourceTables, String name) {
        for (String candidate : sourceTables) {
            if (candidate.equalsIgnoreCase(name)) {
                return candidate;
            }
        }
        return name;
    }

    private void recordRepair(SyncContext ctx, List<String> sourceTables, SyncResult result,
                              int closedTasks) {
        String closed = closedTasks == 0 ? ""
                : "; closed " + closedTasks + " open skipped-DDL task(s) as completed by"
                        + " the rebuild";
        for (String sourceTable : sourceTables) {
            String targetTable = ctx.getConfig().targetTableName(sourceTable);
            long rows = result == null ? 0L : result.rowsInsertedFor(sourceTable);
            String detail = REPAIR_LOG_MARKER + "recreated target table "
                    + (targetTable == null ? sourceTable : targetTable)
                    + " and reloaded it from the source (" + rows
                    + " row(s) written); the CDC position was left untouched, so replay"
                    + " continues from the same point" + closed;
            try {
                stateWriter.recordLog(ctx.projectId(), ObjectType.TABLE, sourceTable,
                        ChangeType.INFO, detail, true, 0L,
                        (int) Math.min(Integer.MAX_VALUE, rows));
            } catch (RuntimeException e) {
                log.warn("Project {}: repaired target table {} but could not record the repair"
                        + " entry: {}", ctx.projectId(), sourceTable, e.toString());
            }
        }
    }

    /** The sentinel may arrive wrapped by a driver or an engine-level wrapper. */
    private static CdcTargetTableMissingException findMissingTableFault(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof CdcTargetTableMissingException missing) {
                return missing;
            }
        }
        return null;
    }
}
