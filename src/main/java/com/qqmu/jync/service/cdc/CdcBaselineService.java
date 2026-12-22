package com.qqmu.jync.service.cdc;

import static com.qqmu.jync.util.CollectionUtil.containsIgnoreCase;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.function.BooleanSupplier;

import org.springframework.stereotype.Service;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.service.connection.PoolContentionException;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.projection.redis.RedisBaselineService;
import com.qqmu.jync.service.sync.AutoSyncService;
import com.qqmu.jync.service.sync.LockLostException;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncTaskStore;

import lombok.extern.slf4j.Slf4j;

/**
 * Records the position, re-seeds the target with a chunked full load, then hands off
 * to streaming (task book B4: 记位点 → 分块全量 → 回放). The overlap between the
 * snapshot and the stream is absorbed by idempotent upserts — nothing in this class
 * needs to be exactly-once.
 *
 * <p>The position row is written BEFORE the full load starts, so events that happen
 * during the load are already covered by the resume point. baseline_done flips to
 * true only after the load completes; a crash mid-baseline leaves it false and the
 * whole baseline reruns (Review Focus #4).
 */
@Slf4j
@Service
public class CdcBaselineService {

    private final CdcPositionStore positionStore;
    private final BinlogClientFactory clientFactory;
    private final SyncTaskStore taskStore;
    private final DataSourceManager dataSourceManager;
    private final SyncEngine engine;
    private final RedisBaselineService redisBaseline;
    /** Optional so hand-built baseline tests keep their constructor; Spring injects it. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.kafka.KafkaBaselineService kafkaBaseline;
    private final AutoSyncService autoSync;

    /**
     * Optional metadata reader: production injects it; hand-built unit tests may leave it
     * null. Used only to derive legacy baseline coverage from per-table progress rows once.
     */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private SyncStateWriter stateWriter;

    /**
     * Fan-out runtimes of this node. When one is registered for the project, the baseline
     * loads every target through the shared runtime instead of the project's single target —
     * same anchor, same not-done/retry semantics, and no per-engine fan-out branch.
     */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.fanout.FanoutRuntimeRegistry fanoutRuntimes;

    /**
     * Optional circular-safe field injection: when a baseline full load fails because a
     * selected target table was dropped mid-run, the same targeted repair used by streaming
     * recreates and reloads only the missing table(s), then the baseline is retried once.
     */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private CdcTargetRepairService targetRepair;

    @org.springframework.beans.factory.annotation.Autowired
    public CdcBaselineService(CdcPositionStore positionStore, BinlogClientFactory clientFactory,
                              SyncTaskStore taskStore,
                              DataSourceManager dataSourceManager, SyncEngine engine,
                              RedisBaselineService redisBaseline, AutoSyncService autoSync) {
        this.positionStore = positionStore;
        this.clientFactory = clientFactory;
        this.taskStore = taskStore;
        this.dataSourceManager = dataSourceManager;
        this.engine = engine;
        this.redisBaseline = redisBaseline;
        this.autoSync = autoSync;
    }

    /** Kept for hand-built consumers/tests written before auto-sync existed. */
    public CdcBaselineService(CdcPositionStore positionStore, BinlogClientFactory clientFactory,
                              SyncTaskStore taskStore,
                              DataSourceManager dataSourceManager, SyncEngine engine,
                              RedisBaselineService redisBaseline) {
        this(positionStore, clientFactory, taskStore, dataSourceManager, engine, redisBaseline,
                null);
    }

    /** SHOW BINARY LOG STATUS (8.4+) with SHOW MASTER STATUS fallback; GTID set when gtid_mode=ON. */
    public CdcPositionMark readCurrentPosition(DatabaseConfig source) {
        try (Connection conn = dataSourceManager.getConnection(source)) {
            String file = null;
            long pos = 4L;
            try (Statement st = conn.createStatement()) {
                ResultSet rs = firstNonEmpty(st, "SHOW BINARY LOG STATUS", "SHOW MASTER STATUS");
                if (rs != null) {
                    file = rs.getString("File");
                    pos = rs.getLong("Position");
                    rs.close();
                }
            }
            String gtidSet = readGtidSet(conn);
            if (file == null || file.isBlank()) {
                throw new IllegalStateException(
                        "Could not read binary log position — is log_bin enabled?");
            }
            return new CdcPositionMark(file, pos, gtidSet);
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to read binlog position: " + e.getMessage(), e);
        }
    }

    /**
     * The MySQL GTID set to resume from, or null when the server has none to offer.
     *
     * <p>GTID is an optimisation, never a requirement: the file/position pair read above is
     * a complete resume point on its own. MariaDB has no {@code gtid_mode} variable at all
     * (its GTID is a different, domain-server-sequence format that the MySQL binlog client
     * cannot consume), and several MySQL-wire products omit it too. Letting that one query
     * abort the whole baseline parked every such source before it wrote a single row — the
     * SQLException escaped to the caller's catch and became
     * "Failed to read binlog position".
     */
    private String readGtidSet(Connection conn) {
        try (Statement st = conn.createStatement()) {
            ResultSet rs = st.executeQuery("SELECT @@GLOBAL.gtid_mode");
            String mode = rs.next() ? rs.getString(1) : "OFF";
            rs.close();
            if (!"ON".equalsIgnoreCase(mode)) {
                return null;
            }
            rs = st.executeQuery("SELECT @@GLOBAL.gtid_executed");
            String set = rs.next() ? rs.getString(1) : null;
            rs.close();
            return set == null || set.isBlank() ? null : set;
        } catch (SQLException e) {
            log.info("Source does not expose a MySQL GTID set ({}); resuming from the"
                    + " file/position pair instead", e.getMessage());
            return null;
        }
    }

    private ResultSet firstNonEmpty(Statement st, String... statements) {
        for (String sql : statements) {
            try {
                ResultSet rs = st.executeQuery(sql);
                if (rs.next()) {
                    return rs;
                }
                rs.close();
            } catch (SQLException ignored) {
                // 8.0-: SHOW BINARY LOG STATUS 不存在,落到下一个
            }
        }
        return null;
    }

    /**
     * LogMiner: current SCN of the source database — the baseline anchor and the resume
     * watermark of the next mining session.
     *
     * <p>v1.9.0: the SCN source is dialect-dependent and comes from the dialect itself
     * ({@link MiningDialect#highWaterScn}) instead of a hardcoded Oracle query. Oracle
     * reads {@code V$DATABASE.CURRENT_SCN}; DM8 has no such column (measured
     * {@code [-2111]}) and uses the newest archived file's {@code NEXT_CHANGE#} — the same
     * value the miner resumes from, so the anchor and the resume point cannot disagree
     * (docs/dm-logminer-spike.md §2.3.1).
     */
    public long readCurrentScn(DatabaseConfig source) {
        try (Connection conn = dataSourceManager.getConnection(source)) {
            MiningDialect dialect;
            try {
                dialect = MiningDialects.detect(conn);
            } catch (SQLException e) {
                throw new IllegalStateException("Failed to read the source start SCN: "
                        + e.getMessage(), e);
            }
            long scn;
            try {
                scn = dialect.highWaterScn(conn);
            } catch (SQLException e) {
                throw new IllegalStateException("Failed to read the source start SCN: "
                        + e.getMessage(), e);
            }
            if (scn == DmLogMinerDialect.NO_HIGH_WATER) {
                // First baseline on a DM instance whose archiving is enabled but which has
                // not switched a redo file yet: V$ARCHIVED_LOG is empty, while the online
                // redo LSN already exists. Anchor there and let the consumer wait for the
                // covering archive file (or switch it on demand when the project opted in),
                // instead of failing the baseline before the full load can even begin.
                SQLException lsnFailure = null;
                if (dialect instanceof DmLogMinerDialect dm) {
                    try {
                        long fileLsn = dm.currentFileLsn(conn);
                        if (fileLsn != DmLogMinerDialect.NO_FILE_LSN) {
                            scn = fileLsn;
                            log.info("DM source has no archived redo yet; CDC baseline anchors"
                                    + " at current online redo LSN {} and mining will wait for"
                                    + " the archive file covering it", scn);
                        }
                    } catch (SQLException e) {
                        lsnFailure = e;
                    }
                }
                if (scn == DmLogMinerDialect.NO_HIGH_WATER) {
                    // No archive and no readable online LSN: no anchor to start from. Retrying
                    // never helps; the message names the one command that does.
                    IllegalStateException failure = new IllegalStateException(
                            "The source has no archived redo yet, so the baseline has no start"
                            + " SCN: DM can only mine archived files. Run ALTER SYSTEM SWITCH"
                            + " LOGFILE (or schedule a job that does it every minute) and retry;"
                            + " also confirm RLOG_APPEND_LOGIC=2 so the redo carries full old"
                            + " images."
                            + (lsnFailure == null ? ""
                                    : " Reading V$RLOG.FILE_LSN also failed ("
                                            + lsnFailure.getMessage()
                                            + "); grant SELECT ON V$RLOG to the source account"
                                            + " if it is not a DBA."));
                    if (lsnFailure != null) {
                        failure.addSuppressed(lsnFailure);
                    }
                    throw failure;
                }
            }
            Long activeFloor = null;
            try {
                activeFloor = dialect.oldestActiveTransactionScn(conn);
            } catch (SQLException e) {
                if (!isActiveTransactionViewUnavailable(e)) {
                    // Only the documented grant gap may degrade the floor. A transient read
                    // failure (connection reset, timeout, out-of-memory) must fail the
                    // baseline: anchoring at the current SCN after one would permanently
                    // skip a transaction that was open at snapshot time and commits later
                    // (the baseline row would already say done).
                    throw new IllegalStateException("Failed to read the source active-"
                            + "transaction watermark: " + e.getMessage(), e);
                }
                // The floor is a safety enhancement, not a prerequisite: a PDB account
                // granted only the documented V$DATABASE/V$LOG/V$LOGMINER views cannot
                // read V$TRANSACTION (ORA-00942 on 23ai). Failing the whole baseline
                // would make CDC unusable for that deployment; proceed with the current
                // SCN and tell the operator what is lost (a transaction open at snapshot
                // time may need a re-baseline if it commits late).
                log.warn("Could not read V$TRANSACTION for project {} ({}); the baseline"
                        + " anchor is not lowered to an open transaction's start. Grant"
                        + " SELECT ON V$TRANSACTION to the source account to enable that"
                        + " protection", source.getName(), e.getMessage());
            }
            if (activeFloor != null && activeFloor > 0 && activeFloor < scn) {
                // The full-load snapshot does not contain an uncommitted transaction, but
                // its redo may start before the current SCN. Anchor below its start so the
                // stream can replay it after COMMIT; replaying the overlap with the
                // snapshot is idempotent.
                log.info("CDC baseline anchor lowered from SCN {} to open transaction start {}"
                        + " so its DML can be replayed after commit", scn, activeFloor);
                scn = activeFloor;
            }
            return scn;
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to read the source start SCN: "
                    + e.getMessage(), e);
        }
    }

    /**
     * PG family: current WAL LSN — the baseline anchor for the logical-slot consumer. The
     * slot replay resumes from strictly beyond this point (the full-load overlaps the
     * window; idempotent upsert covers the double-write).
     *
     * <p>v1.9.0: the function name is dialect-dependent. openGauss 5.0.0 forked PG 9.2 and
     * has no {@code pg_current_wal_lsn()} at all (measured: "function does not exist");
     * it keeps {@code pg_current_xlog_location()}. Vanilla PostgreSQL keeps the v1.7.0
     * query byte for byte.
     */
    public String readCurrentLsnPg(DatabaseConfig source) {
        try (Connection conn = dataSourceManager.getConnection(source)) {
            String sql = PgLogicalDialect.detectLive(conn).currentLsnSql();
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(sql)) {
                if (!rs.next()) {
                    throw new IllegalStateException("Could not read the current WAL position ("
                            + sql + ")");
                }
                String lsn = rs.getString(1);
                if (lsn == null || lsn.isBlank()) {
                    throw new IllegalStateException(
                            "The current WAL position query returned empty (" + sql + ")");
                }
                return lsn.trim();
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to read PostgreSQL LSN: " + e.getMessage(), e);
        }
    }

    /** The lowest LSN SQL Server accepts; used when nothing has been captured yet. */
    static final String SQLSERVER_ZERO_LSN = "0x00000000000000000000";

    /**
     * SQL Server: max committed LSN across all capture instances
     * ({@code sys.fn_cdc_get_max_lsn()}) — the baseline anchor; read back as a hex string
     * because the JDBC driver hands it back as binary(10).
     *
     * <p>{@code fn_cdc_get_max_lsn()} reads {@code cdc.lsn_time_mapping}, which stays
     * EMPTY until the capture job has processed its first transaction. A freshly enabled
     * database therefore returns NULL even though CDC is on — verified on SQL Server 2022:
     * after {@code sp_cdc_enable_db} + {@code sp_cdc_enable_table}, before any capture run,
     * the function returns NULL. Treating that as "CDC disabled" parked the consumer in the
     * ERROR hat and demanded a manual rebaseline. Since nothing has been captured at that
     * moment, anchoring at LSN zero is equivalent to "start from now": replay cannot begin
     * before any real event, and the first captured change is applied in order.
     *
     * <p>Genuine {@code is_cdc_enabled=0} still fails — that state must not be papered over.
     */
    public String readCurrentLsnSqlServer(DatabaseConfig source) {
        try (Connection conn = dataSourceManager.getConnection(source);
             Statement st = conn.createStatement()) {
            String lsn;
            try (ResultSet rs = st.executeQuery(
                    "SELECT CONVERT(varchar(32), sys.fn_cdc_get_max_lsn(), 1)")) {
                lsn = rs.next() ? rs.getString(1) : null;
            }
            if (lsn != null && !lsn.isBlank()) {
                return lsn.trim();
            }
            Boolean enabled = readCdcDbEnabled(st);
            if (Boolean.TRUE.equals(enabled)) {
                log.info("SQL Server CDC: fn_cdc_get_max_lsn() is NULL but the database has"
                        + " CDC enabled — no change has been captured yet; anchoring the"
                        + " baseline at {}", SQLSERVER_ZERO_LSN);
                return SQLSERVER_ZERO_LSN;
            }
            if (Boolean.FALSE.equals(enabled)) {
                throw new IllegalStateException("fn_cdc_get_max_lsn() returned NULL and"
                        + " sys.databases.is_cdc_enabled=0 — SQL Server CDC is not enabled"
                        + " on this database; run EXEC sys.sp_cdc_enable_db;");
            }
            throw new IllegalStateException(
                    "Could not read sys.fn_cdc_get_max_lsn() — is SQL Server CDC enabled?");
        } catch (SQLException e) {
            throw new IllegalStateException(
                    "Failed to read SQL Server CDC LSN: " + e.getMessage(), e);
        }
    }

    /** db-level CDC flag, or null when undeterminable (old server, missing permission). */
    private static Boolean readCdcDbEnabled(Statement st) {
        try (ResultSet rs = st.executeQuery(
                "SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()")) {
            return rs.next() ? rs.getBoolean(1) : null;
        } catch (SQLException e) {
            return null;
        }
    }

    /**
     * Records the capture strategy's current position as the baseline anchor and returns
     * the LogMiner SCN (null for every other strategy) so the caller can re-check the
     * archive floor once the load finishes. Exposed through {@link CdcBaselineAnchor} so
     * the Redis baseline can record the same anchor without a service cycle.
     */
    public Long recordBaselineAnchor(SyncContext ctx) {
        long projectId = ctx.getProject().getId();
        // Hand-built contexts (tests, the Redis baseline's callers) may carry no config at
        // all; they behaved like POLLING before this method existed, and still do.
        CaptureStrategy strategy = ctx.getConfig() == null
                ? CaptureStrategy.POLLING
                : ctx.getConfig().getCaptureStrategyOrDefault();
        // A baseline that failed halfway leaves its position row not-done. Resuming it must
        // keep that anchor and the chunk checkpoints: replacing the anchor would skip every
        // change between the old and new position, and resetting progress would throw away
        // the completed tables' resume state. A deliberate rebuild deletes the position
        // first, so this branch is only the "continue unfinished baseline" path.
        if (ctx.getProject().getTargetKindOrDefault() != SyncTargetKind.REDIS) {
            CdcPosition existing = positionStore.find(projectId).orElse(null);
            // A kind switch resets the row without deleting it (the Redis key contract lives
            // there), so a not-done row may carry no anchor at all. Treating it as a resume
            // would mark the baseline done while the next consumer has nowhere to start —
            // on a skip-full-load Kafka target that silently drops every change. Only a row
            // that still has a capture position can actually resume.
            if (existing != null && !Boolean.TRUE.equals(existing.isBaselineDone())
                    && hasAnchor(existing)) {
                log.info("CDC baseline for project {} resumes from its existing anchor;"
                        + " completed tables and chunk checkpoints are kept", projectId);
                return existing.getScn();
            }
        }
        Long logMinerAnchorScn = null;
        switch (strategy) {
            case LOGMINER_CDC: {
                long scn = readCurrentScn(ctx.getSourceConfig());
                logMinerAnchorScn = scn;
                positionStore.recordBaselineStartScn(projectId, scn);
                engine.resetProject(projectId);
                log.info("CDC baseline for project {}: full load from SCN {} (LogMiner)",
                        projectId, scn);
                break;
            }
            case PG_LOGICAL_CDC: {
                String lsn = readCurrentLsnPg(ctx.getSourceConfig());
                positionStore.recordBaselineStartLsn(projectId, lsn);
                engine.resetProject(projectId);
                log.info("CDC baseline for project {}: full load from LSN {} (PG logical)",
                        projectId, lsn);
                break;
            }
            case SQLSERVER_CDC: {
                String lsn = readCurrentLsnSqlServer(ctx.getSourceConfig());
                positionStore.recordBaselineStartLsn(projectId, lsn);
                engine.resetProject(projectId);
                log.info("CDC baseline for project {}: full load from LSN {} (SQL Server CDC)",
                        projectId, lsn);
                break;
            }
            case YSTREAM_CDC: {
                // 崖山没有 SHOW MASTER STATUS,锚点也不是这里读的:YStreamServiceLifecycle
                // 创建服务时已经从 RESTART_POSITION 读出基线起点并写成 recordBaselineStartLsn。
                // 落进 default 会去读 binlog 位点,项目一开始就被 park 在 ERROR。
                engine.resetProject(projectId);
                log.info("CDC baseline for project {}: full load; YStream replay starts at the"
                        + " anchor recorded when the service was created", projectId);
                break;
            }
            case POLLING:
            case FULL_COMPARE:
            case BINLOG_CDC:
            default: {
                CdcPositionMark mark = readCurrentPosition(ctx.getSourceConfig());
                positionStore.recordBaselineStart(projectId, mark.getFile(), mark.getPos(),
                        mark.getGtidSet(), clientFactory.serverIdFor(projectId));
                engine.resetProject(projectId);
                log.info("CDC baseline for project {}: full load from position {}:{}",
                        projectId, mark.getFile(), mark.getPos());
                break;
            }
        }
        return logMinerAnchorScn;
    }

    /** Per-project last idle column re-check timestamp. */
    private final Map<String, Long> columnRecheckAt = new ConcurrentHashMap<>();

    /** Default ten minutes; tests shorten it through this system property. */
    static long columnRecheckMs() {
        return Long.getLong("jync.cdc.column-recheck-ms", 10 * 60_000L);
    }

    /**
     * Idle-table companion of {@link CdcTargetColumnAutoAdd}: engines whose stream carries no
     * DDL (PG logical decoding, SQL Server CDC, YStream) otherwise learn about a new source
     * column only from the next row event of that table. The consumers' periodic scan calls
     * this; every ten minutes it re-reads the source metadata of the synced tables and adds
     * missing nullable columns, so an idle table's target catches up without any write.
     */
    public void recheckMissingColumns(SyncContext ctx) {
        if (ctx == null || ctx.getConfig() == null || ctx.getProject() == null
                || !ctx.getConfig().isCdcAutoAddColumns()
                || ctx.getProject().getTargetKindOrDefault() != SyncTargetKind.JDBC) {
            return;
        }
        CaptureStrategy strategy = ctx.getConfig().getCaptureStrategyOrDefault();
        if (strategy != CaptureStrategy.PG_LOGICAL_CDC
                && strategy != CaptureStrategy.SQLSERVER_CDC
                && strategy != CaptureStrategy.YSTREAM_CDC) {
            return;
        }
        String key = ctx.projectId() + ":columns";
        long now = System.currentTimeMillis();
        Long last = columnRecheckAt.get(key);
        if (last != null && now - last < columnRecheckMs()) {
            return;
        }
        columnRecheckAt.put(key, now);
        try (Connection source = dataSourceManager.getConnection(ctx.getSourceConfig());
             Connection target = dataSourceManager.getConnection(ctx.getTargetConfig())) {
            java.util.Collection<String> tables = ctx.getConfig().getTables();
            if (tables == null || tables.isEmpty()) {
                tables = ctx.getSourceReader().listTableNames(source, ctx.getSourceSchema());
            }
            for (String table : tables) {
                if (table == null || !ctx.getConfig().includesTable(table)) {
                    continue;
                }
                String targetTable = ctx.getConfig().targetTableName(table);
                if (!com.qqmu.jync.util.TargetTableVerifier.tableExists(target,
                        ctx.getTargetSchema(), targetTable, ctx.effectiveTargetType(),
                        ctx.targetPreservesIdentifierCase(targetTable))) {
                    continue; // not created yet; the baseline's structure phase owns it
                }
                TableMeta meta = ctx.getSourceReader()
                        .readTable(source, ctx.getSourceSchema(), table);
                if (meta == null || !meta.hasPrimaryKey()) {
                    continue;
                }
                CdcTargetColumnAutoAdd.addMissingNullableColumns(ctx,
                        CdcTableBinding.of(ctx.getSourceSchema(), table, meta, targetTable,
                                java.util.Collections.emptyMap()),
                        null);
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("Project {}: idle column re-check skipped: {}", ctx.projectId(),
                    e.toString());
        }
    }

    /**
     * Adds source tables that appeared after the auto-sync switch was enabled and gives each
     * one its own full load, without resetting the CDC position or touching other tables.
     *
     * <p>The caller invokes this without an in-flight target apply transaction: between
     * cycles for polling engines, or at a transaction boundary inside the streaming loop
     * (the stream is paused in the same consumer thread while the new table loads). The
     * stored position is therefore the anchor: changes made during the load are replayed
     * from it afterwards, and the new tables' full load covers their rows up to the load;
     * both are idempotent upserts. A failed load rolls the additions back so the next
     * reconnect retries instead of streaming a table with missing history.
     *
     * @return true when at least one table was added and loaded
     */
    public boolean reconcileAutoSync(SyncContext ctx) throws Exception {
        return reconcileAutoSync(ctx, null);
    }

    /**
     * Cheap check used at a safe transaction boundary inside a long-lived PG replication
     * stream: true when a newly created table looks eligible for auto-sync. The caller then
     * closes/reconnects the stream and lets the outer cycle run the heavy baseline between
     * connections instead of leaving the walsender without status replies while the load
     * runs (which can exceed wal_sender_timeout and kill the stream). This does not mutate
     * the config or ignore-list; the real reconcile decides eligibility afterward.
     */
    public boolean hasNewAutoSyncTables(SyncContext ctx) {
        if (autoSync == null || ctx == null || ctx.getConfig() == null
                || !ctx.getConfig().isAutoSyncNewTables()) {
            return false;
        }
        CaptureStrategy strategy = ctx.getConfig().getCaptureStrategyOrDefault();
        if (strategy != CaptureStrategy.BINLOG_CDC
                && strategy != CaptureStrategy.PG_LOGICAL_CDC
                && strategy != CaptureStrategy.LOGMINER_CDC
                && strategy != CaptureStrategy.SQLSERVER_CDC
                && strategy != CaptureStrategy.YSTREAM_CDC) {
            return false;
        }
        if (ctx.getProject() == null
                || ctx.getProject().getTargetKindOrDefault().isEventTarget()) {
            return false;
        }
        com.qqmu.jync.dto.SyncConfig config = ctx.getConfig();
        List<String> known = config.getAutoSyncKnownTables();
        if (known == null) {
            return false;                  // first-enable snapshot happens in reconcile()
        }
        if (!config.isObjectSelectionExplicit() && config.getTables().isEmpty()) {
            return false;
        }
        java.util.Set<String> seen = new java.util.HashSet<>();
        for (String t : known) {
            if (t != null) {
                seen.add(t.toUpperCase(java.util.Locale.ROOT));
            }
        }
        for (String t : config.getTables()) {
            if (t != null) {
                seen.add(t.toUpperCase(java.util.Locale.ROOT));
            }
        }
        if (config.getAutoSyncIgnoredTables() != null) {
            for (String t : config.getAutoSyncIgnoredTables()) {
                if (t != null) {
                    seen.add(t.toUpperCase(java.util.Locale.ROOT));
                }
            }
        }
        try (Connection conn = dataSourceManager.getConnection(ctx.getSourceConfig())) {
            for (String table : ctx.getSourceReader().listTableNames(conn, ctx.getSourceSchema())) {
                if (table == null || table.isBlank()) {
                    continue;
                }
                if (!seen.contains(table.toUpperCase(java.util.Locale.ROOT))) {
                    return true;
                }
            }
            return false;
        } catch (SQLException | RuntimeException e) {
            log.debug("Project {}: auto-sync candidate check skipped: {}",
                    ctx.projectId(), e.toString());
            return false;
        }
    }

    /**
     * @param beforeLoad runs after the new tables were added to the config and before their
     *     full load; the YStream engine uses it to extend the service's table list first, so
     *     changes made after the snapshot are already inside the stream.
     */
    public boolean reconcileAutoSync(SyncContext ctx,
                                     java.util.function.Consumer<List<String>> beforeLoad)
            throws Exception {
        CaptureStrategy strategy = ctx.getConfig() == null
                ? CaptureStrategy.POLLING : ctx.getConfig().getCaptureStrategyOrDefault();
        if (autoSync == null || ctx.getConfig() == null
                || !ctx.getConfig().isAutoSyncNewTables()
                // Engines whose stream already carries any table of the schema: binlog and
                // PG test_decoding (which decodes the whole database, no publication or
                // enablement step), LogMiner — whose Oracle side needs per-table ALL
                // COLUMN LOGGING — SQL Server CDC — whose capture instance is created
                // below with the role an existing instance already uses — and YStream,
                // whose service table list is extended by the consumer's beforeLoad hook.
                || (strategy != CaptureStrategy.BINLOG_CDC
                        && strategy != CaptureStrategy.PG_LOGICAL_CDC
                        && strategy != CaptureStrategy.LOGMINER_CDC
                        && strategy != CaptureStrategy.SQLSERVER_CDC
                        && strategy != CaptureStrategy.YSTREAM_CDC)
                || ctx.getProject().getTargetKindOrDefault().isEventTarget()) {
            return false;
        }
        List<String> added;
        try (Connection conn = dataSourceManager.getConnection(ctx.getSourceConfig())) {
            List<String> sourceTables = ctx.getSourceReader()
                    .listTableNames(conn, ctx.getSourceSchema());
            added = autoSync.reconcile(ctx.getProject(), ctx.getConfig(), sourceTables, name -> {
                try {
                    TableMeta table = ctx.getSourceReader()
                            .readTable(conn, ctx.getSourceSchema(), name);
                    return table != null && table.hasPrimaryKey();
                } catch (SQLException e) {
                    // Let the reconciler treat a metadata failure as retryable instead of a
                    // permanently keyless table.
                    throw new IllegalStateException("cannot read metadata for " + name + ": "
                            + e.getMessage(), e);
                }
            });
        }
        if (added.isEmpty()) {
            return false;
        }
        try {
            // MySQL replay from the stored project position would otherwise re-apply
            // history (including old DDL) that the snapshot being loaded already reflects.
            String anchor = strategy == CaptureStrategy.BINLOG_CDC
                    ? readTargetedBaselineAnchor(ctx) : null;
            if (strategy == CaptureStrategy.LOGMINER_CDC) {
                enableMiningLogging(ctx, added);
            } else if (strategy == CaptureStrategy.SQLSERVER_CDC) {
                enableSqlServerCapture(ctx, added);
            }
            if (beforeLoad != null) {
                beforeLoad.accept(added);
            }
            // A fan-out project has one capture and N writers; engine.runCycle() writes only
            // the primary target. Run the fan-out baseline instead so every extra target
            // gets the new table's history in the same generation.
            com.qqmu.jync.service.fanout.FanoutRuntime fanout =
                    fanoutRuntimes == null ? null : fanoutRuntimes.get(ctx.projectId());
            if (fanout != null) {
                fanout.baseline();
                rememberBaselineScope(ctx);
                recordAutoSyncAnchors(ctx.projectId(), added, anchor);
                log.info("Project '{}': auto-sync fan-out baseline loaded {} new table(s)"
                        + " into every target: {}", ctx.projectId(), added.size(), added);
                return true;
            }
            SyncResult result = engine.runCycle(ctx.toBuilder()
                    .repairTables(new LinkedHashSet<>(added))
                    .cdcRepairRun(true)
                    .build());
            if (!result.isSuccess() || result.isDeferred()) {
                // A deferred round read nothing (the pool was busy). The tables are already
                // in the selection; treating this as success would leave them permanently
                // "known" without any history on the target.
                throw new IllegalStateException("auto-sync baseline did not run for "
                        + added + ": " + (result.isDeferred() ? "deferred"
                                : String.valueOf(result.getErrors())));
            }
            rememberBaselineScope(ctx);
            recordAutoSyncAnchors(ctx.projectId(), added, anchor);
            log.info("Project '{}': auto-sync baseline loaded {} new table(s): {}",
                    ctx.projectId(), added.size(), added);
            return true;
        } catch (RuntimeException | Error e) {
            autoSync.rollback(ctx.getProject(), ctx.getConfig(), added);
            throw e;
        } catch (SQLException e) {
            autoSync.rollback(ctx.getProject(), ctx.getConfig(), added);
            throw new IllegalStateException("auto-sync: cannot prepare the new table(s) "
                    + added + " for LogMiner: " + e.getMessage(), e);
        } catch (InterruptedException e) {
            autoSync.rollback(ctx.getProject(), ctx.getConfig(), added);
            Thread.currentThread().interrupt();
            throw e;
        } catch (Exception e) {
            autoSync.rollback(ctx.getProject(), ctx.getConfig(), added);
            throw e;
        }
    }

    /**
     * Gives tables that were newly added to a stopped CDC project's selection their own
     * baseline, without clearing the project's stream position or reloading the tables that
     * were already covered.
     *
     * <p>The old position stays the replay anchor: changes to existing tables continue from
     * it. For a newly selected table the snapshot covers the source as of the load, and the
     * replay from the old position is idempotent over that snapshot. On MySQL binlog a
     * per-table replay floor is recorded just before the load and the handler drops older
     * events for that table, so DDL, truncate or schema history from before the baseline can
     * never be replayed against the new snapshot. A failure leaves the coverage unchanged so
     * the next start retries instead of streaming a table with missing history.
     *
     * @param beforeLoad optional hook run after the new tables are validated and before
     *     their full load
     * @return true when at least one table was baselined
     */
    public boolean reconcileNewSelectedTables(SyncContext ctx) throws Exception {
        return reconcileNewSelectedTables(ctx, null);
    }

    /**
     * Startup variant used by every log-CDC consumer: runs the targeted baseline and wraps
     * checked failures as a fatal start error. Shared so the five engines keep identical
     * classification and wording instead of carrying five copy-pasted wrappers.
     */
    public void reconcileNewSelectedTablesStrict(SyncContext ctx) {
        try {
            reconcileNewSelectedTables(ctx);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("CDC baseline of newly selected tables failed: "
                    + CdcFailureClassifier.describe(e), e);
        }
    }

    /** @see #reconcileNewSelectedTables(SyncContext) */
    public boolean reconcileNewSelectedTables(SyncContext ctx,
                                              java.util.function.Consumer<List<String>> beforeLoad)
            throws Exception {
        if (ctx == null || ctx.getProject() == null || ctx.getConfig() == null) {
            return false;
        }
        CaptureStrategy strategy = ctx.getConfig().getCaptureStrategyOrDefault();
        if (strategy != CaptureStrategy.BINLOG_CDC
                && strategy != CaptureStrategy.PG_LOGICAL_CDC
                && strategy != CaptureStrategy.LOGMINER_CDC
                && strategy != CaptureStrategy.SQLSERVER_CDC
                && strategy != CaptureStrategy.YSTREAM_CDC) {
            return false;
        }
        if (ctx.getProject().getTargetKindOrDefault().isEventTarget()) {
            return false;
        }
        // Fan-out owns a shared runtime and its own baseline layout; a single-target
        // project is the scope of per-table selection baselines for now.
        if (fanoutRuntimes != null && fanoutRuntimes.get(ctx.projectId()) != null) {
            return false;
        }
        SyncConfig config = ctx.getConfig();
        boolean explicitSelection = config.isObjectSelectionExplicit()
                || (config.getTables() != null && !config.getTables().isEmpty());
        if (!explicitSelection) {
            return false;                                  // legacy all-tables selection
        }
        LinkedHashSet<String> selected = new LinkedHashSet<>();
        if (config.getTables() != null) {
            for (String table : config.getTables()) {
                if (table != null && !table.isBlank()) {
                    selected.add(table.trim());
                }
            }
        }
        long projectId = ctx.projectId();
        CdcPosition position = positionStore.find(projectId).orElse(null);
        if (position == null || !Boolean.TRUE.equals(position.isBaselineDone())) {
            return false;                                  // the normal baseline owns this run
        }
        Set<String> covered;
        // A wildcard/absent scope means concrete coverage is unknown (legacy rows and
        // externally adopted all-tables baselines); do not treat later-added selected
        // tables as already covered.
        boolean legacyScope = !position.hasBaselineTableScope()
                || position.baselineCoversAllTables();
        if (!legacyScope) {
            covered = position.baselineTableNames();
        } else {
            covered = legacyCoveredTables(ctx, position, selected);
            // Persist the pruned known scope before loading: a failed batch must retry from
            // its unchanged coverage, not infer coverage from partially updated progress rows.
            LinkedHashSet<String> retained = intersectSelected(selected, covered);
            positionStore.updateBaselineTableScope(projectId, retained);
        }
        List<String> newlySelected = new ArrayList<>();
        for (String table : selected) {
            if (!containsIgnoreCase(covered, table)) {
                newlySelected.add(table);
            }
        }
        if (newlySelected.isEmpty()) {
            if (!sameTableSet(covered, selected)) {
                positionStore.updateBaselineTableScope(projectId, selected);
            }
            return false;
        }
        List<String> loadable = new ArrayList<>();
        List<String> skippedKeyless = new ArrayList<>();
        try (Connection conn = dataSourceManager.getConnection(ctx.getSourceConfig())) {
            for (String table : newlySelected) {
                if (ctx.getSourceReader() == null) {
                    loadable.add(table);
                    continue;
                }
                TableMeta meta = ctx.getSourceReader()
                        .readTable(conn, ctx.getSourceSchema(), table);
                // A metadata miss stays in the list: the engine reports the missing table
                // instead of silently claiming a baseline that never happened.
                if (meta == null || meta.hasPrimaryKey()) {
                    loadable.add(table);
                } else {
                    skippedKeyless.add(table);
                }
            }
        }
        if (!skippedKeyless.isEmpty()) {
            log.warn("Project '{}': newly selected table(s) {} have no primary key and cannot"
                    + " be captured by CDC; skipped their targeted baseline", projectId,
                    skippedKeyless);
        }
        // Tables without a primary key are deliberately left out of the baseline scope:
        // recording them as covered would skip their baseline forever if a PK is added
        // later while stopped, silently losing the rows that existed before that change.
        LinkedHashSet<String> coveredScope = withoutIgnoringCase(selected, skippedKeyless);
        if (loadable.isEmpty()) {
            if (!sameTableSet(covered, coveredScope)) {
                positionStore.updateBaselineTableScope(projectId, coveredScope);
            }
            return false;
        }
        // Only MySQL binlog needs a per-table replay floor today; the other engines rely on
        // their project position plus idempotent replay and are not gated by this map.
        String anchor = strategy == CaptureStrategy.BINLOG_CDC
                ? readTargetedBaselineAnchor(ctx) : null;
        try {
            if (strategy == CaptureStrategy.LOGMINER_CDC) {
                enableMiningLogging(ctx, loadable);
            } else if (strategy == CaptureStrategy.SQLSERVER_CDC) {
                enableSqlServerCapture(ctx, loadable);
            }
            if (beforeLoad != null) {
                beforeLoad.accept(loadable);
            }
            SyncResult result = engine.runCycle(ctx.toBuilder()
                    .repairTables(new LinkedHashSet<>(loadable))
                    .cdcRepairRun(true)
                    .build());
            if (result == null) {
                throw new IllegalStateException("new-table baseline produced no result for "
                        + loadable);
            }
            if (result.isDeferred()) {
                throw new PoolContentionException("new-table CDC baseline for project "
                        + projectId + " was deferred: " + loadable);
            }
            if (!result.isSuccess()) {
                throw new IllegalStateException("CDC baseline of newly selected table(s) "
                        + loadable + " failed: " + result.summary());
            }
            if (anchor != null) {
                Map<String, String> anchors = new LinkedHashMap<>();
                for (String table : loadable) {
                    anchors.put(table, anchor);
                }
                positionStore.recordTableBaselineAnchors(projectId, anchors);
            }
            positionStore.updateBaselineTableScope(projectId, coveredScope);
            log.info("Project '{}': CDC baseline loaded {} newly selected table(s) without"
                    + " resetting the stream position: {}", projectId, loadable.size(),
                    loadable);
            if (stateWriter != null) {
                try {
                    stateWriter.recordLog(projectId, ObjectType.PROJECT,
                            ctx.getProject().getName(), ChangeType.INFO,
                            "CDC baseline loaded " + loadable.size()
                                    + " newly selected table(s): "
                                    + String.join(", ", loadable), true, 0L);
                } catch (RuntimeException e) {
                    log.warn("Could not record the new-table baseline log for project {}: {}",
                            projectId, e.getMessage());
                }
            }
            return true;
        } catch (java.sql.SQLException e) {
            throw new IllegalStateException("cannot prepare newly selected table(s) " + loadable
                    + " for " + strategy + ": " + e.getMessage(), e);
        }
    }

    /** MySQL binlog position recorded immediately before a targeted baseline snapshot. */
    private String readTargetedBaselineAnchor(SyncContext ctx) {
        CdcPositionMark mark = readCurrentPosition(ctx.getSourceConfig());
        return mark.getFile() + ":" + mark.getPos();
    }

    /**
     * Coverage for a position row written before the baseline scope column existed: the
     * external-dump scope if one was adopted, otherwise the tables whose progress row says
     * their initial load completed. The new table the operator just checked has no such row.
     */
    private Set<String> legacyCoveredTables(SyncContext ctx, CdcPosition position,
                                            Set<String> selected) {
        if (position.externalBaselineIsAllTables() || position.baselineCoversAllTables()) {
            // Unknown concrete coverage: baseline the selected tables once rather than
            // assuming a table added later was part of the old external dump.
            return new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        }
        if (position.hasExternalBaseline()) {
            return new TreeSet<>(position.externalBaselineTableNames());
        }
        if (stateWriter != null) {
            Set<String> covered = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
            for (Map.Entry<String, SyncProgress> entry
                    : stateWriter.loadProgressByTable(ctx.projectId()).entrySet()) {
                SyncProgress progress = entry.getValue();
                if (progress != null && Boolean.TRUE.equals(progress.getInitialLoadDone())
                        && progress.getObjectName() != null) {
                    covered.add(progress.getObjectName());
                }
            }
            return covered;
        }
        // Hand-built service without a metadata reader: no evidence of uncovered tables, so
        // keep the old no-op behavior rather than reloading everything on a guess.
        return new TreeSet<>(selected);
    }

    /** Updates the recorded baseline scope to the project's current explicit selection. */
    private void rememberBaselineScope(SyncContext ctx) {
        if (ctx == null || ctx.getConfig() == null) {
            return;
        }
        SyncConfig config = ctx.getConfig();
        if (!config.isObjectSelectionExplicit()
                && (config.getTables() == null || config.getTables().isEmpty())) {
            return;
        }
        positionStore.updateBaselineTableScope(ctx.projectId(),
                config.getTables() == null ? List.of() : new LinkedHashSet<>(config.getTables()));
    }

    /**
     * Records a completed project-wide baseline. A context without a config (hand-built
     * tests, Redis/Kafka callers) keeps the old no-scope call; a real project records the
     * explicit selection or the legacy all-tables sentinel so later starts can diff it.
     */
    private void markBaselineComplete(SyncContext ctx, long projectId) {
        SyncConfig config = ctx.getConfig();
        if (config == null || (!config.isObjectSelectionExplicit()
                && (config.getTables() == null || config.getTables().isEmpty()))) {
            // Legacy all-tables selection: keep the old no-scope marker. A later explicit
            // selection derives its coverage from the completed progress rows instead.
            positionStore.markBaselineDone(projectId);
            return;
        }
        positionStore.markBaselineDoneWithTables(projectId,
                config.getTables() == null ? List.of()
                        : new LinkedHashSet<>(config.getTables()));
    }

    private void recordAutoSyncAnchors(long projectId, List<String> tables, String anchor) {
        if (anchor == null || tables == null || tables.isEmpty()) {
            return;
        }
        Map<String, String> anchors = new LinkedHashMap<>();
        for (String table : tables) {
            if (table != null && !table.isBlank()) {
                anchors.put(table.trim(), anchor);
            }
        }
        if (!anchors.isEmpty()) {
            positionStore.recordTableBaselineAnchors(projectId, anchors);
        }
    }

    private static LinkedHashSet<String> withoutIgnoringCase(Collection<String> tables,
                                                               Collection<String> excluded) {
        LinkedHashSet<String> result = new LinkedHashSet<>();
        for (String table : tables) {
            if (!containsIgnoreCase(excluded, table)) {
                result.add(table);
            }
        }
        return result;
    }

    private static LinkedHashSet<String> intersectSelected(Set<String> selected,
                                                           Set<String> covered) {
        LinkedHashSet<String> retained = new LinkedHashSet<>();
        for (String table : selected) {
            if (containsIgnoreCase(covered, table)) {
                retained.add(table);
            }
        }
        return retained;
    }


    private static boolean sameTableSet(Set<String> left, Set<String> right) {
        if (left.size() != right.size()) {
            return false;
        }
        return intersectSelected(new LinkedHashSet<>(left), right).size() == left.size();
    }

    /**
     * Oracle logs only the columns a table's supplemental group names. A table created after
     * the project started has no such group, and mining it would silently skip the columns an
     * UPDATE did not change — the target would drift instead of failing. DM covers every table
     * through its system parameter, so only the Oracle product gets the ALTER; a failure
     * rolls the addition back and names the exact statement for the DBA.
     */
    private void enableMiningLogging(SyncContext ctx, List<String> tables) throws SQLException {
        try (Connection conn = dataSourceManager.getConnection(ctx.getSourceConfig())) {
            String product = conn.getMetaData().getDatabaseProductName();
            if (product != null && product.toUpperCase(java.util.Locale.ROOT).contains("DM")) {
                return;
            }
            String schema = ctx.getSourceSchema();
            if (schema == null || schema.isBlank()) {
                throw new SQLException("the source schema is unknown, so ALL COLUMN LOGGING"
                        + " cannot be added to " + tables + "; run it manually before the next"
                        + " scan");
            }
            for (String table : tables) {
                String sql = "ALTER TABLE " + quoted(schema) + "." + quoted(table)
                        + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS";
                try (Statement st = conn.createStatement()) {
                    st.execute(sql);
                } catch (SQLException e) {
                    throw new SQLException("cannot enable ALL COLUMN LOGGING on " + schema + "."
                            + table + " (" + e.getMessage() + "); run manually: " + sql, e);
                }
            }
            log.info("Auto-sync: enabled ALL COLUMN LOGGING on {} new LogMiner table(s): {}",
                    tables.size(), tables);
        }
    }

    /**
     * SQL Server captures only tables whose CDC capture instance was created with
     * {@code sp_cdc_enable_table}. The role is copied from an existing instance so the
     * project's account keeps read access: NULL means "db_owner only", which is exactly the
     * lock-out the probe's advice (a dedicated role) exists to avoid. An instance that
     * already exists is left alone — enabling again would create a second one.
     */
    private void enableSqlServerCapture(SyncContext ctx, List<String> tables)
            throws SQLException {
        try (Connection conn = dataSourceManager.getConnection(ctx.getSourceConfig())) {
            String schema = ctx.getSourceSchema();
            if (schema == null || schema.isBlank()) {
                throw new SQLException("the source schema is unknown, so a capture instance"
                        + " cannot be created for " + tables);
            }
            String role = existingCdcRole(conn);
            for (String table : tables) {
                if (captureInstanceExists(conn, schema, table)) {
                    continue;
                }
                String sql = "EXEC sys.sp_cdc_enable_table @source_schema = ?,"
                        + " @source_name = ?, @role_name = ?, @supports_net_changes = 1";
                try (java.sql.PreparedStatement ps = conn.prepareStatement(sql)) {
                    ps.setString(1, schema);
                    ps.setString(2, table);
                    ps.setString(3, role);
                    ps.execute();
                } catch (SQLException e) {
                    throw new SQLException("cannot enable CDC on " + schema + "." + table
                            + " (" + e.getMessage() + "); enable it manually with:"
                            + " EXEC sys.sp_cdc_enable_table @source_schema=N'" + schema
                            + "', @source_name=N'" + table + "', @role_name="
                            + (role == null ? "NULL" : "N'" + role + "'")
                            + ", @supports_net_changes=1", e);
                }
            }
            log.info("Auto-sync: created SQL Server capture instance(s) for {} new table(s):"
                    + " {} (role {})", tables.size(), tables, role == null ? "db_owner" : role);
        }
    }

    private static String existingCdcRole(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT TOP 1 role_name FROM cdc.change_tables"
                     + " WHERE role_name IS NOT NULL AND role_name <> ''")) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private static boolean captureInstanceExists(Connection conn, String schema, String table)
            throws SQLException {
        String sql = "SELECT COUNT(*) FROM cdc.change_tables WHERE"
                + " OBJECT_SCHEMA_NAME(source_object_id) = ? AND OBJECT_NAME(source_object_id) = ?";
        try (java.sql.PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getLong(1) > 0L;
            }
        }
    }

    /** Whether the row still carries a capture position for any supported log engine. */
    public static boolean hasAnchor(CdcPosition position) {
        return position.getBinlogFile() != null || position.getBinlogPos() != null
                || (position.getGtidSet() != null && !position.getGtidSet().isBlank())
                || position.getScn() != null
                || (position.getLsn() != null && !position.getLsn().isBlank());
    }

    private static String quoted(String identifier) {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    /**
     * True only for the documented grant gap around {@code V$TRANSACTION}: the view is
     * absent or not readable by this account. Everything else (I/O, timeout, session
     * death) must fail the baseline instead of silently anchoring above an open
     * transaction, because the stored baseline-done position would never retry it.
     */
    private static boolean isActiveTransactionViewUnavailable(SQLException failure) {
        for (Throwable t = failure; t != null; t = t.getCause() == t ? null : t.getCause()) {
            String message = t.getMessage() == null ? ""
                    : t.getMessage().toLowerCase(java.util.Locale.ROOT);
            if (message.contains("ora-00942") || message.contains("ora-01031")) {
                return true;
            }
            if (t instanceof SQLException sql && "42501".equals(sql.getSQLState())) {
                return true;
            }
        }
        return false;
    }

    public void runBaseline(SyncContext ctx, BooleanSupplier lockRenewer) {
        runBaseline(ctx, lockRenewer, null);
    }

    public void runBaseline(SyncContext ctx, BooleanSupplier lockRenewer,
                            CdcRuntimeStats stats) {
        long projectId = ctx.getProject().getId();
        // LogMiner only: the SCN the full load anchored at, checked against the source's
        // archive floor once the load finishes (see assertArchiveStillCovers).
        Long logMinerAnchorScn = null;
        try {
            if (ctx.getProject().getTargetKindOrDefault() == SyncTargetKind.REDIS) {
                // A cache target cannot run the JDBC full load. The Redis baseline records the
                // same anchor through this::recordBaselineAnchor and projects the rows itself;
                // it stays inside this try so a failure keeps the JDBC semantics below (clear
                // the anchor, record the ERROR hat, leave it not-done). For Redis the anchor is
                // reset rather than the row deleted, because the row also carries the contract
                // of the keys the partial baseline already wrote.
                redisBaseline.run(ctx, lockRenewer, this::recordBaselineAnchor);
                return;
            }
            if (ctx.getProject().getTargetKindOrDefault() == SyncTargetKind.KAFKA) {
                if (kafkaBaseline == null) {
                    throw new IllegalStateException("Kafka baseline bean is not wired");
                }
                // The Kafka baseline records the same anchor and publishes either SNAPSHOT
                // events or, when the target skips the full load, nothing at all.
                kafkaBaseline.run(ctx, lockRenewer, this::recordBaselineAnchor,
                        stats,
                        scn -> {
                            if (scn > 0) {
                                assertArchiveStillCovers(ctx.getSourceConfig(), scn);
                            }
                        });
                return;
            }
            com.qqmu.jync.service.fanout.FanoutRuntime fanout =
                    fanoutRuntimes == null ? null : fanoutRuntimes.get(projectId);
            if (fanout != null && fanout.needsRebaseline()) {
                // A target's queue overflowed in an earlier run; the anchor has advanced
                // past rows it never received. Drop it so this baseline anchors afresh.
                log.warn("Fan-out project {} dropped events for a target earlier;"
                        + " re-baselining from a new anchor", projectId);
                positionStore.delete(projectId);
            }
            logMinerAnchorScn = recordBaselineAnchor(ctx);
            if (fanout != null) {
                // A fan-out baseline reads the source once and publishes to the shared
                // transport, so every target receives the same snapshot. The anchor was
                // already recorded above, exactly as for a single target; the archive check
                // and the done marker keep their order (check, then mark) so a gap cannot be
                // shipped as a complete baseline.
                java.util.List<com.qqmu.jync.service.fanout.FanoutBaselineService.TableLoad>
                        loads = runFanoutBaseline(fanout);
                if (fanout.baselineFailed() || fanout.hasFailedSubscription()) {
                    // Never mark a baseline complete or delete failed-target markers while a
                    // target could not consume the snapshot; the next start must retry it.
                    throw new IllegalStateException("fan-out baseline incomplete: a target"
                            + " transport failed during the baseline; retrying");
                }
                if (logMinerAnchorScn != null) {
                    assertArchiveStillCovers(ctx.getSourceConfig(), logMinerAnchorScn);
                }
                assertBinlogStillCovers(ctx, projectId);
                positionStore.markBaselineDone(projectId);
                fanout.clearRebaselineMarks();
                if (!loads.isEmpty()) {
                    try {
                        taskStore.markCdcDataApplied(projectId);
                    } catch (RuntimeException e) {
                        log.warn("Could not advance last-sync after the fan-out baseline of"
                                + " project {}: {}", projectId, e.getMessage());
                    }
                }
                log.info("Fan-out baseline for project {} completed ({} table(s))",
                        projectId, loads.size());
                return;
            }
            SyncResult result = null;
            for (int attempt = 0; attempt < 2; attempt++) {
                BaselineTargetWatch watch = BaselineTargetWatch.start(targetRepair, ctx, projectId);
                try {
                    SyncContext runCtx = watch == null ? ctx.toBuilder().cdcBaselineRun(true).build()
                            : ctx.toBuilder().cdcBaselineRun(true)
                                    .stopRequested(() -> watch.missing() != null
                                            || ctx.isStopRequested())
                                    .build();
                    result = engine.runCycle(runCtx);
                } finally {
                    if (watch != null) {
                        watch.close();
                    }
                }
                boolean targetDropped = watch != null && watch.missing() != null;
                boolean failed = result != null && !result.isSuccess() && !result.isDeferred();
                boolean canRepair = attempt == 0 && targetRepair != null
                        && lockRenewer.getAsBoolean() && !Thread.currentThread().isInterrupted()
                        && !ctx.isStopRequested() && (targetDropped || failed);
                if (!canRepair) {
                    break;
                }
                if (targetDropped) {
                    log.warn("CDC baseline for project {}: target table {} disappeared during"
                            + " the full load; aborting and recreating it from the source",
                            projectId, watch.missing().targetTable());
                }
                CdcTargetRepairService.Outcome repair = targetRepair.repairMissingTargets(ctx);
                if (repair != null && repair.repaired()) {
                    log.warn("CDC baseline for project {} failed because target table(s) were"
                            + " missing; rebuilt {} and retrying the baseline once",
                            projectId, repair.repairedTables());
                    continue;
                }
                if (repair != null && (repair.status() == CdcTargetRepairService.Status.FAILED
                        || repair.status() == CdcTargetRepairService.Status.CAP_REACHED)) {
                    log.warn("CDC baseline for project {} could not repair missing target"
                            + " table(s): {}", projectId, repair.detail());
                }
                break;
            }
            // runCycle 把 SQLException/LockLost/RuntimeException 折进 result 而不外抛:
            // 失败的全量必须在这里转成异常,否则残缺快照会被标成 baseline_done,流从
            // 记下的位点回放,漏掉的行永久丢失(任务书 B4:全量失败整体重来)。
            // A deferred round is not a failure, but it read nothing either: marking it done
            // would ship a half snapshot as complete and lose every row the stream resumes
            // past. Same ruling as a failed load — the baseline stays not-done.
            if (result == null || !result.isSuccess() || result.isDeferred()) {
                if (!lockRenewer.getAsBoolean()) {
                    // R1: the lease is gone — another node may already be running its own
                    // baseline against the same position row. Deleting the row or raising
                    // the ERROR hat here would clobber that node's fresh anchor and, via the
                    // ERROR-skip, freeze every node's supervise. This node has no right to
                    // finalise anything; exit quietly and let the owner redo the baseline.
                    throw new LockLostException("CDC baseline for project " + projectId
                            + " lost its lease mid-load; leaving the position row to the"
                            + " instance that took over");
                }
                throw new IllegalStateException("CDC baseline full load failed: "
                        + (result == null ? "no result" : result.summary()));
            }
            if (logMinerAnchorScn != null) {
                assertArchiveStillCovers(ctx.getSourceConfig(), logMinerAnchorScn);
            }
            assertBinlogStillCovers(ctx, projectId);
            markBaselineComplete(ctx, projectId);
            // The baseline just re-copied the source: rows landed in the target, so 上次同步
            // must move even when the stream afterwards sees no further changes. The change
            // window logger only stamps the streaming phase, which left a freshly
            // re-baselined project showing the timestamp of its last CDC change window —
            // days old, right next to a position that had just been written. Only the
            // timestamp: status and the result summary belong to the consumer's lifecycle
            // (see SyncTaskStore.markCdcDataApplied).
            if (result.hasLandedRows()) {
                try {
                    taskStore.markCdcDataApplied(projectId);
                } catch (RuntimeException e) {
                    log.warn("Could not advance last-sync after the CDC baseline of project"
                            + " {}: {}", projectId, e.getMessage());
                }
            }
            log.info("CDC baseline for project {} completed", projectId);
        } catch (RuntimeException | Error e) {
            if (e instanceof LockLostException) {
                log.info("CDC baseline for project {} stopped: lease lost (another node may"
                        + " have taken over); it stays not-done and the owner reruns it",
                        projectId);
                throw e;
            }
            if (Thread.currentThread().isInterrupted()) {
                // Stop-requested abort (final review FIX 2): a disable/rebaseline/shutdown
                // interrupted the chunked load, which left the flag set on its way out.
                // NOT a failure — no ERROR hat (recordCdcFailure would park the project
                // across every node's supervise) and no position delete: the row keeps
                // baseline_done=false, so the baseline stays NOT done and reruns in full on
                // the next start. Skipping the delete also protects the racing
                // rebaseline-during-first-baseline case, where a NEW consumer's fresh
                // baseline-start row must not be removed by the old thread's exit.
                log.info("CDC baseline for project {} aborted by a stop request; it stays"
                        + " not-done and reruns on the next start ({})", projectId,
                        e.toString());
                throw e;
            }
            if (!lockRenewer.getAsBoolean()) {
                // The lease is gone, so another node may already own the position row — the
                // same ruling as the failed-result path above. Deleting the row (or raising
                // the ERROR hat, which freezes every node's supervise) would clobber that
                // node's fresh anchor. Exit as a lease loss and let the owner redo it.
                log.info("CDC baseline for project {} failed after losing its lease ({});"
                        + " leaving the position row to the instance that took over",
                        projectId, e.toString());
                throw new LockLostException("CDC baseline for project " + projectId
                        + " lost its lease mid-load: " + e);
            }
            if (ctx.getProject().getTargetKindOrDefault() == SyncTargetKind.REDIS) {
                // A cache baseline that failed halfway has already written some keys. Their
                // value format is recorded on the position row, and deleting the row would
                // lose it: the rerun's baseline could write a different format over the
                // leftovers and answer WRONGTYPE. Reset the anchor (so the baseline still
                // reruns), keep the contract until a completed baseline replaces it.
                positionStore.resetAnchorKeepingProjectionSignature(projectId);
            } else {
                // Keep the not-done row: it carries the original anchor. The next start or
                // "continue baseline" reuses it together with the chunk checkpoints, so a
                // failed 500M-row table does not force every completed table to reload. A
                // deliberate rebuild deletes this row first and starts from a fresh anchor.
                log.info("CDC baseline for project {} failed; keeping its anchor and chunk"
                        + " checkpoints for resume (use rebuild for a fresh anchor)", projectId);
            }
            String detail = CdcFailureClassifier.describe(e);
            if (CdcFailureClassifier.isTransient(e)) {
                // A blip during a multi-hour baseline must not become the permanent ERROR
                // hat; the anchor and chunk checkpoints stay, so the next start resumes.
                log.warn("CDC baseline for project {} hit a transient failure; keeping the"
                        + " anchor for a retry: {}", projectId, detail);
            } else {
                taskStore.recordCdcFailure(projectId, detail);
            }
            throw e;
        }
    }

    /**
     * Watches selected target tables while one CDC baseline full load is running. A table
     * dropped mid-load is otherwise noticed only after a (possibly 30-minute) statement
     * timeout or not at all while the scan is still reading the source. Detection flips the
     * run context's stopRequested flag so the data loop aborts at the next committed batch
     * boundary, after which the baseline path runs targeted repair and retries once.
     */
    private static final class BaselineTargetWatch implements AutoCloseable {
        private static final long INTERVAL_MS = 5_000L;
        private final CdcTargetRepairService repair;
        private final SyncContext ctx;
        private final Long projectId;
        private final java.util.concurrent.atomic.AtomicReference<CdcTargetTableMissingException>
                missing = new java.util.concurrent.atomic.AtomicReference<>();
        private volatile boolean closed;
        private final Thread thread;

        private BaselineTargetWatch(CdcTargetRepairService repair, SyncContext ctx,
                                    Long projectId) {
            this.repair = repair;
            this.ctx = ctx;
            this.projectId = projectId;
            this.thread = new Thread(this::run, "jync-cdc-baseline-watch-" + projectId);
            this.thread.setDaemon(true);
        }

        static BaselineTargetWatch start(CdcTargetRepairService repair, SyncContext ctx,
                                         Long projectId) {
            if (repair == null) {
                return null;
            }
            // Only watch a baseline whose target tables existed at start: a fresh project's
            // table is legitimately created moments later by ensureTargetTableExists.
            if (repair.detectMissingTarget(ctx) != null) {
                return null;
            }
            BaselineTargetWatch watch = new BaselineTargetWatch(repair, ctx, projectId);
            watch.thread.start();
            return watch;
        }

        CdcTargetTableMissingException missing() {
            return missing.get();
        }

        private void run() {
            while (!closed && !Thread.currentThread().isInterrupted()) {
                try {
                    Thread.sleep(INTERVAL_MS);
                } catch (InterruptedException e) {
                    return;
                }
                if (closed) {
                    return;
                }
                try {
                    CdcTargetTableMissingException found = repair.detectMissingTarget(ctx);
                    if (found != null) {
                        missing.compareAndSet(null, found);
                        return;
                    }
                } catch (RuntimeException e) {
                    log.debug("CDC baseline target watch for project {} failed: {}",
                            projectId, e.toString());
                }
            }
        }

        @Override
        public void close() {
            closed = true;
            thread.interrupt();
        }
    }

    /**
     * The fan-out half of {@link #runBaseline}: the runtime creates every target's tables,
     * reads the source once and waits for each target to acknowledge the snapshot. Failures
     * propagate as unchecked exceptions so the caller's keep-the-anchor / transient-retry
     * handling stays identical to the single-target path.
     */
    private java.util.List<com.qqmu.jync.service.fanout.FanoutBaselineService.TableLoad>
            runFanoutBaseline(com.qqmu.jync.service.fanout.FanoutRuntime fanout) {
        try {
            return fanout.baseline();
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (InterruptedException e) {
            // ensureStopped interrupts a baseline parked on the target barrier. Restoring
            // the flag is what tells runBaseline this was a stop request, not a failure —
            // wrapping it without the flag would park the project in ERROR.
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Fan-out baseline stopped by request", e);
        } catch (Exception e) {
            throw new IllegalStateException("Fan-out baseline failed: " + e.getMessage(), e);
        }
    }

    /**
     * A LogMiner baseline anchors at CURRENT_SCN before the full load and only starts
     * mining after it. Everything written in between has to still be in the archived redo
     * at that moment, so a full load that outlasts the source's archive retention leaves a
     * hole that can never be mined — the first START_LOGMNR then dies on a bare ORA-01291
     * that names no SCN and no cause.
     *
     * <p>Checking here turns that into one actionable message at the moment it happens:
     * the anchor, the source's current redo floor, and the remedy. Only a DEFINITE gap
     * fails the baseline (floor strictly above the anchor); an unreadable floor — no
     * privilege on V$ views, a PDB connection, a DM source — is just a missing diagnostic
     * and must not undo a full load that already completed.
     */
    /**
     * MySQL binlog companion of {@link #assertArchiveStillCovers}: the anchor is written
     * before the full load, and the stream only starts after it. If the source purged the
     * anchor (gtid_purged moved past the anchor GTID set, or the anchor file vanished from
     * SHOW BINARY LOGS) while the load ran, the first connect fails with a generic 1236
     * PURGED error after the whole baseline reported success. Detect the definite gap at
     * the end of the load instead and name the retention problem. Unreadable diagnostics
     * are skipped (best effort), except the definite gap itself.
     */
    void assertBinlogStillCovers(SyncContext ctx, long projectId) {
        CdcPosition position = positionStore.find(projectId).orElse(null);
        if (position == null || position.getBinlogFile() == null
                || position.getBinlogFile().isBlank()) {
            return;
        }
        String anchor = position.getBinlogFile() + ":" + position.getBinlogPos();
        try (Connection conn = dataSourceManager.getConnection(ctx.getSourceConfig())) {
            String gtid = position.getGtidSet();
            if (gtid != null && !gtid.isBlank()) {
                String purged = null;
                try (Statement st = conn.createStatement();
                     ResultSet rs = st.executeQuery("SELECT @@GLOBAL.gtid_purged")) {
                    if (rs.next()) {
                        purged = rs.getString(1);
                    }
                }
                if (purged != null && !purged.isBlank()
                        && !MysqlGtidSet.covers(gtid, purged)) {
                    throw new IllegalStateException("The full load finished, but the source"
                            + " has purged required binary logs since the binlog baseline"
                            + " anchor " + anchor + " — local binlog retention"
                            + " (binlog_expire_logs_seconds / expire_logs_days; on RDS/Aurora"
                            + " the local binlog retention setting, not log-backup retention)"
                            + " is shorter than the full-load duration, so changes after the"
                            + " anchor can no longer be streamed. Increase local binlog"
                            + " retention to cover the whole full load, then rebuild the"
                            + " baseline.");
                }
            } else {
                boolean listed = false;
                try (Statement st = conn.createStatement();
                     ResultSet rs = st.executeQuery("SHOW BINARY LOGS")) {
                    while (rs.next()) {
                        if (position.getBinlogFile().equals(rs.getString(1))) {
                            listed = true;
                            break;
                        }
                    }
                }
                if (!listed) {
                    throw new IllegalStateException("The full load finished, but the source no"
                            + " longer lists the binlog file required by the baseline anchor "
                            + anchor + " — the source purged required binary logs while the"
                            + " full load ran (local binlog retention is shorter than the"
                            + " full-load duration). Increase local binlog retention, then"
                            + " rebuild the baseline.");
                }
            }
        } catch (SQLException | IllegalArgumentException e) {
            log.warn("Could not check whether the source still covers the MySQL baseline"
                    + " anchor {} ({}); the first stream connect will check again",
                    anchor, e.getMessage());
        }
    }

    void assertArchiveStillCovers(DatabaseConfig source, long anchorScn) {
        Long floor;
        try (Connection conn = dataSourceManager.getConnection(source)) {
            floor = MiningDialects.detect(conn).oldestMineableScn(conn);
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not read the source's oldest mineable SCN for project's LogMiner"
                    + " baseline anchor {} ({}); the first mining session will check again",
                    anchorScn, e.getMessage());
            return;
        }
        if (floor != null && floor > anchorScn) {
            throw new IllegalStateException("The full load finished at SCN " + anchorScn
                    + " but the oldest redo still on the source now starts at SCN " + floor
                    + " — the archive stream was purged while the baseline ran, so the"
                    + " changes made after the anchor can never be mined and the stream"
                    + " cannot resume. Increase the source's archive retention (FRA space,"
                    + " RMAN ARCHIVELOG DELETION POLICY) so it covers the whole full-load"
                    + " window, then rebuild the baseline.");
        }
        Boolean covers;
        try (Connection conn = dataSourceManager.getConnection(source)) {
            covers = MiningDialects.detect(conn).archiveCovers(conn, anchorScn);
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not check whether the source still covers the LogMiner baseline"
                    + " anchor {} ({}); the first mining session will check again",
                    anchorScn, e.getMessage());
            return;
        }
        if (Boolean.FALSE.equals(covers)) {
            throw new IllegalStateException("No archived log or CURRENT redo covers the"
                    + " baseline anchor SCN " + anchorScn + " — the archive chain has a gap"
                    + " (or a resetlogs incarnation changed). Check V$ARCHIVED_LOG"
                    + " continuity/DEST_ID and restore the missing log before rebuilding;"
                    + " this is a source archive problem, not a Jync baseline problem.");
        }
    }
}
