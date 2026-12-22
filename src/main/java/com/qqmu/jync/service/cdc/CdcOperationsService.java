package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.service.audit.AuditDetail;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.model.TaskStatus;
import com.qqmu.jync.repository.AuditEventRepository;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.AdminAuditService;
import com.qqmu.jync.service.CaptureStrategyParser;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

import lombok.extern.slf4j.Slf4j;

/**
 * On-demand CDC operations against an existing project (task book v1.5.0): the per-project
 * capability probe (Task 16) and the one-click "rebuild baseline" recovery (Task 17, B7).
 *
 * <p>{@link #probeProject} never throws for a merely-unready or unreachable source — it
 * degrades to a failed {@link CdcProbeResult}, matching {@code BinlogCdcProbe} and
 * {@code ConnectionTestService.test}: a broken probe must neither block the detail page
 * nor the save flow (B2).
 */
@Service
@Slf4j
public class CdcOperationsService {

    /**
     * Result of releasing a project's PG replication slot. {@code released == false} means
     * the local reset still proceeded but the source slot could not be confirmed gone; the
     * maintenance sweep retries that exact source/slot instead of recomputing today's name.
     */
    public record PgSlotRelease(boolean released, Long sourceDbId, String slotName,
                                String publicationName) {
        public PgSlotRelease(boolean released, Long sourceDbId, String slotName) {
            this(released, sourceDbId, slotName, null);
        }

        static PgSlotRelease done() {
            return new PgSlotRelease(true, null, null, null);
        }

        static PgSlotRelease pending(Long sourceDbId, String slotName) {
            return pending(sourceDbId, slotName, null);
        }

        static PgSlotRelease pending(Long sourceDbId, String slotName, String publicationName) {
            return new PgSlotRelease(false, sourceDbId, slotName, publicationName);
        }
    }

    private final ProjectRepository projectRepository;
    private final DatabaseConfigRepository databaseConfigRepository;
    private final DataSourceManager dataSourceManager;
    private final SyncContextFactory contextFactory;
    private final BinlogCdcProbe probe;
    private final LogMinerCdcProbe logMinerProbe;
    private final PgLogicalReplicationCdcProbe pgProbe;
    private final SqlServerCdcProbe mssqlProbe;
    private final YStreamCdcProbe yStreamProbe;
    private final BinlogClientFactory clientFactory;
    private final CdcConsumerManager cdcManager;
    private final CdcPositionStore positionStore;
    private final ExternalBaselineVerificationService baselineVerification;
    private final SyncStateWriter stateWriter;
    private final SyncTaskStore taskStore;
    private final AdminAuditService auditService;
    private final ChangeLogRepository changeLogRepository;
    private final SyncLockService lockService;

    /** Optional so hand-built service tests keep their constructor; production injects it. */
    @Autowired(required = false)
    private SyncProperties properties;
    /** Optional for the same reason; production injects it. */
    @Autowired(required = false)
    private AuditEventRepository auditEvents;
    /** Optional: fan-out progress lives outside sync_progress and must reset on rebaseline. */
    @Autowired(required = false)
    private com.qqmu.jync.service.fanout.FanoutProgressStore fanoutProgressStore;
    /** Optional: per-target resume points must not survive a rebuilt baseline. */
    @Autowired(required = false)
    private com.qqmu.jync.service.fanout.FanoutPositionStore fanoutPositionStore;

    /** Adoption evidence is permanent, but the card polls every 5 seconds; cache briefly. */
    private final java.util.Map<Long, CachedAdoptionEvidence> adoptionEvidence =
            new java.util.concurrent.ConcurrentHashMap<>();
    private record CachedAdoptionEvidence(boolean eligible, long checkedAt) {
    }
    private static final long ADOPTION_EVIDENCE_TTL_MS = 5 * 60_000L;

    public CdcOperationsService(ProjectRepository projectRepository,
                                DatabaseConfigRepository databaseConfigRepository,
                                DataSourceManager dataSourceManager,
                                SyncContextFactory contextFactory,
                                BinlogCdcProbe probe,
                                LogMinerCdcProbe logMinerProbe,
                                PgLogicalReplicationCdcProbe pgProbe,
                                SqlServerCdcProbe mssqlProbe,
                                YStreamCdcProbe yStreamProbe,
                                BinlogClientFactory clientFactory,
                                CdcConsumerManager cdcManager,
                                CdcPositionStore positionStore,
                                ExternalBaselineVerificationService baselineVerification,
                                SyncStateWriter stateWriter,
                                SyncTaskStore taskStore,
                                AdminAuditService auditService,
                                ChangeLogRepository changeLogRepository,
                                SyncLockService lockService) {
        this.projectRepository = projectRepository;
        this.databaseConfigRepository = databaseConfigRepository;
        this.dataSourceManager = dataSourceManager;
        this.contextFactory = contextFactory;
        this.probe = probe;
        this.logMinerProbe = logMinerProbe;
        this.pgProbe = pgProbe;
        this.mssqlProbe = mssqlProbe;
        this.yStreamProbe = yStreamProbe;
        this.clientFactory = clientFactory;
        this.cdcManager = cdcManager;
        this.positionStore = positionStore;
        this.baselineVerification = baselineVerification;
        this.stateWriter = stateWriter;
        this.taskStore = taskStore;
        this.auditService = auditService;
        this.changeLogRepository = changeLogRepository;
        this.lockService = lockService;
    }

    /**
     * Runs the itemized B2 capability probe against a project's real source, presenting
     * the same server id the consumer would later use ({@link BinlogClientFactory#serverIdFor}),
     * so a collision shows up here rather than at connect time.
     *
     * <p>Dispatches by source family: the MySQL family (MySQL and every MySQL-wire
     * product) → binlog probe, which additionally decodes one real event on anything but
     * native MySQL; the PostgreSQL family (PostgreSQL and the PG-compatible domestic
     * kernels) → PG logical probe, which is given the project's own table selection so its
     * table-level checks actually run; literal Oracle → LogMiner probe; literal SQL
     * Server → its own probe; anything else → 400 {@code cdc.probe.unsupported}.
     *
     * @throws IllegalArgumentException with the bare key {@code cdc.probe.unsupported} when
     *         the project's source is missing or has no CDC integration (the API
     *         controller turns that into a 400)
     */
    public CdcProbeResult probeProject(Long projectId) {
        Project project = projectRepository.findById(projectId)
                .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
        DatabaseConfig source = project.getSourceDbId() == null ? null
                : databaseConfigRepository.findById(project.getSourceDbId()).orElse(null);
        // resolvedFamily(), not the preset's family: a CUSTOM connection that declares the
        // MySQL, PostgreSQL or Oracle family gets that family's checks (the same family its
        // dialect, type mapping and metadata reader already get). v1.9.0: LogMiner moved
        // onto this path too — DM/崖山 declare the Oracle family and the probe itself
        // decides what to report. SQL Server CDC stays keyed on the preset.
        if (source == null || source.getType() == null
                || (source.resolvedFamily() != DatabaseType.DialectFamily.MYSQL
                        && source.resolvedFamily() != DatabaseType.DialectFamily.ORACLE
                        && source.resolvedFamily() != DatabaseType.DialectFamily.POSTGRES
                        && source.getType() != DatabaseType.SQLSERVER)) {
            throw new IllegalArgumentException("cdc.probe.unsupported");
        }
        try (Connection conn = dataSourceManager.getConnection(source)) {
            if (source.resolvedFamily() == DatabaseType.DialectFamily.MYSQL) {
                long plannedServerId = clientFactory.serverIdFor(projectId);
                // The saved source travels too: on anything but native MySQL the probe
                // opens a throwaway stream through this very config, so the credentials
                // and port it presents are the ones the consumer would use.
                return probe.probe(conn, source, plannedServerId);
            }
            if (source.resolvedFamily() == DatabaseType.DialectFamily.POSTGRES) {
                // v1.9.0: this IS the per-project probe, so it must carry the project's
                // tables — it used to pass an empty list (a comment copied from the
                // connection-test path), which silently disabled the table-level
                // REPLICA IDENTITY check: a table left at NOTHING passed the probe, then
                // delivered UPDATE/DELETE events without any old key, and the consumer
                // could neither find the original row nor delete it.
                return pgProbe.probe(conn, ownerTables(
                        contextFactory.parseConfig(project), source, conn),
                        source, dataSourceManager);
            }
            if (source.getType() == DatabaseType.YASHANDB) {
                // 崖山 declares the ORACLE family but has no DBMS_LOGMNR (measured); its own
                // logical log engine is YStream. Dispatch by product, exactly like the save
                // gate and the page's strategy list. The project id lets the capacity check
                // exclude this project's own service — it is reused, not a new slot.
                return yStreamProbe.probe(conn, ownerTables(
                        contextFactory.parseConfig(project), source, conn), project.getId());
            }
            if (source.getType() == DatabaseType.SQLSERVER) {
                // Same rule as the PG branch: this IS the per-project probe, so it must
                // carry the selection. Without it the per-table capture-instance and
                // @role_name checks never ran, and a green report hid a table whose
                // changes could not actually be read.
                return mssqlProbe.probe(conn, ownerTables(
                        contextFactory.parseConfig(project), source, conn));
            }
            // Oracle's per-table checks (supplemental logging, LONG columns) need the
            // selection for the same reason.
            // P0-2: the saved source config travels so the CDB mining-mode check can
            // see whether a mining account is configured.
            return logMinerProbe.probe(conn, ownerTables(
                    contextFactory.parseConfig(project), source, conn), source);
        } catch (SQLException | RuntimeException e) {
            // Never an exception to the caller: degrade to a failed check carrying the
            // driver's message, mirroring BinlogCdcProbe.checkVersion's own SQLException path.
            log.debug("CDC probe could not reach the source of project {}: {}",
                    projectId, e.toString());
            String anchor;
            if (source.getType() == DatabaseType.YASHANDB) {
                anchor = CdcProbeResult.YSTREAM_SOURCE;
            } else if (source.resolvedFamily() == DatabaseType.DialectFamily.ORACLE) {
                anchor = CdcProbeResult.ORACLE_SOURCE;
            } else if (source.resolvedFamily()
                    == DatabaseType.DialectFamily.POSTGRES) {
                anchor = CdcProbeResult.PG_SOURCE;
            } else if (source.getType() == DatabaseType.SQLSERVER) {
                anchor = CdcProbeResult.MSSQL_SOURCE;
            } else {
                anchor = CdcProbeResult.VERSION;
            }
            return CdcProbeResult.of(List.of(CdcProbeResult.Check.of(anchor,
                    false, String.valueOf(e.getMessage()))));
        }
    }

    /**
     * The probe's {@code [schema, table]} pairs for a project's table selection.
     *
     * <p>Empty means "unknown, skip table-level checks", never "no tables": a legacy config
     * selects nothing explicitly and means "every object discovered in the source", a list
     * only a metadata read could produce — not this probe's job.
     *
     * <p>Table names are stored unqualified by the picker, so each one borrows the
     * connection's schema; an already-qualified {@code schema.table} entry keeps its own.
     * The schema comes from the saved connection, falling back to what the live connection
     * reports (a {@code search_path} default other than {@code public} would otherwise
     * make every table look missing).
     */
    public static List<String[]> ownerTables(SyncConfig config, DatabaseConfig source,
                                             Connection conn) {
        if (config == null || config.getTables() == null || config.getTables().isEmpty()) {
            return List.of();
        }
        String schema = probeSchema(source, conn);
        List<String[]> pairs = new ArrayList<>(config.getTables().size());
        for (String name : config.getTables()) {
            if (name == null || name.isBlank()) {
                continue;
            }
            String trimmed = name.trim();
            int dot = trimmed.indexOf('.');
            if (dot > 0 && dot < trimmed.length() - 1) {
                pairs.add(new String[]{trimmed.substring(0, dot), trimmed.substring(dot + 1)});
            } else {
                pairs.add(new String[]{schema, trimmed});
            }
        }
        return pairs;
    }

    private static String probeSchema(DatabaseConfig source, Connection conn) {
        String configured = source.getSchemaName();
        if (configured != null && !configured.isBlank()) {
            return configured.trim();
        }
        try {
            return conn.getSchema();
        } catch (SQLException | RuntimeException e) {
            // No answer → the probe falls back to "public", its pre-v1.9.0 behavior.
            return null;
        }
    }

    /**
     * Adopts a target populated by an external consistent dump: records the dump's source
     * position as an already-completed baseline, so starting the project streams from there
     * instead of running another full load.
     *
     * <p>Supported first version: MySQL binlog (file/position/GTID), PostgreSQL logical
     * (pg_lsn), SQL Server CDC (canonical 0x LSN), Oracle/Dameng LogMiner (SCN) and Yashan
     * YStream (readable RESTART_POSITION, only when the project's existing YStream service
     * already reports that position). A database target, a single-target project and a
     * stopped project are required. The operator owns the dump's consistency; Jync only
     * proves the source still covers the supplied position where it can and never copies
     * rows.
     */
    public void adoptExternalBaseline(Long projectId, String binlogFile, Long binlogPos,
                                      String gtidSet, String lsn, Long scn) {
        Project project = projectRepository.findById(projectId)
                .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
        CaptureStrategy strategy = CaptureStrategyParser.parse(project.getSyncConfig());
        if (!strategy.isLogCdc()) {
            throw new IllegalArgumentException("error.cdc.external.notCdc");
        }
        if (project.getTargetKindOrDefault() != com.qqmu.jync.model.SyncTargetKind.JDBC) {
            throw new IllegalArgumentException("error.cdc.external.jdbcOnly");
        }
        SyncConfig config = contextFactory.parseConfig(project);
        if (config != null && ((config.getFanoutTargetDbIds() != null
                && !config.getFanoutTargetDbIds().isEmpty())
                || (config.getFanoutKafkaTargetIds() != null
                && !config.getFanoutKafkaTargetIds().isEmpty()))) {
            throw new IllegalArgumentException("error.cdc.external.fanout");
        }
        if (Boolean.TRUE.equals(project.getEnabled())
                || cdcManager.statsFor(projectId) != null
                || lockService.isLeaseHeldByLiveOwner(projectId)) {
            throw new IllegalArgumentException("error.cdc.external.stopFirst");
        }
        DatabaseConfig source = project.getSourceDbId() == null ? null
                : databaseConfigRepository.findById(project.getSourceDbId()).orElse(null);
        if (source == null) {
            throw new IllegalArgumentException("error.cdc.external.notCdc");
        }
        cdcManager.ensureStopped(projectId);
        if (lockService.isDraining() || cdcManager.isDraining()) {
            throw new IllegalArgumentException("error.cdc.external.stopFirst");
        }
        // Fence the reset/adoption with the daemon lease, exactly like rebaseline: another
        // node's supervision tick or a concurrent start must not launch a consumer while
        // the old position is being replaced with the externally adopted anchor.
        long fenceTtlMs = properties == null ? 30_000L : properties.getCdc().getLockTtlMs();
        SyncLockService.LockHandle fence = lockService.tryAcquireForDaemon(projectId, fenceTtlMs);
        if (fence == null) {
            throw new IllegalArgumentException("error.cdc.external.stopFirst");
        }
        try {
            // Resolve the table scope now, while the source is known reachable. An all-tables
            // config has no stored names; listing them from the source means the detail page
            // can still show the externally seeded tables after progress is cleared.
            Set<String> externalTables = resolveExternalTableScope(project, config);
            // Validate everything before clearing resume state or replacing the existing
            // position: a typo must not destroy the anchor/state of a project the operator
            // can still resume.
            switch (strategy) {
                case BINLOG_CDC -> {
                    String file = binlogFile == null ? "" : binlogFile.trim();
                    // SHOW BINARY LOGS returns a name, not a path. Accept a pasted absolute
                    // path for convenience but validate the basename the source lists.
                    int slash = Math.max(file.lastIndexOf('/'), file.lastIndexOf('\\'));
                    if (slash >= 0) {
                        file = file.substring(slash + 1);
                    }
                    if (file.isEmpty() || binlogPos == null) {
                        throw new IllegalArgumentException("error.cdc.external.positionRequired");
                    }
                    long fileSize = binlogFileSize(source, file);
                    if (binlogPos < 4L || binlogPos > fileSize) {
                        throw new IllegalArgumentException("error.cdc.external.positionInvalid");
                    }
                    String gtid = blankToNull(gtidSet);
                    if (gtid != null) {
                        assertGtidExecutedOnSource(source, gtid);
                    }
                    String adoptedFile = file;
                    String adoptedGtid = gtid;
                    resetAndAdopt(projectId, () -> positionStore.adoptExternalBaseline(
                            projectId, adoptedFile, binlogPos, adoptedGtid,
                            clientFactory.serverIdFor(projectId), null, null, externalTables));
                }
                case PG_LOGICAL_CDC -> {
                    String value = normalizedLsn(strategy, lsn);
                    assertPgSlotCovers(projectId, source, value);
                    assertPgLsnNotFuture(source, value);
                    resetAndAdopt(projectId, () -> positionStore.adoptExternalBaseline(
                            projectId, null, null, null, null, value, null, externalTables));
                }
                case SQLSERVER_CDC -> {
                    String value = normalizedLsn(strategy, lsn);
                    assertSqlServerCapture(source, config, value);
                    assertSqlServerLsnNotFuture(source, value);
                    resetAndAdopt(projectId, () -> positionStore.adoptExternalBaseline(
                            projectId, null, null, null, null, value, null, externalTables));
                }
                case LOGMINER_CDC -> {
                    if (scn == null || scn <= 0L) {
                        throw new IllegalArgumentException("error.cdc.external.positionRequired");
                    }
                    assertScnStillMineable(source, scn);
                    resetAndAdopt(projectId, () -> positionStore.adoptExternalBaseline(
                            projectId, null, null, null, null, null, scn, externalTables));
                }
                case YSTREAM_CDC -> {
                    String packed = yStreamPosition(projectId, source, lsn);
                    resetAndAdopt(projectId, () -> positionStore.adoptExternalBaseline(
                            projectId, null, null, null, null, packed, null, externalTables));
                }
                default -> throw new IllegalArgumentException("error.cdc.external.notCdc");
            }
            taskStore.markStoppedClearingResult(projectId); // lift an old ERROR hat
        } finally {
            fence.close();
        }
        String adopted = switch (strategy) {
            case BINLOG_CDC -> binlogFile.trim() + ":" + binlogPos;
            case LOGMINER_CDC -> "SCN " + scn;
            case PG_LOGICAL_CDC, SQLSERVER_CDC ->
                    "LSN " + (lsn == null ? "" : lsn.trim());
            case YSTREAM_CDC -> "YStream " + (lsn == null ? "" : lsn.trim());
            default -> "LSN " + (lsn == null ? "" : lsn.trim());
        };
        changeLogRepository.save(ChangeLog.of(projectId, ObjectType.PROJECT,
                project.getName(), ChangeType.INFO,
                "external baseline adopted at " + adopted));
        auditService.record(AuditAction.PROJECT_CDC_REBASELINE,
                AuditDetail.of("audit.detail.cdcRebaseline", String.valueOf(projectId),
                        "@adoptExternalBaseline:" + adopted));
        adoptionEvidence.remove(projectId);
        log.info("Project {} adopted an external baseline at {} (strategy {})",
                projectId, adopted, strategy);
        baselineVerification.verifyAsync(projectId);
    }

    /**
     * Whether this project has an audit trail of adopting an external baseline and no later
     * baseline reset. The backfill button must not be offered to every ordinary CDC project:
     * clicking it would relabel a normal Jync baseline as externally seeded.
     */
    public boolean hasLegacyExternalBaselineEvidence(Long projectId) {
        if (auditEvents == null || projectId == null) {
            return false;
        }
        long now = System.currentTimeMillis();
        CachedAdoptionEvidence cached = adoptionEvidence.get(projectId);
        if (cached != null && now - cached.checkedAt() < ADOPTION_EVIDENCE_TTL_MS) {
            return cached.eligible();
        }
        try {
            boolean eligible = auditEvents
                    .findFirstByActionAndDetailContainingOrderByOccurredAtDesc(
                            AuditAction.PROJECT_CDC_REBASELINE, "|" + projectId + "|")
                    .map(event -> event.getDetail() != null
                            && event.getDetail().contains("@adoptExternalBaseline:"))
                    .orElse(false);
            adoptionEvidence.put(projectId, new CachedAdoptionEvidence(eligible, now));
            return eligible;
        } catch (RuntimeException e) {
            log.debug("Cannot inspect adoption audit for project {}: {}", projectId, e.toString());
            return false;
        }
    }

    /** Re-runs the structural check of an already-adopted external baseline. */
    public void reverifyExternalBaseline(Long projectId) {
        projectRepository.findById(projectId)
                .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
        CdcPosition position = positionStore.find(projectId).orElse(null);
        if (position == null || !position.hasExternalBaseline()) {
            throw new IllegalStateException("error.cdc.external.scopeNotEligible");
        }
        baselineVerification.verifyAsync(projectId);
    }

    /**
     * Repairs the table scope of a baseline adopted by an older version, which marked
     * {@code baselineDone} but did not record which tables the dump covered. This is
     * metadata-only: the source position stays exactly where it is, and a project that
     * already has a scope is refused.
     */
    public void backfillExternalBaselineScope(Long projectId) {
        Project project = projectRepository.findById(projectId)
                .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
        CaptureStrategy strategy = CaptureStrategyParser.parse(project.getSyncConfig());
        if (!strategy.isLogCdc()) {
            throw new IllegalArgumentException("error.cdc.external.notCdc");
        }
        if (project.getTargetKindOrDefault() != com.qqmu.jync.model.SyncTargetKind.JDBC) {
            throw new IllegalArgumentException("error.cdc.external.jdbcOnly");
        }
        if (Boolean.TRUE.equals(project.getEnabled())) {
            throw new IllegalArgumentException("error.cdc.external.stopFirst");
        }
        CdcPosition position = positionStore.find(projectId).orElse(null);
        if (position == null || !Boolean.TRUE.equals(position.isBaselineDone())) {
            throw new IllegalStateException("error.cdc.external.scopeNotEligible");
        }
        if (position.hasExternalBaseline()) {
            throw new IllegalStateException("error.cdc.external.scopeAlreadySet");
        }
        if (auditEvents != null && !hasLegacyExternalBaselineEvidence(projectId)) {
            // The UI hides the button without adoption evidence; enforce it here so a
            // direct API call cannot relabel an ordinary Jync baseline as externally seeded.
            throw new IllegalStateException("error.cdc.external.scopeNotEligible");
        }
        SyncConfig config = contextFactory.parseConfig(project);
        Set<String> tables = resolveExternalTableScope(project, config);
        if (tables.isEmpty()) {
            throw new IllegalStateException("error.cdc.external.scopeEmpty");
        }
        if (!positionStore.backfillExternalBaselineScope(projectId, tables)) {
            throw new IllegalStateException("error.cdc.external.scopeAlreadySet");
        }
        changeLogRepository.save(ChangeLog.of(projectId, ObjectType.PROJECT,
                project.getName(), ChangeType.INFO,
                "external baseline table scope backfilled: " + tables.size() + " table(s)"));
        auditService.record(AuditAction.PROJECT_CDC_REBASELINE,
                AuditDetail.of("audit.detail.cdcRebaseline", String.valueOf(projectId),
                        "@externalScopeBackfill:" + tables.size()));
        baselineVerification.verifyAsync(projectId);
    }

    /**
     * The target was replaced by the external dump. Old progress rows and chunk checkpoints
     * describe the previous target and would either make a later targeted reload skip ranges
     * or report a stale "last sync"; structure snapshots likewise describe a table Jync no
     * longer wrote. Clear all of it immediately before recording the new anchor, after every
     * validation has passed.
     */
    private void resetAndAdopt(Long projectId, Runnable adopt) {
        stateWriter.resetProject(projectId);
        adopt.run();
    }

    /**
     * Tables covered by the external dump. An explicit selection is the scope. For an
     * all-tables config the names are read from the source catalogue so the detail page can
     * still list them after progress is cleared; if that listing fails, the sentinel keeps
     * the adoption usable (it simply cannot attribute individual tables).
     */
    private Set<String> resolveExternalTableScope(Project project, SyncConfig config) {
        if (config == null) {
            return Set.of(com.qqmu.jync.model.CdcPosition.EXTERNAL_ALL_TABLES);
        }
        if (config.getTables() == null || !config.getTables().isEmpty()) {
            return config.getTables() == null
                    ? Set.of(com.qqmu.jync.model.CdcPosition.EXTERNAL_ALL_TABLES)
                    : new LinkedHashSet<>(config.getTables());
        }
        if (config.isObjectSelectionExplicit()) {
            return Set.of();                    // explicit "none selected"
        }
        try {
            var ctx = contextFactory.buildSourceOnly(project, config);
            try (Connection source = dataSourceManager.getConnection(ctx.getSourceConfig())) {
                Set<String> names = new LinkedHashSet<>();
                for (String table : ctx.getSourceReader()
                        .listTableNames(source, ctx.getSourceSchema())) {
                    if (config.includesTable(table)) {
                        names.add(table);
                    }
                }
                return names;
            }
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not resolve the source table list for project {}'s external"
                    + " baseline; storing the all-tables sentinel: {}", project.getId(),
                    e.toString());
            return Set.of(com.qqmu.jync.model.CdcPosition.EXTERNAL_ALL_TABLES);
        }
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

    private static String normalizedLsn(CaptureStrategy strategy, String raw) {
        String value = blankToNull(raw);
        if (value == null) {
            throw new IllegalArgumentException("error.cdc.external.positionRequired");
        }
        if (strategy == CaptureStrategy.SQLSERVER_CDC) {
            String canonical = SqlServerCdcConsumer.canonicalLsn(value);
            if (canonical == null || !canonical.startsWith("0x") || canonical.length() != 22) {
                throw new IllegalArgumentException("error.cdc.external.positionInvalid");
            }
            return canonical;
        }
        if (!value.matches("[0-9A-Fa-f]+/[0-9A-Fa-f]+")) {
            throw new IllegalArgumentException("error.cdc.external.positionInvalid");
        }
        return value;
    }

    /**
     * GTID is used verbatim by the binlog client when present, so it must describe transactions
     * the source actually executed. It must also cover the source's {@code gtid_purged}: a dump
     * older than the source's local binlog retention passes the subset check (the GTIDs are in
     * gtid_executed forever) but the first stream connect then asks for purged transactions and
     * dies with PURGED immediately. Rejecting here names the real cause before the task starts.
     */
    private void assertGtidExecutedOnSource(DatabaseConfig source, String gtid) {
        Map<String, List<long[]>> requested;
        try {
            requested = MysqlGtidSet.parse(gtid);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("error.cdc.external.gtidInvalid", e);
        }
        Map<String, List<long[]>> executed;
        Map<String, List<long[]>> purged;
        try (Connection conn = dataSourceManager.getConnection(source);
             java.sql.Statement st = conn.createStatement()) {
            executed = readGtidSet(st, "SELECT @@GLOBAL.gtid_executed");
            purged = readGtidSet(st, "SELECT @@GLOBAL.gtid_purged");
        } catch (SQLException | IllegalArgumentException e) {
            log.warn("Could not validate the GTID set for the external baseline: {}",
                    e.getMessage());
            throw new IllegalArgumentException("error.cdc.external.probeFailed", e);
        }
        if (!MysqlGtidSet.containsAll(executed, requested)) {
            throw new IllegalArgumentException("error.cdc.external.gtidInvalid");
        }
        if (!MysqlGtidSet.containsAll(requested, purged)) {
            throw new IllegalArgumentException("error.cdc.external.gtidPurged");
        }
    }

    private static Map<String, List<long[]>> readGtidSet(java.sql.Statement st, String sql)
            throws SQLException {
        try (java.sql.ResultSet rs = st.executeQuery(sql)) {
            String value = rs.next() ? rs.getString(1) : null;
            return value == null || value.isBlank()
                    ? Map.of() : MysqlGtidSet.parse(value);
        }
    }

    /** SQL Server: an LSN above the source's max change LSN cannot be resumed from yet. */
    private void assertSqlServerLsnNotFuture(DatabaseConfig source, String lsn) {
        try (Connection conn = dataSourceManager.getConnection(source);
             java.sql.Statement st = conn.createStatement();
             java.sql.ResultSet rs = st.executeQuery(
                     "SELECT CONVERT(varchar(32), sys.fn_cdc_get_max_lsn(), 1)")) {
            if (rs.next()) {
                String max = rs.getString(1);
                if (max != null && !max.isBlank()
                        && SqlServerCdcConsumer.canonicalLsn(max)
                                .compareTo(SqlServerCdcConsumer.canonicalLsn(lsn)) < 0) {
                    throw new IllegalArgumentException("error.cdc.external.sqlserverLsnFuture");
                }
            }
        } catch (SQLException e) {
            log.warn("Could not read sys.fn_cdc_get_max_lsn for the external baseline: {}",
                    e.getMessage());
            throw new IllegalArgumentException("error.cdc.external.probeFailed", e);
        }
    }

    /**
     * SQL Server: with a recorded LSN and no capture instance, the consumer has nothing to
     * poll and would look healthy forever. Require every selected table to have a capture
     * instance, require at least one of its instances to have existed at the dump LSN
     * (an instance created afterwards never captured the interval from the dump to its
     * creation), and reject an LSN that CDC cleanup has already purged (below the
     * capture instance's {@code fn_cdc_get_min_lsn}): adopting it would pass here and park
     * with a 22054/PURGED error on the very first drain.
     */
    private void assertSqlServerCapture(DatabaseConfig source, SyncConfig config, String lsn) {
        java.util.Set<String> selected = new java.util.HashSet<>();
        if (config != null && config.getTables() != null) {
            for (String table : config.getTables()) {
                if (table != null && !table.isBlank()) {
                    selected.add(table.trim().toUpperCase(java.util.Locale.ROOT));
                }
            }
        }
        String targetLsn = SqlServerCdcConsumer.canonicalLsn(lsn);
        try (Connection conn = dataSourceManager.getConnection(source);
             java.sql.Statement st = conn.createStatement();
             java.sql.ResultSet rs = st.executeQuery(
                     "SELECT OBJECT_NAME(source_object_id), capture_instance,"
                             + " CONVERT(varchar(32), start_lsn, 1) FROM cdc.change_tables")) {
            java.util.Set<String> captured = new java.util.HashSet<>();
            java.util.Map<String, java.util.List<String[]>> byTable =
                    new java.util.LinkedHashMap<>();
            while (rs.next()) {
                String name = rs.getString(1);
                if (name == null) {
                    continue;
                }
                String upper = name.trim().toUpperCase(java.util.Locale.ROOT);
                captured.add(upper);
                if (!selected.isEmpty() && !selected.contains(upper)) {
                    continue;
                }
                String captureInstance = rs.getString(2);
                if (captureInstance != null && !captureInstance.isBlank()) {
                    byTable.computeIfAbsent(upper, ignored -> new java.util.ArrayList<>())
                            .add(new String[] {captureInstance.trim(),
                                    SqlServerCdcConsumer.canonicalLsn(rs.getString(3))});
                }
            }
            if (captured.isEmpty()
                    || (!selected.isEmpty() && !captured.containsAll(selected))) {
                throw new IllegalArgumentException("error.cdc.external.sqlserverCapture");
            }
            java.util.Set<String> tablesToCheck = selected.isEmpty() ? captured : selected;
            for (String table : tablesToCheck) {
                boolean existedAtDump = false;
                for (String[] instance : byTable.getOrDefault(table, java.util.List.of())) {
                    String startLsn = instance[1];
                    if (startLsn == null || targetLsn == null
                            || startLsn.compareTo(targetLsn) <= 0) {
                        existedAtDump = true;
                        break;
                    }
                }
                if (!existedAtDump) {
                    throw new IllegalArgumentException(
                            "error.cdc.external.sqlserverCaptureNotAtPosition");
                }
            }
            for (java.util.List<String[]> tableInstances : byTable.values()) {
                for (String[] instance : tableInstances) {
                    String minLsn = readSqlServerMinLsn(conn, instance[0]);
                    String minCanonical = SqlServerCdcConsumer.canonicalLsn(minLsn);
                    if (minCanonical == null || targetLsn == null
                            || minCanonical.compareTo(targetLsn) <= 0) {
                        continue;
                    }
                    String startLsn = instance[1];
                    if (startLsn != null && startLsn.compareTo(targetLsn) > 0) {
                        // This capture instance was created after the dump position; the
                        // per-table coverage check above already required another instance
                        // that existed at the dump.
                        continue;
                    }
                    throw new IllegalArgumentException("error.cdc.external.sqlserverLsnPurged");
                }
            }
        } catch (SQLException e) {
            log.warn("Could not read SQL Server CDC capture tables for the external baseline:"
                    + " {}", e.getMessage());
            throw new IllegalArgumentException("error.cdc.external.probeFailed", e);
        }
    }

    private String readSqlServerMinLsn(Connection conn, String captureInstance)
            throws SQLException {
        try (java.sql.PreparedStatement ps = conn.prepareStatement(
                "SELECT CONVERT(varchar(32), sys.fn_cdc_get_min_lsn(?), 1)")) {
            ps.setString(1, captureInstance);
            try (java.sql.ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    /**
     * PostgreSQL: the consumer peeks from the slot's confirmed position, never from the
     * stored LSN. A missing slot parks later; a slot already ahead of the supplied position
     * would silently skip the changes between the dump and the slot. Reject both up front.
     */
    private void assertPgSlotCovers(Long projectId, DatabaseConfig source, String lsn) {
        if (properties == null) {
            return;   // hand-built unit tests; production always has the bean
        }
        String slot;
        try {
            slot = PgLogicalCdcConsumer.slotName(projectId, properties);
            String recorded = positionStore == null ? null
                    : positionStore.find(projectId).map(CdcPosition::getPgSlotName).orElse(null);
            if (recorded != null && !recorded.isBlank()
                    && PgLogicalCdcConsumer.isSafeSlotName(recorded)) {
                slot = recorded;
            }
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("error.cdc.external.probeFailed", e);
        }
        try (Connection conn = dataSourceManager.getConnection(source)) {
            PgSlotPositions positions = readPgSlotPositions(conn, slot);
            if (positions == null) {
                throw new IllegalArgumentException("error.cdc.external.pgSlotMissing");
            }
            // A never-consumed slot reports confirmed_flush = NULL; restart_lsn is
            // the real earliest WAL the slot can still deliver.
            if (positions.restart() == null
                    || CdcPositionStore.compareLsn(positions.restart(), lsn) > 0
                    || (positions.confirmed() != null
                            && CdcPositionStore.compareLsn(positions.confirmed(), lsn) > 0)) {
                throw new IllegalArgumentException("error.cdc.external.pgSlotAhead");
            }
        } catch (SQLException e) {
            log.warn("Could not read PG replication slot '{}' for the external baseline: {}",
                    slot, e.getMessage());
            throw new IllegalArgumentException("error.cdc.external.probeFailed", e);
        }
    }

    private record PgSlotPositions(String restart, String confirmed) {
    }

    /**
     * Reads a PG-family slot's restart and confirmed position. Native PostgreSQL and
     * KingbaseES expose {@code confirmed_flush_lsn}; GaussDB uses {@code confirmed_flush}.
     * A failed first statement can abort an open transaction, so roll back before retrying.
     */
    private static PgSlotPositions readPgSlotPositions(Connection conn, String slot)
            throws SQLException {
        String base = "SELECT restart_lsn, %s FROM pg_replication_slots"
                + " WHERE slot_name = ? AND database = current_database()";
        try {
            return queryPgSlotPositions(conn, String.format(base, "confirmed_flush_lsn"), slot);
        } catch (SQLException first) {
            boolean missingColumn = "42703".equals(first.getSQLState())
                    || (first.getMessage() != null
                        && first.getMessage().toLowerCase(java.util.Locale.ROOT)
                                .contains("confirmed_flush_lsn"));
            if (!missingColumn) {
                throw first;
            }
            if (!conn.getAutoCommit()) {
                try {
                    conn.rollback();
                } catch (SQLException ignored) {
                    // The retry below reports whatever the connection can still do.
                }
            }
            return queryPgSlotPositions(conn, String.format(base, "confirmed_flush"), slot);
        }
    }

    private static PgSlotPositions queryPgSlotPositions(Connection conn, String sql,
                                                        String slot) throws SQLException {
        try (java.sql.PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, slot);
            try (java.sql.ResultSet rs = ps.executeQuery()) {
                return rs.next() ? new PgSlotPositions(rs.getString(1), rs.getString(2)) : null;
            }
        }
    }

    /**
     * PostgreSQL/Kingbase: an LSN above the source's current WAL is a typo or copied from
     * another instance. It would pass the slot check (slots are older) and leave the
     * project parked on a future position; reject it at adoption like SQL Server does.
     */
    private void assertPgLsnNotFuture(DatabaseConfig source, String lsn) {
        String current = null;
        try (Connection conn = dataSourceManager.getConnection(source);
             java.sql.Statement st = conn.createStatement()) {
            String sql = PgLogicalDialect.detectLive(conn).currentLsnSql();
            try (java.sql.ResultSet rs = st.executeQuery(sql)) {
                if (rs.next()) {
                    current = rs.getString(1);
                }
            }
        } catch (SQLException e) {
            log.warn("Could not read the current PG/Kingbase WAL LSN for the external"
                    + " baseline: {}", e.getMessage());
            throw new IllegalArgumentException("error.cdc.external.probeFailed", e);
        }
        if (current != null && !current.isBlank()
                && CdcPositionStore.compareLsn(lsn.trim(), current.trim()) > 0) {
            throw new IllegalArgumentException("error.cdc.external.pgLsnFuture");
        }
    }

    /** LogMiner: reject a SCN the source's retained redo can no longer mine. */
    private void assertScnStillMineable(DatabaseConfig source, long scn) {
        try (Connection conn = dataSourceManager.getConnection(source)) {
            MiningDialect dialect = MiningDialects.detect(conn);
            Long floor = dialect.oldestMineableScn(conn);
            if (floor != null && floor > scn) {
                throw new IllegalArgumentException("error.cdc.external.scnPurged");
            }
            long high = dialect.highWaterScn(conn);
            if (dialect instanceof DmLogMinerDialect dm) {
                // DM's archive high-water is the newest archived file boundary, which can
                // trail the online redo group; a dump taken at the current source point has
                // an SCN up to V$RLOG.FILE_LSN, and mining waits for the archives covering
                // it. With no archives yet the high-water is -1, so FILE_LSN is the only
                // upper bound that rejects a future/typo SCN.
                long fileLsn;
                try {
                    fileLsn = dm.currentFileLsn(conn);
                } catch (SQLException e) {
                    if (high <= 0L) {
                        throw e;
                    }
                    log.warn("Could not read V$RLOG.FILE_LSN for the external baseline on DM"
                            + " ({}); validating against the archive high-water only",
                            e.getMessage());
                    fileLsn = DmLogMinerDialect.NO_FILE_LSN;
                }
                if (fileLsn > high) {
                    high = fileLsn;
                }
            }
            if (high > 0L && scn > high) {
                throw new IllegalArgumentException("error.cdc.external.scnFuture");
            }
        } catch (SQLException e) {
            log.warn("Could not read the oldest mineable SCN for the external baseline: {}",
                    e.getMessage());
            throw new IllegalArgumentException("error.cdc.external.probeFailed", e);
        }
    }

    /**
     * YStream: the client position is packed by {@link YStreamPositionCodec}, and the
     * lifecycle only adopts a stored position when exactly one service exists. Accept the
     * readable RESTART_POSITION only when that service already reports it; otherwise a new
     * service would start at "now" and silently skip the gap.
     */
    private String yStreamPosition(Long projectId, DatabaseConfig source, String raw) {
        String text = blankToNull(raw);
        if (text == null) {
            throw new IllegalArgumentException("error.cdc.external.positionRequired");
        }
        YStreamPositionCodec.YStreamPosition wanted;
        try {
            wanted = YStreamPositionCodec.parseText(text);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("error.cdc.external.positionInvalid");
        }
        try (Connection conn = dataSourceManager.getConnection(source)) {
            java.util.List<YStreamServiceAdmin.Service> services =
                    new JdbcYStreamServiceOps(conn).services(projectId);
            if (services.size() != 1) {
                throw new IllegalArgumentException("error.cdc.external.ystreamService");
            }
            YStreamPositionCodec.YStreamPosition existing;
            try {
                existing = YStreamPositionCodec.parseText(services.get(0).restartPosition());
            } catch (IllegalArgumentException e) {
                // A service whose RESTART_POSITION is absent/unreadable cannot be verified.
                throw new IllegalArgumentException("error.cdc.external.ystreamPosition");
            }
            if (!existing.equals(wanted)) {
                throw new IllegalArgumentException("error.cdc.external.ystreamPosition");
            }
            return YStreamPositionCodec.encode(wanted);
        } catch (SQLException e) {
            log.warn("Could not read YStream services for the external baseline: {}",
                    e.getMessage());
            throw new IllegalArgumentException("error.cdc.external.probeFailed", e);
        }
    }

    /** Reads the size of one binlog file; a missing file or unreadable list fails closed. */
    private long binlogFileSize(DatabaseConfig source, String file) {
        try (Connection conn = dataSourceManager.getConnection(source);
             java.sql.Statement st = conn.createStatement();
             java.sql.ResultSet rs = st.executeQuery("SHOW BINARY LOGS")) {
            while (rs.next()) {
                if (file.equals(rs.getString(1))) {
                    return rs.getLong(2);
                }
            }
            throw new IllegalArgumentException("error.cdc.external.fileMissing");
        } catch (SQLException e) {
            log.warn("Could not read SHOW BINARY LOGS for the external baseline: {}",
                    e.getMessage());
            throw new IllegalArgumentException("error.cdc.external.probeFailed", e);
        }
    }

    /**
     * True while a baseline full load is actively running: the anchor is recorded but the
     * position is not baseline-done, and the task is still RUNNING. A failed baseline parks
     * the task in ERROR and a stopped task is STOPPED, so both keep the rebuild available.
     */
    private boolean baselineInProgress(Long projectId) {
        CdcPosition position = positionStore.find(projectId).orElse(null);
        if (position == null || Boolean.TRUE.equals(position.isBaselineDone())
                || !CdcBaselineService.hasAnchor(position)) {
            return false;
        }
        return taskStore.find(projectId)
                .map(task -> task.getStatus() == com.qqmu.jync.model.TaskStatus.RUNNING)
                .orElse(false);
    }

    /**
     * One-click recovery for a CDC project (task book B7): stop the consumer, throw the
     * position away, and let the next start re-run the chunked full load from a fresh
     * offset. This is the ONLY way a project parked in ERROR by a fatal stream failure
     * (purged binlog, server-id collision, deserialization strike-out) comes back:
     * {@code CdcConsumerManager.ensureStarted} refuses to revive an ERROR-hatted project
     * on any node until a human rebuilds the baseline.
     *
     * <p>The sequence is exactly the one the Task 15 purge IT proved live — do not
     * reorder:
     * <ol>
     *   <li>{@code ensureStopped} — join the old stream first, so it can no longer
     *       write while the position is being deleted;</li>
     *   <li>{@code positionStore.delete} — the purged/stale position must not seed the
     *       next connect;</li>
     *   <li>{@code stateWriter.clearCursor} — polling-era cursors are meaningless to a
     *       re-baselining stream (same rule as the C2 switch);</li>
     *   <li>{@code taskStore.markCdcRunning} — lift the ERROR hat BEFORE the start:
     *       without this, {@code ensureStarted} silently skips the parked project;</li>
     *   <li>{@code ensureStarted(freshProject)} — re-read the row first so the consumer
     *       is built from the current config, not the snapshot taken before the purge
     *       (the start re-baselines: no position row means full load, then streaming).</li>
     * </ol>
     *
     * <p>DISABLED project (server-side enforcement, so a direct API call cannot bypass
     * it): there is deliberately no start. Supervision only keeps consumers of enabled
     * projects, so a consumer started here would begin the full load, be asked to stop on
     * the next tick, and be interrupted at a chunk boundary after the join budget — the
     * page would show "stopped" next to "CDC running" and a held lock meanwhile, and the
     * load could never finish. The reset itself (position + cursors + ERROR hat + old
     * result text) is the useful part: the next real start finds no position and runs the
     * full baseline. {@code markStoppedClearingResult} — not {@code markCdcRunning} —
     * clears the ERROR hat without claiming a consumer that is not running.
     *
     * <p>Cross-node holder gate (final review FIX 1), BEFORE any mutation: on a node that
     * does not run the consumer, {@code ensureStopped} is a local no-op and
     * {@code ensureStarted} skips ("being consumed by another node") — yet
     * {@code positionStore.delete} would kill the holder's LIVE position row while the API
     * still answers {@code ok:true}. The holder's {@code advance()} then no-ops forever and
     * its next reconnect builds a client with {@code resumeFrom=null}, starting at the
     * server's current position: every event between deletion and reconnect is silently
     * skipped. Refuse while another LIVE owner holds the daemon lease. The residual race —
     * the holder dying right AFTER this check — is the recovery case and is accepted: its
     * lease expires, supervise takes over somewhere, and rebaseline then runs on a node
     * that passes this gate.
     *
     * <p>The trail (change log + audit) is written directly here, never from an
     * afterCommit callback: rebaseline runs controller-invoked without an ambient
     * transaction, so {@code changeLogRepository.save} and {@code auditService.record}
     * each open their own transaction and genuinely persist. (Task 16 ruling: the same
     * writes inside an afterCommit callback would join the already-committed
     * transaction and silently vanish.)
     *
     * @throws IllegalArgumentException with the bare key {@code error.project.cdc.not.cdc}
     *         when the project does not capture via BINLOG_CDC (the API controller turns
     *         that into a 400) — refused with ZERO consumer-manager interaction
     * @throws CdcNotHolderException with the bare key {@code cdc.rebaseline.not.holder}
     *         when this node runs no local consumer AND the daemon lease is held by
     *         another live owner (the API controller turns that into a 409) — refused
     *         with ZERO mutations and ZERO trail rows
     * @throws CdcRestartFailedException with the bare key
     *         {@code error.cdc.rebaseline.restartFailed} when the reset committed but the
     *         consumer could not be started (the API controller turns that into a 503);
     *         the reset stands and supervision retries the start
     * @return {@code true} when the consumer was restarted (enabled project, full load
     *         started now); {@code false} when the task is disabled and only the baseline
     *         state was reset — the full load runs on the next start
     */
    public boolean rebaseline(Long projectId) {
        Project project = projectRepository.findById(projectId)
                .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
        if (!CaptureStrategyParser.parse(project.getSyncConfig()).isLogCdc()) {
            throw new IllegalArgumentException("error.project.cdc.not.cdc");
        }
        if (Boolean.TRUE.equals(project.getEnabled())) {
            verifyDmRlogAppendLogic(project);
        }
        // A drained process refuses every ensureStarted silently. Without this gate the
        // reset below would commit, the restart would no-op, and the UI/API would report
        // "baseline rebuilt" while no consumer exists and supervise is intentionally off.
        if (lockService.isDraining() || cdcManager.isDraining()) {
            throw new CdcNotHolderException("error.cdc.rebaseline.draining");
        }
        // Holder gate (see javadoc). Read-only on purpose: acquire-then-release would race
        // the genuine holder (and briefly steal its lease). Liveness reuses the ONE TTL
        // notion supervise's takeover relies on — SyncLockService.isLeaseHeldByAnotherLiveOwner
        // mirrors SyncTaskRepository.acquireLock's "lockExpiresAt < now = takeable" clause.
        // statsFor != null means this node runs the consumer, so the lease cannot belong to
        // another LIVE owner — the local registration wins and the lookup is skipped.
        // Always consult the lease: a local registration can exist for a thread that has
        // already lost the lease (force-unlock / takeover) until supervise prunes it, and
        // deleting the position then would strand the real owner's stream.
        if (lockService.isLeaseHeldByAnotherLiveOwner(projectId)) {
            throw new CdcNotHolderException("cdc.rebaseline.not.holder");
        }
        if (baselineInProgress(projectId)) {
            // A baseline is already running (possibly on another node). Stopping the
            // consumer again and deleting the anchor would restart the load from scratch,
            // and a double-click used to do exactly that while the first load was still
            // reading. Only this window is refused; a running *stream* (baseline done) can
            // still be rebuilt, and an ERROR-parked task can still be recovered.
            throw new CdcNotHolderException("error.cdc.rebaseline.inProgress");
        }
        log.info("Rebuilding the CDC baseline of project {} ('{}') on request",
                projectId, project.getName());
        cdcManager.ensureStopped(projectId);
        // The consumer stop can take a while; a drain that started meanwhile makes the
        // restart below a silent no-op. Refuse before deleting the anchor.
        if (lockService.isDraining() || cdcManager.isDraining()) {
            throw new CdcNotHolderException("error.cdc.rebaseline.draining");
        }
        // Fence the destructive reset with the lease itself: after ensureStopped released
        // this node's handle, another node's supervise tick (or the local one) could grab
        // the free lease and start a consumer while the position row is being deleted and
        // the PG slot dropped. Holding a daemon lease here blocks every ensureStarted until
        // the reset is complete; the post-reset start below takes over after releasing it.
        long fenceTtlMs = properties == null ? 30_000L : properties.getCdc().getLockTtlMs();
        SyncLockService.LockHandle fence = lockService.tryAcquireForDaemon(projectId, fenceTtlMs);
        if (fence == null) {
            throw new CdcNotHolderException("cdc.rebaseline.not.holder");
        }
        Project fresh = null;
        boolean restarted = false;
        try {
            if (lockService.isDraining() || cdcManager.isDraining()) {
                throw new CdcNotHolderException("error.cdc.rebaseline.draining");
            }
            // Capture the slot actually used by this baseline before deleting the row: a
            // slot/publication-prefix change after the baseline made the consumer keep the
            // recorded names, so the release below must drop those, not today's configured
            // ones.
            CdcPosition recordedPosition = positionStore.find(projectId).orElse(null);
            String recordedPgSlot = recordedPosition == null ? null
                    : recordedPosition.getPgSlotName();
            String recordedPgPublication = recordedPosition == null ? null
                    : recordedPosition.getPgPublicationName();
            positionStore.delete(projectId);
            // A rebuild starts from a fresh anchor. Old chunk checkpoints describe ranges
            // copied under the previous anchor; leaving them would let a resume skip rows
            // that changed in between. Clear progress and checkpoints together, before the
            // new anchor is written (recordBaselineAnchor writes first and resets second).
            stateWriter.resetProject(projectId);
            if (fanoutProgressStore != null) {
                try {
                    // Fan-out keeps its per-target rows in a separate table; resetProject
                    // does not see them. Otherwise the status page stays COMPLETED while
                    // the targets are being rewritten.
                    fanoutProgressStore.deleteByProjectId(projectId);
                } catch (RuntimeException e) {
                    log.warn("Could not clear fan-out progress for project {} during"
                            + " rebaseline: {}", projectId, e.toString());
                }
            }
            if (fanoutPositionStore != null) {
                try {
                    // The shared anchor was just dropped. Old per-target positions describe
                    // the previous baseline and would otherwise stay visible until each
                    // target's next commit.
                    fanoutPositionStore.deleteByProjectId(projectId);
                } catch (RuntimeException e) {
                    log.warn("Could not clear fan-out positions for project {} during"
                            + " rebaseline: {}", projectId, e.toString());
                }
            }
            // Re-read AFTER the stop: the row may have been disabled while the join waited.
            fresh = projectRepository.findById(projectId)
                    .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
            // A rebuild starts from a brand-new anchor. Every other engine records its
            // anchor in CdcPosition, so deleting the row makes the next stream start after
            // the new snapshot; the PostgreSQL slot lives on the source and must be dropped
            // explicitly. Left in place it kept the stream at the OLD confirmed position:
            // the rebuilt snapshot's overlap was replayed (a parked stream met its poison
            // transaction after every rebuild) and WAL stayed pinned. The consumer's
            // ensureSlot recreates a missing slot at the new anchor. After the local reset,
            // before any restart.
            releasePgSlotForRebaseline(fresh, recordedPgSlot, recordedPgPublication);
            restarted = Boolean.TRUE.equals(fresh.getEnabled());
            if (restarted) {
                taskStore.markCdcRunning(projectId);             // ERROR 帽子必须先摘
            } else {
                // Disabled: reset only. markStoppedClearingResult lifts the ERROR hat
                // (hasErrorHat reads status) AND drops the old failure text, so the page
                // does not keep showing a stale error next to a task the user just reset.
                // Enabling the task later starts the consumer — with no position row, that
                // start runs the full baseline.
                taskStore.markStoppedClearingResult(projectId);
            }
        } finally {
            fence.close();
        }
        if (restarted) {
            try {
                cdcManager.ensureStarted(fresh);
            } catch (RuntimeException e) {
                // The destructive half already committed: the position row is gone, the
                // cursors are cleared and the ERROR hat is lifted. Letting this escape as a
                // generic 500 hides that the reset did succeed and that retrying (or letting
                // supervision start the consumer) is the next step. Trail the partial
                // outcome, then report a fixed, translatable key.
                log.error("CDC baseline of project {} was reset, but the consumer could not be"
                        + " started; supervision will retry", projectId, e);
                changeLogRepository.save(ChangeLog.of(projectId, ObjectType.PROJECT,
                        fresh.getName(), ChangeType.ERROR,
                        "baseline reset; consumer restart failed"));
                auditService.record(AuditAction.PROJECT_CDC_REBASELINE,
                        AuditDetail.of("audit.detail.cdcRebaseline", String.valueOf(projectId),
                                "@rebaseline:restartFailed"));
                throw new CdcRestartFailedException(e);
            }
        } else {
            log.info("CDC baseline of disabled project {} reset; it will be rebuilt when"
                    + " the task is started", projectId);
        }
        String trail = restarted ? "baseline rebuilt" : "baseline reset (task disabled)";
        changeLogRepository.save(ChangeLog.of(projectId, ObjectType.PROJECT,
                fresh.getName(), ChangeType.INFO, trail));
        auditService.record(AuditAction.PROJECT_CDC_REBASELINE,
                AuditDetail.of("audit.detail.cdcRebaseline", String.valueOf(projectId),
                        "@rebaseline:" + (restarted ? "rebuilt" : "reset")));
        adoptionEvidence.remove(projectId);
        return restarted;
    }

    /**
     * PG/Kingbase logical CDC projects parked because their source replication slot is
     * missing or the source instance changed (the PURGED family). Used by the batch
     * "rebuild PG baselines" action; ordered by project id for deterministic runs.
     */
    public List<Long> findPgSlotPurgeProjectIds() {
        List<Long> ids = new ArrayList<>();
        for (SyncTask task : taskStore.findByStatus(TaskStatus.ERROR)) {
            Long projectId = task.getProjectId();
            String result = task.getLastSyncResult();
            if (projectId == null || result == null || !result.contains("PG cdc purge")) {
                continue;
            }
            Project project = projectRepository.findById(projectId).orElse(null);
            if (project == null || CaptureStrategyParser.parse(project.getSyncConfig())
                    != CaptureStrategy.PG_LOGICAL_CDC) {
                continue;
            }
            ids.add(project.getId());
        }
        ids.sort(Long::compareTo);
        return ids;
    }

    /**
     * Operator-requested release of a stopped PG-family project's replication slot.
     *
     * <p>Stopping a task intentionally keeps its slot so the next start can resume without
     * re-reading the table. A task left disabled for a long time therefore pins every WAL
     * segment after the slot's restart point, and the source disk fills. This action drops
     * the slot and clears the baseline so the next start rebuilds from a fresh snapshot.
     * It refuses an enabled task: stop it first, otherwise supervision would immediately
     * start a consumer against the reset position.
     */
    public PgSlotRelease releaseSlot(Long projectId) {
        Project project = projectRepository.findById(projectId)
                .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
        if (CaptureStrategyParser.parse(project.getSyncConfig())
                != CaptureStrategy.PG_LOGICAL_CDC) {
            throw new IllegalArgumentException("error.cdc.slot.notPg");
        }
        if (Boolean.TRUE.equals(project.getEnabled())) {
            throw new IllegalArgumentException("error.cdc.slot.release.requiresStopped");
        }
        if (lockService.isDraining() || cdcManager.isDraining()) {
            throw new CdcNotHolderException("error.cdc.rebaseline.draining");
        }
        if (lockService.isLeaseHeldByAnotherLiveOwner(projectId)) {
            throw new CdcNotHolderException("cdc.rebaseline.not.holder");
        }
        cdcManager.ensureStopped(projectId);
        CdcPosition recordedPosition = positionStore.find(projectId).orElse(null);
        String recordedPgSlot = recordedPosition == null ? null
                : recordedPosition.getPgSlotName();
        String recordedPgPublication = recordedPosition == null ? null
                : recordedPosition.getPgPublicationName();
        PgSlotRelease outcome = releasePgSlotForRebaseline(project, recordedPgSlot,
                recordedPgPublication);
        positionStore.delete(projectId);
        stateWriter.resetProject(projectId);
        taskStore.markStoppedClearingResult(projectId);
        String trail = outcome.released()
                ? "PG replication slot released; next start rebuilds baseline"
                : "PG replication slot release pending after local baseline reset; source slot"
                        + (outcome.slotName() == null ? "" : " '" + outcome.slotName() + "'")
                        + " could not be dropped";
        changeLogRepository.save(ChangeLog.of(projectId, ObjectType.PROJECT,
                project.getName(), ChangeType.INFO, trail));
        auditService.record(AuditAction.PROJECT_CDC_REBASELINE,
                AuditDetail.of("audit.detail.cdcRebaseline", String.valueOf(projectId),
                        "@rebaseline:slotReleased"));
        return outcome;
    }

    /**
     * Releases the source-side PostgreSQL replication slot before a rebuild.
     *
     * <p>Every other CDC engine records its anchor in {@code CdcPosition}: deleting the row
     * and recording a fresh anchor makes the next stream start after the new snapshot. The
     * PG logical slot also lives on the source, and keeping it meant the rebuilt stream
     * started from the OLD {@code confirmed_flush_lsn}: transactions the fresh snapshot
     * already contains were replayed, a transaction that failed repeatedly parked the
     * project again after every rebuild, and the slot kept pinning WAL. The consumer's
     * {@code ensureSlot(freshBaseline=true)} recreates a missing slot at the new anchor,
     * so dropping it here is exactly the "start over" semantics the button promises.
     *
     * <p>Best-effort like every other slot release: an unreachable source must not block the
     * local reset. When the drop fails the old slot survives and the next stream resumes
     * from it — the pre-fix behaviour, not a corruption.
     */
    private PgSlotRelease releasePgSlotForRebaseline(Project project, String recordedPgSlot,
                                                     String recordedPgPublication) {
        if (properties == null
                || CaptureStrategyParser.parse(project.getSyncConfig())
                        != CaptureStrategy.PG_LOGICAL_CDC) {
            return PgSlotRelease.done();
        }
        Long sourceDbId = project.getSourceDbId();
        String retrySlot = recordedPgSlot;
        if (retrySlot == null || retrySlot.isBlank()) {
            try {
                retrySlot = PgLogicalCdcConsumer.slotName(project.getId(), properties);
            } catch (RuntimeException ignored) {
                retrySlot = null;
            }
        }
        DatabaseConfig source = sourceDbId == null ? null
                : databaseConfigRepository.findById(sourceDbId).orElse(null);
        if (source == null) {
            log.warn("Rebaseline of PG-logical project {} cannot release its replication"
                    + " slot: source database {} is not configured; the old slot (if any)"
                    + " keeps pinning WAL", project.getId(), sourceDbId);
            return PgSlotRelease.pending(sourceDbId, retrySlot, recordedPgPublication);
        }
        try (Connection conn = dataSourceManager.getConnection(source)) {
            boolean gone = PgLogicalCdcConsumer.dropSlotQuietly(conn, project.getId(),
                    recordedPgSlot, recordedPgPublication, properties);
            return gone ? PgSlotRelease.done()
                    : PgSlotRelease.pending(sourceDbId, retrySlot, recordedPgPublication);
        } catch (SQLException | RuntimeException e) {
            log.warn("Rebaseline of PG-logical project {} could not reach its source to"
                    + " release the replication slot: {}; keeping the old slot", project.getId(),
                    e.getMessage());
            return PgSlotRelease.pending(sourceDbId, retrySlot, recordedPgPublication);
        }
    }

    /**
     * Continues a baseline that stopped halfway. Unlike {@link #rebaseline(Long)}, this keeps
     * the original capture anchor and the per-table chunk checkpoints, so completed tables
     * are not re-read and the in-flight tables resume from their last committed block.
     */
    public boolean resumeBaseline(Long projectId) {
        Project project = projectRepository.findById(projectId)
                .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
        if (!CaptureStrategyParser.parse(project.getSyncConfig()).isLogCdc()) {
            throw new IllegalArgumentException("error.project.cdc.not.cdc");
        }
        if (Boolean.TRUE.equals(project.getEnabled())) {
            verifyDmRlogAppendLogic(project);
        }
        // A drained process cannot start the resumed consumer; refuse before touching state
        // instead of reporting "resumed" for a start that silently no-ops.
        if (lockService.isDraining() || cdcManager.isDraining()) {
            throw new CdcNotHolderException("error.cdc.rebaseline.draining");
        }
        // Always consult the lease: a local registration can exist for a thread that has
        // already lost the lease (force-unlock / takeover) until supervise prunes it, and
        // deleting the position then would strand the real owner's stream.
        if (lockService.isLeaseHeldByAnotherLiveOwner(projectId)) {
            throw new CdcNotHolderException("cdc.rebaseline.not.holder");
        }
        var position = positionStore.find(projectId).orElse(null);
        if (position == null || Boolean.TRUE.equals(position.isBaselineDone())) {
            throw new IllegalArgumentException("error.project.cdc.resume.noPending");
        }
        log.info("Resuming the unfinished CDC baseline of project {} ('{}')",
                projectId, project.getName());
        cdcManager.ensureStopped(projectId);
        if (lockService.isDraining() || cdcManager.isDraining()) {
            throw new CdcNotHolderException("error.cdc.rebaseline.draining");
        }
        Project fresh = projectRepository.findById(projectId)
                .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
        boolean restarted = Boolean.TRUE.equals(fresh.getEnabled());
        if (restarted) {
            taskStore.markCdcRunning(projectId);                 // lift the ERROR hat
            try {
                cdcManager.ensureStarted(fresh);
            } catch (RuntimeException e) {
                log.error("CDC baseline of project {} could not be resumed; supervision will"
                        + " retry", projectId, e);
                changeLogRepository.save(ChangeLog.of(projectId, ObjectType.PROJECT,
                        fresh.getName(), ChangeType.ERROR,
                        "baseline resume; consumer restart failed"));
                auditService.record(AuditAction.PROJECT_CDC_REBASELINE,
                        AuditDetail.of("audit.detail.cdcRebaseline", String.valueOf(projectId),
                                "@rebaseline:resumeFailed"));
                throw new CdcRestartFailedException(e);
            }
        } else {
            taskStore.markStoppedClearingResult(projectId);
        }
        changeLogRepository.save(ChangeLog.of(projectId, ObjectType.PROJECT,
                fresh.getName(), ChangeType.INFO,
                restarted ? "baseline resume requested" : "baseline resume pending start"));
        auditService.record(AuditAction.PROJECT_CDC_REBASELINE,
                AuditDetail.of("audit.detail.cdcRebaseline", String.valueOf(projectId),
                        "@rebaseline:" + (restarted ? "resumed" : "resumePending")));
        return restarted;
    }

    /**
     * Rejects an enabled DM LogMiner start/rebaseline unless {@code RLOG_APPEND_LOGIC=2},
     * or 1 for a direct JDBC target (partial-column UPDATE mode); fan-out/MQ/Redis targets
     * still require 2. Only called on explicit start/rebaseline, never in the streaming loop.
     */
    private void verifyDmRlogAppendLogic(Project project) {
        if (project == null || project.getSourceDbId() == null
                || CaptureStrategyParser.parse(project.getSyncConfig())
                        != CaptureStrategy.LOGMINER_CDC) {
            return;
        }
        DatabaseConfig source = databaseConfigRepository.findById(project.getSourceDbId())
                .orElse(null);
        if (source == null || !DmRlogAppendLogic.mayBeDmSource(source)) {
            return;
        }
        com.qqmu.jync.dto.SyncConfig config = contextFactory.parseConfig(project);
        try (Connection conn = dataSourceManager.getConnection(source)) {
            if (conn != null && DmRlogAppendLogic.isDmSource(conn, source)) {
                DmRlogAppendLogic.requireAllowed(conn, project, config);
            }
        } catch (DmRlogAppendLogicException e) {
            throw e;
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not verify {} on DM source {} for project {}: {}",
                    DmRlogAppendLogic.PARAM, source.getId(), project.getId(),
                    e.getMessage());
        }
    }

}
