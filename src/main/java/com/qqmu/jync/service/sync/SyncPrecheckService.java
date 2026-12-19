package com.qqmu.jync.service.sync;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.ChangeEvent;
import com.qqmu.jync.dto.PrecheckReport;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.DatabaseMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.RedisTarget;
import com.qqmu.jync.model.SyncSourceKind;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.cdc.CdcOperationsService;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.cdc.CdcProbeResult;
import com.qqmu.jync.service.cdc.CdcSchemaDrift;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.cdc.PgLogicalReplicationCdcProbe;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.metadata.CursorIndexProbe;
import com.qqmu.jync.service.monitor.ChangeDetector;
import com.qqmu.jync.service.monitor.CursorStrategy;
import com.qqmu.jync.service.monitor.CursorStrategyResolver;
import com.qqmu.jync.service.projection.redis.RedisPrecheckService;
import com.qqmu.jync.service.projection.redis.RedisTargetService;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.TargetTableVerifier;

import lombok.extern.slf4j.Slf4j;

/**
 * Rehearses a sync cycle without touching either side.
 *
 * <p>The point is to answer "what will happen on the next run?" before it happens: pending
 * DDL, target tables with the wrong shape, polling options that will silently do nothing.
 * It reads the same metadata and runs the same detector as the engine, but it never applies
 * DDL, never writes snapshots, and never records progress.
 *
 * <p>Checks are reported, not thrown. A project whose source is down produces a report with a
 * connectivity ERROR, because "the precheck found a problem" is a successful precheck.
 */
@Service
@Slf4j
public class SyncPrecheckService {

    private static final String SOURCE = "SOURCE";
    private static final String TARGET = "TARGET";
    private static final String CONNECTION = "CONNECTION";
    private static final String PROJECT = "PROJECT";

    private final ProjectRepository projectRepository;
    private final SyncContextFactory contextFactory;
    private final DataSourceManager dataSourceManager;
    private final SyncEngine syncEngine;
    private final ChangeDetector changeDetector;
    private final CursorStrategyResolver cursorResolver;
    private final CdcOperationsService cdcOperations;
    private final CdcPositionStore cdcPositions;
    private final SyncProperties properties;
    private final RedisTargetService redisTargets;
    private final RedisPrecheckService redisPrecheck;
    /** Optional so hand-built tests keep their constructor; Spring injects them. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.repository.KafkaTargetRepository kafkaTargets;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.kafka.KafkaTargetService kafkaTargetService;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.kafka.KafkaSourcePrecheckService mqSourcePrecheck;
    /** Optional so hand-built tests keep the constructor; Spring injects them. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private PgLogicalReplicationCdcProbe pgProbe;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private DatabaseConfigRepository databaseConfigRepository;

    public SyncPrecheckService(ProjectRepository projectRepository,
                               SyncContextFactory contextFactory,
                               DataSourceManager dataSourceManager,
                               SyncEngine syncEngine,
                               ChangeDetector changeDetector,
                               CursorStrategyResolver cursorResolver,
                               CdcOperationsService cdcOperations,
                               CdcPositionStore cdcPositions,
                               SyncProperties properties,
                               RedisTargetService redisTargets,
                               RedisPrecheckService redisPrecheck) {
        this.projectRepository = projectRepository;
        this.contextFactory = contextFactory;
        this.dataSourceManager = dataSourceManager;
        this.syncEngine = syncEngine;
        this.changeDetector = changeDetector;
        this.cursorResolver = cursorResolver;
        this.cdcOperations = cdcOperations;
        this.cdcPositions = cdcPositions;
        this.properties = properties;
        this.redisTargets = redisTargets;
        this.redisPrecheck = redisPrecheck;
    }

    public PrecheckReport precheck(Long projectId) {
        long started = System.nanoTime();
        Project project = projectRepository.findById(projectId)
                .orElseThrow(() -> new IllegalArgumentException("error.project.not.found"));
        if (project.getSourceKindOrDefault() != SyncSourceKind.JDBC) {
            return mqSourceReport(project, started);
        }
        if (project.getTargetKindOrDefault() == SyncTargetKind.REDIS) {
            return redisReport(project, started);
        }
        if (project.getTargetKindOrDefault() == SyncTargetKind.KAFKA) {
            return kafkaReport(project, started);
        }
        List<PrecheckReport.Check> checks = new ArrayList<>();

        SyncContext ctx;
        try {
            ctx = contextFactory.build(project, "precheck", null);
        } catch (RuntimeException e) {
            checks.add(error("connection.config", PROJECT, project.getName(),
                    "precheck.connection.config", messageOf(e)));
            return report(project, checks, started);
        }

        Connection sourceConn = null;
        Connection targetConn = null;
        try {
            try {
                sourceConn = dataSourceManager.getConnection(ctx.getSourceConfig());
                checks.add(ok("connection.source", SOURCE, ctx.getSourceConfig().getName(),
                        "precheck.connection.ok", null));
            } catch (Exception e) {
                checks.add(error("connection.source", SOURCE,
                        ctx.getSourceConfig().getName(), "precheck.connection.failed",
                        messageOf(e)));
            }
            try {
                targetConn = dataSourceManager.getConnection(ctx.getTargetConfig());
                checks.add(ok("connection.target", TARGET, ctx.getTargetConfig().getName(),
                        "precheck.connection.ok", null));
            } catch (Exception e) {
                checks.add(error("connection.target", TARGET,
                        ctx.getTargetConfig().getName(), "precheck.connection.failed",
                        messageOf(e)));
            }
            if (sourceConn == null || targetConn == null) {
                return report(project, checks, started);
            }

            DatabaseMeta sourceMeta;
            try {
                sourceMeta = syncEngine.readSourceMetadata(sourceConn, ctx, false);
            } catch (SQLException | RuntimeException e) {
                checks.add(error("source.metadata", SOURCE,
                        ctx.getSourceConfig().getName(), "precheck.source.metadataFailed",
                        messageOf(e)));
                return report(project, checks, started);
            }

            checkStructure(ctx, sourceConn, sourceMeta, checks);
            checkTarget(ctx, targetConn, sourceMeta, checks);
            checkPolling(ctx, sourceConn, sourceMeta, checks);
            checkCdc(ctx, sourceMeta, checks);
            checkFanoutBeforeImage(ctx, project, checks);
        } finally {
            closeQuietly(sourceConn);
            closeQuietly(targetConn);
        }
        return report(project, checks, started);
    }

    /**
     * MQ-source projects have no JDBC source to read metadata from; reuse the source-specific
     * broker/topic/format/target precheck instead of failing with "no source database".
     */
    private PrecheckReport mqSourceReport(Project project, long startedNanos) {
        List<PrecheckReport.Check> checks = new ArrayList<>();
        SyncConfig config;
        try {
            config = contextFactory.parseConfig(project);
        } catch (RuntimeException e) {
            checks.add(error("connection.config", PROJECT, project.getName(),
                    "precheck.connection.config", messageOf(e)));
            return report(project, checks, startedNanos);
        }
        if (mqSourcePrecheck == null) {
            checks.add(new PrecheckReport.Check("precheck.mqSource.unavailable",
                    PrecheckReport.Severity.ERROR, PROJECT, project.getName(),
                    "precheck.mqSource.unavailable", null));
            return report(project, checks, startedNanos);
        }
        com.qqmu.jync.service.kafka.KafkaSourcePrecheckService.Result result =
                mqSourcePrecheck.check(project, config);
        for (com.qqmu.jync.service.kafka.KafkaSourcePrecheckService.Check check
                : result.checks()) {
            PrecheckReport.Severity severity = switch (check.level()) {
                case OK -> PrecheckReport.Severity.OK;
                case WARN -> PrecheckReport.Severity.WARN;
                case ERROR -> PrecheckReport.Severity.ERROR;
            };
            checks.add(new PrecheckReport.Check(check.code(), severity, PROJECT,
                    project.getName(), check.code(), check.detail()));
        }
        return report(project, checks, startedNanos);
    }

    /**
     * A cache target has nothing in common with the database rehearsal — no target connection,
     * no DDL, no target columns — so it gets its own checks and never instantiates a JDBC
     * context. A project whose target row has disappeared is reported, not thrown: the report
     * is a result, and this is exactly the condition it exists to name.
     */
    private PrecheckReport redisReport(Project project, long startedNanos) {
        List<PrecheckReport.Check> checks = new ArrayList<>();
        RedisTarget target = project.getTargetRedisId() == null ? null
                : redisTargets.find(project.getTargetRedisId()).orElse(null);
        if (target == null) {
            checks.add(error("redis.target", PROJECT, project.getName(),
                    "precheck.redis.targetMissing", null));
        } else {
            checks.addAll(redisPrecheck.precheck(project, target,
                    contextFactory.parseConfig(project)));
        }
        return report(project, checks, startedNanos);
    }

    /**
     * Kafka has no JDBC target to rehearse, so the check is the broker, the topic template and
     * the snapshot switch — the three things that make the first start succeed or fail.
     */
    private PrecheckReport kafkaReport(Project project, long startedNanos) {
        List<PrecheckReport.Check> checks = new ArrayList<>();
        com.qqmu.jync.model.KafkaTarget target = project.getTargetKafkaId() == null
                || kafkaTargets == null ? null
                : kafkaTargets.findById(project.getTargetKafkaId()).orElse(null);
        if (target == null || kafkaTargetService == null) {
            checks.add(error("precheck.kafka.targetMissing", PROJECT, project.getName(),
                    "precheck.kafka.targetMissing", null));
            return report(project, checks, startedNanos);
        }
        try {
            kafkaTargetService.probe(target);
            checks.add(ok("precheck.kafka.clusterOk", CONNECTION, target.getName(),
                    "precheck.kafka.clusterOk", null));
        } catch (RuntimeException e) {
            checks.add(error("precheck.kafka.clusterFailed", CONNECTION, target.getName(),
                    "precheck.kafka.clusterFailed", messageOf(e)));
        }
        try {
            String topic = target.getMqTypeOrDefault()
                    == com.qqmu.jync.model.MqType.ROCKETMQ
                    ? com.qqmu.jync.service.kafka.RocketMqTopics.resolve(
                            target.getTopicTemplate(), project.getId(), null, "sample")
                    : com.qqmu.jync.service.kafka.KafkaTopics.resolve(
                            target.getTopicTemplate(), project.getId(), null, "sample");
            checks.add(ok("precheck.kafka.topicOk", PROJECT, topic, "precheck.kafka.topicOk",
                    target.getTopicTemplate()));
        } catch (RuntimeException e) {
            checks.add(error("precheck.kafka.topicFailed", PROJECT, project.getName(),
                    "precheck.kafka.topicFailed", messageOf(e)));
        }
        checks.add(new PrecheckReport.Check("precheck.kafka.snapshotEnabled",
                target.isSkipFullLoad() ? PrecheckReport.Severity.WARN
                        : PrecheckReport.Severity.OK,
                PROJECT, project.getName(), target.isSkipFullLoad()
                        ? "precheck.kafka.snapshotSkipped" : "precheck.kafka.snapshotEnabled",
                null));
        beforeImagePrecheck(project, target, checks);
        return report(project, checks, startedNanos);
    }

    /**
     * When the MQ target enabled {@code includeBefore}, tell the operator whether the source
     * is configured to provide complete old rows. Missing capability is a WARN (events still
     * flow with before omitted); the feature is optional and never blocks the project.
     */
    private void beforeImagePrecheck(Project project, com.qqmu.jync.model.KafkaTarget target,
                                     List<PrecheckReport.Check> checks) {
        if (!target.isIncludeBefore()) {
            return;
        }
        CaptureStrategy strategy;
        SyncConfig config;
        try {
            config = contextFactory.parseConfig(project);
            strategy = contextFactory.effectiveCaptureStrategy(project, config);
            if (strategy == null) {
                strategy = config.getCaptureStrategyOrDefault();
            }
        } catch (RuntimeException e) {
            checks.add(new PrecheckReport.Check("precheck.before.source", PrecheckReport.Severity.WARN,
                    PROJECT, project.getName(), "precheck.before.unavailable", null));
            return;
        }
        if (strategy == null || !strategy.isLogCdc()) {
            checks.add(new PrecheckReport.Check("precheck.before.source",
                    PrecheckReport.Severity.WARN, PROJECT, project.getName(),
                    "precheck.before.notLogCdc", strategy == null ? null : strategy.name()));
            return;
        }
        CdcProbeResult probe = null;
        try {
            probe = cdcOperations == null ? null : cdcOperations.probeProject(project.getId());
        } catch (RuntimeException ignored) {
            // The probe is best-effort here; the regular source connection check owns failures.
        }
        if (probe == null) {
            checks.add(new PrecheckReport.Check("precheck.before.source",
                    PrecheckReport.Severity.WARN, PROJECT, project.getName(),
                    "precheck.before.unavailable", null));
            return;
        }
        if (!probe.failures().isEmpty()) {
            CdcProbeResult.Check failure = probe.failures().get(0);
            checks.add(new PrecheckReport.Check("precheck.before.source",
                    PrecheckReport.Severity.WARN, PROJECT, project.getName(),
                    "precheck.before.sourceUnavailable",
                    failure.getName() + ": " + failure.getDetail()));
            return;
        }
        for (CdcProbeResult.Check warning : probe.warnings()) {
            if (CdcProbeResult.DM_LOGIC_REDO.equals(warning.getName())) {
                checks.add(new PrecheckReport.Check("precheck.before.source",
                        PrecheckReport.Severity.WARN, PROJECT, project.getName(),
                        "precheck.before.sourceUnavailable",
                        warning.getName() + ": " + warning.getDetail()));
                return;
            }
        }
        if (probe.hasCheck(CdcProbeResult.PG_REPLICA_IDENTITY)) {
            List<String> notFull = strategy == CaptureStrategy.PG_LOGICAL_CDC
                    ? tablesWithoutFullReplicaIdentity(project, config) : null;
            if (notFull == null) {
                checks.add(new PrecheckReport.Check("precheck.before.source",
                        PrecheckReport.Severity.WARN, PROJECT, project.getName(),
                        "precheck.before.pgIdentityHint", null));
            } else if (notFull.isEmpty()) {
                checks.add(new PrecheckReport.Check("precheck.before.source",
                        PrecheckReport.Severity.OK, PROJECT, project.getName(),
                        "precheck.before.sourceOk", null));
            } else {
                checks.add(new PrecheckReport.Check("precheck.before.source",
                        PrecheckReport.Severity.WARN, PROJECT, project.getName(),
                        "precheck.before.pgIdentityHint", String.join(", ", notFull)));
            }
        } else if (probe.hasCheck(CdcProbeResult.MSSQL_CAPTURE_INSTANCE)) {
            checks.add(new PrecheckReport.Check("precheck.before.source",
                    PrecheckReport.Severity.WARN, PROJECT, project.getName(),
                    "precheck.before.sqlserverHint", null));
        } else if (probe.hasCheck(CdcProbeResult.BINLOG_ROW_IMAGE)
                || probe.hasCheck(CdcProbeResult.SUPPLEMENTAL_TABLES)
                || probe.hasCheck(CdcProbeResult.DM_LOGIC_REDO)
                || probe.hasCheck(CdcProbeResult.YSTREAM_TABLE_LOGGING)) {
            checks.add(new PrecheckReport.Check("precheck.before.source",
                    PrecheckReport.Severity.OK, PROJECT, project.getName(),
                    "precheck.before.sourceOk", null));
        } else {
            checks.add(new PrecheckReport.Check("precheck.before.source",
                    PrecheckReport.Severity.WARN, PROJECT, project.getName(),
                    "precheck.before.unavailable", null));
        }
    }

    /**
     * PG/Kingbase before-image check: names of selected tables not using REPLICA IDENTITY
     * FULL. Returns null when the source/table list/probe cannot be resolved (caller keeps
     * the generic hint); an empty list means every selected table is FULL.
     */
    private List<String> tablesWithoutFullReplicaIdentity(Project project, SyncConfig config) {
        if (pgProbe == null || databaseConfigRepository == null
                || project.getSourceDbId() == null) {
            return null;
        }
        DatabaseConfig source = databaseConfigRepository.findById(project.getSourceDbId())
                .orElse(null);
        if (source == null
                || source.resolvedFamily() != DatabaseType.DialectFamily.POSTGRES) {
            return null;
        }
        try (Connection conn = dataSourceManager.getConnection(source)) {
            List<String[]> tables = CdcOperationsService.ownerTables(config, source, conn);
            if (tables.isEmpty()) {
                return null;
            }
            return pgProbe.tablesWithoutFullReplicaIdentity(conn, tables);
        } catch (SQLException | RuntimeException e) {
            log.debug("Before-image replica identity check skipped for project {}: {}",
                    project.getId(), e.getMessage());
            return null;
        }
    }

    /** Fan-out MQ targets need the same source-capability hint when they opted in. */
    private void checkFanoutBeforeImage(SyncContext ctx, Project project,
                                        List<PrecheckReport.Check> checks) {
        List<Long> ids = ctx.getConfig().getFanoutKafkaTargetIds();
        if (ids == null || ids.isEmpty() || kafkaTargets == null) {
            return;
        }
        for (Long id : ids) {
            if (id == null) {
                continue;
            }
            com.qqmu.jync.model.KafkaTarget target =
                    kafkaTargets.findById(id).orElse(null);
            if (target != null && target.isIncludeBefore()) {
                beforeImagePrecheck(project, target, checks);
                return;
            }
        }
    }

    /**
     * Pending structural work and name-mapping collisions.
     *
     * <p>{@link ChangeDetector#detect} is read-only against the snapshot store, so this is
     * the same list the next cycle would apply, in the same order.
     */
    private void checkStructure(SyncContext ctx, Connection sourceConn, DatabaseMeta sourceMeta,
                                List<PrecheckReport.Check> checks) {
        SyncConfig config = ctx.getConfig();
        List<String> conflicts = config.tableMappingConflicts(
                sourceMeta.getTables().stream().map(TableMeta::getName).toList());
        for (String conflict : conflicts) {
            checks.add(error("structure.mapping-conflict", PROJECT, ctx.projectName(),
                    "precheck.structure.mappingConflict", conflict));
        }
        for (String conflict : config.targetColumnConflicts(sourceMeta.getTables())) {
            checks.add(error("structure.column-conflict", PROJECT, ctx.projectName(),
                    "precheck.structure.columnConflict", conflict));
        }

        List<ChangeEvent> events;
        try {
            events = changeDetector.detect(ctx.projectId(), sourceMeta, config,
                    () -> ctx.getSourceReader().schemaListingIsComplete(sourceConn,
                            ctx.getSourceSchema()));
        } catch (RuntimeException e) {
            checks.add(error("structure.detect", PROJECT, ctx.projectName(),
                    "precheck.structure.detectFailed", messageOf(e)));
            return;
        }
        if (events.isEmpty()) {
            if (conflicts.isEmpty()) {
                checks.add(ok("structure.pending", PROJECT, ctx.projectName(),
                        "precheck.structure.none", null));
            }
            return;
        }
        for (ChangeEvent event : events) {
            checks.add(new PrecheckReport.Check("structure.pending",
                    PrecheckReport.Severity.WARN,
                    event.getObjectType() == null ? PROJECT : event.getObjectType().name(),
                    event.getObjectName(),
                    structureMessageKey(event),
                    event.getDescription()));
        }
    }

    /**
     * Whether every selected source table has a usable target counterpart.
     *
     * <p>Missing tables and columns are WARN with structure sync on (the next cycle creates
     * or adds them) and ERROR with it off (nothing will). A shape mismatch that structure
     * sync cannot repair — a wrong type, an Oracle identity column that rejects explicit
     * values — is always an ERROR.
     */
    private void checkTarget(SyncContext ctx, Connection targetConn, DatabaseMeta sourceMeta,
                             List<PrecheckReport.Check> checks) {
        SyncConfig config = ctx.getConfig();
        DatabaseType targetType = ctx.effectiveTargetType();
        Set<String> targetTableNames = null;
        if (ctx.targetQuotedIdentifiersCaseSensitive() && ctx.getTargetReader() != null) {
            try {
                List<String> names = ctx.getTargetReader()
                        .listTableNames(targetConn, ctx.getTargetSchema());
                if (names != null) {
                    targetTableNames = new HashSet<>(names);
                }
            } catch (SQLException | RuntimeException e) {
                log.debug("Could not list target tables for case-variant precheck: {}",
                        e.toString());
            }
        }
        for (TableMeta table : sourceMeta.getTables()) {
            if (!config.includesTable(table.getName())) {
                continue;
            }
            String targetTable = config.targetTableName(table.getName());
            String caseVariant = null;
            String expectedPhysical = targetTable;
            if (targetTableNames != null && ctx.getTargetDialect() != null) {
                String physical = ctx.getTargetDialect().resolveTargetIdentifier(targetTable);
                if (physical != null) {
                    expectedPhysical = physical;
                }
                if (physical != null && !targetTableNames.contains(physical)) {
                    for (String existing : targetTableNames) {
                        if (existing != null && existing.equalsIgnoreCase(physical)) {
                            caseVariant = existing;
                            break;
                        }
                    }
                }
            }
            if (caseVariant != null) {
                checks.add(error("target.table.caseConflict", "TABLE", table.getName(),
                        "precheck.target.caseConflict",
                        "existing " + caseVariant + ", expected " + expectedPhysical));
                continue;
            }
            try {
                if (!TargetTableVerifier.tableExists(targetConn, ctx.getTargetSchema(),
                        targetTable, targetType, ctx.targetPreservesIdentifierCase())) {
                    checks.add(new PrecheckReport.Check("target.table.missing",
                            config.isSyncStructure()
                                    ? PrecheckReport.Severity.WARN
                                    : PrecheckReport.Severity.ERROR,
                            "TABLE", table.getName(),
                            config.isSyncStructure()
                                    ? "precheck.target.tableWillBeCreated"
                                    : "precheck.target.tableMissing",
                            targetTable));
                    continue;
                }
                checks.add(ok("target.table", "TABLE", table.getName(),
                        "precheck.target.tableExists", targetTable));

                List<ColumnMeta> missing = TargetTableVerifier.missingColumns(targetConn,
                        ctx.getTargetSchema(), targetTable, table, targetType,
                        ctx.targetPreservesIdentifierCase());
                if (!missing.isEmpty()) {
                    checks.add(new PrecheckReport.Check("target.table.columns",
                            config.isSyncStructure()
                                    ? PrecheckReport.Severity.WARN
                                    : PrecheckReport.Severity.ERROR,
                            "TABLE", table.getName(),
                            config.isSyncStructure()
                                    ? "precheck.target.columnsWillBeAdded"
                                    : "precheck.target.columnsMissing",
                            names(missing)));
                    continue;
                }

                String incompatible = TargetTableVerifier.verify(targetConn,
                        ctx.getTargetSchema(), targetTable, table, targetType,
                        ctx.targetPreservesIdentifierCase());
                if (incompatible != null) {
                    checks.add(error("target.table.incompatible", "TABLE", table.getName(),
                            "precheck.target.incompatible", incompatible));
                    continue;
                }

                List<String> comparable = table.getColumns().stream()
                        .map(ColumnMeta::getName)
                        .filter(name -> !isPrimaryKey(table, name))
                        .toList();
                List<String> uncomparable = TargetTableVerifier.uncomparableColumns(targetConn,
                        ctx.getTargetSchema(), targetTable, targetType, comparable,
                        ctx.targetPreservesIdentifierCase());
                if (!uncomparable.isEmpty()) {
                    checks.add(new PrecheckReport.Check("target.columns.uncomparable",
                            PrecheckReport.Severity.INFO, "TABLE", table.getName(),
                            uncomparableMessageKey(config.getCaptureStrategyOrDefault()),
                            String.join(", ", uncomparable)));
                }
            } catch (SQLException | RuntimeException e) {
                checks.add(error("target.inspect", "TABLE", table.getName(),
                        "precheck.target.inspectFailed", messageOf(e)));
            }
        }
    }

    /**
     * The same fact needs different wording per capture mode: CDC delivers every LOB change,
     * a full compare re-reads and writes the table each cycle, while polling can only see
     * changes through its cursor column. "Not compared" must never read as "not synced".
     */
    static String uncomparableMessageKey(CaptureStrategy strategy) {
        CaptureStrategy effective = strategy == null ? CaptureStrategy.POLLING : strategy;
        if (effective.isLogCdc()) {
            return "precheck.target.uncomparableColumns.cdc";
        }
        return effective == CaptureStrategy.FULL_COMPARE
                ? "precheck.target.uncomparableColumns.fullCompare"
                : "precheck.target.uncomparableColumns.polling";
    }

    /**
     * What the polling path will do per table: which cursor it picks, whether that cursor is
     * indexed, and whether the table has a primary key. CDC projects are judged separately
     * (their layout checks live with the CDC probe), so this section stays quiet for them.
     */
    private void checkPolling(SyncContext ctx, Connection sourceConn, DatabaseMeta sourceMeta,
                              List<PrecheckReport.Check> checks) {
        SyncConfig config = ctx.getConfig();
        if (!config.isSyncData() || config.getCaptureStrategyOrDefault().isLogCdc()) {
            return;
        }
        for (TableMeta table : sourceMeta.getTables()) {
            if (!config.includesTable(table.getName())) {
                continue;
            }
            CursorStrategy strategy;
            try {
                strategy = cursorResolver.resolve(table, config);
            } catch (RuntimeException e) {
                checks.add(error("polling.cursor", "TABLE", table.getName(),
                        "precheck.polling.cursorFailed", messageOf(e)));
                continue;
            }
            if (strategy.getKind() == CursorStrategy.Kind.NONE) {
                checks.add(new PrecheckReport.Check("polling.no-cursor",
                        PrecheckReport.Severity.WARN, "TABLE", table.getName(),
                        "precheck.polling.noCursor", strategy.getRationale()));
            } else if (strategy.getColumn() != null && !strategy.isPseudoColumn()) {
                Boolean indexed = CursorIndexProbe.columnLeadsIndex(sourceConn,
                        ctx.resolveSourceFamily(), ctx.getSourceSchema(), table.getName(),
                        strategy.getColumn());
                if (Boolean.FALSE.equals(indexed)) {
                    checks.add(new PrecheckReport.Check("polling.unindexed-cursor",
                            PrecheckReport.Severity.WARN, "TABLE", table.getName(),
                            "precheck.polling.unindexedCursor", strategy.getColumn()));
                }
            }
            if (!table.hasPrimaryKey()) {
                checks.add(new PrecheckReport.Check("polling.no-primary-key",
                        PrecheckReport.Severity.WARN, "TABLE", table.getName(),
                        "precheck.polling.noPrimaryKey", null));
            }
        }
    }

    /**
     * CDC readiness, using the same probe the detail page runs — read-only: it opens a
     * connection and issues capability queries, never starts a consumer or touches a
     * position.
     *
     * <p>For binlog projects the persisted per-table layouts are compared with the current
     * catalog. A mismatch is exactly what {@code CdcSchemaDrift} refuses at restart, so the
     * precheck reports it as an ERROR before the user runs the project.
     */
    private void checkCdc(SyncContext ctx, DatabaseMeta sourceMeta,
                          List<PrecheckReport.Check> checks) {
        CaptureStrategy strategy = ctx.getConfig().getCaptureStrategyOrDefault();
        if (!strategy.isLogCdc()) {
            return;
        }

        CdcProbeResult probe;
        try {
            probe = cdcOperations.probeProject(ctx.projectId());
        } catch (IllegalArgumentException e) {
            if ("cdc.probe.unsupported".equals(e.getMessage())) {
                checks.add(new PrecheckReport.Check("cdc.probe.unsupported",
                        PrecheckReport.Severity.SKIP, "CDC", ctx.projectName(),
                        "precheck.cdc.unsupported", null));
            } else {
                checks.add(error("cdc.probe.failed", "CDC", ctx.projectName(),
                        "precheck.cdc.probeFailed", messageOf(e)));
            }
            return;
        } catch (RuntimeException e) {
            checks.add(error("cdc.probe.failed", "CDC", ctx.projectName(),
                    "precheck.cdc.probeFailed", messageOf(e)));
            return;
        }
        if (probe == null) {
            checks.add(error("cdc.probe.failed", "CDC", ctx.projectName(),
                    "precheck.cdc.probeFailed", null));
            return;
        }

        List<CdcProbeResult.Check> failures = probe.failures();
        for (CdcProbeResult.Check failure : failures) {
            checks.add(new PrecheckReport.Check("cdc.probe." + failure.getName(),
                    PrecheckReport.Severity.ERROR, "CDC", ctx.projectName(),
                    "cdc.check." + failure.getName(), failure.getDetail()));
        }
        List<CdcProbeResult.Check> warnings = probe.warnings();
        boolean dmPartialSupported = com.qqmu.jync.service.cdc.DmRlogAppendLogic
                .supportsPartialUpdate(ctx.getProject(), ctx.getConfig());
        boolean hasVisibleWarning = false;
        for (CdcProbeResult.Check warning : warnings) {
            boolean dmRlog = com.qqmu.jync.service.cdc.CdcProbeResult.DM_LOGIC_REDO
                    .equals(warning.getName());
            if (dmRlog && dmPartialSupported) {
                // RLOG_APPEND_LOGIC=1 is a supported partial-update mode for a direct
                // JDBC target: not a precheck warning. Only an incompatible target (fan-out /
                // MQ / Redis) is told to set 2.
                continue;
            }
            PrecheckReport.Severity severity = dmRlog
                    ? PrecheckReport.Severity.ERROR : PrecheckReport.Severity.WARN;
            hasVisibleWarning = true;
            checks.add(new PrecheckReport.Check("cdc.probe." + warning.getName(),
                    severity, "CDC", ctx.projectName(),
                    "cdc.check." + warning.getName(), warning.getDetail()));
        }
        if (failures.isEmpty() && !hasVisibleWarning) {
            checks.add(ok("cdc.probe", "CDC", ctx.projectName(),
                    "precheck.cdc.probeOk", null));
        }

        if (strategy == CaptureStrategy.BINLOG_CDC) {
            checkBinlogLayout(ctx, sourceMeta, checks);
        }
        checkKeylessCdcTables(ctx, sourceMeta, checks);
    }

    /**
     * Keyless tables are not a CDC capability gap the stream can recover from: they can only
     * be seeded during a baseline, and a non-empty target makes even that seed unsafe. Say it
     * before the operator starts a large baseline, not only after the per-table skip appears
     * in the change log.
     */
    private void checkKeylessCdcTables(SyncContext ctx, DatabaseMeta sourceMeta,
                                       List<PrecheckReport.Check> checks) {
        List<String> keyless = new ArrayList<>();
        for (TableMeta table : sourceMeta.getTables()) {
            if (ctx.getConfig().includesTable(table.getName()) && !table.hasPrimaryKey()) {
                keyless.add(table.getName());
            }
        }
        if (keyless.isEmpty()) {
            return;
        }
        String detail = String.join(", ", keyless);
        checks.add(new PrecheckReport.Check("precheck.cdc.keylessTables",
                PrecheckReport.Severity.WARN, "CDC", ctx.projectName(),
                "precheck.cdc.keylessTables", detail));
    }

    private void checkBinlogLayout(SyncContext ctx, DatabaseMeta sourceMeta,
                                   List<PrecheckReport.Check> checks) {
        Optional<CdcPosition> position = cdcPositions.find(ctx.projectId());
        if (!position.isPresent()
                || !Boolean.TRUE.equals(position.get().isBaselineDone())) {
            // The next start re-reads every table before streaming, so stored layouts (if
            // any) describe an older snapshot and must not be compared.
            checks.add(new PrecheckReport.Check("cdc.baseline.pending",
                    PrecheckReport.Severity.WARN, "CDC", ctx.projectName(),
                    "precheck.cdc.baselinePending", null));
            return;
        }

        Map<String, String> persisted =
                new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        persisted.putAll(cdcPositions.layoutSignatures(ctx.projectId()));
        if (persisted.isEmpty()) {
            checks.add(new PrecheckReport.Check("cdc.layout.missing",
                    PrecheckReport.Severity.WARN, "CDC", ctx.projectName(),
                    "precheck.cdc.layoutMissing", null));
            return;
        }

        for (TableMeta table : sourceMeta.getTables()) {
            if (!ctx.getConfig().includesTable(table.getName())) {
                continue;
            }
            String current = CdcTableBinding.layoutSignature(table);
            if (current == null) {
                continue;
            }
            String key = ctx.getSourceSchema() + "." + table.getName();
            String recorded = persisted.get(key);
            if (recorded == null) {
                checks.add(new PrecheckReport.Check("cdc.layout.missing",
                        PrecheckReport.Severity.WARN, "TABLE", table.getName(),
                        "precheck.cdc.layoutMissing", key));
            } else if (!recorded.equalsIgnoreCase(current)) {
                checks.add(new PrecheckReport.Check("cdc.layout.drift",
                        PrecheckReport.Severity.ERROR, "TABLE", table.getName(),
                        "precheck.cdc.layoutDrift", CdcSchemaDrift.MARKER + ": table "
                                + key + "; re-baseline the project to rebuild it from the"
                                + " current source schema"));
            }
        }
    }

    private static String structureMessageKey(ChangeEvent event) {
        if (event.getChangeType() == null) {
            return "precheck.structure.pending";
        }
        switch (event.getChangeType()) {
            case CREATE:
                return "precheck.structure.create";
            case ALTER:
                return "precheck.structure.alter";
            case DROP:
                return "precheck.structure.drop";
            default:
                return "precheck.structure.pending";
        }
    }

    private static boolean isPrimaryKey(TableMeta table, String column) {
        return table.getPrimaryKeys() != null && table.getPrimaryKeys().stream()
                .anyMatch(pk -> pk.equalsIgnoreCase(column));
    }

    private static String names(List<ColumnMeta> columns) {
        return columns.stream().map(ColumnMeta::getName).collect(Collectors.joining(", "));
    }

    private static PrecheckReport.Check ok(String code, String objectType, String objectName,
                                           String messageKey, String detail) {
        return new PrecheckReport.Check(code, PrecheckReport.Severity.OK, objectType,
                objectName, messageKey, detail);
    }

    private static PrecheckReport.Check error(String code, String objectType, String objectName,
                                              String messageKey, String detail) {
        return new PrecheckReport.Check(code, PrecheckReport.Severity.ERROR, objectType,
                objectName, messageKey, detail);
    }

    private static String messageOf(Throwable e) {
        return e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
    }

    private static void closeQuietly(Connection conn) {
        if (conn == null) {
            return;
        }
        try {
            conn.close();
        } catch (SQLException e) {
            log.debug("Could not close precheck connection: {}", e.getMessage());
        }
    }

    private PrecheckReport report(Project project, List<PrecheckReport.Check> checks,
                                  long startedNanos) {
        long elapsedMs = (System.nanoTime() - startedNanos) / 1_000_000L;
        return new PrecheckReport(project.getId(), project.getName(), Instant.now(), elapsedMs,
                List.copyOf(checks));
    }
}
