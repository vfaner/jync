package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.ChangeEvent;
import com.qqmu.jync.dto.PrecheckReport;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.DatabaseMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.RedisTarget;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.service.cdc.CdcOperationsService;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.cdc.CdcProbeResult;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.cdc.PgLogicalReplicationCdcProbe;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.metadata.MetadataSnapshotService;
import com.qqmu.jync.service.monitor.ChangeDetector;
import com.qqmu.jync.service.monitor.CursorStrategyResolver;
import com.qqmu.jync.service.projection.redis.RedisPrecheckService;
import com.qqmu.jync.service.projection.redis.RedisTargetService;
import com.qqmu.jync.service.task.SyncContextFactory;

/**
 * The precheck is a read-only rehearsal: it reports what a cycle would meet, and never
 * changes either side while doing so.
 */
class SyncPrecheckServiceTest {

    private static final long PROJECT_ID = 1L;
    private static final String SCHEMA = "PUBLIC";

    private ProjectRepository projectRepository;
    private SyncContextFactory contextFactory;
    private DataSourceManager dataSourceManager;
    private SyncEngine syncEngine;
    private ChangeDetector changeDetector;
    private SyncProperties properties;
    private CursorStrategyResolver cursorResolver;
    private CdcOperationsService cdcOperations;
    private CdcPositionStore cdcPositions;
    private RedisTargetService redisTargets;
    private RedisPrecheckService redisPrecheck;

    private Project project;
    private DatabaseConfig sourceConfig;
    private DatabaseConfig targetConfig;
    private Connection sourceConn;
    private Connection targetConn;
    private String targetUrl;
    private SyncContext ctx;

    @BeforeEach
    void setUp() throws Exception {
        projectRepository = mock(ProjectRepository.class);
        contextFactory = mock(SyncContextFactory.class);
        dataSourceManager = mock(DataSourceManager.class);
        syncEngine = mock(SyncEngine.class);
        changeDetector = mock(ChangeDetector.class);
        properties = new SyncProperties();
        cursorResolver = new CursorStrategyResolver(properties);
        cdcOperations = mock(CdcOperationsService.class);
        cdcPositions = mock(CdcPositionStore.class);
        redisTargets = mock(RedisTargetService.class);
        redisPrecheck = mock(RedisPrecheckService.class);

        project = new Project();
        project.setId(PROJECT_ID);
        project.setName("precheck-project");

        sourceConfig = new DatabaseConfig();
        sourceConfig.setName("source");
        sourceConfig.setType(DatabaseType.H2);
        targetConfig = new DatabaseConfig();
        targetConfig.setName("target");
        targetConfig.setType(DatabaseType.H2);

        String suffix = java.util.UUID.randomUUID().toString().replace("-", "");
        sourceConn = DriverManager.getConnection(
                "jdbc:h2:mem:precheck_src_" + suffix + ";DB_CLOSE_DELAY=-1", "sa", "");
        targetUrl = "jdbc:h2:mem:precheck_tgt_" + suffix + ";DB_CLOSE_DELAY=-1";
        targetConn = DriverManager.getConnection(targetUrl, "sa", "");
        when(projectRepository.findById(PROJECT_ID)).thenReturn(Optional.of(project));
        when(dataSourceManager.getConnection(sourceConfig)).thenReturn(sourceConn);
        when(dataSourceManager.getConnection(targetConfig)).thenReturn(targetConn);
    }

    @AfterEach
    void tearDown() throws Exception {
        sourceConn.close();
        targetConn.close();
    }

    private SyncPrecheckService service() {
        return service(changeDetector);
    }

    private SyncPrecheckService service(ChangeDetector detector) {
        return new SyncPrecheckService(projectRepository, contextFactory, dataSourceManager,
                syncEngine, detector, cursorResolver, cdcOperations, cdcPositions, properties,
                redisTargets, redisPrecheck);
    }

    private SyncContext context(SyncConfig config) {
        ctx = SyncContext.builder()
                .project(project)
                .config(config)
                .sourceConfig(sourceConfig)
                .targetConfig(targetConfig)
                .sourceType(DatabaseType.H2)
                .targetType(DatabaseType.H2)
                .sourceSchema(SCHEMA)
                .targetSchema(SCHEMA)
                .sourceReader(mock(com.qqmu.jync.service.metadata.MetadataReader.class))
                .targetReader(mock(com.qqmu.jync.service.metadata.MetadataReader.class))
                .sourceDialect(mock(com.qqmu.jync.service.converter.SqlDialect.class))
                .targetDialect(mock(com.qqmu.jync.service.converter.SqlDialect.class))
                .batchSize(500)
                .build();
        when(contextFactory.build(any(), any(), any())).thenReturn(ctx);
        return ctx;
    }

    private static SyncConfig config(boolean syncStructure) {
        SyncConfig config = new SyncConfig();
        config.setSyncStructure(syncStructure);
        config.setSyncData(true);
        config.setSyncViews(false);
        config.setSyncProcedures(false);
        config.setSyncIndexes(false);
        return config;
    }

    private static ColumnMeta column(String name, int jdbcType, String typeName) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        column.setJdbcType(jdbcType);
        column.setTypeName(typeName);
        column.setSize(64);
        return column;
    }

    private static TableMeta orders(ColumnMeta... columns) {
        TableMeta table = new TableMeta();
        table.setName("ORDERS");
        table.setColumns(List.of(columns));
        table.setPrimaryKeys(List.of("ID"));
        table.setApproximateRowCount(10L);
        return table;
    }

    private static DatabaseMeta sourceWith(TableMeta table) {
        DatabaseMeta meta = new DatabaseMeta();
        meta.setTables(List.of(table));
        return meta;
    }

    private void execute(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private void stubNoStructureEvents(DatabaseMeta meta, SyncConfig config) {
        when(changeDetector.detect(eq(PROJECT_ID), eq(meta), eq(config), any()))
                .thenReturn(List.of());
    }

    private static PrecheckReport.Check check(PrecheckReport report, String code) {
        return report.checks().stream()
                .filter(c -> code.equals(c.code()))
                .findFirst()
                .orElse(null);
    }

    @Test
    void kafkaTargetBeforePrecheckReportsSourceCapability() {
        Project mqProject = new Project();
        mqProject.setId(77L);
        mqProject.setName("mq-before");
        mqProject.setTargetKind(SyncTargetKind.KAFKA);
        mqProject.setTargetKafkaId(7L);
        when(projectRepository.findById(77L)).thenReturn(Optional.of(mqProject));
        com.qqmu.jync.model.KafkaTarget target = new com.qqmu.jync.model.KafkaTarget();
        target.setId(7L);
        target.setName("events");
        target.setBootstrapServers("kafka:9092");
        target.setTopicTemplate("jync-changes");
        target.setIncludeBefore(true);
        com.qqmu.jync.repository.KafkaTargetRepository kafkaRepo =
                mock(com.qqmu.jync.repository.KafkaTargetRepository.class);
        when(kafkaRepo.findById(7L)).thenReturn(Optional.of(target));
        com.qqmu.jync.service.kafka.KafkaTargetService kafkaService =
                mock(com.qqmu.jync.service.kafka.KafkaTargetService.class);
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.BINLOG_CDC);
        when(contextFactory.parseConfig(mqProject)).thenReturn(config);
        when(cdcOperations.probeProject(77L)).thenReturn(CdcProbeResult.of(List.of(
                CdcProbeResult.Check.of(CdcProbeResult.BINLOG_ROW_IMAGE, true, "FULL"))));
        SyncPrecheckService svc = service();
        org.springframework.test.util.ReflectionTestUtils.setField(svc, "kafkaTargets", kafkaRepo);
        org.springframework.test.util.ReflectionTestUtils.setField(svc, "kafkaTargetService",
                kafkaService);

        PrecheckReport report = svc.precheck(77L);

        PrecheckReport.Check before = check(report, "precheck.before.source");
        assertThat(before).isNotNull();
        assertThat(before.severity()).isEqualTo(PrecheckReport.Severity.OK);
        assertThat(before.messageKey()).isEqualTo("precheck.before.sourceOk");

        when(cdcOperations.probeProject(77L)).thenReturn(CdcProbeResult.of(List.of(
                CdcProbeResult.Check.of(CdcProbeResult.BINLOG_ROW_IMAGE, false,
                        "binlog_row_image is MINIMAL"))));
        PrecheckReport failed = svc.precheck(77L);
        PrecheckReport.Check warning = check(failed, "precheck.before.source");
        assertThat(warning.severity()).isEqualTo(PrecheckReport.Severity.WARN);
        assertThat(warning.messageKey()).isEqualTo("precheck.before.sourceUnavailable");
        assertThat(warning.detail()).contains("MINIMAL");
    }

    @Test
    void pgBeforePrecheckNamesNonFullTablesAndReportsOkWhenAllFull() throws Exception {
        Project mqProject = new Project();
        mqProject.setId(79L);
        mqProject.setName("pg-before");
        mqProject.setTargetKind(SyncTargetKind.KAFKA);
        mqProject.setTargetKafkaId(9L);
        mqProject.setSourceDbId(5L);
        when(projectRepository.findById(79L)).thenReturn(Optional.of(mqProject));
        com.qqmu.jync.model.KafkaTarget target = new com.qqmu.jync.model.KafkaTarget();
        target.setId(9L);
        target.setName("events");
        target.setBootstrapServers("kafka:9092");
        target.setTopicTemplate("jync-changes");
        target.setIncludeBefore(true);
        com.qqmu.jync.repository.KafkaTargetRepository kafkaRepo =
                mock(com.qqmu.jync.repository.KafkaTargetRepository.class);
        when(kafkaRepo.findById(9L)).thenReturn(Optional.of(target));
        com.qqmu.jync.service.kafka.KafkaTargetService kafkaService =
                mock(com.qqmu.jync.service.kafka.KafkaTargetService.class);
        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.PG_LOGICAL_CDC);
        config.getTables().add("orders");
        config.setObjectSelectionExplicit(true);
        when(contextFactory.parseConfig(mqProject)).thenReturn(config);
        when(contextFactory.effectiveCaptureStrategy(mqProject, config))
                .thenReturn(CaptureStrategy.PG_LOGICAL_CDC);
        when(cdcOperations.probeProject(79L)).thenReturn(CdcProbeResult.of(List.of(
                CdcProbeResult.Check.of(CdcProbeResult.PG_REPLICA_IDENTITY, true, "ok"))));
        DatabaseConfig source = new DatabaseConfig();
        source.setId(5L);
        source.setType(DatabaseType.POSTGRESQL);
        source.setSchemaName("public");
        DatabaseConfigRepository configRepo = mock(DatabaseConfigRepository.class);
        when(configRepo.findById(5L)).thenReturn(Optional.of(source));
        when(dataSourceManager.getConnection(source)).thenReturn(sourceConn);
        PgLogicalReplicationCdcProbe pgProbe = mock(PgLogicalReplicationCdcProbe.class);
        when(pgProbe.tablesWithoutFullReplicaIdentity(any(), anyList()))
                .thenReturn(List.of("public.orders"));
        SyncPrecheckService svc = service();
        org.springframework.test.util.ReflectionTestUtils.setField(svc, "kafkaTargets", kafkaRepo);
        org.springframework.test.util.ReflectionTestUtils.setField(svc, "kafkaTargetService",
                kafkaService);
        org.springframework.test.util.ReflectionTestUtils.setField(svc, "pgProbe", pgProbe);
        org.springframework.test.util.ReflectionTestUtils.setField(svc,
                "databaseConfigRepository", configRepo);

        PrecheckReport warned = svc.precheck(79L);
        PrecheckReport.Check warn = check(warned, "precheck.before.source");
        assertThat(warn.severity()).isEqualTo(PrecheckReport.Severity.WARN);
        assertThat(warn.messageKey()).isEqualTo("precheck.before.pgIdentityHint");
        assertThat(warn.detail()).isEqualTo("public.orders");

        when(pgProbe.tablesWithoutFullReplicaIdentity(any(), anyList())).thenReturn(List.of());
        PrecheckReport ok = svc.precheck(79L);
        PrecheckReport.Check passed = check(ok, "precheck.before.source");
        assertThat(passed.severity()).isEqualTo(PrecheckReport.Severity.OK);
        assertThat(passed.messageKey()).isEqualTo("precheck.before.sourceOk");
    }

    @Test
    void kafkaTargetWithoutBeforeSkipsCapabilityProbeAndCheck() {
        Project mqProject = new Project();
        mqProject.setId(78L);
        mqProject.setName("mq-no-before");
        mqProject.setTargetKind(SyncTargetKind.KAFKA);
        mqProject.setTargetKafkaId(8L);
        when(projectRepository.findById(78L)).thenReturn(Optional.of(mqProject));
        com.qqmu.jync.model.KafkaTarget target = new com.qqmu.jync.model.KafkaTarget();
        target.setId(8L);
        target.setName("events");
        target.setBootstrapServers("kafka:9092");
        target.setTopicTemplate("jync-changes");
        target.setIncludeBefore(false);
        com.qqmu.jync.repository.KafkaTargetRepository kafkaRepo =
                mock(com.qqmu.jync.repository.KafkaTargetRepository.class);
        when(kafkaRepo.findById(8L)).thenReturn(Optional.of(target));
        com.qqmu.jync.service.kafka.KafkaTargetService kafkaService =
                mock(com.qqmu.jync.service.kafka.KafkaTargetService.class);
        SyncPrecheckService svc = service();
        org.springframework.test.util.ReflectionTestUtils.setField(svc, "kafkaTargets", kafkaRepo);
        org.springframework.test.util.ReflectionTestUtils.setField(svc, "kafkaTargetService",
                kafkaService);

        PrecheckReport report = svc.precheck(78L);

        assertThat(check(report, "precheck.before.source")).isNull();
        verify(cdcOperations, never()).probeProject(78L);
        verify(contextFactory, never()).parseConfig(mqProject);
    }

    @Test
    void reportsColumnsThatCollideAfterTargetCaseConversion() throws Exception {
        SyncConfig config = cdcConfig(CaptureStrategy.POLLING);
        config.setTargetIdentifierCase(com.qqmu.jync.model.TargetIdentifierCase.UPPER);
        TableMeta table = new TableMeta();
        table.setName("ORDERS");
        table.setColumns(List.of(column("id", Types.INTEGER, "INTEGER"),
                column("ID", Types.INTEGER, "INTEGER")));
        table.setPrimaryKeys(List.of("id"));
        table.setApproximateRowCount(10L);
        PrecheckReport report = cdcProject(config, table, CdcProbeResult.of(List.of()));

        PrecheckReport.Check conflict = check(report, "structure.column-conflict");
        assertThat(conflict).isNotNull();
        assertThat(conflict.severity()).isEqualTo(PrecheckReport.Severity.ERROR);
        assertThat(conflict.detail()).contains("id").contains("ID");
        assertThat(report.passed()).isFalse();
        // Non-MQ targets never run the optional before-image capability check.
        assertThat(check(report, "precheck.before.source")).isNull();
    }

    @Test
    void reportsMissingTargetTableAsErrorWhenStructureSyncOff() throws Exception {
        SyncConfig config = config(false);
        context(config);
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"));
        DatabaseMeta meta = sourceWith(table);
        when(syncEngine.readSourceMetadata(sourceConn, ctx, false)).thenReturn(meta);
        stubNoStructureEvents(meta, config);

        PrecheckReport report = service().precheck(PROJECT_ID);

        assertThat(check(report, "target.table.missing")).isNotNull();
        assertThat(check(report, "target.table.missing").severity())
                .isEqualTo(PrecheckReport.Severity.ERROR);
        assertThat(report.passed()).isFalse();
    }

    @Test
    void lobColumnsAreAnInfoNotABlockingWarning() throws Exception {
        SyncConfig config = config(false);
        context(config);
        execute(targetConn, "CREATE TABLE ORDERS (ID INT PRIMARY KEY, SUMMARY CLOB)");
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("SUMMARY", Types.CLOB, "CLOB"));
        DatabaseMeta meta = sourceWith(table);
        when(syncEngine.readSourceMetadata(sourceConn, ctx, false)).thenReturn(meta);
        stubNoStructureEvents(meta, config);

        PrecheckReport report = service().precheck(PROJECT_ID);

        PrecheckReport.Check columns = check(report, "target.columns.uncomparable");
        assertThat(columns).isNotNull();
        assertThat(columns.severity()).isEqualTo(PrecheckReport.Severity.INFO);
        assertThat(columns.detail()).contains("SUMMARY");
        // Polling is the only mode that needs the updated-at advice.
        assertThat(columns.messageKey())
                .isEqualTo("precheck.target.uncomparableColumns.polling");
        // It is context, not a reason to call the whole rehearsal failed.
        assertThat(report.passed()).isTrue();
    }

    @Test
    void theLobNoteFollowsTheCaptureMode() {
        assertThat(SyncPrecheckService.uncomparableMessageKey(CaptureStrategy.BINLOG_CDC))
                .isEqualTo("precheck.target.uncomparableColumns.cdc");
        assertThat(SyncPrecheckService.uncomparableMessageKey(CaptureStrategy.PG_LOGICAL_CDC))
                .isEqualTo("precheck.target.uncomparableColumns.cdc");
        assertThat(SyncPrecheckService.uncomparableMessageKey(CaptureStrategy.FULL_COMPARE))
                .isEqualTo("precheck.target.uncomparableColumns.fullCompare");
        assertThat(SyncPrecheckService.uncomparableMessageKey(CaptureStrategy.POLLING))
                .isEqualTo("precheck.target.uncomparableColumns.polling");
        assertThat(SyncPrecheckService.uncomparableMessageKey(null))
                .isEqualTo("precheck.target.uncomparableColumns.polling");
    }

    @Test
    void warnsWhenStructureSyncWillCreateIt() throws Exception {
        SyncConfig config = config(true);
        context(config);
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"));
        DatabaseMeta meta = sourceWith(table);
        when(syncEngine.readSourceMetadata(sourceConn, ctx, false)).thenReturn(meta);
        stubNoStructureEvents(meta, config);

        PrecheckReport report = service().precheck(PROJECT_ID);

        assertThat(check(report, "target.table.missing")).isNotNull();
        assertThat(check(report, "target.table.missing").severity())
                .isEqualTo(PrecheckReport.Severity.WARN);
    }

    @Test
    void reportsAnExistingTargetTableThatDiffersOnlyByCase() throws Exception {
        SyncConfig config = config(true);
        config.setTargetIdentifierCase(com.qqmu.jync.model.TargetIdentifierCase.LOWER);
        context(config);
        when(ctx.getTargetDialect().quotedIdentifiersCaseSensitive()).thenReturn(true);
        when(ctx.getTargetDialect().resolveTargetIdentifier("orders")).thenReturn("orders");
        when(ctx.getTargetReader().listTableNames(targetConn, SCHEMA))
                .thenReturn(List.of("ORDERS"));
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"));
        DatabaseMeta meta = sourceWith(table);
        when(syncEngine.readSourceMetadata(sourceConn, ctx, false)).thenReturn(meta);
        stubNoStructureEvents(meta, config);

        PrecheckReport report = service().precheck(PROJECT_ID);

        PrecheckReport.Check conflict = check(report, "target.table.caseConflict");
        assertThat(conflict).isNotNull();
        assertThat(conflict.severity()).isEqualTo(PrecheckReport.Severity.ERROR);
        assertThat(conflict.detail()).contains("ORDERS").contains("orders");
        assertThat(report.passed()).isFalse();
    }

    @Test
    void reportsMissingTargetColumns() throws Exception {
        execute(targetConn, "CREATE TABLE ORDERS (ID INT PRIMARY KEY)");
        SyncConfig config = config(false);
        context(config);
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("NAME", Types.VARCHAR, "VARCHAR"));
        DatabaseMeta meta = sourceWith(table);
        when(syncEngine.readSourceMetadata(sourceConn, ctx, false)).thenReturn(meta);
        stubNoStructureEvents(meta, config);

        PrecheckReport report = service().precheck(PROJECT_ID);

        PrecheckReport.Check missing = check(report, "target.table.columns");
        assertThat(missing).isNotNull();
        assertThat(missing.severity()).isEqualTo(PrecheckReport.Severity.ERROR);
        assertThat(missing.detail()).contains("NAME");
    }

    @Test
    void reportsIncompatibleTargetType() throws Exception {
        execute(targetConn, "CREATE TABLE ORDERS (ID VARCHAR(10) PRIMARY KEY,"
                + " UPDATED_AT TIMESTAMP)");
        SyncConfig config = config(false);
        context(config);
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"));
        DatabaseMeta meta = sourceWith(table);
        when(syncEngine.readSourceMetadata(sourceConn, ctx, false)).thenReturn(meta);
        stubNoStructureEvents(meta, config);

        PrecheckReport report = service().precheck(PROJECT_ID);

        PrecheckReport.Check incompatible = check(report, "target.table.incompatible");
        assertThat(incompatible).isNotNull();
        assertThat(incompatible.severity()).isEqualTo(PrecheckReport.Severity.ERROR);
        assertThat(incompatible.detail()).contains("ID");
    }

    @Test
    void reportsPendingStructureEventsWithoutApplyingThem() throws Exception {
        SyncConfig config = config(true);
        context(config);
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"));
        DatabaseMeta meta = sourceWith(table);
        when(syncEngine.readSourceMetadata(sourceConn, ctx, false)).thenReturn(meta);
        ChangeEvent create = ChangeEvent.of(ObjectType.TABLE, ChangeType.CREATE, "ORDERS",
                "New table", table);
        ChangeEvent alter = ChangeEvent.of(ObjectType.COLUMN, ChangeType.ALTER, "ORDERS",
                "New column", null);
        when(changeDetector.detect(eq(PROJECT_ID), eq(meta), eq(config), any()))
                .thenReturn(List.of(create, alter));

        PrecheckReport report = service().precheck(PROJECT_ID);

        List<PrecheckReport.Check> pending = report.checks().stream()
                .filter(c -> "structure.pending".equals(c.code())).toList();
        assertThat(pending).hasSize(2);
        assertThat(pending).allMatch(c -> c.severity() == PrecheckReport.Severity.WARN);
        // The report describes the work; it must not create the table.
        assertThat(tableCount("ORDERS")).isZero();
    }

    @Test
    void respectsTargetTableNameMapping() throws Exception {
        execute(targetConn, "CREATE TABLE ORDERS_V2 (ID INT PRIMARY KEY,"
                + " UPDATED_AT TIMESTAMP)");
        SyncConfig config = config(false);
        config.setTableNameMapping(Map.of("ORDERS", "ORDERS_V2"));
        context(config);
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"));
        DatabaseMeta meta = sourceWith(table);
        when(syncEngine.readSourceMetadata(sourceConn, ctx, false)).thenReturn(meta);
        stubNoStructureEvents(meta, config);

        PrecheckReport report = service().precheck(PROJECT_ID);

        assertThat(check(report, "target.table.missing")).isNull();
        PrecheckReport.Check exists = check(report, "target.table");
        assertThat(exists).isNotNull();
        assertThat(exists.objectName()).isEqualTo("ORDERS");
        assertThat(report.passed()).isTrue();
    }

    @Test
    void unreachableSourceReturnsReportWithErrorNotException() throws Exception {
        SyncConfig config = config(false);
        context(config);
        when(dataSourceManager.getConnection(sourceConfig))
                .thenThrow(new SQLException("connection refused"));

        assertThatCode(() -> {
            PrecheckReport report = service().precheck(PROJECT_ID);
            assertThat(check(report, "connection.source")).isNotNull();
            assertThat(check(report, "connection.source").severity())
                    .isEqualTo(PrecheckReport.Severity.ERROR);
            assertThat(check(report, "connection.source").objectType()).isEqualTo("SOURCE");
            assertThat(check(report, "connection.source").objectName()).isEqualTo("source");
            assertThat(report.passed()).isFalse();
        }).doesNotThrowAnyException();
    }

    @Test
    void mqSourceProjectsUseTheMqSourcePrecheckInsteadOfJdbcContext() {
        Project mq = new Project();
        mq.setId(91L);
        mq.setName("mq-source");
        mq.setSourceKind(com.qqmu.jync.model.SyncSourceKind.KAFKA);
        mq.setSourceKafkaId(3L);
        when(projectRepository.findById(91L)).thenReturn(Optional.of(mq));
        SyncConfig config = new SyncConfig();
        config.setKafkaSourceTopic("orders");
        when(contextFactory.parseConfig(mq)).thenReturn(config);
        com.qqmu.jync.service.kafka.KafkaSourcePrecheckService mqPrecheck =
                mock(com.qqmu.jync.service.kafka.KafkaSourcePrecheckService.class);
        when(mqPrecheck.check(mq, config)).thenReturn(
                new com.qqmu.jync.service.kafka.KafkaSourcePrecheckService.Result(List.of(
                        new com.qqmu.jync.service.kafka.KafkaSourcePrecheckService.Check(
                                com.qqmu.jync.service.kafka.KafkaSourcePrecheckService.Level.OK,
                                "precheck.kafkaSource.broker", "kafka-1"))));
        SyncPrecheckService svc = service();
        org.springframework.test.util.ReflectionTestUtils.setField(
                svc, "mqSourcePrecheck", mqPrecheck);

        PrecheckReport report = svc.precheck(91L);

        assertThat(report.passed()).isTrue();
        PrecheckReport.Check broker = check(report, "precheck.kafkaSource.broker");
        assertThat(broker).isNotNull();
        assertThat(broker.messageKey()).isEqualTo("precheck.kafkaSource.broker");
        assertThat(broker.detail()).isEqualTo("kafka-1");
        assertThat(check(report, "connection.config")).isNull();
    }

    @Test
    void connectionAndMetadataChecksIdentifySourceAndTarget() throws Exception {
        SyncConfig config = config(false);
        context(config);
        when(syncEngine.readSourceMetadata(sourceConn, ctx, false))
                .thenThrow(new SQLException("metadata unavailable"));

        PrecheckReport report = service().precheck(PROJECT_ID);

        assertThat(check(report, "connection.source").objectType()).isEqualTo("SOURCE");
        assertThat(check(report, "connection.source").objectName()).isEqualTo("source");
        assertThat(check(report, "connection.target").objectType()).isEqualTo("TARGET");
        assertThat(check(report, "connection.target").objectName()).isEqualTo("target");
        assertThat(check(report, "source.metadata").objectType()).isEqualTo("SOURCE");
    }

    @Test
    void doesNotWriteAnything() throws Exception {
        execute(targetConn, "CREATE TABLE ORDERS (ID INT PRIMARY KEY,"
                + " UPDATED_AT TIMESTAMP)");
        SyncConfig config = config(true);
        context(config);
        MetadataSnapshotService snapshots = mock(MetadataSnapshotService.class);
        when(snapshots.loadAll(PROJECT_ID, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of());
        ChangeDetector realDetector = new ChangeDetector(snapshots);
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"));
        DatabaseMeta meta = sourceWith(table);
        when(syncEngine.readSourceMetadata(sourceConn, ctx, false)).thenReturn(meta);

        service(realDetector).precheck(PROJECT_ID);

        verify(snapshots, never()).save(any(), any(), any(), any());
        verify(projectRepository, never()).save(any());
        // The pending CREATE was reported, not applied.
        assertThat(tableCount("ORDERS")).isOne();
    }

    @Test
    void passedIsFalseOnlyForErrors() throws Exception {
        execute(targetConn, "CREATE TABLE ORDERS (ID INT PRIMARY KEY,"
                + " UPDATED_AT TIMESTAMP)");
        SyncConfig config = config(false);
        context(config);
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"));
        DatabaseMeta meta = sourceWith(table);
        when(syncEngine.readSourceMetadata(sourceConn, ctx, false)).thenReturn(meta);
        stubNoStructureEvents(meta, config);

        PrecheckReport passed = service().precheck(PROJECT_ID);
        assertThat(passed.count(PrecheckReport.Severity.ERROR)).isZero();
        assertThat(passed.passed()).isTrue();

        SyncConfig failing = config(false);
        context(failing);
        TableMeta withExtraColumn = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"),
                column("EXTRA", Types.VARCHAR, "VARCHAR"));
        DatabaseMeta failingMeta = sourceWith(withExtraColumn);
        when(syncEngine.readSourceMetadata(sourceConn, ctx, false)).thenReturn(failingMeta);
        stubNoStructureEvents(failingMeta, failing);

        PrecheckReport failed = service().precheck(PROJECT_ID);
        assertThat(failed.count(PrecheckReport.Severity.ERROR)).isPositive();
        assertThat(failed.passed()).isFalse();
    }

    // —— CDC checks (Task 3) ——

    private static SyncConfig cdcConfig(CaptureStrategy strategy) {
        SyncConfig config = config(false);
        config.setCaptureStrategy(strategy);
        return config;
    }

    private static CdcPosition cdcPosition(boolean baselineDone, String signatures) {
        CdcPosition position = new CdcPosition();
        position.setProjectId(PROJECT_ID);
        position.setBaselineDone(baselineDone);
        position.setSchemaSignatures(signatures);
        return position;
    }

    /** Mirrors {@code CdcPositionStore}'s on-disk encoding. */
    private static String encodedLayouts(Map<String, String> signatures) {
        StringBuilder encoded = new StringBuilder();
        signatures.forEach((key, signature) ->
                encoded.append(key.length()).append(':').append(key).append(signature));
        return encoded.toString();
    }

    private void givenPosition(CdcPosition position) {
        when(cdcPositions.find(PROJECT_ID)).thenReturn(Optional.of(position));
        when(cdcPositions.layoutSignatures(PROJECT_ID))
                .thenReturn(decodeLayouts(position.getSchemaSignatures()));
    }

    /** Mirrors the store's decoder; the service reads layouts through it. */
    private static Map<String, String> decodeLayouts(String encoded) {
        Map<String, String> signatures = new java.util.LinkedHashMap<>();
        if (encoded == null || encoded.isEmpty()) {
            return signatures;
        }
        int i = 0;
        while (i < encoded.length()) {
            int colon = encoded.indexOf(':', i);
            if (colon < 0) {
                break;
            }
            int keyLength = Integer.parseInt(encoded.substring(i, colon));
            int keyStart = colon + 1;
            signatures.put(encoded.substring(keyStart, keyStart + keyLength),
                    encoded.substring(keyStart + keyLength, keyStart + keyLength + 64));
            i = keyStart + keyLength + 64;
        }
        return signatures;
    }

    private PrecheckReport cdcProject(SyncConfig config, TableMeta table,
                                      CdcProbeResult probe) throws Exception {
        context(config);
        DatabaseMeta meta = sourceWith(table);
        when(syncEngine.readSourceMetadata(sourceConn, ctx, false)).thenReturn(meta);
        stubNoStructureEvents(meta, config);
        when(cdcOperations.probeProject(PROJECT_ID)).thenReturn(probe);
        return service().precheck(PROJECT_ID);
    }

    @Test
    void reportsCdcProbeFailuresAsErrors() throws Exception {
        SyncConfig config = cdcConfig(CaptureStrategy.BINLOG_CDC);
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"));
        givenPosition(cdcPosition(true, encodedLayouts(Map.of("PUBLIC.ORDERS",
                CdcTableBinding.layoutSignature(table)))));

        PrecheckReport report = cdcProject(config, table, CdcProbeResult.of(
                List.of(CdcProbeResult.Check.of("BINLOG_FORMAT", false,
                        "ROW is required, server reports STATEMENT"))));

        PrecheckReport.Check probe = check(report, "cdc.probe.BINLOG_FORMAT");
        assertThat(probe).isNotNull();
        assertThat(probe.severity()).isEqualTo(PrecheckReport.Severity.ERROR);
        assertThat(probe.objectType()).isEqualTo("CDC");
        assertThat(probe.objectName()).isEqualTo(project.getName());
        assertThat(probe.messageKey()).isEqualTo("cdc.check.BINLOG_FORMAT");
        assertThat(probe.detail()).contains("ROW is required");
    }

    @Test
    void dmPartialUpdateProbeWarningIsHiddenForJdbcAndErrorForFanout() throws Exception {
        SyncConfig direct = cdcConfig(CaptureStrategy.LOGMINER_CDC);
        execute(targetConn, "CREATE TABLE ORDERS (ID INT PRIMARY KEY, UPDATED_AT TIMESTAMP)");
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"));
        givenPosition(cdcPosition(true, encodedLayouts(Map.of("PUBLIC.ORDERS",
                CdcTableBinding.layoutSignature(table)))));
        CdcProbeResult warning = CdcProbeResult.of(List.of(
                CdcProbeResult.Check.warn("DM_LOGIC_REDO", "partial update mode")));

        PrecheckReport report = cdcProject(direct, table, warning);

        assertThat(check(report, "cdc.probe.DM_LOGIC_REDO")).isNull();
        assertThat(check(report, "cdc.probe")).isNotNull();
        assertThat(check(report, "cdc.probe").severity())
                .isEqualTo(PrecheckReport.Severity.OK);
        assertThat(report.passed()).isTrue();

        SyncConfig fanout = cdcConfig(CaptureStrategy.LOGMINER_CDC);
        fanout.setFanoutTargetDbIds(List.of(9L));
        givenPosition(cdcPosition(true, encodedLayouts(Map.of("PUBLIC.ORDERS",
                CdcTableBinding.layoutSignature(table)))));
        PrecheckReport fanoutReport = cdcProject(fanout, table, warning);
        assertThat(check(fanoutReport, "cdc.probe.DM_LOGIC_REDO").severity())
                .isEqualTo(PrecheckReport.Severity.ERROR);
        assertThat(fanoutReport.passed()).isFalse();
    }

    @Test
    void reportsCdcLayoutDriftForBinlog() throws Exception {
        SyncConfig config = cdcConfig(CaptureStrategy.BINLOG_CDC);
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"));
        String stale = "0".repeat(64);
        givenPosition(cdcPosition(true, encodedLayouts(Map.of("PUBLIC.ORDERS", stale))));

        PrecheckReport report = cdcProject(config, table, CdcProbeResult.of(List.of()));

        PrecheckReport.Check drift = check(report, "cdc.layout.drift");
        assertThat(drift).isNotNull();
        assertThat(drift.severity()).isEqualTo(PrecheckReport.Severity.ERROR);
        assertThat(drift.detail()).contains(com.qqmu.jync.service.cdc.CdcSchemaDrift.MARKER)
                .contains("re-baseline");
    }

    @Test
    void acceptsMatchingCdcLayout() throws Exception {
        SyncConfig config = cdcConfig(CaptureStrategy.BINLOG_CDC);
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"));
        givenPosition(cdcPosition(true, encodedLayouts(Map.of("public.orders",
                CdcTableBinding.layoutSignature(table)))));

        PrecheckReport report = cdcProject(config, table, CdcProbeResult.of(List.of()));

        assertThat(check(report, "cdc.layout.drift")).isNull();
        assertThat(check(report, "cdc.probe")).isNotNull();
        assertThat(check(report, "cdc.probe").severity())
                .isEqualTo(PrecheckReport.Severity.OK);
    }

    @Test
    void warnsWhenCdcPositionHasNoLayoutSignatures() throws Exception {
        SyncConfig config = cdcConfig(CaptureStrategy.BINLOG_CDC);
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"));
        givenPosition(cdcPosition(true, null));

        PrecheckReport report = cdcProject(config, table, CdcProbeResult.of(List.of()));

        PrecheckReport.Check missing = check(report, "cdc.layout.missing");
        assertThat(missing).isNotNull();
        assertThat(missing.severity()).isEqualTo(PrecheckReport.Severity.WARN);
    }

    @Test
    void warnsWhenBaselineIsNotDone() throws Exception {
        SyncConfig config = cdcConfig(CaptureStrategy.BINLOG_CDC);
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"));
        givenPosition(cdcPosition(false, encodedLayouts(Map.of("PUBLIC.ORDERS", "0".repeat(64)))));

        PrecheckReport report = cdcProject(config, table, CdcProbeResult.of(List.of()));

        PrecheckReport.Check pending = check(report, "cdc.baseline.pending");
        assertThat(pending).isNotNull();
        assertThat(pending.severity()).isEqualTo(PrecheckReport.Severity.WARN);
        // Without a baseline the stored layouts describe nothing reliable yet.
        assertThat(check(report, "cdc.layout.drift")).isNull();
    }

    @Test
    void warnsWhenTheProjectHasNoCdcPositionYet() throws Exception {
        SyncConfig config = cdcConfig(CaptureStrategy.BINLOG_CDC);
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"));
        when(cdcPositions.find(PROJECT_ID)).thenReturn(Optional.empty());

        PrecheckReport report = cdcProject(config, table, CdcProbeResult.of(List.of()));

        assertThat(check(report, "cdc.baseline.pending")).isNotNull();
    }

    @Test
    void aRedisProjectUsesTheRedisPrecheckAndNeverBuildsAJdbcContext() {
        project.setTargetKind(SyncTargetKind.REDIS);
        project.setTargetRedisId(9L);
        RedisTarget target = new RedisTarget();
        target.setId(9L);
        target.setName("cache-1");
        when(redisTargets.find(9L)).thenReturn(Optional.of(target));
        SyncConfig config = config(false);
        when(contextFactory.parseConfig(project)).thenReturn(config);
        PrecheckReport.Check ping = new PrecheckReport.Check("redis.ping",
                PrecheckReport.Severity.OK, "REDIS", "cache-1", "precheck.redis.pingFailed", null);
        when(redisPrecheck.precheck(project, target, config)).thenReturn(List.of(ping));

        PrecheckReport report = service().precheck(PROJECT_ID);

        assertThat(report.checks()).containsExactly(ping);
        verify(contextFactory, never()).build(any(), any(), any());
        verify(contextFactory, never()).build(any(), any(), any(), any());
        verify(redisPrecheck).precheck(project, target, config);
    }

    @Test
    void aRedisProjectWithoutATargetReportsAnErrorInsteadOfThrowing() {
        project.setTargetKind(SyncTargetKind.REDIS);
        project.setTargetRedisId(null);

        PrecheckReport report = service().precheck(PROJECT_ID);

        assertThat(report.checks()).hasSize(1);
        assertThat(report.checks().get(0).code()).isEqualTo("redis.target");
        assertThat(report.checks().get(0).severity()).isEqualTo(PrecheckReport.Severity.ERROR);
        assertThat(report.passed()).isFalse();
        verifyNoInteractions(redisPrecheck);
    }

    @Test
    void doesNotRunCdcProbeForPollingProject() throws Exception {
        SyncConfig config = config(false);
        TableMeta table = orders(column("ID", Types.INTEGER, "INTEGER"),
                column("UPDATED_AT", Types.TIMESTAMP, "TIMESTAMP"));

        PrecheckReport report = cdcProject(config, table, CdcProbeResult.of(List.of()));

        verify(cdcOperations, never()).probeProject(any());
        verify(cdcPositions, never()).find(any());
        assertThat(check(report, "cdc.probe")).isNull();
    }

    private long tableCount(String table) throws SQLException {
        // The service closes the connections it borrowed, so ask the same in-memory database
        // through a fresh one. DB_CLOSE_DELAY=-1 keeps it alive between the two.
        try (Connection fresh = DriverManager.getConnection(targetUrl, "sa", "");
             Statement st = fresh.createStatement();
             java.sql.ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES"
                     + " WHERE TABLE_SCHEMA = 'PUBLIC' AND TABLE_NAME = '" + table + "'")) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
