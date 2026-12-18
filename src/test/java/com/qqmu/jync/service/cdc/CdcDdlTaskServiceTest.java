package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.sync.DataSyncService;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.fanout.FanoutRuntime;
import com.qqmu.jync.service.fanout.FanoutRuntimeRegistry;
import com.qqmu.jync.service.fanout.FanoutTargetContextFactory;
import org.springframework.test.util.ReflectionTestUtils;

/**
 * The administrator's "execute on target" and "replay the missing rows" actions: the first
 * must run exactly the edited statement on the project's own target connection and stay
 * idempotent, the second must bring the rows the gap swallowed back without truncating
 * the target.
 */
@ExtendWith(MockitoExtension.class)
class CdcDdlTaskServiceTest {

    @Mock private ChangeLogRepository changeLogRepository;
    @Mock private ProjectRepository projectRepository;
    @Mock private DatabaseConfigRepository databaseConfigRepository;
    @Mock private DataSourceManager dataSourceManager;
    @Mock private CdcPositionStore positionStore;
    @Mock private CdcConsumerManager cdcConsumerManager;
    @Mock private SyncContextFactory contextFactory;
    @Mock private DataSyncService dataSyncService;
    @Mock private SyncContext ctx;
    @Mock private MetadataReader metadataReader;
    @Mock private TableMeta tableMeta;

    private CdcDdlTaskService service;

    @BeforeEach
    void setUp() {
        service = new CdcDdlTaskService(changeLogRepository, projectRepository,
                databaseConfigRepository, dataSourceManager, positionStore, cdcConsumerManager,
                contextFactory, dataSyncService);
    }

    private static ChangeLog pendingLog() {
        ChangeLog log = ChangeLog.of(3L, ObjectType.PROJECT, "source_db", ChangeType.ERROR,
                SyncStateWriter.SKIPPED_DDL_PREFIX + "ALTER TABLE t ADD COLUMN c INT");
        log.setResolutionStatus(ChangeLog.RESOLUTION_PENDING);
        log.setDdlExecuted(false);
        log.setTargetDdlSql("ALTER TABLE t ADD COLUMN c INT");
        return log;
    }

    private static Project project() {
        Project project = new Project();
        project.setId(3L);
        project.setTargetDbId(11L);
        return project;
    }

    private static DatabaseConfig target() {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(11L);
        config.setName("target-db");
        return config;
    }

    private static Connection connectionExecuting(boolean outcome) throws SQLException {
        Connection connection = mock(Connection.class);
        Statement statement = mock(Statement.class);
        when(connection.createStatement()).thenReturn(statement);
        if (outcome) {
            when(statement.execute(anyString())).thenReturn(false);
        } else {
            when(statement.execute(anyString()))
                    .thenThrow(new SQLException("boom", "42000", 1064));
        }
        return connection;
    }

    private static Connection dropMissingColumn() throws SQLException {
        Connection connection = mock(Connection.class);
        Statement statement = mock(Statement.class);
        when(connection.createStatement()).thenReturn(statement);
        when(statement.execute(anyString())).thenThrow(new SQLException(
                "Can't DROP 'c'; check that column/key exists", "HY000", 1091));
        return connection;
    }

    @Test
    void droppingAnAbsentTableIsIdempotentAndSucceeds() throws Exception {
        // A source-side DROP whose table never reached the target used to fail with
        // "Unknown table" and stay red forever. The executed form is DROP ... IF EXISTS.
        ChangeLog log = ChangeLog.of(3L, ObjectType.PROJECT, "source_db", ChangeType.ERROR,
                SyncStateWriter.SKIPPED_DDL_PREFIX + "DROP TABLE tz_probe_tmp");
        log.setResolutionStatus(ChangeLog.RESOLUTION_PENDING);
        log.setDdlExecuted(false);
        log.setTargetDdlSql("DROP TABLE tz_probe_tmp");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        DatabaseConfig target = target();
        target.setType(DatabaseType.H2);
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target));
        try (Connection connection = DriverManager.getConnection(
                "jdbc:h2:mem:ddl_drop_absent;DB_CLOSE_DELAY=-1", "sa", "")) {
            when(dataSourceManager.getConnection(any())).thenReturn(connection);

            service.executeDdl(9L, "DROP TABLE tz_probe_tmp", AccessGuard.system());
        }

        assertThat(log.getDdlExecuted()).isTrue();
        assertThat(log.getErrorDetail()).isNull();
        assertThat(log.getTargetDdlSql()).isEqualTo("DROP TABLE IF EXISTS tz_probe_tmp");
    }

    @Test
    void theDdlAlsoLandsOnEveryFanoutTarget() throws Exception {
        ChangeLog log = pendingLog();
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        DatabaseConfig primary = target();
        primary.setType(DatabaseType.H2);
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(primary));
        DatabaseConfig extra = new DatabaseConfig();
        extra.setId(13L);
        extra.setName("extra-db");
        extra.setType(DatabaseType.H2);
        when(databaseConfigRepository.findById(13L)).thenReturn(Optional.of(extra));
        SyncConfig cfg = new SyncConfig();
        cfg.setFanoutTargetDbIds(new java.util.ArrayList<>(List.of(13L)));
        when(contextFactory.parseConfig(any(Project.class))).thenReturn(cfg);
        try (Connection primaryConn = DriverManager.getConnection(
                        "jdbc:h2:mem:ddl_fan_primary;DB_CLOSE_DELAY=-1", "sa", "");
             Connection extraConn = DriverManager.getConnection(
                        "jdbc:h2:mem:ddl_fan_extra;DB_CLOSE_DELAY=-1", "sa", "")) {
            try (Statement st = primaryConn.createStatement()) {
                st.execute("CREATE TABLE \"t\" (id INT)");
            }
            try (Statement st = extraConn.createStatement()) {
                st.execute("CREATE TABLE \"t\" (id INT)");
            }
            when(dataSourceManager.getConnection(primary)).thenReturn(primaryConn);
            when(dataSourceManager.getConnection(extra)).thenReturn(extraConn);
            SyncContext extraCtx = mock(SyncContext.class);
            when(extraCtx.getTargetConfig()).thenReturn(extra);
            FanoutTargetContextFactory factory = mock(FanoutTargetContextFactory.class);
            when(factory.build(any(Project.class), eq(13L), any(), any())).thenReturn(extraCtx);
            ReflectionTestUtils.setField(service, "fanoutTargetContexts", factory);

            service.executeDdl(9L, "ALTER TABLE t ADD COLUMN c INT", AccessGuard.system());

        }
        try (Connection check = DriverManager.getConnection(
                "jdbc:h2:mem:ddl_fan_extra;DB_CLOSE_DELAY=-1", "sa", "");
             Statement st = check.createStatement()) {
            st.executeQuery("SELECT \"c\" FROM \"t\"").close();
        }
        assertThat(log.getErrorDetail()).isNull();
        verify(changeLogRepository).save(log);
    }

    @Test
    void droppingAColumnAnExtraTargetNeverHadIsSuccessThere() throws Exception {
        ChangeLog log = ChangeLog.of(3L, ObjectType.PROJECT, "source_db", ChangeType.ERROR,
                SyncStateWriter.SKIPPED_DDL_PREFIX + "ALTER TABLE t DROP COLUMN c");
        log.setResolutionStatus(ChangeLog.RESOLUTION_PENDING);
        log.setDdlExecuted(false);
        log.setTargetDdlSql("ALTER TABLE t DROP COLUMN c");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        DatabaseConfig primary = target();
        primary.setType(DatabaseType.H2);
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(primary));
        DatabaseConfig extra = new DatabaseConfig();
        extra.setId(13L);
        extra.setName("extra-db");
        extra.setType(DatabaseType.H2);
        when(databaseConfigRepository.findById(13L)).thenReturn(Optional.of(extra));
        SyncConfig cfg = new SyncConfig();
        cfg.setFanoutTargetDbIds(new java.util.ArrayList<>(List.of(13L)));
        when(contextFactory.parseConfig(any(Project.class))).thenReturn(cfg);
        Connection primaryConn = connectionExecuting(true);
        Connection extraConn = mock(Connection.class);
        Statement extraStatement = mock(Statement.class);
        when(extraConn.createStatement()).thenReturn(extraStatement);
        when(extraStatement.execute(anyString())).thenThrow(new SQLException(
                "Can't DROP 'c'; check that column/key exists", "HY000", 1091));
        when(dataSourceManager.getConnection(primary)).thenReturn(primaryConn);
        when(dataSourceManager.getConnection(extra)).thenReturn(extraConn);
        SyncContext extraCtx = mock(SyncContext.class);
        when(extraCtx.getTargetConfig()).thenReturn(extra);
        FanoutTargetContextFactory factory = mock(FanoutTargetContextFactory.class);
        when(factory.build(any(Project.class), eq(13L), any(), any())).thenReturn(extraCtx);
        ReflectionTestUtils.setField(service, "fanoutTargetContexts", factory);

        service.executeDdl(9L, "ALTER TABLE t DROP COLUMN c", AccessGuard.system());

        assertThat(log.getErrorDetail()).isNull();
        assertThat(log.getDdlExecuted()).isTrue();
    }

    @Test
    void aSuccessfulDdlDropsTheFanoutBindingCache() throws Exception {
        ChangeLog log = pendingLog();
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        DatabaseConfig primary = target();
        primary.setType(DatabaseType.H2);
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(primary));
        when(contextFactory.parseConfig(any(Project.class))).thenReturn(new SyncConfig());
        Connection primaryConn = connectionExecuting(true);
        when(dataSourceManager.getConnection(primary)).thenReturn(primaryConn);
        FanoutRuntime runtime = mock(FanoutRuntime.class);
        FanoutRuntimeRegistry registry = mock(FanoutRuntimeRegistry.class);
        when(registry.get(3L)).thenReturn(runtime);
        ReflectionTestUtils.setField(service, "fanoutRuntimes", registry);

        service.executeDdl(9L, "ALTER TABLE t ADD COLUMN c INT", AccessGuard.system());

        verify(runtime).invalidateBindings();
    }

    @Test
    void aFanoutTargetThatRejectsTheDdlMarksTheTaskFailedAndNamesIt() throws Exception {
        ChangeLog log = pendingLog();
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        DatabaseConfig primary = target();
        primary.setType(DatabaseType.H2);
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(primary));
        DatabaseConfig extra = new DatabaseConfig();
        extra.setId(13L);
        extra.setName("extra-db");
        extra.setType(DatabaseType.H2);
        when(databaseConfigRepository.findById(13L)).thenReturn(Optional.of(extra));
        SyncConfig cfg = new SyncConfig();
        cfg.setFanoutTargetDbIds(new java.util.ArrayList<>(List.of(13L)));
        when(contextFactory.parseConfig(any(Project.class))).thenReturn(cfg);
        Connection primaryConn = connectionExecuting(true);
        Connection extraConn = connectionExecuting(false);
        when(dataSourceManager.getConnection(primary)).thenReturn(primaryConn);
        when(dataSourceManager.getConnection(extra)).thenReturn(extraConn);
        SyncContext extraCtx = mock(SyncContext.class);
        when(extraCtx.getTargetConfig()).thenReturn(extra);
        FanoutTargetContextFactory factory = mock(FanoutTargetContextFactory.class);
        when(factory.build(any(Project.class), eq(13L), any(), any())).thenReturn(extraCtx);
        ReflectionTestUtils.setField(service, "fanoutTargetContexts", factory);

        assertThatThrownBy(() -> service.executeDdl(9L, "ALTER TABLE t ADD COLUMN c INT",
                AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("extra-db");
        assertThat(log.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_FAILED);
        assertThat(log.getErrorDetail()).contains("extra-db");
        // Retryable: the primary side is idempotent, so the next click only fixes the rest.
        assertThat(log.getDdlExecuted()).isNotEqualTo(Boolean.TRUE);
    }

    @Test
    void executingTheEditedDdlMarksItDoneButKeepsTheTaskPendingForReplay() throws Exception {
        ChangeLog log = pendingLog();
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target()));
        Connection connection = connectionExecuting(true);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);

        service.executeDdl(9L, "ALTER TABLE t ADD COLUMN c INT", AccessGuard.system());

        assertThat(log.getDdlExecuted()).isTrue();
        // The replay is a later step: PROCESSED now would let retention prune the task.
        assertThat(log.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_PENDING);
        assertThat(log.getTargetDdlSql()).isEqualTo("ALTER TABLE t ADD COLUMN c INT");
        assertThat(log.getErrorDetail()).isNull();
        assertThat(log.getHandledBy()).isNotBlank();
        assertThat(log.getHandledAt()).isNotNull();
        verify(changeLogRepository).save(log);
    }

    @Test
    void aFailedDdlIsRecordedAsFailedAndCanBeRetried() throws Exception {
        ChangeLog log = pendingLog();
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target()));
        Connection connection = connectionExecuting(false);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);

        assertThatThrownBy(() -> service.executeDdl(9L, "ALTER TABLE t ADD COLUMN c INT", AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith("error.ddl.execute:");

        assertThat(log.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_FAILED);
        assertThat(log.getErrorDetail()).contains("boom");
        assertThat(log.getDdlExecuted()).isNotEqualTo(Boolean.TRUE);
        verify(changeLogRepository).save(log);
    }

    @Test
    void anAlreadyExecutedTaskIsNotExecutedTwice() throws Exception {
        ChangeLog log = pendingLog();
        log.setDdlExecuted(true);
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));

        service.executeDdl(9L, "ALTER TABLE t ADD COLUMN c INT", AccessGuard.system());

        verify(dataSourceManager, never()).getConnection(any());
    }

    @Test
    void anOrdinaryAuditRowCannotBeUsedToRunSql() throws Exception {
        ChangeLog log = ChangeLog.of(3L, ObjectType.PROJECT, "db", ChangeType.INFO, "baseline rebuilt");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));

        assertThatThrownBy(() -> service.executeDdl(9L, "DROP TABLE important", AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.ddl.notPending");

        verify(dataSourceManager, never()).getConnection(any());
    }

    @Test
    void renamingATableOrColumnIsRejectedWithoutOpeningAnyConnection() throws Exception {
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(pendingLog()));

        assertThatThrownBy(() -> service.executeDdl(9L, "ALTER TABLE t ADD COLUMN other INT", AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.ddl.statementChanged");
        assertThatThrownBy(() -> service.executeDdl(9L, "ALTER TABLE other ADD COLUMN c INT", AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.ddl.statementChanged");

        verify(dataSourceManager, never()).getConnection(any());
    }

    @Test
    void aligningTheTargetClosesTheGapAndNamesTheTablesThatMissedData() throws Exception {
        ChangeLog log = pendingLog();
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target()));
        Connection connection = connectionExecuting(true);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);
        CdcPosition at = new CdcPosition();
        at.setBinlogFile("binlog.000042");
        at.setBinlogPos(901743416L);
        when(positionStore.find(3L)).thenReturn(Optional.of(at));
        CdcRuntimeStats stats = new CdcRuntimeStats();
        // The pruned rows belong to the table the statement changes; a task for another
        // table must not inherit them.
        stats.recordPrunedGap("t", List.of("suffix"));
        when(cdcConsumerManager.statsFor(3L)).thenReturn(stats);

        service.executeDdl(9L, "ALTER TABLE t ADD COLUMN c INT", AccessGuard.system());

        // The gap is now bounded and names what a replay has to bring over.
        assertThat(log.getGapEndFile()).isEqualTo("binlog.000042");
        assertThat(log.getGapEndPos()).isEqualTo(901743416L);
        assertThat(log.getAffectedTables()).isEqualTo("t(suffix)");
        // The task row now owns the gap. The live counters keep running for the rest of
        // the consumer's life; without clearing, every later DDL task inherits this
        // table's columns and asks for a replay that was already done.
        assertThat(stats.prunedGaps()).isEmpty();
    }

    @Test
    void replayingTheGapAlsoBringsTheRowsToEveryFanoutTarget() throws Exception {
        ChangeLog log = pendingLog();
        log.setDdlExecuted(true);
        log.setAffectedTables("orders(suffix)");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(contextFactory.build(any(), any(), any(), any())).thenReturn(ctx);
        when(ctx.getSourceConfig()).thenReturn(new DatabaseConfig());
        when(ctx.getTargetConfig()).thenReturn(new DatabaseConfig());
        when(ctx.getSourceSchema()).thenReturn(null);
        when(ctx.getSourceReader()).thenReturn(metadataReader);
        when(metadataReader.readTable(any(), any(), eq("orders"))).thenReturn(tableMeta);
        when(tableMeta.getColumns()).thenReturn(Collections.<ColumnMeta>singletonList(null));
        when(dataSourceManager.getConnection(any())).thenReturn(mock(Connection.class));
        when(dataSyncService.syncTable(any(), any(), any(), any(), any(), any()))
                .thenReturn(new DataSyncService.TableSyncResult());
        SyncConfig cfg = new SyncConfig();
        cfg.setFanoutTargetDbIds(new java.util.ArrayList<>(List.of(13L)));
        when(contextFactory.parseConfig(any(Project.class))).thenReturn(cfg);
        SyncContext extraCtx = mock(SyncContext.class);
        when(extraCtx.getSourceConfig()).thenReturn(new DatabaseConfig());
        when(extraCtx.getTargetConfig()).thenReturn(new DatabaseConfig());
        when(extraCtx.getSourceSchema()).thenReturn(null);
        when(extraCtx.getSourceReader()).thenReturn(metadataReader);
        FanoutTargetContextFactory factory = mock(FanoutTargetContextFactory.class);
        when(factory.build(any(Project.class), eq(13L), any(), any())).thenReturn(extraCtx);
        ReflectionTestUtils.setField(service, "fanoutTargetContexts", factory);

        service.replayDdl(9L, AccessGuard.system());

        // Primary + one extra target, same table, one gap replay each.
        verify(dataSyncService, org.mockito.Mockito.times(2))
                .syncTable(any(), any(), any(), any(), any(), any());
        assertThat(log.getReplayDone()).isTrue();
    }

    @Test
    void replayingTheGapReloadsTheAffectedTableAndClosesTheTask() throws Exception {
        ChangeLog log = pendingLog();
        log.setDdlExecuted(true);
        log.setAffectedTables("orders(suffix)");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(contextFactory.build(any(), any(), any(), any())).thenReturn(ctx);
        when(ctx.getSourceConfig()).thenReturn(new DatabaseConfig());
        when(ctx.getTargetConfig()).thenReturn(new DatabaseConfig());
        when(ctx.getSourceSchema()).thenReturn(null);
        when(ctx.getSourceReader()).thenReturn(metadataReader);
        when(metadataReader.readTable(any(), any(), eq("orders"))).thenReturn(tableMeta);
        when(tableMeta.getColumns()).thenReturn(Collections.<ColumnMeta>singletonList(null));
        when(dataSourceManager.getConnection(any())).thenReturn(mock(Connection.class));
        when(dataSyncService.syncTable(any(), any(), any(), any(), any(), any()))
                .thenReturn(new DataSyncService.TableSyncResult());

        service.replayDdl(9L, AccessGuard.system());

        // The affected source table is re-read and upserted; the task is now complete.
        verify(dataSyncService).syncTable(any(), any(), eq(tableMeta), any(), any(), eq(ctx));
        assertThat(log.getReplayDone()).isTrue();
        assertThat(log.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_PROCESSED);
        assertThat(log.getErrorDetail()).isNull();
    }

    /**
     * A source table that no longer exists raises {@code error.ddl.tableMissing:<table>}.
     * The catch-all used to prefix it with {@code error.ddl.replay:}, producing
     * {@code error.ddl.replay:error.ddl.tableMissing:T} — the toast translates only the
     * head before the first colon and printed the inner key verbatim.
     */
    @Test
    void aVanishedSourceTableKeepsItsOwnMessageKey() throws Exception {
        ChangeLog log = pendingLog();
        log.setDdlExecuted(true);
        log.setAffectedTables("orders(suffix)");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(contextFactory.build(any(), any(), any(), any())).thenReturn(ctx);
        when(ctx.getSourceConfig()).thenReturn(new DatabaseConfig());
        when(ctx.getTargetConfig()).thenReturn(new DatabaseConfig());
        when(ctx.getSourceSchema()).thenReturn(null);
        when(ctx.getSourceReader()).thenReturn(metadataReader);
        when(metadataReader.readTable(any(), any(), eq("orders"))).thenReturn(null);
        when(dataSourceManager.getConnection(any())).thenReturn(mock(Connection.class));

        assertThatThrownBy(() -> service.replayDdl(9L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.ddl.tableMissing:orders");

        assertThat(log.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_FAILED);
        assertThat(log.getErrorDetail()).contains("error.ddl.tableMissing:orders");
        verify(dataSyncService, never()).syncTable(any(), any(), any(), any(), any(), any());
    }

    @Test
    void replayingBeforeTheTargetWasAlignedIsRefused() {
        ChangeLog log = pendingLog();
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));

        assertThatThrownBy(() -> service.replayDdl(9L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.ddl.targetNotAligned");

        verify(dataSyncService, never()).syncTable(any(), any(), any(), any(), any(), any());
    }

    @Test
    void replayingWithoutAnyRecordedTableDoesNotPretendTheTaskIsClosed() {
        ChangeLog log = pendingLog();
        log.setDdlExecuted(true);
        log.setAffectedTables(null);
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));

        assertThatThrownBy(() -> service.replayDdl(9L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.ddl.nothingToReplay");

        // A false closure would convince the operator that the gap was filled.
        assertThat(log.getReplayDone()).isNotEqualTo(Boolean.TRUE);
        assertThat(log.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_FAILED);
        verify(dataSyncService, never()).syncTable(any(), any(), any(), any(), any(), any());
    }

    @Test
    void aPureDropLeavesNoGapSoTheTaskClosesRightAway() throws Exception {
        ChangeLog log = pendingLog();
        log.setDetails(SyncStateWriter.SKIPPED_DDL_PREFIX
                + "ALTER TABLE t DROP COLUMN c");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target()));
        Connection connection = connectionExecuting(true);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);

        service.executeDdl(9L, "ALTER TABLE t DROP COLUMN c", AccessGuard.system());

        // Nothing was left behind, so there is no row to bring over: the task is done.
        assertThat(log.getDdlExecuted()).isTrue();
        assertThat(log.getReplayDone()).isTrue();
        assertThat(log.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_PROCESSED);
    }

    @Test
    void clausesThatOnlyTouchObjectsOrAttributesOpenNoGap() {
        // None of these changes a column's values, so the projection left nothing behind and
        // a replay has nothing to bring over. Treating them as gaps parked the task in
        // PENDING forever: replay refuses a task with no recorded table.
        assertThat(CdcDdlTaskService.hasColumnGap("ALTER TABLE t ADD INDEX idx_name (c)"))
                .isFalse();
        assertThat(CdcDdlTaskService.hasColumnGap(
                "ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (c) REFERENCES other (id)"))
                .isFalse();
        assertThat(CdcDdlTaskService.hasColumnGap(
                "ALTER TABLE t ADD PARTITION (PARTITION p1 VALUES LESS THAN (10))"))
                .isFalse();
        assertThat(CdcDdlTaskService.hasColumnGap("ALTER TABLE t ADD UNIQUE KEY uk (c)"))
                .isFalse();
        assertThat(CdcDdlTaskService.hasColumnGap("ALTER TABLE t ALTER COLUMN c SET DEFAULT 0"))
                .isFalse();
        // ALTER TABLE ... RENAME TO renames the table, not a column: every value already on
        // the target moved with it, and a replay would search for a table that no longer
        // exists under that name. RENAME COLUMN does leave the gap window's rows behind.
        assertThat(CdcDdlTaskService.hasColumnGap("ALTER TABLE t RENAME TO t2")).isFalse();
        assertThat(CdcDdlTaskService.hasColumnGap("ALTER TABLE t RENAME AS t2")).isFalse();
        assertThat(CdcDdlTaskService.hasColumnGap("ALTER TABLE t RENAME COLUMN a TO b"))
                .isTrue();
        // A statement that also adds a column still leaves that column's values behind.
        assertThat(CdcDdlTaskService.hasColumnGap(
                "ALTER TABLE t ADD COLUMN d INT, ADD INDEX i (d)"))
                .isTrue();
    }

    @Test
    void constraintAndPartitionRenamesOpenNoGap() {
        // Oracle and DM spell a table-level object rename inside ALTER TABLE. The object
        // carries no row values, so the projection left nothing behind and replaying the
        // table would only re-read the very rows it already delivered.
        assertThat(CdcDdlTaskService.hasColumnGap(
                "ALTER TABLE t RENAME CONSTRAINT fk_old TO fk_new")).isFalse();
        assertThat(CdcDdlTaskService.hasColumnGap(
                "ALTER TABLE t RENAME PARTITION p_old TO p_new")).isFalse();
    }

    @Test
    void aTableLevelClauseNeedsNoReplaySoTheTaskClosesRightAway() throws Exception {
        ChangeLog log = pendingLog();
        log.setDetails(SyncStateWriter.SKIPPED_DDL_PREFIX + "ALTER TABLE t ADD INDEX idx_name (name)");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target()));
        Connection connection = connectionExecuting(true);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);

        service.executeDdl(9L, "ALTER TABLE t ADD INDEX idx_name (name)", AccessGuard.system());

        // No row carries a new column value, so there is no gap to replay.
        assertThat(log.getDdlExecuted()).isTrue();
        assertThat(log.getReplayDone()).isTrue();
        assertThat(log.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_PROCESSED);
    }

    @Test
    void aGenuineGapWithoutConsumerHistoryFallsBackToTheStatementTable() throws Exception {
        ChangeLog log = pendingLog();
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target()));
        Connection connection = connectionExecuting(true);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);

        service.executeDdl(9L, "ALTER TABLE t ADD COLUMN c INT", AccessGuard.system());

        // The consumer recorded nothing (restart) and the live column diff finds nothing
        // (the target is already aligned). The statement itself names the table a replay has
        // to re-read — without it the task could never close.
        assertThat(log.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_PENDING);
        assertThat(log.getAffectedTables()).isEqualTo("t");
    }

    @Test
    void aGapOnATableTheProjectDoesNotSyncClosesWithoutAReplay() throws Exception {
        ChangeLog log = pendingLog();
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target()));
        Connection connection = connectionExecuting(true);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);
        SyncConfig config = new SyncConfig();
        config.setObjectSelectionExplicit(true); // syncs no table at all
        when(contextFactory.parseConfig(any())).thenReturn(config);

        service.executeDdl(9L, "ALTER TABLE t ADD COLUMN c INT", AccessGuard.system());

        // Rows of a table the project never syncs were never replicated, so no gap exists.
        assertThat(log.getReplayDone()).isTrue();
        assertThat(log.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_PROCESSED);
    }

    @Test
    void aStatementThatAlsoAddsAColumnStillNeedsTheReplay() throws Exception {
        ChangeLog log = pendingLog();
        log.setDetails(SyncStateWriter.SKIPPED_DDL_PREFIX
                + "ALTER TABLE t ADD COLUMN d INT, DROP COLUMN c");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target()));
        Connection connection = connectionExecuting(true);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);

        service.executeDdl(9L, "ALTER TABLE t ADD COLUMN d INT, DROP COLUMN c", AccessGuard.system());

        assertThat(log.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_PENDING);
        assertThat(log.getReplayDone()).isNotEqualTo(Boolean.TRUE);
    }

    @Test
    void aDropOfAColumnTheTargetNeverHadCountsAsAligned() throws Exception {
        ChangeLog log = pendingLog();
        log.setDetails(SyncStateWriter.SKIPPED_DDL_PREFIX
                + "ALTER TABLE t DROP COLUMN c");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target()));
        // MySQL 1091: the column is not there, so the DROP has nothing to remove.
        Connection connection = dropMissingColumn();
        when(dataSourceManager.getConnection(any())).thenReturn(connection);

        service.executeDdl(9L, "ALTER TABLE t DROP COLUMN c", AccessGuard.system());

        // That is the state the statement asks for — not a failure.
        assertThat(log.getDdlExecuted()).isTrue();
        assertThat(log.getReplayDone()).isTrue();
        assertThat(log.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_PROCESSED);
        assertThat(log.getErrorDetail()).isNull();
    }

    @Test
    void aSingleAddColumnClauseIsRecognisedAsAGap() {
        // The table identifier must be stripped before the clauses are inspected: a
        // one-clause ADD is exactly the case that used to be mistaken for a harmless
        // DROP, closing the task without a replay.
        assertThat(CdcDdlTaskService.hasColumnGap(
                "ALTER TABLE file_info ADD COLUMN brand_new varchar(20) NULL")).isTrue();
        assertThat(CdcDdlTaskService.addedColumns(
                "ALTER TABLE file_info ADD COLUMN brand_new varchar(20) NULL"))
                .containsExactly("brand_new");
        assertThat(CdcDdlTaskService.hasColumnGap(
                "ALTER TABLE `free_fs_dev`.`file_info` DROP COLUMN `brand_new`,"
                        + " DROP COLUMN `brand_new3`")).isFalse();
        assertThat(CdcDdlTaskService.droppedColumns(
                "ALTER TABLE `free_fs_dev`.`file_info` DROP COLUMN `brand_new`,"
                        + " DROP COLUMN `brand_new3`"))
                .containsExactly("brand_new", "brand_new3");
    }

    @Test
    void theStatementNamesTheTableAReplayWouldHaveToReread() {
        assertThat(CdcDdlTaskService.alteredTable("ALTER TABLE t ADD COLUMN c INT"))
                .isEqualTo("t");
        assertThat(CdcDdlTaskService.alteredTable(
                "ALTER TABLE `src_db`.`file_info` ADD COLUMN c INT")).isEqualTo("file_info");
        assertThat(CdcDdlTaskService.alteredTable(
                "ALTER TABLE [db].[t] ADD COLUMN c INT")).isEqualTo("t");
        // The other heads name their table too: the mapping has to apply to a skipped DROP
        // just as it does to an ALTER, or the statement hits a table the sync never writes.
        assertThat(CdcDdlTaskService.alteredTable("DROP TABLE IF EXISTS t")).isEqualTo("t");
        assertThat(CdcDdlTaskService.alteredTable("CREATE TABLE t (id INT)")).isEqualTo("t");
        assertThat(CdcDdlTaskService.alteredTable("RENAME TABLE a TO b")).isEqualTo("a");
        assertThat(CdcDdlTaskService.alteredTable("TRUNCATE TABLE t")).isEqualTo("t");
        assertThat(CdcDdlTaskService.alteredTable("SOMETHING ELSE")).isNull();
    }

    /**
     * A versioned comment wraps real SQL; the parser must read through it exactly as it
     * reads the bare statement, or the schema rewrite and the table mapping both see null.
     */
    @Test
    void aWrappedStatementIsParsedLikeThePlainOne() {
        String wrapped = "/*!40101 ALTER TABLE `src_db`.`orders` ADD COLUMN note INT */";
        assertThat(CdcDdlTaskService.qualifiedSchema(wrapped)).isEqualTo("src_db");
        assertThat(CdcDdlTaskService.alteredTable(wrapped)).isEqualTo("orders");
        assertThat(CdcDdlTaskService.isSupportedStatement(wrapped)).isTrue();
    }

    @Test
    void theSchemaQualifierIsRewrittenToTheTargetDatabase() {
        // The binlog statement names the source database; only the target may be touched.
        assertThat(CdcDdlTaskService.targetize("ALTER TABLE `src_db`.`t` ADD COLUMN c INT",
                "target_db", "`")).isEqualTo("ALTER TABLE `target_db`.`t` ADD COLUMN c INT");
        // Without a known target name the qualifier is dropped rather than kept.
        assertThat(CdcDdlTaskService.targetize("ALTER TABLE `src_db`.`t` ADD COLUMN c INT",
                null, "`")).isEqualTo("ALTER TABLE `t` ADD COLUMN c INT");
    }

    @Test
    void aligningOneTableDoesNotCloseAnOpenTaskForAnotherTable() throws Exception {
        ChangeLog log = pendingLog();
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target()));
        Connection connection = connectionExecuting(true);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);
        // A different table that happens to gain a column with the same name.
        ChangeLog otherTable = ChangeLog.of(3L, ObjectType.PROJECT, "source_db",
                ChangeType.ERROR, SyncStateWriter.SKIPPED_DDL_PREFIX
                        + "ALTER TABLE orders ADD COLUMN c INT");
        otherTable.setId(10L);
        otherTable.setResolutionStatus(ChangeLog.RESOLUTION_PENDING);
        when(changeLogRepository.findOpenDdlTasks(3L)).thenReturn(List.of(otherTable));

        service.executeDdl(9L, "ALTER TABLE t ADD COLUMN c INT", AccessGuard.system());

        // orders still needs its own column; only t was aligned.
        assertThat(otherTable.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_PENDING);
        verify(changeLogRepository, never()).save(otherTable);
    }

    @Test
    void aligningATableClosesAnOlderTaskForTheSameTable() throws Exception {
        ChangeLog log = pendingLog();
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target()));
        Connection connection = connectionExecuting(true);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);
        ChangeLog sameTable = ChangeLog.of(3L, ObjectType.PROJECT, "source_db",
                ChangeType.ERROR, SyncStateWriter.SKIPPED_DDL_PREFIX
                        + "ALTER TABLE `source_db`.`T` ADD COLUMN `c` INT");
        sameTable.setId(10L);
        sameTable.setResolutionStatus(ChangeLog.RESOLUTION_PENDING);
        when(changeLogRepository.findOpenDdlTasks(3L)).thenReturn(List.of(sameTable));

        service.executeDdl(9L, "ALTER TABLE t ADD COLUMN c INT", AccessGuard.system());

        assertThat(sameTable.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_PROCESSED);
        assertThat(sameTable.getReplayDone()).isTrue();
    }

    @Test
    void aCommaInsideATypeDoesNotSplitTheClause() {
        // DECIMAL(10,2) is one clause. Splitting it leaves a "2)" fragment that no clause
        // reader recognises, and the pieces after it are parsed as if they started the
        // table's clause list — the statement's columns are then read wrong.
        assertThat(CdcDdlTaskService.alterClauses(
                "ALTER TABLE t ADD COLUMN amount DECIMAL(10,2) NOT NULL, "
                        + "ADD COLUMN flag TINYINT(1) DEFAULT 0"))
                .containsExactly("ADD COLUMN amount DECIMAL(10,2) NOT NULL",
                        "ADD COLUMN flag TINYINT(1) DEFAULT 0");
    }

    @Test
    void aCommaInsideAQuotedEnumValueDoesNotSplitTheClause() {
        assertThat(CdcDdlTaskService.alterClauses(
                "ALTER TABLE t ADD COLUMN state ENUM('new,yet','done') NOT NULL"))
                .containsExactly("ADD COLUMN state ENUM('new,yet','done') NOT NULL");
    }

    @Test
    void theQualifierIsWrittenInTheTargetsOwnQuoteStyle() {
        assertThat(CdcDdlTaskService.targetize("ALTER TABLE src.t ADD COLUMN c INT",
                "target_db", "\"")).isEqualTo("ALTER TABLE \"target_db\".t ADD COLUMN c INT");
        assertThat(CdcDdlTaskService.targetize("ALTER TABLE src.t ADD COLUMN c INT",
                "target_db", "`")).isEqualTo("ALTER TABLE `target_db`.t ADD COLUMN c INT");
    }

    @Test
    void everySingleTableHeadIsRewrittenToTheTargetSchema() {
        // A skipped DDL is not always an ALTER: CREATE, DROP and TRUNCATE are filed too,
        // and running them verbatim applies the source schema to the target connection.
        assertThat(CdcDdlTaskService.targetize(
                "CREATE TABLE `src_db`.`orders` (`id` INT)", "target_db", "`"))
                .isEqualTo("CREATE TABLE `target_db`.`orders` (`id` INT)");
        assertThat(CdcDdlTaskService.targetize(
                "DROP TABLE IF EXISTS `src_db`.`orders`", "target_db", "`"))
                .isEqualTo("DROP TABLE IF EXISTS `target_db`.`orders`");
        assertThat(CdcDdlTaskService.targetize(
                "TRUNCATE TABLE `src_db`.`orders`", "target_db", "`"))
                .isEqualTo("TRUNCATE TABLE `target_db`.`orders`");
    }

    @Test
    void aRenameIsQualifiedOnBothSides() {
        // RENAME TABLE carries two table references; leaving the second one qualified with
        // the source schema points the rename at a schema the target may not have.
        assertThat(CdcDdlTaskService.targetize(
                "RENAME TABLE `src_db`.`orders` TO `src_db`.`orders_old`", "target_db", "`"))
                .isEqualTo("RENAME TABLE `target_db`.`orders` TO `target_db`.`orders_old`");
    }

    @Test
    void theMappedTableNameIsAppliedToEverySingleTableHead() {
        assertThat(CdcDdlTaskService.retargetTables(
                "CREATE TABLE `tgt_db`.`orders` (`id` INT)",
                CdcDdlTaskServiceTest::mapOrders, "`"))
                .isEqualTo("CREATE TABLE `tgt_db`.`orders_tgt` (`id` INT)");
        assertThat(CdcDdlTaskService.retargetTables(
                "DROP TABLE IF EXISTS `tgt_db`.`orders`",
                CdcDdlTaskServiceTest::mapOrders, "`"))
                .isEqualTo("DROP TABLE IF EXISTS `tgt_db`.`orders_tgt`");
        assertThat(CdcDdlTaskService.retargetTables(
                "TRUNCATE TABLE `tgt_db`.`orders`",
                CdcDdlTaskServiceTest::mapOrders, "`"))
                .isEqualTo("TRUNCATE TABLE `tgt_db`.`orders_tgt`");
    }

    @Test
    void renamingAMappedTableKeepsTheOldSideMapped() {
        // The old name is the one the sync knows; the new name is left as the source wrote
        // it — the project has no mapping for a name it has never seen.
        assertThat(CdcDdlTaskService.retargetTables(
                "RENAME TABLE `tgt_db`.`orders` TO `tgt_db`.`orders_old`",
                CdcDdlTaskServiceTest::mapOrders, "`"))
                .isEqualTo("RENAME TABLE `tgt_db`.`orders_tgt` TO `tgt_db`.`orders_old`");
    }

    @Test
    void aBackslashOnlyEscapesAQuoteWhenTheSourceIsMySQL() {
        // MySQL reads DEFAULT 'C:\' as an escaped quote, so the following comma stays inside
        // the literal. Standard SQL (Oracle, DM, SQL Server, PostgreSQL) ends the literal at
        // that quote and the comma really does separate two clauses.
        String ddl = "ALTER TABLE t ADD COLUMN p VARCHAR(200) DEFAULT 'C:\\', ADD COLUMN q INT";

        assertThat(CdcDdlTaskService.alterClauses(ddl, true)).hasSize(1);
        assertThat(CdcDdlTaskService.alterClauses(ddl, false))
                .containsExactly("ADD COLUMN p VARCHAR(200) DEFAULT 'C:\\'", "ADD COLUMN q INT");
        assertThat(CdcDdlTaskService.addedColumns(ddl, false)).containsExactly("p", "q");
    }

    @Test
    void onlyAMySqlSourceUsesBackslashEscapes() {
        Project project = project();
        project.setSourceDbId(12L);

        DatabaseConfig oracle = new DatabaseConfig();
        oracle.setId(12L);
        oracle.setType(DatabaseType.ORACLE);
        when(databaseConfigRepository.findById(12L)).thenReturn(Optional.of(oracle));

        assertThat(service.backslashEscapes(project)).isFalse();
        assertThat(service.backslashEscapes(project())).as("no source configured").isTrue();
    }

    @Test
    void aQuotedMixedCaseSchemaKeepsItsCaseOnOracle() throws Exception {
        // A quoted schema is case-sensitive by definition; upper-casing it looks for a
        // schema the administrator did not configure.
        ChangeLog log = pendingLog();
        log.setDetails(SyncStateWriter.SKIPPED_DDL_PREFIX
                + "ALTER TABLE src.t ADD COLUMN c INT");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        DatabaseConfig oracle = target();
        oracle.setType(DatabaseType.ORACLE);
        oracle.setDatabaseName("ORCLPDB1");
        oracle.setSchemaName("\"MixedSchema\"");
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(oracle));
        Connection connection = connectionExecuting(true);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);

        service.executeDdl(9L, "ALTER TABLE src.t ADD COLUMN c INT", AccessGuard.system());

        assertThat(log.getTargetDdlSql()).isEqualTo("ALTER TABLE MixedSchema.t ADD COLUMN c INT");
    }

    @Test
    void executingAgainstOracleUsesTheSchemaNotTheServiceName() throws Exception {
        ChangeLog log = pendingLog();
        // The binlog statement carries the source schema qualifier.
        log.setDetails(SyncStateWriter.SKIPPED_DDL_PREFIX
                + "ALTER TABLE src.t ADD COLUMN c INT");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        DatabaseConfig oracle = target();
        oracle.setType(DatabaseType.ORACLE);
        oracle.setDatabaseName("ORCLPDB1");
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(oracle));
        Connection connection = connectionExecuting(true);
        when(connection.getSchema()).thenReturn("APP");
        when(dataSourceManager.getConnection(any())).thenReturn(connection);

        service.executeDdl(9L, "ALTER TABLE src.t ADD COLUMN c INT", AccessGuard.system());

        // The service name addresses the database, not the schema; qualified with it the
        // statement would fail on a healthy target.
        assertThat(log.getTargetDdlSql()).isEqualTo("ALTER TABLE APP.t ADD COLUMN c INT");
    }

    @Test
    void theTargetsTableMappingDecidesWhichTableTheDdlRunsAgainst() throws Exception {
        // The binlog names the source table. A project that maps it to a different target
        // name must get the DDL on the mapped table: running it under the source name
        // touches a table the sync never writes, or fails because that table is absent.
        ChangeLog log = pendingLog();
        log.setDetails(SyncStateWriter.SKIPPED_DDL_PREFIX
                + "ALTER TABLE `src_db`.`orders` ADD COLUMN `note` VARCHAR(64)");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        DatabaseConfig target = target();
        target.setType(DatabaseType.MYSQL);
        target.setDatabaseName("tgt_db");
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target));
        Connection connection = connectionExecuting(true);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);
        SyncConfig config = new SyncConfig();
        config.setTableNameMapping(Map.of("orders", "orders_tgt"));
        when(contextFactory.parseConfig(any())).thenReturn(config);

        service.executeDdl(9L,
                "ALTER TABLE `src_db`.`orders` ADD COLUMN `note` VARCHAR(64)", AccessGuard.system());

        assertThat(log.getTargetDdlSql()).isEqualTo(
                "ALTER TABLE tgt_db.orders_tgt ADD COLUMN `note` VARCHAR(64)");
    }

    @Test
    void dismissingAnOpenTaskClosesItWithoutTouchingTheTarget() throws Exception {
        ChangeLog log = pendingLog();
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));

        service.dismissDdl(9L, AccessGuard.system());

        // The administrator decided the gap needs no action (fixed by hand, or the table
        // is no longer synced). Without this the task stays open forever and keeps the
        // column projection on.
        assertThat(log.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_PROCESSED);
        assertThat(log.getReplayDone()).isTrue();
        assertThat(log.getHandledBy()).isNotBlank();
        assertThat(log.getHandledAt()).isNotNull();
        verify(changeLogRepository).save(log);
        verify(dataSourceManager, never()).getConnection(any());
    }

    @Test
    void aDismissedTaskCannotBeDismissedTwice() {
        ChangeLog log = pendingLog();
        log.setResolutionStatus(ChangeLog.RESOLUTION_PROCESSED);
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));

        service.dismissDdl(9L, AccessGuard.system());

        verify(changeLogRepository, never()).save(log);
    }

    @Test
    void anOrdinaryAuditRowCannotBeDismissed() {
        ChangeLog log = ChangeLog.of(3L, ObjectType.PROJECT, "db", ChangeType.INFO,
                "baseline rebuilt");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));

        assertThatThrownBy(() -> service.dismissDdl(9L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.ddl.notPending");
    }

    @Test
    void fixingTheCommentAndDialectDetailsIsAllowed() throws Exception {
        ChangeLog log = pendingLog();
        // Binlog QUERY text often arrives mojibake; the admin fixes COMMENT, drops the
        // schema qualifier and changes quoting/case. The structural skeleton is unchanged.
        log.setDetails(SyncStateWriter.SKIPPED_DDL_PREFIX
                + "ALTER TABLE `db`.`t` ADD COLUMN `c` INT COMMENT 'garbled';");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target()));
        Connection connection = connectionExecuting(true);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);

        service.executeDdl(9L, "alter table t add column c int comment 'remark'", AccessGuard.system());

        assertThat(log.getDdlExecuted()).isTrue();
        assertThat(log.getTargetDdlSql()).contains("remark");
    }

    @Test
    void theFallbackGapNamesTheSourceTableEvenWhenTheTargetIsMapped() throws Exception {
        ChangeLog log = pendingLog();
        log.setDetails(SyncStateWriter.SKIPPED_DDL_PREFIX
                + "ALTER TABLE `src_db`.`orders` ADD COLUMN `note` VARCHAR(64)");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target()));
        Connection connection = connectionExecuting(true);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);
        SyncConfig config = new SyncConfig();
        config.setObjectSelectionExplicit(true);
        config.setTables(Set.of("orders"));
        config.setTableNameMapping(Map.of("orders", "orders_tgt"));
        when(contextFactory.parseConfig(any())).thenReturn(config);

        service.executeDdl(9L, "ALTER TABLE `src_db`.`orders` ADD COLUMN `note` VARCHAR(64)", AccessGuard.system());

        // A replay reads the source table. The recorded name must therefore be the source's;
        // the mapped target name does not exist on the source at all.
        assertThat(log.getAffectedTables()).isEqualTo("orders");
        assertThat(log.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_PENDING);
    }

    @Test
    void aligningAMappedTableClosesAnOlderTaskForTheSameSourceTable() throws Exception {
        ChangeLog log = pendingLog();
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        DatabaseConfig target = target();
        target.setType(DatabaseType.MYSQL);
        target.setDatabaseName("tgt_db");
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target));
        Connection connection = connectionExecuting(true);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);
        SyncConfig config = new SyncConfig();
        config.setTableNameMapping(Map.of("t", "t_tgt"));
        when(contextFactory.parseConfig(any())).thenReturn(config);
        ChangeLog older = ChangeLog.of(3L, ObjectType.PROJECT, "source_db", ChangeType.ERROR,
                SyncStateWriter.SKIPPED_DDL_PREFIX + "ALTER TABLE `t` ADD COLUMN `c` INT");
        older.setId(10L);
        older.setResolutionStatus(ChangeLog.RESOLUTION_PENDING);
        when(changeLogRepository.findOpenDdlTasks(3L)).thenReturn(List.of(older));

        service.executeDdl(9L, "ALTER TABLE t ADD COLUMN c INT", AccessGuard.system());

        // The executed statement now targets t_tgt, but the open task still names its source
        // table t. Same column on the same logical table: the older task is moot.
        assertThat(older.getResolutionStatus()).isEqualTo(ChangeLog.RESOLUTION_PROCESSED);
        assertThat(older.getReplayDone()).isTrue();
    }

    @Test
    void aTaskTakesOnlyItsOwnTablesGapAndLeavesOtherTablesForTheirOwnTask() throws Exception {
        ChangeLog log = pendingLog();
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target()));
        Connection connection = connectionExecuting(true);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        stats.recordPrunedGap("t", List.of("c"));
        stats.recordPrunedGap("other", List.of("x"));
        when(cdcConsumerManager.statsFor(3L)).thenReturn(stats);

        service.executeDdl(9L, "ALTER TABLE t ADD COLUMN c INT", AccessGuard.system());

        // other's rows were pruned for another table's column; this task must not claim
        // them and must leave them for the task that owns that table.
        assertThat(log.getAffectedTables()).isEqualTo("t(c)");
        assertThat(stats.prunedGaps()).containsOnlyKeys("other");
    }

    @Test
    void aCommaInsideABackslashEscapedQuoteDoesNotSplitTheClause() {
        List<String> clauses = CdcDdlTaskService.alterClauses(
                "ALTER TABLE t ADD COLUMN a INT,"
                        + " ADD COLUMN b VARCHAR(8) COMMENT 'it\\'s, ok',"
                        + " ADD COLUMN c INT");

        // MySQL accepts backslash-escaped quotes inside a string literal; the comma there is
        // part of the comment, not a clause separator.
        assertThat(clauses).hasSize(3);
        assertThat(clauses.get(1)).isEqualTo("ADD COLUMN b VARCHAR(8) COMMENT 'it\\'s, ok'");
    }

    private static String mapOrders(String name) {
        return "orders".equalsIgnoreCase(name) ? "orders_tgt" : name;
    }

    private static String mapOrdersAndItems(String name) {
        if ("orders".equalsIgnoreCase(name)) {
            return "orders_tgt";
        }
        return "items".equalsIgnoreCase(name) ? "items_tgt" : name;
    }

    private static ChangeLog skippedDdl(String statement) {
        ChangeLog log = ChangeLog.of(3L, ObjectType.PROJECT, "source_db", ChangeType.ERROR,
                SyncStateWriter.SKIPPED_DDL_PREFIX + statement);
        log.setResolutionStatus(ChangeLog.RESOLUTION_PENDING);
        log.setDdlExecuted(false);
        log.setTargetDdlSql(statement);
        return log;
    }

    @Test
    void anIndexIsRewrittenAndMappedThroughItsOnTable() {
        // CREATE/DROP INDEX name their table after ON, not right after the head. Run
        // verbatim they leak the source schema, and with a table mapping they create the
        // index on a table the sync never writes — or on someone else's same-named table.
        assertThat(CdcDdlTaskService.targetize(
                "CREATE UNIQUE INDEX `idx_note` ON `src_db`.`orders` (`note`)",
                "target_db", "`"))
                .isEqualTo("CREATE UNIQUE INDEX `idx_note` ON `target_db`.`orders` (`note`)");
        assertThat(CdcDdlTaskService.targetize(
                "DROP INDEX `idx_note` ON `src_db`.`orders`", "target_db", "`"))
                .isEqualTo("DROP INDEX `idx_note` ON `target_db`.`orders`");
        assertThat(CdcDdlTaskService.retargetTables(
                "CREATE INDEX `idx_note` ON `tgt_db`.`orders` (`note`)",
                CdcDdlTaskServiceTest::mapOrders, "`"))
                .isEqualTo("CREATE INDEX `idx_note` ON `tgt_db`.`orders_tgt` (`note`)");
        assertThat(CdcDdlTaskService.retargetTables(
                "DROP INDEX `idx_note` ON `tgt_db`.`orders`",
                CdcDdlTaskServiceTest::mapOrders, "`"))
                .isEqualTo("DROP INDEX `idx_note` ON `tgt_db`.`orders_tgt`");
        assertThat(CdcDdlTaskService.alteredTable(
                "CREATE INDEX `idx_note` ON `src_db`.`orders` (`note`)"))
                .isEqualTo("orders");
    }

    @Test
    void everyTableOfAMultiTableDropKeepsItsOwnMapping() {
        // A source DROP may list several tables. Mapping only the first one drops the
        // target's unmapped same-named table — possibly another project's — and leaves
        // this project's mapped copy behind.
        assertThat(CdcDdlTaskService.retargetTables(
                "DROP TABLE IF EXISTS `tgt_db`.`orders`, `tgt_db`.`items`",
                CdcDdlTaskServiceTest::mapOrdersAndItems, "`"))
                .isEqualTo("DROP TABLE IF EXISTS `tgt_db`.`orders_tgt`, `tgt_db`.`items_tgt`");
    }

    @Test
    void aRenameMapsTheNewNameAsWell() {
        // After the rename the source table is named items, and the project maps that name
        // too: the target must end up with the name the following row events will write to.
        assertThat(CdcDdlTaskService.retargetTables(
                "RENAME TABLE `tgt_db`.`orders` TO `tgt_db`.`items`",
                CdcDdlTaskServiceTest::mapOrdersAndItems, "`"))
                .isEqualTo("RENAME TABLE `tgt_db`.`orders_tgt` TO `tgt_db`.`items_tgt`");
        // A name with no mapping is left exactly as the source wrote it.
        assertThat(CdcDdlTaskService.retargetTables(
                "RENAME TABLE `tgt_db`.`orders` TO `tgt_db`.`archive`",
                CdcDdlTaskServiceTest::mapOrders, "`"))
                .isEqualTo("RENAME TABLE `tgt_db`.`orders_tgt` TO `tgt_db`.`archive`");
    }

    @Test
    void indexDdlFollowsTheTargetCasePolicy() {
        SyncConfig upper = new SyncConfig();
        upper.setTargetIdentifierCase(com.qqmu.jync.model.TargetIdentifierCase.UPPER);
        DatabaseConfig postgres = new DatabaseConfig();
        postgres.setType(DatabaseType.POSTGRESQL);
        assertThat(CdcDdlTaskService.retargetIndexStatement(
                "CREATE INDEX idx_name ON \"public\".\"orders\" (name, age DESC)",
                upper, postgres, "\""))
                .isEqualTo("CREATE INDEX \"IDX_NAME\" ON \"public\".\"orders\""
                        + " (\"NAME\", \"AGE\" DESC)");
        assertThat(CdcDdlTaskService.retargetIndexStatement(
                "CREATE INDEX idx_name ON \"public\".\"orders\" USING btree (name)",
                upper, postgres, "\""))
                .isEqualTo("CREATE INDEX \"IDX_NAME\" ON \"public\".\"orders\""
                        + " USING btree (\"NAME\")");
        assertThat(CdcDdlTaskService.retargetIndexStatement(
                "DROP INDEX idx_name ON \"public\".\"orders\"", upper, postgres, "\""))
                .isEqualTo("DROP INDEX \"IDX_NAME\" ON \"public\".\"orders\"");
        assertThat(CdcDdlTaskService.retargetAlterColumns(
                "ALTER TABLE t ADD INDEX idx_name (name, age)", upper, postgres, "\"",
                false))
                .isEqualTo("ALTER TABLE t ADD INDEX \"IDX_NAME\" (\"NAME\", \"AGE\")");
        assertThat(CdcDdlTaskService.retargetAlterColumns(
                "ALTER TABLE t ADD CONSTRAINT fk_name FOREIGN KEY (name) REFERENCES p(id)",
                upper, postgres, "\"", false))
                .contains("FOREIGN KEY (name)");
        // Expression indexes are left untouched.
        assertThat(CdcDdlTaskService.retargetIndexStatement(
                "CREATE INDEX idx_lower ON t (lower(name))", upper, postgres, "\""))
                .isEqualTo("CREATE INDEX idx_lower ON t (lower(name))");
    }

    @Test
    void manualDropColumnFollowsTheTargetCasePolicy() throws Exception {
        ChangeLog log = pendingLog();
        log.setDetails(SyncStateWriter.SKIPPED_DDL_PREFIX + "ALTER TABLE src.t DROP COLUMN c");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        DatabaseConfig target = target();
        target.setType(DatabaseType.POSTGRESQL);
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target));
        SyncConfig config = new SyncConfig();
        config.setTargetIdentifierCase(com.qqmu.jync.model.TargetIdentifierCase.UPPER);
        when(contextFactory.parseConfig(any(Project.class))).thenReturn(config);
        try (Connection h2 = DriverManager.getConnection(
                "jdbc:h2:mem:ddl_drop_case;DB_CLOSE_DELAY=-1", "sa", "");
             Statement st = h2.createStatement()) {
            st.execute("DROP ALL OBJECTS");
            st.execute("CREATE TABLE \"T\" (\"ID\" INT, \"C\" INT)");
            when(dataSourceManager.getConnection(target)).thenReturn(h2);

            service.executeDdl(9L, "ALTER TABLE src.t DROP COLUMN c", AccessGuard.system());

            assertThat(log.getTargetDdlSql()).contains("\"T\"").contains("\"C\"");
            assertThat(log.getDdlExecuted()).isTrue();
        }
    }

    @Test
    void quotedTableNamesAreRequotedToTheTargetQuoteStyleWhenUnchanged() {
        assertThat(CdcDdlTaskService.retargetTables(
                "ALTER TABLE \"tgt_db\".`Orders` ADD COLUMN c INT", name -> name, "\""))
                .isEqualTo("ALTER TABLE \"tgt_db\".\"Orders\" ADD COLUMN c INT");
        assertThat(CdcDdlTaskService.retargetTables(
                "ALTER TABLE `tgt_db`.[Orders] ADD COLUMN c INT", name -> name, "`"))
                .isEqualTo("ALTER TABLE `tgt_db`.`Orders` ADD COLUMN c INT");
        // An unquoted name stays unquoted so Oracle-style folding still applies.
        assertThat(CdcDdlTaskService.retargetTables(
                "ALTER TABLE tgt_db.orders ADD COLUMN c INT", name -> name, "\""))
                .isEqualTo("ALTER TABLE tgt_db.orders ADD COLUMN c INT");
    }

    @Test
    void autoAddedColumnsFollowTheTargetIdentifierCasePolicy() {
        SyncConfig upper = new SyncConfig();
        upper.setTargetIdentifierCase(com.qqmu.jync.model.TargetIdentifierCase.UPPER);
        DatabaseConfig postgres = new DatabaseConfig();
        postgres.setType(DatabaseType.POSTGRESQL);
        assertThat(CdcDdlTaskService.retargetAlterColumns(
                "ALTER TABLE \"public\".\"orders\" ADD COLUMN note VARCHAR(64),"
                        + " ADD COLUMN amount INT",
                upper, postgres, "\"", false))
                .isEqualTo("ALTER TABLE \"public\".\"orders\" ADD COLUMN \"NOTE\""
                        + " VARCHAR(64), ADD COLUMN \"AMOUNT\" INT");

        SyncConfig auto = new SyncConfig();
        DatabaseConfig oracle = new DatabaseConfig();
        oracle.setType(DatabaseType.ORACLE);
        assertThat(CdcDdlTaskService.retargetAlterColumns(
                "ALTER TABLE t ADD COLUMN c INT", auto, oracle, "\"", false))
                .isEqualTo("ALTER TABLE t ADD COLUMN \"C\" INT");

        SyncConfig lower = new SyncConfig();
        lower.setTargetIdentifierCase(com.qqmu.jync.model.TargetIdentifierCase.LOWER);
        assertThat(CdcDdlTaskService.retargetAlterColumns(
                "ALTER TABLE \"public\".orders ADD COLUMN C INT", lower, postgres,
                "\"", false))
                .isEqualTo("ALTER TABLE \"public\".orders ADD COLUMN \"c\" INT");

        assertThat(CdcDdlTaskService.retargetAlterColumns(
                "ALTER TABLE t DROP COLUMN c", upper, postgres, "\"", false))
                .isEqualTo("ALTER TABLE t DROP COLUMN \"C\"");
        assertThat(CdcDdlTaskService.retargetAlterColumns(
                "ALTER TABLE t CHANGE COLUMN c c_new INT", upper, postgres, "\"", false))
                .isEqualTo("ALTER TABLE t CHANGE COLUMN \"C\" \"C_NEW\" INT");
        assertThat(CdcDdlTaskService.retargetAlterColumns(
                "ALTER TABLE t RENAME COLUMN c TO d", upper, postgres, "\"", false))
                .isEqualTo("ALTER TABLE t RENAME COLUMN \"C\" TO \"D\"");
        // Unknown clause shapes stay untouched as a whole.
        assertThat(CdcDdlTaskService.retargetAlterColumns(
                "ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (c) REFERENCES o(id)",
                upper, postgres, "\"", false))
                .isEqualTo("ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (c) REFERENCES o(id)");
    }

    @Test
    void aCaseOnlyTargetConversionIsAppliedToTableReferences() {
        assertThat(CdcDdlTaskService.retargetTables(
                "ALTER TABLE `tgt_db`.`orders` ADD COLUMN c INT",
                name -> name.toUpperCase(Locale.ROOT), "`"))
                .isEqualTo("ALTER TABLE `tgt_db`.`ORDERS` ADD COLUMN c INT");
        assertThat(CdcDdlTaskService.retargetTables(
                "DROP TABLE IF EXISTS `tgt_db`.`ORDERS`",
                name -> name.toLowerCase(Locale.ROOT), "`"))
                .isEqualTo("DROP TABLE IF EXISTS `tgt_db`.`orders`");
    }

    @Test
    void aFailedAttemptCanBeRetriedWithThePrefilledRewrittenStatement() throws Exception {
        ChangeLog log = skippedDdl(
                "ALTER TABLE `src_db`.`orders` ADD COLUMN `note` VARCHAR(64)");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));
        when(projectRepository.findById(3L)).thenReturn(Optional.of(project()));
        DatabaseConfig target = target();
        target.setType(DatabaseType.MYSQL);
        target.setDatabaseName("tgt_db");
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(target));
        Connection connection = mock(Connection.class);
        Statement statement = mock(Statement.class);
        when(connection.createStatement()).thenReturn(statement);
        // First attempt fails; the retry — the statement the dialog now prefills — works.
        when(statement.execute(anyString()))
                .thenThrow(new SQLException("boom", "42000", 1064)).thenReturn(false);
        when(dataSourceManager.getConnection(any())).thenReturn(connection);
        SyncConfig config = new SyncConfig();
        config.setTableNameMapping(Map.of("orders", "orders_tgt"));
        when(contextFactory.parseConfig(any())).thenReturn(config);

        assertThatThrownBy(() -> service.executeDdl(9L,
                "ALTER TABLE `src_db`.`orders` ADD COLUMN `note` VARCHAR(64)", AccessGuard.system()))
                .hasMessageStartingWith("error.ddl.execute:");
        String prefilled = log.getTargetDdlSql();
        assertThat(prefilled).contains("orders_tgt");

        service.executeDdl(9L, prefilled, AccessGuard.system());

        // The prefilled statement is one this service produced itself. Rejecting it as a
        // structural change strands every mapped project after a single failed attempt,
        // because the admin cannot know the source table name has to be typed back.
        assertThat(log.getDdlExecuted()).isTrue();
        assertThat(log.getResolutionStatus()).isNotEqualTo(ChangeLog.RESOLUTION_FAILED);
    }

    @Test
    void aViewIsRefusedRatherThanExecutedWithSourceSchemaNames() throws Exception {
        ChangeLog log = skippedDdl(
                "CREATE VIEW `src_db`.`v` AS SELECT * FROM `src_db`.`orders`");
        when(changeLogRepository.findById(9L)).thenReturn(Optional.of(log));

        assertThatThrownBy(() -> service.executeDdl(9L,
                "CREATE VIEW `src_db`.`v` AS SELECT * FROM `src_db`.`orders`", AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.ddl.unsupportedStatement");

        // The head is neither a table nor an index, so no rule rewrites its schema or its
        // SELECT body. Running it verbatim would create the view (and resolve its body)
        // against whatever schema of that name the target server happens to have.
        verify(dataSourceManager, never()).getConnection(any());
    }

    @Test
    void aLeadingCommentOrUseDoesNotHideTheStatementHead() {
        assertThat(CdcDdlTaskService.alteredTable(
                "/* deleted by hand */ ALTER TABLE `src_db`.`orders` ADD COLUMN c INT"))
                .isEqualTo("orders");
        assertThat(CdcDdlTaskService.targetize(
                "/* who */ ALTER TABLE `src_db`.`orders` ADD COLUMN c INT", "target_db", "`"))
                .isEqualTo("ALTER TABLE `target_db`.`orders` ADD COLUMN c INT");
        assertThat(CdcDdlTaskService.targetize(
                "USE `src_db`; ALTER TABLE `src_db`.`orders` ADD COLUMN c INT",
                "target_db", "`"))
                .isEqualTo("ALTER TABLE `target_db`.`orders` ADD COLUMN c INT");
        assertThat(CdcDdlTaskService.hasColumnGap(
                "/* who */ ALTER TABLE t ADD COLUMN c INT")).isTrue();
        assertThat(CdcDdlTaskService.addedColumns(
                "/* who */ ALTER TABLE t ADD COLUMN c INT")).containsExactly("c");
        assertThat(CdcDdlTaskService.retargetTables(
                "-- note\nALTER TABLE `tgt_db`.`orders` ADD COLUMN c INT",
                CdcDdlTaskServiceTest::mapOrders, "`"))
                .isEqualTo("ALTER TABLE `tgt_db`.`orders_tgt` ADD COLUMN c INT");
    }

    @Test
    void ddlEditGuardKeepsDifferentDottedLiteralsApart() {
        // normalizeDdl 去掉 schema 限定是为了容忍方言细节,但它此前既不区分字面量、也
        // 不要求裸标识符以字母开头:1.5 与 9.5 都被改成 5,'a.b' 与 'x.b' 都被改成 'b'。
        // assertStructureUnchanged 因此认为管理员改掉 DEFAULT 后的语句「与原结构一致」,
        // 放行了让目标结构与源端静默分叉的编辑。
        assertThat(CdcDdlTaskService.normalizeDdl(
                "ALTER TABLE app.orders ALTER COLUMN amount SET DEFAULT 1.5"))
                .isNotEqualTo(CdcDdlTaskService.normalizeDdl(
                        "ALTER TABLE app.orders ALTER COLUMN amount SET DEFAULT 9.5"));
        assertThat(CdcDdlTaskService.normalizeDdl(
                "ALTER TABLE app.orders ALTER COLUMN name SET DEFAULT 'a.b'"))
                .isNotEqualTo(CdcDdlTaskService.normalizeDdl(
                        "ALTER TABLE app.orders ALTER COLUMN name SET DEFAULT 'x.b'"));
    }

    @Test
    void ddlEditGuardKeepsQuoteAndCaseDifferencesInsideLiterals() {
        // 旧实现把引号/方括号字符的剥除与整体大写放在字面量之外也一样执行:
        // DEFAULT 'a"b' 与 'ab'、'x' 与 'X' 都会被判成同一结构,结构护栏形同虚设。
        assertThat(CdcDdlTaskService.normalizeDdl(
                "ALTER TABLE t ADD COLUMN c VARCHAR(10) DEFAULT 'a\"b'"))
                .isNotEqualTo(CdcDdlTaskService.normalizeDdl(
                        "ALTER TABLE t ADD COLUMN c VARCHAR(10) DEFAULT 'ab'"));
        assertThat(CdcDdlTaskService.normalizeDdl(
                "ALTER TABLE t ADD COLUMN c VARCHAR(10) DEFAULT 'x'"))
                .isNotEqualTo(CdcDdlTaskService.normalizeDdl(
                        "ALTER TABLE t ADD COLUMN c VARCHAR(10) DEFAULT 'X'"));
        // 字面量里出现的 COMMENT 字样属于数据,不得被当作注释子句丢掉。
        assertThat(CdcDdlTaskService.normalizeDdl(
                "ALTER TABLE t ADD COLUMN c VARCHAR(10) DEFAULT 'COMMENT x'"))
                .isNotEqualTo(CdcDdlTaskService.normalizeDdl(
                        "ALTER TABLE t ADD COLUMN c VARCHAR(10) DEFAULT ''"));
    }

    @Test
    void ddlEditGuardStillIgnoresSchemaQualificationAndQuoting() {
        // 不回归:容忍 schema 限定、标识符引号与大小写,否则映射项目的重试会被永久卡住。
        assertThat(CdcDdlTaskService.normalizeDdl(
                "ALTER TABLE `src_db`.`orders` ADD COLUMN c INT"))
                .isEqualTo(CdcDdlTaskService.normalizeDdl(
                        "ALTER TABLE orders ADD COLUMN c INT"));
        assertThat(CdcDdlTaskService.normalizeDdl(
                "ALTER TABLE \"SRC\".\"ORDERS\" ADD COLUMN c INT"))
                .isEqualTo(CdcDdlTaskService.normalizeDdl(
                        "ALTER TABLE orders ADD COLUMN c INT"));
    }

    @Test
    void onlyNullableAddColumnStatementsAreAutoApplicable() {
        assertThat(CdcDdlTaskService.isAutoAddNullableColumn(
                "ALTER TABLE t ADD COLUMN note VARCHAR(20) NULL", true)).isTrue();
        assertThat(CdcDdlTaskService.isAutoAddNullableColumn(
                "ALTER TABLE t ADD COLUMN a INT, ADD COLUMN b INT DEFAULT 0", true)).isTrue();
        assertThat(CdcDdlTaskService.isAutoAddNullableColumn(
                "ALTER TABLE t ADD COLUMN must INT NOT NULL", true)).isFalse();
        assertThat(CdcDdlTaskService.isAutoAddNullableColumn(
                "ALTER TABLE t ADD COLUMN id INT AUTO_INCREMENT PRIMARY KEY", true)).isFalse();
        assertThat(CdcDdlTaskService.isAutoAddNullableColumn(
                "ALTER TABLE t ADD COLUMN u INT UNIQUE", true)).isFalse();
        assertThat(CdcDdlTaskService.isAutoAddNullableColumn(
                "ALTER TABLE t ADD INDEX i (note)", true)).isFalse();
        assertThat(CdcDdlTaskService.isAutoAddNullableColumn(
                "ALTER TABLE t MODIFY COLUMN note TEXT", true)).isFalse();
        assertThat(CdcDdlTaskService.isAutoAddNullableColumn(
                "ALTER TABLE t ADD COLUMN d INT, DROP COLUMN old", true)).isFalse();
        assertThat(CdcDdlTaskService.isAutoAddNullableColumn(
                "ALTER TABLE t ADD (a INT, b INT)", true)).isFalse();
    }

    @Test
    void inlineCommentsDoNotHideAColumnGapOrTheTable() {
        String sql = "ALTER TABLE `app`.`orders` /* hotfix */ ADD COLUMN note VARCHAR(20)"
                + " DEFAULT '/* keep */'";
        assertThat(CdcDdlTaskService.hasColumnGap(sql)).isTrue();
        assertThat(CdcDdlTaskService.alteredTable(sql)).isEqualTo("orders");
        assertThat(CdcDdlTaskService.namedTables(sql)).containsExactly("orders");

        String between = "ALTER /* c */ TABLE `app`.`orders` ADD COLUMN note INT";
        assertThat(CdcDdlStatements.changesTableStructure(between)).isTrue();
        assertThat(CdcDdlTaskService.namedTables(between)).containsExactly("orders");
        assertThat(CdcDdlTaskService.targetize(between, "target_db", "`"))
                .isEqualTo("ALTER   TABLE `target_db`.`orders` ADD COLUMN note INT");
    }
}
