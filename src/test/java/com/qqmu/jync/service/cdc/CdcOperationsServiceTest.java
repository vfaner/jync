package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.model.TaskStatus;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.AdminAuditService;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * probeProject 三用例(任务书 Task 16 Step 1)+ rebaseline 两用例(Task 17 追加)
 * + 跨节点 holder 门三用例(终审 FIX 1 追加)。
 *
 * <p>构造一次到位:除探测五件外还吃 CdcConsumerManager/CdcPositionStore/SyncStateWriter/
 * SyncTaskStore/AdminAuditService/ChangeLogRepository/SyncLockService,全是 Task 17
 * rebaseline 及其 holder 门的依赖。源库 stub 照抄 CdcBaselineServiceTest 的做法(mock
 * Connection + DatabaseConfig 实体直填)。
 */
@ExtendWith(MockitoExtension.class)
class CdcOperationsServiceTest {

    @Mock private ProjectRepository projectRepository;
    @Mock private DatabaseConfigRepository databaseConfigRepository;
    @Mock private DataSourceManager dataSourceManager;
    @Mock private SyncContextFactory contextFactory;
    @Mock private BinlogCdcProbe probe;
    @Mock private LogMinerCdcProbe logMinerProbe;
    @Mock private PgLogicalReplicationCdcProbe pgProbe;
    @Mock private SqlServerCdcProbe mssqlProbe;
    @Mock private YStreamCdcProbe yStreamProbe;
    @Mock private BinlogClientFactory clientFactory;
    @Mock private CdcConsumerManager cdcManager;
    @Mock private CdcPositionStore positionStore;
    @Mock private ExternalBaselineVerificationService baselineVerification;
    @Mock private SyncStateWriter stateWriter;
    @Mock private SyncTaskStore taskStore;
    @Mock private AdminAuditService auditService;
    @Mock private ChangeLogRepository changeLogRepository;
    @Mock private SyncLockService lockService;

    private CdcOperationsService service;

    @BeforeEach
    void setUp() {
        lenient().when(lockService.tryAcquireForDaemon(anyLong(), anyLong()))
                .thenReturn(org.mockito.Mockito.mock(SyncLockService.LockHandle.class));
        service = new CdcOperationsService(projectRepository, databaseConfigRepository,
                dataSourceManager, contextFactory, probe, logMinerProbe, pgProbe, mssqlProbe,
                yStreamProbe, clientFactory, cdcManager, positionStore, baselineVerification,
                stateWriter, taskStore, auditService, changeLogRepository, lockService);
    }

    private Project project() {
        Project p = new Project();
        p.setId(1L);
        p.setName("proj");
        p.setSourceDbId(5L);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(p));
        return p;
    }

    private DatabaseConfig source(DatabaseType type) {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(5L);
        config.setType(type);
        config.setHost("db.local");
        config.setPort(3306);
        config.setUsername("repl");
        when(databaseConfigRepository.findById(5L)).thenReturn(Optional.of(config));
        return config;
    }

    /** 5 过 2 败(SERVER_ID 冲突 + 权限缺失),探测逐项返回、总判定为不可用。 */
    private static CdcProbeResult fivePassTwoFail() {
        return CdcProbeResult.of(List.of(
                CdcProbeResult.Check.of(CdcProbeResult.VERSION, true, "MySQL 8.0.36"),
                CdcProbeResult.Check.of(CdcProbeResult.LOG_BIN, true, "ON"),
                CdcProbeResult.Check.of(CdcProbeResult.BINLOG_FORMAT, true, "ROW"),
                CdcProbeResult.Check.of(CdcProbeResult.BINLOG_ROW_IMAGE, true, "FULL"),
                CdcProbeResult.Check.of(CdcProbeResult.SERVER_ID, false,
                        "source server_id 612001 collides with the id Jync would present (612001)"
                                + " — change sync.cdc.server-id-offset"),
                CdcProbeResult.Check.of(CdcProbeResult.REPLICATION_GRANTS, false,
                        "missing grant(s): REPLICATION SLAVE"),
                CdcProbeResult.Check.of(CdcProbeResult.BINLOG_RETENTION, true,
                        "binlog_expire_logs_seconds=604800")));
    }

    @Test
    void probeProjectReturnsItemizedChecks() throws SQLException {
        project();
        DatabaseConfig source = source(DatabaseType.MYSQL);
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        when(dataSourceManager.getConnection(any(DatabaseConfig.class))).thenReturn(conn);
        when(clientFactory.serverIdFor(1L)).thenReturn(612001L);
        when(probe.probe(any(Connection.class), any(DatabaseConfig.class), anyLong()))
                .thenReturn(fivePassTwoFail());

        CdcProbeResult result = service.probeProject(1L);

        assertThat(result.passed()).isFalse();
        assertThat(result.getChecks()).hasSize(7);
        // serverIdConflict 由 SERVER_ID 项推导:该项失败且 detail 指出与计划 id 相撞。
        CdcProbeResult.Check serverId = result.getChecks().stream()
                .filter(c -> CdcProbeResult.SERVER_ID.equals(c.getName()))
                .findFirst().orElseThrow();
        assertThat(serverId.isPassed()).isFalse();
        assertThat(serverId.getDetail()).contains("612001");
        // 探测收到的 plannedServerId 必须就是 serverIdFor(projectId)。
        ArgumentCaptor<Long> plannedServerId = ArgumentCaptor.forClass(Long.class);
        verify(probe).probe(same(conn), same(source), plannedServerId.capture());
        assertThat(plannedServerId.getValue()).isEqualTo(612001L);
        assertThat(plannedServerId.getValue()).isEqualTo(clientFactory.serverIdFor(1L));
        assertThat(source.getType()).isEqualTo(DatabaseType.MYSQL);
    }

    /**
     * 崖山说 ORACLE 家族,但不能走 LogMiner 探测(它没有 DBMS_LOGMNR)。按产品名精确分派
     * 到 YStream 探测,和保存门禁、页面列出的采集方式保持一致。
     */
    @Test
    void probeProjectRunsTheYStreamProbeForAYashanSource() throws SQLException {
        project();
        source(DatabaseType.YASHANDB);
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        when(dataSourceManager.getConnection(any(DatabaseConfig.class))).thenReturn(conn);
        CdcProbeResult expected = CdcProbeResult.of(List.of(
                CdcProbeResult.Check.of(CdcProbeResult.YSTREAM_SOURCE, true, "YashanDB")));
        // The project id travels so the capacity check can exclude this project's own
        // service (it is reused rather than taking a new slot).
        when(yStreamProbe.probe(any(Connection.class), anyList(), eq(1L))).thenReturn(expected);

        assertThat(service.probeProject(1L)).isSameAs(expected);

        verify(yStreamProbe).probe(same(conn), anyList(), eq(1L));
        verify(logMinerProbe, never()).probe(any(), anyList(), any());
    }

    @Test
    void probeProjectRunsThePgProbeForEveryPostgresFamilySource() throws SQLException {
        // v1.9.0:PG 家族成员（openGauss 等）不再被 cdc.probe.unsupported 拒绝，
        // 统一走 PG 逻辑复制探测；能否使用由探测结果决定。
        project();
        source(DatabaseType.OPENGAUSS);
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        when(dataSourceManager.getConnection(any(DatabaseConfig.class))).thenReturn(conn);
        CdcProbeResult expected = CdcProbeResult.of(List.of(
                CdcProbeResult.Check.of(CdcProbeResult.PG_SOURCE, true, "openGauss 5.0.0")));
        when(pgProbe.probe(any(Connection.class),
                org.mockito.ArgumentMatchers.anyList(), any(DatabaseConfig.class),
                any(DataSourceManager.class))).thenReturn(expected);

        assertThat(service.probeProject(1L)).isSameAs(expected);
    }

    /**
     * 项目级探测必须把手上的表清单交给探测:表级检查(REPLICA IDENTITY)以前永远收不到表,
     * 于是对真实项目从不执行——探测报「全部通过」而某张表的 UPDATE/DELETE 事件连旧键都
     * 不会带出来,消费端静默漏数。schema 取连接配置,未配置时问连接本身。
     */
    @Test
    void probeProjectHandsTheProjectsTablesToThePgProbe() throws SQLException {
        Project p = project();
        p.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\",\"objectSelectionExplicit\":true,"
                + "\"tables\":[\"t1\",\"sales.t2\"]}");
        SyncConfig config = new SyncConfig();
        config.getTables().addAll(List.of("t1", "sales.t2"));
        when(contextFactory.parseConfig(p)).thenReturn(config);
        DatabaseConfig src = source(DatabaseType.OPENGAUSS);
        src.setSchemaName("app");
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        when(dataSourceManager.getConnection(any(DatabaseConfig.class))).thenReturn(conn);
        when(pgProbe.probe(any(Connection.class), anyList(), any(DatabaseConfig.class),
                any(DataSourceManager.class)))
                .thenReturn(CdcProbeResult.of(List.of()));

        service.probeProject(1L);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<String[]>> tables = ArgumentCaptor.forClass(List.class);
        verify(pgProbe).probe(same(conn), tables.capture(), any(DatabaseConfig.class),
                any(DataSourceManager.class));
        assertThat(tables.getValue().stream().map(t -> t[0] + "." + t[1]).toList())
                .containsExactly("app.t1", "sales.t2");
    }

    /**
     * SQL Server 与 Oracle 的项目级探测也必须收到表清单。以前两条分支写死
     * {@code List.of()},于是 @role_name/@capture_instance、补充日志、LONG 列这些
     * 表级检查对真实项目从不执行,探测却报「全部通过」—— 上线后第一笔变更才暴露。
     */
    @Test
    void probeProjectHandsTheProjectsTablesToTheSqlServerProbe() throws SQLException {
        Project p = project();
        p.setSyncConfig("{\"captureStrategy\":\"SQLSERVER_CDC\",\"objectSelectionExplicit\":true,"
                + "\"tables\":[\"orders\",\"dbo.sales\"]}");
        SyncConfig config = new SyncConfig();
        config.getTables().addAll(List.of("orders", "dbo.sales"));
        when(contextFactory.parseConfig(p)).thenReturn(config);
        DatabaseConfig src = source(DatabaseType.SQLSERVER);
        src.setSchemaName("dbo");
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        when(dataSourceManager.getConnection(any(DatabaseConfig.class))).thenReturn(conn);
        when(mssqlProbe.probe(any(Connection.class), anyList()))
                .thenReturn(CdcProbeResult.of(List.of()));

        service.probeProject(1L);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<String[]>> tables = ArgumentCaptor.forClass(List.class);
        verify(mssqlProbe).probe(same(conn), tables.capture());
        assertThat(tables.getValue().stream().map(t -> t[0] + "." + t[1]).toList())
                .containsExactly("dbo.orders", "dbo.sales");
    }

    @Test
    void probeProjectHandsTheProjectsTablesToTheOracleProbe() throws SQLException {
        Project p = project();
        p.setSyncConfig("{\"captureStrategy\":\"ORACLE_LOGMINER\",\"objectSelectionExplicit\":true,"
                + "\"tables\":[\"T1\"]}");
        SyncConfig config = new SyncConfig();
        config.getTables().addAll(List.of("T1"));
        when(contextFactory.parseConfig(p)).thenReturn(config);
        DatabaseConfig src = source(DatabaseType.ORACLE);
        src.setSchemaName("APP");
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        when(dataSourceManager.getConnection(any(DatabaseConfig.class))).thenReturn(conn);
        when(logMinerProbe.probe(any(Connection.class), anyList(), same(src)))
                .thenReturn(CdcProbeResult.of(List.of()));

        service.probeProject(1L);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<String[]>> tables = ArgumentCaptor.forClass(List.class);
        verify(logMinerProbe).probe(same(conn), tables.capture(), same(src));
        assertThat(tables.getValue().stream().map(t -> t[0] + "." + t[1]).toList())
                .containsExactly("APP.T1");
    }

    /** 未显式选表(旧配置 = 同步源库全部对象)时清单未知,跳过表级检查而不是当成「没有表」。 */
    @Test
    void probeProjectSkipsTableChecksWhenTheSelectionIsImplicit() throws SQLException {
        Project p = project();
        p.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        when(contextFactory.parseConfig(p)).thenReturn(new SyncConfig()); // 空表集 = 源库全部
        source(DatabaseType.POSTGRESQL);
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        when(dataSourceManager.getConnection(any(DatabaseConfig.class))).thenReturn(conn);
        when(pgProbe.probe(any(Connection.class), anyList(), any(DatabaseConfig.class),
                any(DataSourceManager.class)))
                .thenReturn(CdcProbeResult.of(List.of()));

        service.probeProject(1L);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<String[]>> tables = ArgumentCaptor.forClass(List.class);
        verify(pgProbe).probe(same(conn), tables.capture(), any(DatabaseConfig.class),
                any(DataSourceManager.class));
        assertThat(tables.getValue()).isEmpty();
    }

    /**
     * A CUSTOM connection that declares the PostgreSQL family is a PostgreSQL server as far
     * as the rest of the stack is concerned ({@code DatabaseConfig.resolvedFamily}).
     * The probe must dispatch to the PG checks — which decide usability by capability —
     * instead of rejecting the connection as "unsupported" before it ever connects.
     */
    @Test
    void probeProjectDispatchesACustomConnectionWithThePostgresFamilyToThePgProbe()
            throws SQLException {
        Project p = project();
        p.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        when(contextFactory.parseConfig(p)).thenReturn(new SyncConfig());
        DatabaseConfig src = source(DatabaseType.CUSTOM);
        src.setDialectFamily(DatabaseType.DialectFamily.POSTGRES);
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        when(dataSourceManager.getConnection(any(DatabaseConfig.class))).thenReturn(conn);
        when(pgProbe.probe(any(Connection.class), anyList(), any(DatabaseConfig.class),
                any(DataSourceManager.class)))
                .thenReturn(CdcProbeResult.of(List.of()));

        service.probeProject(1L);

        verify(pgProbe).probe(same(conn), anyList(), any(DatabaseConfig.class),
                any(DataSourceManager.class));
        verify(logMinerProbe, never()).probe(any(), anyList(), any());
    }

    @Test
    void probeProjectDispatchesAMariaDbSourceToTheBinlogProbe() throws SQLException {
        project();
        DatabaseConfig src = source(DatabaseType.MARIADB);
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        when(dataSourceManager.getConnection(any(DatabaseConfig.class))).thenReturn(conn);
        when(probe.probe(any(Connection.class), any(DatabaseConfig.class), anyLong()))
                .thenReturn(CdcProbeResult.of(List.of()));

        service.probeProject(1L);

        verify(probe).probe(same(conn), same(src), anyLong());
        verify(pgProbe, never()).probe(any(), anyList(), any(DatabaseConfig.class),
                any(DataSourceManager.class));
        verify(logMinerProbe, never()).probe(any(), anyList(), any());
    }

    @Test
    void probeProjectRejectsUnsupportedSource() throws SQLException {
        project();
        source(DatabaseType.DB2);   // DB2 has no CDC integration yet — must be rejected

        assertThatThrownBy(() -> service.probeProject(1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("cdc.probe.unsupported");
        verify(dataSourceManager, never()).getConnection(any());
    }

    @Test
    void probeProjectSwallowsConnectionFailure() throws SQLException {
        project();
        source(DatabaseType.MYSQL);
        when(dataSourceManager.getConnection(any(DatabaseConfig.class)))
                .thenThrow(new SQLException("connection refused by db.local:3306"));

        // 与 ConnectionTestService.test 永不抛的既有约定一致:探测失败是结果,不是异常。
        CdcProbeResult[] result = new CdcProbeResult[1];
        assertThatCode(() -> result[0] = service.probeProject(1L)).doesNotThrowAnyException();

        assertThat(result[0].passed()).isFalse();
        CdcProbeResult.Check version = result[0].getChecks().stream()
                .filter(c -> CdcProbeResult.VERSION.equals(c.getName()))
                .findFirst().orElseThrow();
        assertThat(version.isPassed()).isFalse();
        assertThat(version.getDetail()).contains("connection refused by db.local:3306");
    }

    /**
     * A CDC-strategy row; two instances let the sequence test tell the fresh re-read
     * apart. Enabled by default: the restart sequence is the running-task path.
     */
    private static Project cdcProject(String name) {
        Project p = new Project();
        p.setId(1L);
        p.setName(name);
        p.setEnabled(true);
        p.setSyncConfig("{\"captureStrategy\":\"BINLOG_CDC\"}");
        return p;
    }

    /** The same row with the task stopped: rebaseline resets state but must not start. */
    private static Project stoppedCdcProject(String name) {
        Project p = cdcProject(name);
        p.setEnabled(false);
        return p;
    }

    /**
     * Task 17 用例 4:rebaseline 五连严格按序执行(T15 purge IT 实测过的顺序,不可重排),
     * 且 ensureStarted 拿到的是清空状态后【重新读取】的行;双 trail 落 ChangeLog(INFO
     * "baseline rebuilt")+ 审计 PROJECT_CDC_REBASELINE。markCdcRunning 摘 ERROR 帽子
     * 必须在 ensureStarted 之前——致命 purge 停机后不摘帽子,ensureStarted 会静默跳过。
     */
    @Test
    void rebaselineRefusesDmLogMinerWhenRlogAppendLogicIsOneForAFanoutTarget()
            throws Exception {
        Project project = project();
        project.setEnabled(true);
        project.setSyncConfig("{\"captureStrategy\":\"LOGMINER_CDC\"}");
        DatabaseConfig source = source(DatabaseType.DM);
        SyncConfig config = new SyncConfig();
        config.setFanoutTargetDbIds(List.of(9L));
        when(contextFactory.parseConfig(project)).thenReturn(config);
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        java.sql.Statement st = org.mockito.Mockito.mock(java.sql.Statement.class);
        java.sql.ResultSet rs = org.mockito.Mockito.mock(java.sql.ResultSet.class);
        when(dataSourceManager.getConnection(source)).thenReturn(conn);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("V$DM_INI"))).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getString(1)).thenReturn("1");

        assertThatThrownBy(() -> service.rebaseline(1L))
                .isInstanceOf(DmRlogAppendLogicException.class)
                .hasMessage("error.cdc.dm.rlogAppendLogic");
        verify(cdcManager, never()).ensureStopped(anyLong());
        verify(positionStore, never()).delete(anyLong());
    }

    @Test
    void rebaselineRunsSequenceAndAudits() {
        Project stale = cdcProject("stale");
        Project fresh = cdcProject("fresh");
        when(projectRepository.findById(1L))
                .thenReturn(Optional.of(stale), Optional.of(fresh));

        assertThat(service.rebaseline(1L)).isTrue();

        InOrder sequence = inOrder(cdcManager, positionStore, stateWriter, taskStore);
        sequence.verify(cdcManager).ensureStopped(1L);
        sequence.verify(positionStore).delete(1L);
        sequence.verify(stateWriter).resetProject(1L);
        sequence.verify(taskStore).markCdcRunning(1L);
        sequence.verify(cdcManager).ensureStarted(same(fresh));

        ArgumentCaptor<ChangeLog> changeLog = ArgumentCaptor.forClass(ChangeLog.class);
        verify(changeLogRepository).save(changeLog.capture());
        assertThat(changeLog.getValue().getProjectId()).isEqualTo(1L);
        assertThat(changeLog.getValue().getObjectType()).isEqualTo(ObjectType.PROJECT);
        assertThat(changeLog.getValue().getChangeType()).isEqualTo(ChangeType.INFO);
        assertThat(changeLog.getValue().getDetails()).contains("baseline rebuilt");
        verify(auditService).record(eq(AuditAction.PROJECT_CDC_REBASELINE), anyString());
    }

    /**
     * 基线进行中重复点重建会把消费者再停一次、删掉新锚点，导致全量从头再来；只挡这个
     * 窗口，运行中的流（基线已完成）和 ERROR 恢复仍然允许重建。
     */
    @Test
    void aBaselineStillRunningIsRefusedBeforeAnyMutation() {
        Project running = cdcProject("running");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(running));
        CdcPosition anchor = new CdcPosition();
        anchor.setBinlogFile("binlog.000001");
        anchor.setBinlogPos(4L);
        when(positionStore.find(1L)).thenReturn(Optional.of(anchor));
        SyncTask task = new SyncTask();
        task.setStatus(TaskStatus.RUNNING);
        when(taskStore.find(1L)).thenReturn(Optional.of(task));

        assertThatThrownBy(() -> service.rebaseline(1L))
                .isInstanceOf(CdcNotHolderException.class)
                .hasMessage("error.cdc.rebaseline.inProgress");
        verify(cdcManager, never()).ensureStopped(1L);
        verify(positionStore, never()).delete(1L);
    }

    @Test
    void releaseSlotDropsTheSlotAndResetsABaselineForADisabledProject() throws Exception {
        Project project = stoppedCdcProject("pgslot");
        project.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        project.setSourceDbId(5L);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        DatabaseConfig source = new DatabaseConfig();
        source.setId(5L);
        source.setType(DatabaseType.POSTGRESQL);
        when(databaseConfigRepository.findById(5L)).thenReturn(Optional.of(source));
        ReflectionTestUtils.setField(service, "properties", new SyncProperties());
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        java.sql.Statement statement = org.mockito.Mockito.mock(java.sql.Statement.class);
        when(dataSourceManager.getConnection(source)).thenReturn(conn);
        when(conn.createStatement()).thenReturn(statement);
        java.sql.ResultSet owned = org.mockito.Mockito.mock(java.sql.ResultSet.class);
        when(owned.next()).thenReturn(true);
        when(owned.getBoolean(1)).thenReturn(true);
        when(statement.executeQuery(org.mockito.ArgumentMatchers.anyString()))
                .thenReturn(owned);

        service.releaseSlot(1L);

        verify(cdcManager).ensureStopped(1L);
        verify(stateWriter).resetProject(1L);
        verify(positionStore).delete(1L);
        verify(taskStore).markStoppedClearingResult(1L);
        verify(statement).execute(org.mockito.ArgumentMatchers.contains(
                "pg_drop_replication_slot('jync_1')"));
    }

    @Test
    void releaseSlotReportsPendingWhenTheSourceSlotCannotBeDropped() throws Exception {
        Project project = stoppedCdcProject("pgslot");
        project.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        project.setSourceDbId(5L);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        DatabaseConfig source = new DatabaseConfig();
        source.setId(5L);
        source.setType(DatabaseType.POSTGRESQL);
        when(databaseConfigRepository.findById(5L)).thenReturn(Optional.of(source));
        ReflectionTestUtils.setField(service, "properties", new SyncProperties());
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        java.sql.Statement statement = org.mockito.Mockito.mock(java.sql.Statement.class);
        when(dataSourceManager.getConnection(source)).thenReturn(conn);
        when(conn.createStatement()).thenReturn(statement);
        java.sql.ResultSet owned = org.mockito.Mockito.mock(java.sql.ResultSet.class);
        when(owned.next()).thenReturn(true);
        when(owned.getBoolean(1)).thenReturn(true);
        when(statement.executeQuery(org.mockito.ArgumentMatchers.anyString()))
                .thenReturn(owned);
        when(statement.execute(contains("pg_drop_replication_slot")))
                .thenThrow(new SQLException("replication slot is active", "55006"));

        CdcOperationsService.PgSlotRelease outcome = service.releaseSlot(1L);

        assertThat(outcome.released()).isFalse();
        assertThat(outcome.slotName()).isEqualTo("jync_1");
        // Local reset still happens so the next start rebuilds the baseline; the source
        // publication must survive while the old slot is still present.
        verify(positionStore).delete(1L);
        verify(stateWriter).resetProject(1L);
        verify(statement, never()).execute(contains("DROP PUBLICATION"));
    }

    @Test
    void releaseSlotRefusesAnEnabledTask() {
        Project project = cdcProject("pgslot");
        project.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> service.releaseSlot(1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.cdc.slot.release.requiresStopped");
        verify(cdcManager, never()).ensureStopped(1L);
    }

    @Test
    void rebaselineAlsoClearsPerTargetFanoutState() {
        Project stale = cdcProject("stale");
        Project fresh = cdcProject("fresh");
        when(projectRepository.findById(1L))
                .thenReturn(Optional.of(stale), Optional.of(fresh));
        com.qqmu.jync.service.fanout.FanoutProgressStore fanoutProgress =
                org.mockito.Mockito.mock(
                        com.qqmu.jync.service.fanout.FanoutProgressStore.class);
        com.qqmu.jync.service.fanout.FanoutPositionStore fanoutPosition =
                org.mockito.Mockito.mock(
                        com.qqmu.jync.service.fanout.FanoutPositionStore.class);
        ReflectionTestUtils.setField(service, "fanoutProgressStore", fanoutProgress);
        ReflectionTestUtils.setField(service, "fanoutPositionStore", fanoutPosition);

        service.rebaseline(1L);

        verify(fanoutProgress).deleteByProjectId(1L);
        verify(fanoutPosition).deleteByProjectId(1L);
    }

    /**
     * A rebuild must reset the source-side slot too. Left in place, it kept the stream at
     * the old confirmed position: the rebuilt baseline's replay hit the same poison
     * transaction again (observed live: six rebuilds, one 23505) and WAL stayed pinned.
     */
    @Test
    void rebaselineDropsThePgSlotBeforeTheFreshBaseline() throws SQLException {
        Project stale = cdcProject("stale");
        stale.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        stale.setSourceDbId(5L);
        Project fresh = cdcProject("fresh");
        fresh.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        fresh.setSourceDbId(5L);
        when(projectRepository.findById(1L))
                .thenReturn(Optional.of(stale), Optional.of(fresh));
        DatabaseConfig source = new DatabaseConfig();
        source.setId(5L);
        source.setType(DatabaseType.POSTGRESQL);
        when(databaseConfigRepository.findById(5L)).thenReturn(Optional.of(source));
        ReflectionTestUtils.setField(service, "properties", new SyncProperties());
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        java.sql.Statement statement = org.mockito.Mockito.mock(java.sql.Statement.class);
        when(dataSourceManager.getConnection(source)).thenReturn(conn);
        when(conn.createStatement()).thenReturn(statement);
        java.sql.ResultSet owned = org.mockito.Mockito.mock(java.sql.ResultSet.class);
        when(owned.next()).thenReturn(true);
        when(owned.getBoolean(1)).thenReturn(true);
        when(statement.executeQuery(org.mockito.ArgumentMatchers.anyString()))
                .thenReturn(owned);

        service.rebaseline(1L);

        InOrder sequence = inOrder(cdcManager, positionStore, statement, taskStore);
        sequence.verify(cdcManager).ensureStopped(1L);
        sequence.verify(positionStore).delete(1L);
        sequence.verify(statement).execute("SELECT pg_drop_replication_slot('jync_1')");
        sequence.verify(taskStore).markCdcRunning(1L);
    }

    @Test
    void rebaselineKeepsTheSlotWhenTheSourceIsUnreachable() throws Exception {
        Project stale = cdcProject("stale");
        stale.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        stale.setSourceDbId(5L);
        Project fresh = cdcProject("fresh");
        fresh.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        fresh.setSourceDbId(5L);
        when(projectRepository.findById(1L))
                .thenReturn(Optional.of(stale), Optional.of(fresh));
        DatabaseConfig source = new DatabaseConfig();
        source.setId(5L);
        when(databaseConfigRepository.findById(5L)).thenReturn(Optional.of(source));
        ReflectionTestUtils.setField(service, "properties", new SyncProperties());
        when(dataSourceManager.getConnection(source))
                .thenThrow(new SQLException("source unreachable"));

        // The local reset still commits: an unreachable source must not block the rebuild
        // (the old slot stays and the next stream resumes from it, as before).
        assertThat(service.rebaseline(1L)).isTrue();
        verify(positionStore).delete(1L);
        verify(cdcManager).ensureStarted(same(fresh));
    }

    /**
     * 重置已经落库(position/cursor/帽子都动过)之后消费者启动失败:不能让它变成一页
     * 500 —— 调用方既看不出「重置其实成功了」,也没有可翻译的提示。用独立异常携带
     * 固定的 i18n key,并把这次半成功写进 trail。
     */
    @Test
    void aFailedRestartAfterTheResetIsReportedAsAPartialOutcome() {
        Project stale = cdcProject("stale");
        Project fresh = cdcProject("fresh");
        when(projectRepository.findById(1L))
                .thenReturn(Optional.of(stale), Optional.of(fresh));
        doThrow(new IllegalStateException("source unreachable"))
                .when(cdcManager).ensureStarted(same(fresh));

        assertThatThrownBy(() -> service.rebaseline(1L))
                .isInstanceOf(CdcRestartFailedException.class)
                .hasMessage("error.cdc.rebaseline.restartFailed");

        // 破坏性的一半已经生效:位点删除、游标清空、帽子已摘,这些不能回滚也不能假装没发生
        verify(cdcManager).ensureStopped(1L);
        verify(positionStore).delete(1L);
        verify(stateWriter).resetProject(1L);
        verify(taskStore).markCdcRunning(1L);

        ArgumentCaptor<ChangeLog> changeLog = ArgumentCaptor.forClass(ChangeLog.class);
        verify(changeLogRepository).save(changeLog.capture());
        assertThat(changeLog.getValue().getChangeType()).isEqualTo(ChangeType.ERROR);
        assertThat(changeLog.getValue().getDetails()).contains("restart failed");
        verify(auditService).record(eq(AuditAction.PROJECT_CDC_REBASELINE), anyString());
    }

    @Test
    void resumeBaselineKeepsTheAnchorAndCheckpoints() {
        Project stale = cdcProject("stale");
        Project fresh = cdcProject("fresh");
        when(projectRepository.findById(1L))
                .thenReturn(Optional.of(stale), Optional.of(fresh));
        CdcPosition position = new CdcPosition();
        position.setProjectId(1L);
        position.setBaselineDone(false);
        when(positionStore.find(1L)).thenReturn(Optional.of(position));

        assertThat(service.resumeBaseline(1L)).isTrue();

        verify(cdcManager).ensureStopped(1L);
        verify(positionStore, never()).delete(1L);
        verify(stateWriter, never()).resetProject(1L);
        verify(taskStore).markCdcRunning(1L);
        verify(cdcManager).ensureStarted(same(fresh));
    }

    @Test
    void resumeBaselineRejectsACompletedOrMissingBaseline() {
        Project p = cdcProject("done");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(p));
        when(positionStore.find(1L)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.resumeBaseline(1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.project.cdc.resume.noPending");
    }

    /**
     * 停用任务上的重建基线只重置状态:清位点、清游标、摘 ERROR 帽(markStopped),
     * 不启动消费者。起点消费者会让巡检在 join 20 秒后打断全量,页面上还会同时出现
     * 「已停止」和「CDC 运行中 + 锁持有中」。基线留给启用后的 ensureStarted 执行
     * (无位点 → 全量)。双 trail 仍然要写:用户确实执行了一次重置。
     */
    @Test
    void rebaselineOnDisabledProjectClearsBaselineButDoesNotStart() {
        Project stale = stoppedCdcProject("stale");
        Project fresh = stoppedCdcProject("fresh");
        when(projectRepository.findById(1L))
                .thenReturn(Optional.of(stale), Optional.of(fresh));

        assertThat(service.rebaseline(1L)).isFalse();

        InOrder sequence = inOrder(cdcManager, positionStore, stateWriter, taskStore);
        sequence.verify(cdcManager).ensureStopped(1L);
        sequence.verify(positionStore).delete(1L);
        sequence.verify(stateWriter).resetProject(1L);
        sequence.verify(taskStore).markStoppedClearingResult(1L); // 摘帽、清旧错误文本,不置 RUNNING
        verify(taskStore, never()).markCdcRunning(1L);
        verify(cdcManager, never()).ensureStarted(any());

        ArgumentCaptor<ChangeLog> changeLog = ArgumentCaptor.forClass(ChangeLog.class);
        verify(changeLogRepository).save(changeLog.capture());
        assertThat(changeLog.getValue().getProjectId()).isEqualTo(1L);
        assertThat(changeLog.getValue().getChangeType()).isEqualTo(ChangeType.INFO);
        assertThat(changeLog.getValue().getDetails()).contains("baseline reset");
        verify(auditService).record(eq(AuditAction.PROJECT_CDC_REBASELINE), anyString());
    }

    /** Task 17 用例 5:非 CDC 项目 → IllegalArgumentException,manager 零交互。 */
    @Test
    void rebaselineRejectsPollingProject() {
        Project polling = new Project();
        polling.setId(1L);
        polling.setName("proj");
        polling.setSyncConfig(null);   // legacy row: no strategy = POLLING
        when(projectRepository.findById(1L)).thenReturn(Optional.of(polling));

        assertThatThrownBy(() -> service.rebaseline(1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.project.cdc.not.cdc");
        verifyNoInteractions(cdcManager, positionStore, stateWriter, taskStore,
                auditService, changeLogRepository);
    }

    // —— 终审 FIX 1:跨节点 holder 门。非持有者上 ensureStopped/ensureStarted 都是空转,
    // positionStore.delete 却会杀掉持有者的活位点行,API 还回 ok:true + 双 trail —— 假成功。
    // 门必须在任何变更之前拒绝,且一行 trail 都不许写。——

    /** FIX 1 用例 ①:本节点无消费者(statsFor null)且租约被另一 LIVE 节点持有 → 拒绝。 */
    @Test
    void rebaselineRefusedWhileLeaseHeldByAnotherLiveNode() {
        when(projectRepository.findById(1L)).thenReturn(Optional.of(cdcProject("proj")));
        when(lockService.isLeaseHeldByAnotherLiveOwner(1L)).thenReturn(true);

        assertThatThrownBy(() -> service.rebaseline(1L))
                .isInstanceOf(CdcNotHolderException.class)
                .hasMessage("cdc.rebaseline.not.holder");

        // 零变更:五连一步都没跑,持有者的位点行完好
        verify(cdcManager, never()).ensureStopped(anyLong());
        verify(cdcManager, never()).ensureStarted(any());
        verify(positionStore, never()).delete(anyLong());
        // 零 trail:假成功的 ChangeLog「baseline rebuilt」与审计绝不落库
        verifyNoInteractions(stateWriter, taskStore, auditService, changeLogRepository);
    }

    /** A drained process no-ops every ensureStarted; refuse before deleting the anchor. */
    @Test
    void rebaselineRefusedOnADrainingNodeBeforeAnyMutation() {
        when(projectRepository.findById(1L)).thenReturn(Optional.of(cdcProject("proj")));
        when(cdcManager.isDraining()).thenReturn(true);

        assertThatThrownBy(() -> service.rebaseline(1L))
                .isInstanceOf(CdcNotHolderException.class)
                .hasMessage("error.cdc.rebaseline.draining");

        verify(cdcManager, never()).ensureStopped(anyLong());
        verify(cdcManager, never()).ensureStarted(any());
        verify(positionStore, never()).delete(anyLong());
        verifyNoInteractions(stateWriter, taskStore, auditService, changeLogRepository);
    }

    /**
     * FIX 1 用例 ②:本节点就是持有者(注册表有消费者)→ 门放行,五连照常执行;
     * statsFor 非空即短路,租约查询根本不该发生(本地注册优先于租约行的任何说法)。
     */
    @Test
    void rebaselineProceedsOnTheHolderNode() {
        Project stale = cdcProject("stale");
        Project fresh = cdcProject("fresh");
        when(projectRepository.findById(1L))
                .thenReturn(Optional.of(stale), Optional.of(fresh));
        service.rebaseline(1L);

        verify(cdcManager).ensureStopped(1L);
        verify(positionStore).delete(1L);
        verify(cdcManager).ensureStarted(same(fresh));
        // The lease is always consulted now: a local registration can outlive its lease.
        verify(lockService).isLeaseHeldByAnotherLiveOwner(1L);
    }

    /**
     * FIX 1 用例 ③:无本地消费者但外来租约已失效/已释放(致命 park 的持有者在 finally
     * 里 lock.close(),或死节点的租约过了 TTL)→ 恢复路径必须放行:T15 purge IT 的服务层
     * 序列(delete → markCdcRunning → ensureStarted)就依赖它能在本节点执行。
     */
    @Test
    void rebaselineProceedsWhenForeignLeaseIsNotLive() {
        Project stale = cdcProject("stale");
        Project fresh = cdcProject("fresh");
        when(projectRepository.findById(1L))
                .thenReturn(Optional.of(stale), Optional.of(fresh));
        when(lockService.isLeaseHeldByAnotherLiveOwner(1L)).thenReturn(false);

        service.rebaseline(1L);

        verify(positionStore).delete(1L);
        verify(taskStore).markCdcRunning(1L);
        verify(cdcManager).ensureStarted(same(fresh));
        verify(auditService).record(eq(AuditAction.PROJECT_CDC_REBASELINE), anyString());
    }

    @Test
    void adoptionRecordsTheExternalDumpPositionAsACompletedBaseline() throws SQLException {
        Project project = project();
        project.setSyncConfig("{\"captureStrategy\":\"BINLOG_CDC\"}");
        source(DatabaseType.MYSQL);
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(List.of("orders")));
        when(contextFactory.parseConfig(project)).thenReturn(config);
        when(clientFactory.serverIdFor(1L)).thenReturn(612001L);
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        java.sql.Statement st = org.mockito.Mockito.mock(java.sql.Statement.class);
        java.sql.ResultSet rs = org.mockito.Mockito.mock(java.sql.ResultSet.class);
        when(dataSourceManager.getConnection(any())).thenReturn(conn);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery("SHOW BINARY LOGS")).thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getString(1)).thenReturn("mysql-bin.000123");
        when(rs.getLong(2)).thenReturn(4096L);

        service.adoptExternalBaseline(1L, " mysql-bin.000123 ", 2048L, null, null, null);

        verify(cdcManager).ensureStopped(1L);
        verify(positionStore).adoptExternalBaseline(1L, "mysql-bin.000123", 2048L, null,
                612001L, null, null, Set.of("orders"));
        verify(taskStore).markStoppedClearingResult(1L);
        verify(changeLogRepository).save(any(ChangeLog.class));
        verify(auditService).record(eq(AuditAction.PROJECT_CDC_REBASELINE), any());
        verify(baselineVerification).verifyAsync(1L);
    }

    @Test
    void backfillsTheScopeOfALegacyExternalBaselineWithoutMovingThePosition() {
        Project project = project();
        project.setSyncConfig("{\"captureStrategy\":\"BINLOG_CDC\"}");
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(List.of("orders")));
        when(contextFactory.parseConfig(project)).thenReturn(config);
        CdcPosition position = new CdcPosition();
        position.setProjectId(1L);
        position.setBaselineDone(true);
        when(positionStore.find(1L)).thenReturn(Optional.of(position));
        when(positionStore.backfillExternalBaselineScope(eq(1L), any())).thenReturn(true);

        service.backfillExternalBaselineScope(1L);

        verify(positionStore).backfillExternalBaselineScope(eq(1L),
                eq(java.util.Set.of("orders")));
        verify(baselineVerification).verifyAsync(1L);
        verify(auditService).record(eq(AuditAction.PROJECT_CDC_REBASELINE), any());
    }

    @Test
    void backfillRefusesAnOrdinaryBaselineWithoutAdoptionEvidence() {
        Project project = project();
        project.setSyncConfig("{\"captureStrategy\":\"BINLOG_CDC\"}");
        CdcPosition position = new CdcPosition();
        position.setProjectId(1L);
        position.setBaselineDone(true);
        when(positionStore.find(1L)).thenReturn(Optional.of(position));
        com.qqmu.jync.repository.AuditEventRepository events =
                org.mockito.Mockito.mock(com.qqmu.jync.repository.AuditEventRepository.class);
        when(events.findFirstByActionAndDetailContainingOrderByOccurredAtDesc(
                eq(AuditAction.PROJECT_CDC_REBASELINE), anyString()))
                .thenReturn(Optional.of(com.qqmu.jync.model.AuditEvent.of("admin",
                        AuditAction.PROJECT_CDC_REBASELINE,
                        "{audit.detail.cdcRebaseline}|1|@rebaseline:rebuilt")));
        ReflectionTestUtils.setField(service, "auditEvents", events);

        assertThatThrownBy(() -> service.backfillExternalBaselineScope(1L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.cdc.external.scopeNotEligible");
        verify(positionStore, never()).backfillExternalBaselineScope(anyLong(), any());
    }

    @Test
    void adoptionRejectsAGtidOlderThanTheSourceGtidPurged() throws SQLException {
        Project project = project();
        project.setSyncConfig("{\"captureStrategy\":\"BINLOG_CDC\"}");
        source(DatabaseType.MYSQL);
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(List.of("orders")));
        when(contextFactory.parseConfig(project)).thenReturn(config);
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        java.sql.Statement st = org.mockito.Mockito.mock(java.sql.Statement.class);
        when(dataSourceManager.getConnection(any())).thenReturn(conn);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(anyString())).thenAnswer(invocation -> {
            String sql = invocation.getArgument(0);
            java.sql.ResultSet rs = org.mockito.Mockito.mock(java.sql.ResultSet.class);
            if (sql.contains("SHOW BINARY LOGS")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getString(1)).thenReturn("mysql-bin.000123");
                when(rs.getLong(2)).thenReturn(4096L);
            } else if (sql.contains("gtid_executed")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getString(1)).thenReturn(
                        "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-200");
            } else if (sql.contains("gtid_purged")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getString(1)).thenReturn(
                        "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-100");
            }
            return rs;
        });

        assertThatThrownBy(() -> service.adoptExternalBaseline(1L, "mysql-bin.000123",
                2048L, "3E11FA47-71CA-11E1-9E33-C80AA9429562:101-150", null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.cdc.external.gtidPurged");
        verify(positionStore, never()).adoptExternalBaseline(anyLong(), any(), any(), any(),
                any(), any(), any(), any());
        verify(stateWriter, never()).resetProject(1L);
    }

    @Test
    void adoptionAcceptsAGtidThatCoversTheSourceGtidPurged() throws SQLException {
        Project project = project();
        project.setSyncConfig("{\"captureStrategy\":\"BINLOG_CDC\"}");
        source(DatabaseType.MYSQL);
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(List.of("orders")));
        when(contextFactory.parseConfig(project)).thenReturn(config);
        when(clientFactory.serverIdFor(1L)).thenReturn(612001L);
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        java.sql.Statement st = org.mockito.Mockito.mock(java.sql.Statement.class);
        when(dataSourceManager.getConnection(any())).thenReturn(conn);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(anyString())).thenAnswer(invocation -> {
            String sql = invocation.getArgument(0);
            java.sql.ResultSet rs = org.mockito.Mockito.mock(java.sql.ResultSet.class);
            if (sql.contains("SHOW BINARY LOGS")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getString(1)).thenReturn("mysql-bin.000123");
                when(rs.getLong(2)).thenReturn(4096L);
            } else if (sql.contains("gtid_executed")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getString(1)).thenReturn(
                        "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-200");
            } else if (sql.contains("gtid_purged")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getString(1)).thenReturn(
                        "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-100");
            }
            return rs;
        });

        service.adoptExternalBaseline(1L, "mysql-bin.000123", 2048L,
                "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-150", null, null);

        verify(positionStore).adoptExternalBaseline(1L, "mysql-bin.000123", 2048L,
                "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-150", 612001L, null, null,
                Set.of("orders"));
    }

    @Test
    void adoptionRefusesAFileTheSourceDoesNotList() throws SQLException {
        Project project = project();
        project.setSyncConfig("{\"captureStrategy\":\"BINLOG_CDC\"}");
        source(DatabaseType.MYSQL);
        when(contextFactory.parseConfig(project)).thenReturn(new SyncConfig());
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        java.sql.Statement st = org.mockito.Mockito.mock(java.sql.Statement.class);
        java.sql.ResultSet rs = org.mockito.Mockito.mock(java.sql.ResultSet.class);
        when(dataSourceManager.getConnection(any())).thenReturn(conn);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery("SHOW BINARY LOGS")).thenReturn(rs);
        when(rs.next()).thenReturn(false);

        assertThatThrownBy(() -> service.adoptExternalBaseline(
                1L, "mysql-bin.000999", 100L, null, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.cdc.external.fileMissing");
        verify(positionStore, never()).recordBaselineStart(anyLong(), anyString(), anyLong(),
                anyString(), anyLong());
        // A rejected position must leave the old resume state untouched.
        verify(stateWriter, never()).resetProject(1L);
    }

    @Test
    void adoptionAcceptsAPostgresLsn() throws SQLException {
        Project project = project();
        project.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        source(DatabaseType.POSTGRESQL);
        when(contextFactory.parseConfig(project)).thenReturn(new SyncConfig());
        stubPgCurrentLsn("0/16B6C60");

        service.adoptExternalBaseline(1L, null, null, null, " 0/16B6C50 ", null);

        verify(positionStore).adoptExternalBaseline(1L, null, null, null, null,
                "0/16B6C50", null, Set.of(CdcPosition.EXTERNAL_ALL_TABLES));
    }

    @Test
    void adoptionRejectsAPostgresLsnAheadOfTheSourceWal() throws SQLException {
        Project project = project();
        project.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        source(DatabaseType.POSTGRESQL);
        when(contextFactory.parseConfig(project)).thenReturn(new SyncConfig());
        stubPgCurrentLsn("0/16B6C40");

        assertThatThrownBy(() -> service.adoptExternalBaseline(1L, null, null, null,
                "0/16B6C50", null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.cdc.external.pgLsnFuture");
        verify(positionStore, never()).adoptExternalBaseline(anyLong(), any(), any(), any(),
                any(), any(), any(), any());
        verify(stateWriter, never()).resetProject(1L);
    }

    @Test
    void adoptionFallsBackToGaussDbConfirmedFlushSlotColumn() throws SQLException {
        Project project = project();
        project.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        source(DatabaseType.GAUSSDB);
        when(contextFactory.parseConfig(project)).thenReturn(new SyncConfig());
        ReflectionTestUtils.setField(service, "properties", new SyncProperties());
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        java.sql.Statement st = org.mockito.Mockito.mock(java.sql.Statement.class);
        when(dataSourceManager.getConnection(any())).thenReturn(conn);
        when(conn.getAutoCommit()).thenReturn(true);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(anyString())).thenAnswer(invocation -> {
            String sql = invocation.getArgument(0);
            java.sql.ResultSet rs = org.mockito.Mockito.mock(java.sql.ResultSet.class);
            if (sql.contains("pg_type")) {
                when(rs.next()).thenReturn(true);
                when(rs.getLong(1)).thenReturn(0L);
            } else if (sql.contains("pg_current_xlog_location")
                    || sql.contains("pg_current_wal_lsn")) {
                when(rs.next()).thenReturn(true);
                when(rs.getString(1)).thenReturn("0/16B6C60");
            } else {
                when(rs.next()).thenReturn(false);
            }
            return rs;
        });
        when(conn.prepareStatement(anyString())).thenAnswer(invocation -> {
            String sql = invocation.getArgument(0);
            if (sql.contains("confirmed_flush_lsn")) {
                throw new SQLException(
                        "column \"confirmed_flush_lsn\" does not exist", "42703");
            }
            java.sql.PreparedStatement ps = org.mockito.Mockito.mock(
                    java.sql.PreparedStatement.class);
            java.sql.ResultSet rs = org.mockito.Mockito.mock(java.sql.ResultSet.class);
            when(rs.next()).thenReturn(true);
            when(rs.getString(1)).thenReturn("0/16B6C00");
            when(rs.getString(2)).thenReturn("0/16B6C10");
            when(ps.executeQuery()).thenReturn(rs);
            return ps;
        });

        service.adoptExternalBaseline(1L, null, null, null, "0/16B6C50", null);

        verify(positionStore).adoptExternalBaseline(1L, null, null, null, null,
                "0/16B6C50", null, Set.of(CdcPosition.EXTERNAL_ALL_TABLES));
    }

    private void stubPgCurrentLsn(String current) throws SQLException {
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        java.sql.Statement st = org.mockito.Mockito.mock(java.sql.Statement.class);
        when(dataSourceManager.getConnection(any())).thenReturn(conn);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(anyString())).thenAnswer(invocation -> {
            String sql = invocation.getArgument(0);
            java.sql.ResultSet rs = org.mockito.Mockito.mock(java.sql.ResultSet.class);
            if (sql.contains("pg_type")) {
                when(rs.next()).thenReturn(true);
                when(rs.getLong(1)).thenReturn(1L);
            } else if (sql.contains("pg_current_wal_lsn")
                    || sql.contains("pg_current_xlog_location")) {
                when(rs.next()).thenReturn(true);
                when(rs.getString(1)).thenReturn(current);
            } else {
                when(rs.next()).thenReturn(false);
            }
            return rs;
        });
    }

    @Test
    void adoptionAcceptsADmScnUpToTheOnlineRedoLsn() throws SQLException {
        Project project = project();
        project.setSyncConfig("{\"captureStrategy\":\"LOGMINER_CDC\"}");
        source(DatabaseType.DM);
        when(contextFactory.parseConfig(project)).thenReturn(new SyncConfig());
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        java.sql.Statement st = org.mockito.Mockito.mock(java.sql.Statement.class);
        when(dataSourceManager.getConnection(any())).thenReturn(conn);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(anyString())).thenAnswer(invocation -> {
            String sql = invocation.getArgument(0);
            if (sql.contains("CURRENT_SCN")) {
                throw new SQLException("invalid column CURRENT_SCN");
            }
            java.sql.ResultSet rs = org.mockito.Mockito.mock(java.sql.ResultSet.class);
            if (sql.contains("V$RLOGFILE")) {
                when(rs.next()).thenReturn(true, false);
            } else if (sql.contains("MIN(FIRST_CHANGE#)")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getLong(1)).thenReturn(100L);
            } else if (sql.contains("MAX(NEXT_CHANGE#)")) {
                // Archive high-water lags the online redo: 800 is valid (online = 900).
                when(rs.next()).thenReturn(true, false);
                when(rs.getLong(1)).thenReturn(500L);
            } else if (sql.contains("MAX(FILE_LSN)")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getLong(1)).thenReturn(900L);
            }
            return rs;
        });

        service.adoptExternalBaseline(1L, null, null, null, null, 800L);

        verify(positionStore).adoptExternalBaseline(1L, null, null, null, null, null,
                800L, Set.of(CdcPosition.EXTERNAL_ALL_TABLES));
    }

    @Test
    void adoptionCanonicalisesASqlServerLsn() throws SQLException {
        Project project = project();
        project.setSyncConfig("{\"captureStrategy\":\"SQLSERVER_CDC\"}");
        source(DatabaseType.SQLSERVER);
        when(contextFactory.parseConfig(project)).thenReturn(new SyncConfig());
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        java.sql.Statement st = org.mockito.Mockito.mock(java.sql.Statement.class);
        java.sql.ResultSet rs = org.mockito.Mockito.mock(java.sql.ResultSet.class);
        when(dataSourceManager.getConnection(any())).thenReturn(conn);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(org.mockito.ArgumentMatchers.contains("cdc.change_tables")))
                .thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getString(1)).thenReturn("ORDERS");
        when(rs.getString(2)).thenReturn("dbo_ORDERS");
        when(rs.getString(3)).thenReturn("0x0000002a43d7e1a00000");
        java.sql.PreparedStatement minPs = org.mockito.Mockito.mock(
                java.sql.PreparedStatement.class);
        when(conn.prepareStatement(org.mockito.ArgumentMatchers.contains("fn_cdc_get_min_lsn")))
                .thenReturn(minPs);
        java.sql.ResultSet min = org.mockito.Mockito.mock(java.sql.ResultSet.class);
        when(minPs.executeQuery()).thenReturn(min);
        when(min.next()).thenReturn(true);
        when(min.getString(1)).thenReturn("0x0000002a43d7e1a00000");
        java.sql.ResultSet max = org.mockito.Mockito.mock(java.sql.ResultSet.class);
        when(st.executeQuery(org.mockito.ArgumentMatchers.contains("fn_cdc_get_max_lsn")))
                .thenReturn(max);
        when(max.next()).thenReturn(true);
        when(max.getString(1)).thenReturn("0x0000002a43d7e1a50031");

        service.adoptExternalBaseline(1L, null, null, null, "0000002A43D7E1A50030", null);

        verify(positionStore).adoptExternalBaseline(1L, null, null, null, null,
                "0x0000002a43d7e1a50030", null, Set.of(CdcPosition.EXTERNAL_ALL_TABLES));
    }

    @Test
    void adoptionRejectsASqlServerCaptureInstanceCreatedAfterTheDumpPosition()
            throws SQLException {
        Project project = project();
        project.setSyncConfig("{\"captureStrategy\":\"SQLSERVER_CDC\"}");
        source(DatabaseType.SQLSERVER);
        when(contextFactory.parseConfig(project)).thenReturn(new SyncConfig());
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        java.sql.Statement st = org.mockito.Mockito.mock(java.sql.Statement.class);
        java.sql.ResultSet rs = org.mockito.Mockito.mock(java.sql.ResultSet.class);
        when(dataSourceManager.getConnection(any())).thenReturn(conn);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(org.mockito.ArgumentMatchers.contains("cdc.change_tables")))
                .thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getString(1)).thenReturn("ORDERS");
        when(rs.getString(2)).thenReturn("dbo_ORDERS");
        when(rs.getString(3)).thenReturn("0x0000002a43d7e1a50040");

        assertThatThrownBy(() -> service.adoptExternalBaseline(1L, null, null, null,
                "0000002A43D7E1A50030", null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.cdc.external.sqlserverCaptureNotAtPosition");
        verify(positionStore, never()).adoptExternalBaseline(anyLong(), any(), any(), any(),
                any(), any(), any(), any());
    }

    @Test
    void adoptionRejectsASqlServerLsnOlderThanTheCapturedChanges() throws SQLException {
        Project project = project();
        project.setSyncConfig("{\"captureStrategy\":\"SQLSERVER_CDC\"}");
        source(DatabaseType.SQLSERVER);
        when(contextFactory.parseConfig(project)).thenReturn(new SyncConfig());
        Connection conn = org.mockito.Mockito.mock(Connection.class);
        java.sql.Statement st = org.mockito.Mockito.mock(java.sql.Statement.class);
        java.sql.ResultSet rs = org.mockito.Mockito.mock(java.sql.ResultSet.class);
        when(dataSourceManager.getConnection(any())).thenReturn(conn);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(org.mockito.ArgumentMatchers.contains("cdc.change_tables")))
                .thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getString(1)).thenReturn("ORDERS");
        when(rs.getString(2)).thenReturn("dbo_ORDERS");
        when(rs.getString(3)).thenReturn("0x0000002a43d7e1a00000");
        java.sql.PreparedStatement minPs = org.mockito.Mockito.mock(
                java.sql.PreparedStatement.class);
        when(conn.prepareStatement(org.mockito.ArgumentMatchers.contains("fn_cdc_get_min_lsn")))
                .thenReturn(minPs);
        java.sql.ResultSet min = org.mockito.Mockito.mock(java.sql.ResultSet.class);
        when(minPs.executeQuery()).thenReturn(min);
        when(min.next()).thenReturn(true);
        when(min.getString(1)).thenReturn("0x0000002a43d7e1a50040");

        assertThatThrownBy(() -> service.adoptExternalBaseline(1L, null, null, null,
                "0000002A43D7E1A50030", null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.cdc.external.sqlserverLsnPurged");
        verify(positionStore, never()).adoptExternalBaseline(anyLong(), any(), any(), any(),
                any(), any(), any(), any());
        verify(stateWriter, never()).resetProject(1L);
    }

    @Test
    void rebaselineRefusesWhenAnotherNodeGrabsTheLeaseBeforeTheReset() {
        Project stale = cdcProject("stale");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(stale));
        when(lockService.tryAcquireForDaemon(eq(1L), anyLong())).thenReturn(null);

        assertThatThrownBy(() -> service.rebaseline(1L))
                .isInstanceOf(CdcNotHolderException.class)
                .hasMessage("cdc.rebaseline.not.holder");
        verify(positionStore, never()).delete(anyLong());
        verify(cdcManager, never()).ensureStarted(any());
    }


    @Test
    void findPgSlotPurgeProjectIdsReturnsOnlyParkedPgCdcProjects() {
        SyncTask purgedPg = new SyncTask();
        purgedPg.setProjectId(1L);
        purgedPg.setStatus(TaskStatus.ERROR);
        purgedPg.setLastSyncResult("PURGED: PG cdc purge: replication slot 'jync_1' no longer exists");
        SyncTask purgedMysql = new SyncTask();
        purgedMysql.setProjectId(2L);
        purgedMysql.setStatus(TaskStatus.ERROR);
        purgedMysql.setLastSyncResult("PURGED: mysql binlog purged");
        SyncTask otherError = new SyncTask();
        otherError.setProjectId(3L);
        otherError.setStatus(TaskStatus.ERROR);
        otherError.setLastSyncResult("AUTH_FAILURE: access denied");
        when(taskStore.findByStatus(TaskStatus.ERROR))
                .thenReturn(List.of(otherError, purgedMysql, purgedPg));
        Project pg = cdcProject("pg");
        pg.setId(1L);
        pg.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(pg));
        assertThat(service.findPgSlotPurgeProjectIds()).containsExactly(1L);
    }
}
