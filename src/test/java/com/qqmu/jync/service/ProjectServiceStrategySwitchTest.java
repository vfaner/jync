package com.qqmu.jync.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.SyncProgressRepository;
import com.qqmu.jync.service.projection.redis.RedisProjectionPolicy;
import com.qqmu.jync.service.cdc.CdcConsumerManager;
import com.qqmu.jync.service.cdc.CdcPositionStore;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.metadata.MetadataReaderFactory;
import com.qqmu.jync.service.metadata.MetadataSnapshotService;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncScheduler;
import com.qqmu.jync.service.task.SyncTaskRunner;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * C2 切换全流程。搭法照抄 ProjectServiceTest(@ExtendWith(MockitoExtension) + 全 @Mock);
 * 事务 synchronization 不活跃时 afterCommit 副作用同步执行(对照既有
 * aValidCronExpressionIsAccepted 直接 verify(scheduler) 的先例),测试无需手工触发。
 *
 * <p>与任务书草案的两处机械偏差(现实优先):①ProjectService 构造在 Task 13 后已是 16 参
 * (CdcConsumerManager 已注入),本任务只追加 stateWriter/positionStore 两个,共 18 参;
 * ②switchToCdcOnNonMysqlRejected 在任何序列化/落库之前就抛出,helper 里
 * serializeConfig/save 两条桩对该用例不可达,STRICT_STUBS 下须 lenient()。
 */
@ExtendWith(MockitoExtension.class)
class ProjectServiceStrategySwitchTest {

    @Mock private ProjectRepository projectRepository;
    @Mock private DatabaseConfigRepository databaseConfigRepository;
    @Mock private SyncProgressRepository progressRepository;
    @Mock private ChangeLogRepository changeLogRepository;
    @Mock private com.qqmu.jync.repository.ChunkCheckpointRepository checkpointRepository;
    @Mock private DataSourceManager dataSourceManager;
    @Mock private MetadataReaderFactory readerFactory;
    @Mock private MetadataSnapshotService snapshotService;
    @Mock private SyncContextFactory contextFactory;
    @Mock private SyncScheduler scheduler;
    @Mock private SyncTaskRunner taskRunner;
    @Mock private SyncTaskStore taskStore;
    @Mock private SyncEngine syncEngine;
    @Mock private SyncLockService lockService;
    @Mock private AdminAuditService auditService;
    @Mock private CdcConsumerManager cdcManager;
    @Mock private SyncStateWriter stateWriter;
    @Mock private CdcPositionStore positionStore;
    @Mock private com.qqmu.jync.repository.TaskMetricSampleRepository taskMetricSampleRepository;
    @Mock private com.qqmu.jync.repository.AlertStateRepository alertStateRepository;

    private ProjectService service;

    @BeforeEach
    void setUp() {
        service = new ProjectService(projectRepository, databaseConfigRepository,
                progressRepository, changeLogRepository, checkpointRepository, dataSourceManager,
                readerFactory, snapshotService, contextFactory, scheduler, taskRunner, taskStore,
                syncEngine, lockService, auditService, cdcManager, stateWriter, positionStore,
                taskMetricSampleRepository, alertStateRepository,
                new com.qqmu.jync.config.SyncProperties(),
                mock(RedisProjectionPolicy.class));
    }

    private Project mysqlProject(String currentStrategyJson) {
        Project p = new Project();
        p.setId(1L);
        p.setName("proj");
        p.setSourceDbId(5L);
        p.setEnabled(true);
        p.setSyncConfig(currentStrategyJson);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(p));
        DatabaseConfig source = new DatabaseConfig();
        source.setType(DatabaseType.MYSQL);
        when(databaseConfigRepository.findById(5L)).thenReturn(Optional.of(source));
        // lenient:非 MySQL 拒绝用例在序列化与落库之前就抛出,这两条桩对它不可达。
        lenient().when(contextFactory.serializeConfig(any())).thenReturn("{\"captureStrategy\":\"NEW\"}");
        lenient().when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        return p;
    }

    /** Same shape as {@link #mysqlProject}, with a PostgreSQL source (PG logical CDC's family). */
    private Project pgProject(String currentStrategyJson) {
        Project p = new Project();
        p.setId(1L);
        p.setName("proj");
        p.setSourceDbId(5L);
        p.setEnabled(true);
        p.setSyncConfig(currentStrategyJson);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(p));
        DatabaseConfig source = new DatabaseConfig();
        source.setType(DatabaseType.POSTGRESQL);
        when(databaseConfigRepository.findById(5L)).thenReturn(Optional.of(source));
        lenient().when(contextFactory.serializeConfig(any())).thenReturn("{\"captureStrategy\":\"NEW\"}");
        lenient().when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        return p;
    }

    @Test
    void switchToCdcOnNonMysqlRejected() {
        mysqlProject("{\"captureStrategy\":\"POLLING\"}");
        DatabaseConfig pg = new DatabaseConfig();
        pg.setType(DatabaseType.POSTGRESQL);
        when(databaseConfigRepository.findById(5L)).thenReturn(Optional.of(pg));

        assertThatThrownBy(() -> service.saveConfig(1L, new SyncConfig(), "BINLOG_CDC", AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.project.cdc.not.mysql");
        verify(projectRepository, never()).save(any());   // 配置不落库
        verify(cdcManager, never()).ensureStarted(any());
    }

    @Test
    void switchPollingToCdcRunsFullC2Sequence() {
        mysqlProject("{\"captureStrategy\":\"POLLING\"}");

        service.saveConfig(1L, new SyncConfig(), "BINLOG_CDC", AccessGuard.system());

        InOrder order = inOrder(scheduler, stateWriter, positionStore, taskStore, cdcManager);
        // 先 join 再删位点。启用状态下也一样:停用分支早就有这一步(见下一个用例),启用
        // 分支却直接删——本节点若还残留该项目的消费者(上一个启动的线程正在退场),
        // 它在停机路径里会把位点重新写回去,刚删的行就又出现了。基线锚点因此是旧的,
        // 全量不再重跑。日志级策略之间互切时更严重:旧消费者仍注册着,ensureStarted
        // 的幂等早退会让新引擎永远起不来,整条流还停在旧策略上。
        order.verify(cdcManager).ensureStopped(1L);
        order.verify(scheduler).unschedule(1L);
        order.verify(stateWriter).clearCursor(1L);
        order.verify(positionStore).delete(1L);
        order.verify(taskStore).markCdcRunning(1L);       // 摘旧 ERROR 帽子
        order.verify(cdcManager).ensureStarted(any());
        verify(auditService).record(eq(AuditAction.PROJECT_CAPTURE_SWITCH),
                contains("@strategy:POLLING"));
        verify(auditService).record(eq(AuditAction.PROJECT_CAPTURE_SWITCH),
                contains("@strategy:BINLOG_CDC"));
    }

    /**
     * 停用任务切到 CDC 只做重置,不启动消费者。批量创建正是走这条路:新任务一律 enabled=false,
     * saveConfig 的旧策略是 POLLING,被判定为切换后若照旧 ensureStarted,这些"应当从未启动"的
     * 任务会立刻跑全量,直到巡检(最多 10 秒)把它们停掉——期间已可能往目标库写入,页面还会
     * 同时显示"已停止"和"CDC 运行中"。基线留给启用后的 start() 执行(无位点 → 全量)。
     */
    @Test
    void switchToCdcOnStoppedProjectResetsWithoutStartingTheConsumer() {
        Project project = mysqlProject("{\"captureStrategy\":\"POLLING\"}");
        project.setEnabled(false);

        service.saveConfig(1L, new SyncConfig(), "BINLOG_CDC", AccessGuard.system());

        InOrder order = inOrder(scheduler, stateWriter, positionStore, taskStore, cdcManager);
        // 本节点可能还残留刚被停用的旧消费者:必须先 join 再删位点,否则它停机时会把
        // 位点重新写回去,重置就白做了。
        order.verify(cdcManager).ensureStopped(1L);
        order.verify(scheduler).unschedule(1L);
        order.verify(stateWriter).clearCursor(1L);
        order.verify(positionStore).delete(1L);
        order.verify(taskStore).markStoppedClearingResult(1L); // 摘帽、清旧错误文本,不置 RUNNING
        verify(taskStore, never()).markCdcRunning(anyLong());
        verify(cdcManager, never()).ensureStarted(any());
        verify(auditService).record(eq(AuditAction.PROJECT_CAPTURE_SWITCH),
                contains("@strategy:POLLING"));
        verify(auditService).record(eq(AuditAction.PROJECT_CAPTURE_SWITCH),
                contains("@strategy:BINLOG_CDC"));
    }

    @Test
    void switchCdcToPollingStopsConsumerAndKeepsPosition() {
        mysqlProject("{\"captureStrategy\":\"BINLOG_CDC\"}");

        service.saveConfig(1L, new SyncConfig(), "POLLING", AccessGuard.system());

        InOrder order = inOrder(cdcManager, stateWriter, scheduler);
        order.verify(cdcManager).ensureStopped(1L);       // 先停流(同步 join)
        order.verify(stateWriter).clearCursor(1L);        // 游标重新解析
        order.verify(scheduler).reschedule(any());
        verify(positionStore, never()).delete(anyLong()); // C2:CDC→轮询保留位点
        verify(auditService).record(eq(AuditAction.PROJECT_CAPTURE_SWITCH),
                contains("@strategy:BINLOG_CDC"));
        verify(auditService).record(eq(AuditAction.PROJECT_CAPTURE_SWITCH),
                contains("@strategy:POLLING"));
    }

    /**
     * PG 逻辑槽是源库上的持久对象:切走策略后没有消费者再来,槽却会让源库无限保留
     * WAL,直到磁盘写满(整库不可用)。删除任务早已释放(P0-5);「切走」曾经不释放 ——
     * 槽子留在源库里,页面上再也看不到这个任务,谁也不会去手工 drop。
     */
    @Test
    void switchingAwayFromPgLogicalReleasesTheSlotOnTheSource() throws Exception {
        pgProject("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet owned = mock(ResultSet.class);
        when(owned.next()).thenReturn(true);
        when(owned.getBoolean(1)).thenReturn(true);
        when(st.executeQuery(anyString())).thenReturn(owned);
        when(dataSourceManager.getConnection(any())).thenReturn(conn);

        service.saveConfig(1L, new SyncConfig(), "POLLING", AccessGuard.system());

        // 顺序要紧:槽是 active 时 DROP 会被服务器拒(55006),必须先停消费者。
        InOrder order = inOrder(cdcManager, st);
        order.verify(cdcManager).ensureStopped(1L);
        order.verify(st).execute(contains("pg_drop_replication_slot('jync_1')"));
        verify(conn).close();                             // 用完即还,不占源库连接
    }

    /** 非 PG 的策略切换一律不碰源库:一个多余的全新连接也是多余的风险。 */
    @Test
    void switchingBinlogAwayNeverTouchesTheSource() throws Exception {
        mysqlProject("{\"captureStrategy\":\"BINLOG_CDC\"}");

        service.saveConfig(1L, new SyncConfig(), "POLLING", AccessGuard.system());

        verify(dataSourceManager, never()).getConnection(any());
    }

    @Test
    void sameStrategySaveDoesNotTriggerSwitchSideEffects() {
        mysqlProject("{\"captureStrategy\":\"POLLING\"}");

        service.saveConfig(1L, new SyncConfig(), "POLLING", AccessGuard.system());

        verify(cdcManager, never()).ensureStarted(any());
        verify(cdcManager, never()).ensureStopped(anyLong());
        verify(positionStore, never()).delete(anyLong());
        verify(stateWriter, never()).clearCursor(anyLong());
        verify(scheduler).reschedule(any());              // 既有保存路径不变
    }

    @Test
    void pollingSubmitOnAKafkaTargetPersistsLogCdcWithoutStoppingIt() {
        Project project = mysqlProject("{\"captureStrategy\":\"BINLOG_CDC\"}");
        project.setTargetKind(com.qqmu.jync.model.SyncTargetKind.KAFKA);
        project.setTargetKafkaId(9L);

        service.saveConfig(1L, new SyncConfig(), "POLLING", AccessGuard.system());

        // applyTargetPolicy coerces POLLING to BINLOG_CDC; the old raw-request comparison
        // treated this as a real switch and stopped CDC / scheduled polling instead.
        verify(cdcManager, never()).ensureStopped(anyLong());
        verify(cdcManager, never()).ensureStarted(any());
        verify(auditService, never()).record(eq(AuditAction.PROJECT_CAPTURE_SWITCH), any());
        org.mockito.ArgumentCaptor<SyncConfig> saved =
                org.mockito.ArgumentCaptor.forClass(SyncConfig.class);
        verify(contextFactory).serializeConfig(saved.capture());
        assertThat(saved.getValue().getCaptureStrategyOrDefault())
                .isEqualTo(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);
    }

    @Test
    void unknownJsonFieldDoesNotFakeStrategySwitch() {
        // 钉住 parseStrategy 与 CdcConsumerManager#strategyOf 对“未知字段”的端到端一致:
        // 未来版本写下的行(或手工改过的行)带未知字段时,两边都必须读出 BINLOG_CDC——
        // 否则一次“未改策略”的保存会被误判为 POLLING→BINLOG_CDC 切换,误发整个前向
        // C2 序列(删位点、重基线、假审计)。宽容度现有双保险(SyncConfig 带
        // @JsonIgnoreProperties(ignoreUnknown=true);两处 mapper 又都关了
        // FAIL_ON_UNKNOWN_PROPERTIES),本用例防止任何一层将来退化。
        mysqlProject("{\"captureStrategy\":\"BINLOG_CDC\",\"futureFlag\":true}");

        service.saveConfig(1L, new SyncConfig(), "BINLOG_CDC", AccessGuard.system());

        verify(positionStore, never()).delete(anyLong());
        verify(taskStore, never()).markCdcRunning(anyLong());
        verify(cdcManager, never()).ensureStarted(any());
        verify(auditService, never()).record(eq(AuditAction.PROJECT_CAPTURE_SWITCH), any());
        verify(scheduler).reschedule(any());              // 同策略:只走既有重排路径
    }
}
