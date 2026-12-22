package com.qqmu.jync.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.dto.ChunkCheckpointTableRow;
import com.qqmu.jync.dto.ProgressStatusRow;
import com.qqmu.jync.model.SyncTask;
import com.qqmu.jync.model.TaskStatus;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.SyncProgressRepository;
import com.qqmu.jync.model.RedisTarget;
import com.qqmu.jync.service.projection.redis.RedisProjectionPolicy;
import com.qqmu.jync.service.cdc.LogCapture;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.metadata.MetadataReaderFactory;
import com.qqmu.jync.service.metadata.MetadataSnapshotService;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncScheduler;
import com.qqmu.jync.service.task.SyncTaskRunner;
import com.qqmu.jync.service.task.SyncTaskStore;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

/**
 * The guards ProjectService keeps between the UI and Quartz/JPA.
 *
 * <p>Mockito rather than {@code @DataJpaTest}: what matters here is what the service refuses
 * to persist and what it copies back onto the entity before saving, and the scheduling and
 * sync collaborators would all need stubbing regardless of how the repository is provided.
 */
@ExtendWith(MockitoExtension.class)
class ProjectServiceTest {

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
    @Mock private com.qqmu.jync.service.cdc.CdcConsumerManager cdcManager;
    @Mock private com.qqmu.jync.service.sync.SyncStateWriter stateWriter;
    @Mock private com.qqmu.jync.service.cdc.CdcPositionStore positionStore;
    @Mock private com.qqmu.jync.repository.TaskMetricSampleRepository taskMetricSampleRepository;
    @Mock private com.qqmu.jync.repository.AlertStateRepository alertStateRepository;
    @Mock private RedisProjectionPolicy redisPolicy;

    private final com.qqmu.jync.config.SyncProperties properties =
            new com.qqmu.jync.config.SyncProperties();

    private ProjectService service;

    @BeforeEach
    void setUp() {
        service = new ProjectService(projectRepository, databaseConfigRepository,
                progressRepository, changeLogRepository, checkpointRepository, dataSourceManager,
                readerFactory, snapshotService, contextFactory, scheduler, taskRunner, taskStore,
                syncEngine, lockService, auditService, cdcManager, stateWriter, positionStore,
                taskMetricSampleRepository, alertStateRepository, properties, redisPolicy);
    }

    private Project project(Long id) {
        Project p = new Project();
        p.setId(id);
        p.setName("proj");
        return p;
    }

    /** Stubs the per-table checkpoint summary the status panel reads. */
    private void stubCheckpoints(ChunkCheckpointTableRow... rows) {
        when(checkpointRepository.findTableSummariesByProjectId(eq(1L),
                eq(com.qqmu.jync.model.ChunkCheckpoint.STATUS_CHUNK),
                eq(com.qqmu.jync.model.ChunkCheckpoint.STATUS_RANGE_DONE),
                eq(com.qqmu.jync.model.ChunkCheckpoint.STATUS_KEYLESS_CHUNK)))
                .thenReturn(java.util.List.of(rows));
    }

    private static ChunkCheckpointTableRow summary(String table, long chunks, long rangesDone,
                                                   long keyedRows, int keylessRows,
                                                   Instant updatedAt, int maxRange) {
        return new ChunkCheckpointTableRow(table, chunks, rangesDone, keyedRows, keylessRows,
                updatedAt, maxRange);
    }

    // --- full-load progress (A5 UI panel) -------------------------------------------------

    @Test
    void fullLoadProgressGroupsCheckpointsPerTableAndCountsRanges() {
        java.time.Instant now = java.time.Instant.now();
        stubCheckpoints(
                summary("A", 2, 0, 4, 0, now, 0),
                summary("B", 1, 1, 2, 0, now, 1));

        java.util.Map<String, ProjectService.FullLoadProgress> progress =
                service.findFullLoadProgress(1L);

        assertThat(progress).containsOnlyKeys("A", "B");
        assertThat(progress.get("A").getChunksDone()).isEqualTo(2);
        assertThat(progress.get("A").getRowsCopied()).isEqualTo(4);
        assertThat(progress.get("A").getLastUpdatedAt()).isNotNull();
        assertThat(progress.get("A").isParallel()).isFalse();
        assertThat(progress.get("B").isParallel()).isTrue();
        assertThat(progress.get("B").getRangesDone()).isEqualTo(1);
        assertThat(progress.get("B").getChunksDone()).isEqualTo(1);
    }

    @Test
    void theKeylessWalkMarkerIsNotCountedAsACommittedChunk() {
        // The keyless walk writes a marker (chunk index -1) before its first page so a crash
        // there is not read as a target somebody else filled. The repository query filters
        // that marker out (see ChunkCheckpointSummaryTest); this checks that the remaining
        // cumulative offset is reported as-is rather than summed.
        stubCheckpoints(summary("EVENTS", 1, 0, 0, 2, java.time.Instant.now(), 0));

        java.util.Map<String, ProjectService.FullLoadProgress> progress =
                service.findFullLoadProgress(1L);

        assertThat(progress).containsOnlyKeys("EVENTS");
        assertThat(progress.get("EVENTS").getChunksDone()).isEqualTo(1);
        // rowsCopied is cumulative for a keyless walk, not a per-page count.
        assertThat(progress.get("EVENTS").getRowsCopied()).isEqualTo(2);
    }

    @Test
    void checkpointRowsUnderDifferentSpellingsOfTheSameTableAreMerged() {
        // The status view matches table names case-insensitively; two checkpoint spellings
        // must not become two entries (the summary would count the rows twice while the
        // table row showed only one entry).
        java.time.Instant now = java.time.Instant.now();
        stubCheckpoints(
                summary("ItEmS", 1, 0, 5, 0, now, 0),
                summary("ITEMS", 1, 0, 7, 0, now, 0));

        java.util.Map<String, ProjectService.FullLoadProgress> progress =
                service.findFullLoadProgress(1L);

        assertThat(progress).hasSize(1);
        assertThat(progress.values().iterator().next().getRowsCopied()).isEqualTo(12);
    }

    @Test
    void fullLoadProgressIsEmptyWhenNoLoadIsInFlight() {
        stubCheckpoints();

        assertThat(service.findFullLoadProgress(1L)).isEmpty();
    }

    @Test
    void liveStreamedLoadRowsAppearBeforeAnyCheckpointExists() {
        Project project = project(1L);
        project.setOwnerUsername("admin");
        project.setEnabled(true);
        SyncConfig cdc = new SyncConfig();
        cdc.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);
        cdc.setTables(new java.util.LinkedHashSet<>(java.util.List.of("ORDERS")));
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(taskStore.find(1L)).thenReturn(Optional.empty());
        when(progressRepository.findStatusRowsByProjectId(1L,
                com.qqmu.jync.model.ObjectType.TABLE)).thenReturn(java.util.List.of(
                new ProgressStatusRow("ORDERS", false, 0L, null, null, null, null, null,
                        10_000L, null)));
        stubCheckpoints();
        com.qqmu.jync.service.sync.FullLoadActivity.enterStream(1L, "ORDERS");
        try {
            com.qqmu.jync.service.sync.FullLoadActivity.recordStreamRows(2_500);

            java.util.Map<String, ProjectService.FullLoadProgress> progress =
                    service.findFullLoadProgress(1L);
            assertThat(progress).containsOnlyKeys("ORDERS");
            assertThat(progress.get("ORDERS").getRowsCopied()).isEqualTo(2_500);
            assertThat(progress.get("ORDERS").getLastUpdatedAt()).isNotNull();

            ProjectService.TableSyncStatus status = service.findTableSyncStatuses(1L, cdc).get(0);
            assertThat(status.state()).isEqualTo(ProjectService.SyncState.IN_PROGRESS);
            assertThat(status.rowsSyncedTotal()).isEqualTo(2_500);
            assertThat(status.lastSyncTime()).isNotNull();
            assertThat(status.fullLoadPercent()).isEqualTo(25);
        } finally {
            com.qqmu.jync.service.sync.FullLoadActivity.end(1L, "ORDERS");
            com.qqmu.jync.service.sync.FullLoadActivity.removeLive(1L, "ORDERS");
        }
    }

    // --- cron pre-validation -------------------------------------------------------------

    @Test
    void aValidCronExpressionIsAccepted() {
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project(1L)));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        SyncConfig config = new SyncConfig();
        config.setCronExpression("0 0/30 * * * ?");

        assertThatCode(() -> service.saveConfig(1L, config, AccessGuard.system())).doesNotThrowAnyException();
        verify(scheduler).reschedule(any());
    }

    @Test
    void anInvalidCronExpressionIsRejectedBeforeAnythingIsPersisted() {
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project(1L)));

        SyncConfig config = new SyncConfig();
        config.setCronExpression("abc");

        // Left to Quartz this fails inside the save transaction with a bare RuntimeException:
        // a 500 for the user and a rollback that silently discards the rest of the form.
        assertThatThrownBy(() -> service.saveConfig(1L, config, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.project.cron.invalid");
        verify(projectRepository, never()).save(any());
        verify(scheduler, never()).reschedule(any());
    }

    @Test
    void aBlankCronMeansIntervalModeAndIsNotValidated() {
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project(1L)));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        SyncConfig config = new SyncConfig();
        config.setCronExpression("   ");

        assertThatCode(() -> service.saveConfig(1L, config, AccessGuard.system())).doesNotThrowAnyException();
    }

    @Test
    void saveConfigRejectsAMappingThatPointsTwoTablesAtOneTarget() {
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project(1L)));

        SyncConfig config = new SyncConfig();
        config.getTableNameMapping().put("A", "X");
        config.getTableNameMapping().put("B", "X");

        assertThatThrownBy(() -> service.saveConfig(1L, config, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("error.project.tablemapping.duplicate:");
        verify(projectRepository, never()).save(any());
        verify(scheduler, never()).reschedule(any());
    }

    // --- lost-update guard on save ---------------------------------------------------------

    @Test
    void anUpdateRestoresTheFieldsTheEditFormDoesNotCarry() {
        Instant createdAt = Instant.parse("2025-01-01T00:00:00Z");
        Project existing = project(1L);
        existing.setEnabled(true);
        existing.setSyncConfig("{\"tables\":[]}");
        existing.setCreatedAt(createdAt);
        when(projectRepository.findByName("proj")).thenReturn(Optional.empty());
        when(projectRepository.findById(1L)).thenReturn(Optional.of(existing));
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        // What the form binds: only the descriptive fields, with entity defaults elsewhere.
        // A real edit (not a no-op save, which now short-circuits before any write) so the
        // restored fields can be inspected on the merged entity.
        Project incoming = project(1L);
        incoming.setDescription("备注改一下");
        service.save(incoming, AccessGuard.system());

        ArgumentCaptor<Project> captor = ArgumentCaptor.forClass(Project.class);
        verify(projectRepository).save(captor.capture());
        // A stale browser tab must not be able to stop a running project or wipe its config.
        assertThat(captor.getValue().getEnabled()).isTrue();
        assertThat(captor.getValue().getSyncConfig()).isEqualTo("{\"tables\":[]}");
        assertThat(captor.getValue().getCreatedAt()).isEqualTo(createdAt);
    }

    @Test
    void updatingARowThatVanishedIsRejectedWithAnI18nKey() {
        when(projectRepository.findByName("proj")).thenReturn(Optional.empty());
        when(projectRepository.findById(1L)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.save(project(1L), AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.project.not.found");
        verify(projectRepository, never()).save(any());
    }

    @Test
    void creatingANewProjectDoesNotGoThroughThePreservationPath() {
        when(projectRepository.findByName("proj")).thenReturn(Optional.empty());
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        service.save(project(null), AccessGuard.system());

        verify(projectRepository, never()).findById(any());
    }

    @Test
    void creatingANewProjectNeverStartsEnabledEvenWhenTheBindingCarriesTheFlag() {
        // Mass-assignment guard: the create form has no enabled control, so a crafted POST
        // must not be able to create a project that schedules itself immediately.
        Project incoming = project(null);
        incoming.setEnabled(true);
        when(projectRepository.findByName("proj")).thenReturn(Optional.empty());
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        service.save(incoming, AccessGuard.system());

        ArgumentCaptor<Project> captor = ArgumentCaptor.forClass(Project.class);
        verify(projectRepository).save(captor.capture());
        assertThat(captor.getValue().getEnabled()).isFalse();
    }

    @Test
    void anOverlongProjectNameIsRejectedWithAnI18nKey() {
        Project p = project(null);
        p.setName("x".repeat(129));

        assertThatThrownBy(() -> service.save(p, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.project.name.too.long");
        verify(projectRepository, never()).save(any());
    }

    @Test
    void anOverlongProjectDescriptionIsRejectedWithAnI18nKey() {
        Project p = project(null);
        p.setDescription("x".repeat(513));

        assertThatThrownBy(() -> service.save(p, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.project.description.too.long");
        verify(projectRepository, never()).save(any());
    }

    // --- delete guard -----------------------------------------------------------------------

    @Test
    void deleteRefusesWhileASyncCycleHoldsTheLock() {
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project(1L)));
        when(lockService.tryAcquire(1L)).thenReturn(null);

        assertThatThrownBy(() -> service.delete(1L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.sync.in.progress");
        // The refusal must precede every state purge: a half-deleted project coexisting
        // with a cycle that still writes to it is worse than either alone.
        verify(taskStore, never()).deleteForProject(any());
        verify(projectRepository, never()).deleteById(any());
    }

    @Test
    void deletePurgesEveryStateStoreWhileHoldingTheSyncLock() {
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project(1L)));
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lockService.tryAcquire(1L)).thenReturn(lock);

        service.delete(1L, AccessGuard.system());

        verify(scheduler).unschedule(1L);
        verify(taskStore).deleteForProject(1L);
        verify(syncEngine).evictProjectCaches(1L);
        verify(lockService).evictProject(1L);
        verify(progressRepository).deleteByProjectId(1L);
        // In-flight chunked loads persist their resume points here, and the table has no
        // foreign key to the project: left behind, they are orphan rows nothing can reach.
        verify(checkpointRepository).deleteByProjectId(1L);
        verify(snapshotService).deleteAllForProject(1L);
        verify(changeLogRepository).deleteByProjectId(1L);
        // Alert state is keyed by project id with no foreign key: left behind, a new project
        // that reuses the id inherits the old silence/cooldown and may never alert again.
        verify(alertStateRepository).deleteByProjectId(1L);
        verify(projectRepository).deleteById(1L);
        verify(lock).close();
        verify(auditService).record(eq(AuditAction.PROJECT_DELETE), contains("proj"));
    }

    @Test
    void deleteOfPgLogicalProjectStopsConsumerReleasesSlotAndPurgesPosition() throws Exception {
        // P0-5:slot 是源库上的持久对象,项目删除后不回收 → 源库为它无限保留 WAL,
        // 磁盘被一个已不存在的项目撑爆。回收前必须先停本节点的消费者(slot 处于
        // active 状态时 pg_drop_replication_slot 直接报错)。
        Project p = project(42L);
        p.setSourceDbId(7L);
        when(projectRepository.findById(42L)).thenReturn(Optional.of(p));
        when(cdcManager.strategyOf(p))
                .thenReturn(com.qqmu.jync.model.CaptureStrategy.PG_LOGICAL_CDC);
        com.qqmu.jync.model.DatabaseConfig source = new com.qqmu.jync.model.DatabaseConfig();
        when(databaseConfigRepository.findById(7L)).thenReturn(Optional.of(source));
        java.sql.Connection conn = mock(java.sql.Connection.class);
        java.sql.Statement st = mock(java.sql.Statement.class);
        when(conn.createStatement()).thenReturn(st);
        java.sql.ResultSet owned = mock(java.sql.ResultSet.class);
        when(owned.next()).thenReturn(true);
        when(owned.getBoolean(1)).thenReturn(true);
        when(st.executeQuery(anyString())).thenReturn(owned);
        when(dataSourceManager.getConnection(source)).thenReturn(conn);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lockService.tryAcquire(42L)).thenReturn(lock);

        service.delete(42L, AccessGuard.system());

        org.mockito.InOrder inOrder = org.mockito.Mockito.inOrder(cdcManager, st);
        inOrder.verify(cdcManager).ensureStopped(42L);
        inOrder.verify(st).execute("SELECT pg_drop_replication_slot('jync_42')");
        verify(conn).close();
        verify(positionStore).delete(42L);
        verify(projectRepository).deleteById(42L);
    }

    @Test
    void deleteOfPollingProjectNeverOpensSourceConnection() throws Exception {
        // 非 PG 策略:没有任何源库副作用(mock 的 strategyOf 默认返回 null → 非 PG)。
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project(1L)));
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lockService.tryAcquire(1L)).thenReturn(lock);

        service.delete(1L, AccessGuard.system());

        verify(dataSourceManager, never()).getConnection(any());
        verify(positionStore).delete(1L);
        verify(projectRepository).deleteById(1L);
    }

    /**
     * YStream 服务也是源库上的持久对象:项目删掉后没人再去停它,它却还在消耗实例上
     * 32 个席位之一并持续抓取变更日志 —— 与 PG 逻辑槽同类的泄漏。
     */
    @Test
    void deleteOfYStreamProjectReleasesItsServices() throws Exception {
        Project p = project(42L);
        p.setSourceDbId(7L);
        when(projectRepository.findById(42L)).thenReturn(Optional.of(p));
        when(cdcManager.strategyOf(p))
                .thenReturn(com.qqmu.jync.model.CaptureStrategy.YSTREAM_CDC);
        com.qqmu.jync.model.DatabaseConfig source = new com.qqmu.jync.model.DatabaseConfig();
        when(databaseConfigRepository.findById(7L)).thenReturn(Optional.of(source));

        java.sql.Connection conn = mock(java.sql.Connection.class);
        java.sql.Statement st = mock(java.sql.Statement.class);
        java.sql.ResultSet rs = mock(java.sql.ResultSet.class);
        java.sql.CallableStatement cs = mock(java.sql.CallableStatement.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(any(String.class))).thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getLong("SERVER_ID")).thenReturn(7L);
        when(rs.getString("SERVER_NAME")).thenReturn("JYNC_42_0BADF00D");
        when(rs.getString("STATUS")).thenReturn("RUNNING");
        when(conn.prepareCall(any(String.class))).thenReturn(cs);
        when(dataSourceManager.getConnection(source)).thenReturn(conn);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lockService.tryAcquire(42L)).thenReturn(lock);

        service.delete(42L, AccessGuard.system());

        // 服务处于 STARTED/RUNNING 时 DROP 直接报错,必须先 STOP。
        verify(conn).prepareCall("{call DBMS_YSTREAM_ADM.STOP(?)}");
        verify(conn).prepareCall("{call DBMS_YSTREAM_ADM.DROP(?)}");
        verify(cs, org.mockito.Mockito.atLeastOnce()).setString(1, "JYNC_42_0BADF00D");
        verify(conn).close();
        verify(positionStore).delete(42L);
    }

    /** 换走 YStream 之后没人再连这个服务,留在源上只会白占席位并继续抓日志。 */
    @Test
    void switchingAwayFromYStreamCdcReleasesItsServices() throws Exception {
        Project p = project(42L);
        p.setSourceDbId(7L);
        p.setSyncConfig("{\"captureStrategy\":\"YSTREAM_CDC\"}");
        p.setEnabled(false);
        when(projectRepository.findById(42L)).thenReturn(Optional.of(p));
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        com.qqmu.jync.model.DatabaseConfig source = new com.qqmu.jync.model.DatabaseConfig();
        source.setId(7L);
        source.setType(DatabaseType.YASHANDB);
        when(databaseConfigRepository.findById(7L)).thenReturn(Optional.of(source));

        java.sql.Connection conn = mock(java.sql.Connection.class);
        java.sql.Statement st = mock(java.sql.Statement.class);
        java.sql.ResultSet rs = mock(java.sql.ResultSet.class);
        java.sql.CallableStatement cs = mock(java.sql.CallableStatement.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(any(String.class))).thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getLong("SERVER_ID")).thenReturn(7L);
        when(rs.getString("SERVER_NAME")).thenReturn("JYNC_42_0BADF00D");
        when(rs.getString("STATUS")).thenReturn("STARTED");
        when(conn.prepareCall(any(String.class))).thenReturn(cs);
        when(dataSourceManager.getConnection(source)).thenReturn(conn);

        service.saveConfig(42L, new SyncConfig(), "POLLING", AccessGuard.system());

        verify(conn).prepareCall("{call DBMS_YSTREAM_ADM.STOP(?)}");
        verify(conn).prepareCall("{call DBMS_YSTREAM_ADM.DROP(?)}");
        verify(conn).close();
    }

    /**
     * YStream 的 ADD_TABLES 只吃表名清单。整库"自动发现"在崖山没有可用的等价物:
     * 服务建好之后新建的表不会进捕获范围,用户却以为全库都在同步 —— 静默漏采。
     */
    @Test
    void yStreamCdcRefusesAProjectThatDidNotSelectItsTables() {
        Project p = project(42L);
        p.setSourceDbId(7L);
        when(projectRepository.findById(42L)).thenReturn(Optional.of(p));
        DatabaseConfig source = new DatabaseConfig();
        source.setId(7L);
        source.setType(DatabaseType.YASHANDB);
        when(databaseConfigRepository.findById(7L)).thenReturn(Optional.of(source));

        SyncConfig allTables = new SyncConfig();   // 未显式选表 = 整库

        assertThatThrownBy(() -> service.saveConfig(42L, allTables, "YSTREAM_CDC", AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.project.cdc.tables.required");
        verify(projectRepository, never()).save(any());
    }

    @Test
    void refusesToLeaveCdcWhileItsBaselineIsIncomplete() {
        Project p = project(42L);
        p.setSourceDbId(7L);
        p.setSyncConfig("{\"captureStrategy\":\"BINLOG_CDC\"}");
        p.setEnabled(false);
        when(projectRepository.findById(42L)).thenReturn(Optional.of(p));
        DatabaseConfig source = new DatabaseConfig();
        source.setId(7L);
        source.setType(DatabaseType.MYSQL);
        when(databaseConfigRepository.findById(7L)).thenReturn(Optional.of(source));
        com.qqmu.jync.model.CdcPosition position = new com.qqmu.jync.model.CdcPosition();
        position.setProjectId(42L);
        position.setBaselineDone(false);
        when(positionStore.find(42L)).thenReturn(Optional.of(position));

        assertThatThrownBy(() -> service.saveConfig(42L, new SyncConfig(), "POLLING",
                AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.cdc.baselineIncomplete");
        verify(projectRepository, never()).save(any());
    }

    /**
     * 改选表不再删除位点:下次启动由按表基线只补新增的表并扩展 YStream 服务范围,
     * 已覆盖的表继续沿用旧位点。删位点会迫使全部表重新全量。
     */
    @Test
    void changingTheTableSelectionOfAYStreamProjectKeepsThePositionForPerTableBaseline() {
        Project p = project(42L);
        p.setSourceDbId(7L);
        p.setEnabled(false);
        p.setSyncConfig("{\"captureStrategy\":\"YSTREAM_CDC\",\"tables\":[\"A\"],"
                + "\"objectSelectionExplicit\":true}");
        when(projectRepository.findById(42L)).thenReturn(Optional.of(p));
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");

        SyncConfig config = new SyncConfig();
        config.getTables().add("A");
        config.getTables().add("B");
        config.setObjectSelectionExplicit(true);

        TransactionSynchronizationManager.initSynchronization();
        service.saveConfig(42L, config, null, AccessGuard.system());
        for (TransactionSynchronization synchronization
                : TransactionSynchronizationManager.getSynchronizations()) {
            synchronization.afterCommit();
        }

        verify(positionStore, never()).delete(42L);
        verify(cdcManager, never()).ensureStopped(42L);
    }

    @Test
    void sourcePickersUseTheCustomConnectionsDeclaredFamily() throws Exception {
        // A CUSTOM connection carries GENERIC on its type. The picker must read through the
        // reader of the family the user declared, or the object list and the column picker
        // come from the JDBC-only generic reader.
        Project p = project(1L);
        p.setSourceDbId(10L);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(p));

        com.qqmu.jync.model.DatabaseConfig source = new com.qqmu.jync.model.DatabaseConfig();
        source.setId(10L);
        source.setType(com.qqmu.jync.model.DatabaseType.CUSTOM);
        source.setDialectFamily(com.qqmu.jync.model.DatabaseType.DialectFamily.POSTGRES);
        source.setSchemaName("public");
        when(databaseConfigRepository.findById(10L)).thenReturn(Optional.of(source));
        java.sql.Connection conn = mock(java.sql.Connection.class);
        when(dataSourceManager.getConnection(source)).thenReturn(conn);

        com.qqmu.jync.service.metadata.MetadataReader familyReader =
                mock(com.qqmu.jync.service.metadata.MetadataReader.class);
        when(familyReader.supports(com.qqmu.jync.model.DatabaseType.POSTGRESQL)).thenReturn(true);
        when(familyReader.listTableNames(conn, "public")).thenReturn(java.util.List.of("pg_orders"));
        when(familyReader.listViewNames(conn, "public")).thenReturn(java.util.List.of());
        when(familyReader.listProcedureNames(conn, "public")).thenReturn(java.util.List.of());
        com.qqmu.jync.dto.meta.TableMeta table = new com.qqmu.jync.dto.meta.TableMeta();
        table.setName("pg_orders");
        com.qqmu.jync.dto.meta.ColumnMeta column = new com.qqmu.jync.dto.meta.ColumnMeta();
        column.setName("total");
        table.getColumns().add(column);
        when(familyReader.readTable(conn, "public", "pg_orders")).thenReturn(table);
        when(contextFactory.parseConfig(p)).thenReturn(new SyncConfig());

        service = new ProjectService(projectRepository, databaseConfigRepository,
                progressRepository, changeLogRepository, checkpointRepository, dataSourceManager,
                new MetadataReaderFactory(java.util.List.of(familyReader)), snapshotService,
                contextFactory, scheduler, taskRunner, taskStore, syncEngine, lockService,
                auditService, cdcManager, stateWriter, positionStore, taskMetricSampleRepository,
                alertStateRepository, properties, redisPolicy);

        assertThat(service.listSourceObjects(1L).getTables()).containsExactly("pg_orders");
        assertThat(service.listTableColumns(1L, "pg_orders")).containsExactly("total");
    }

    @Test
    void sourcePickersListSelectedObjectsFirst() throws Exception {
        // A schema with thousands of tables renders every object in the picker. The saved
        // selection has to lead: otherwise the tables the user actually chose sit thousands
        // of rows down the list, behind whatever the source dictionary returned first.
        Project p = project(1L);
        p.setSourceDbId(10L);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(p));

        com.qqmu.jync.model.DatabaseConfig source = new com.qqmu.jync.model.DatabaseConfig();
        source.setId(10L);
        source.setType(com.qqmu.jync.model.DatabaseType.POSTGRESQL);
        when(databaseConfigRepository.findById(10L)).thenReturn(Optional.of(source));

        java.sql.Connection conn = mock(java.sql.Connection.class);
        when(dataSourceManager.getConnection(source)).thenReturn(conn);

        com.qqmu.jync.service.metadata.MetadataReader reader =
                mock(com.qqmu.jync.service.metadata.MetadataReader.class);
        when(readerFactory.forType(any(), any())).thenReturn(reader);
        when(reader.resolveDefaultSchema(conn)).thenReturn("public");
        when(reader.listTableNames(conn, "public"))
                .thenReturn(java.util.List.of("alpha", "beta", "gamma"));
        when(reader.listViewNames(conn, "public"))
                .thenReturn(java.util.List.of("v_alpha", "v_beta"));
        when(reader.listProcedureNames(conn, "public"))
                .thenReturn(java.util.List.of("p_alpha", "p_beta"));

        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("gamma")));
        config.setViews(new java.util.LinkedHashSet<>(java.util.List.of("v_beta")));
        config.setProcedures(new java.util.LinkedHashSet<>(java.util.List.of("p_beta")));
        config.setObjectSelectionExplicit(true);
        when(contextFactory.parseConfig(p)).thenReturn(config);

        ProjectService.SourceObjects objects = service.listSourceObjects(1L);

        // Selected first, then the untouched reader order — never re-sorted alphabetically,
        // so a user who remembers "the third row" does not see it move between saves.
        assertThat(objects.getTables()).containsExactly("gamma", "alpha", "beta");
        assertThat(objects.getViews()).containsExactly("v_beta", "v_alpha");
        assertThat(objects.getProcedures()).containsExactly("p_beta", "p_alpha");
    }

    /**
     * 详情页每次渲染都会取源对象清单；不缓存时"返回项目页"每次都要新建连接并全量列举。
     * 30 秒缓存命中时应连连接都不建立（同一连接+模式），而排序仍按当前项目配置计算。
     */
    @Test
    void listSourceObjectsServesASecondRenderFromTheCacheWithoutDialingTheSource()
            throws Exception {
        Project p = new Project();
        p.setId(1L);
        p.setName("p");
        p.setSourceKind(com.qqmu.jync.model.SyncSourceKind.JDBC);
        p.setSourceDbId(10L);
        p.setTargetKind(com.qqmu.jync.model.SyncTargetKind.JDBC);
        p.setTargetDbId(20L);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(p));

        com.qqmu.jync.model.DatabaseConfig source = new com.qqmu.jync.model.DatabaseConfig();
        source.setId(10L);
        source.setName("src");
        source.setType(com.qqmu.jync.model.DatabaseType.POSTGRESQL);
        when(databaseConfigRepository.findById(10L)).thenReturn(Optional.of(source));

        java.sql.Connection conn = mock(java.sql.Connection.class);
        when(dataSourceManager.getConnection(source)).thenReturn(conn);
        com.qqmu.jync.service.metadata.MetadataReader reader =
                mock(com.qqmu.jync.service.metadata.MetadataReader.class);
        when(readerFactory.forType(any(), any())).thenReturn(reader);
        when(reader.resolveDefaultSchema(conn)).thenReturn("public");
        when(reader.listTableNames(conn, "public"))
                .thenReturn(java.util.List.of("alpha", "beta"));
        when(reader.listViewNames(conn, "public")).thenReturn(java.util.List.of());
        when(reader.listProcedureNames(conn, "public")).thenReturn(java.util.List.of());
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("beta")));
        config.setObjectSelectionExplicit(true);
        when(contextFactory.parseConfig(p)).thenReturn(config);

        ProjectService.SourceObjects first = service.listSourceObjects(1L);
        ProjectService.SourceObjects second = service.listSourceObjects(1L);

        assertThat(first.getTables()).containsExactly("beta", "alpha");
        assertThat(second.getTables()).containsExactly("beta", "alpha");
        // One dial for two renders: the cache answers the second without a connection.
        org.mockito.Mockito.verify(conn, org.mockito.Mockito.times(1)).close();
        org.mockito.Mockito.verify(dataSourceManager,
                org.mockito.Mockito.times(1)).getConnection(source);
    }

    // --- force unlock ------------------------------------------------------------------------

    @Test
    void forceUnlockClearsTheLeaseAndAuditsActorAndPreviousHolder() {
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project(1L)));
        SyncTask task = new SyncTask();
        task.setLockOwner("node-A");
        task.setLockExpiresAt(Instant.parse("2026-01-01T00:00:00Z"));
        when(taskStore.find(1L)).thenReturn(Optional.of(task));
        when(lockService.forceUnlock(1L)).thenReturn(true);
        // Three-arg constructor: the two-arg one stays unauthenticated, and the audit
        // deliberately records "unknown" for an unauthenticated context.
        SecurityContextHolder.getContext().setAuthentication(
                new UsernamePasswordAuthenticationToken("admin", null, java.util.List.of()));

        service.forceUnlock(1L, AccessGuard.of("admin", com.qqmu.jync.model.UserRole.ADMIN));

        verify(lockService).forceUnlock(1L);
        // Both trails get the event: the change log can be cleared per project, the
        // append-only audit trail cannot.
        verify(auditService).record(eq(AuditAction.PROJECT_FORCE_UNLOCK),
                contains("node-A"));
        // The audit entry is the only record that a live lease was dropped by hand, so it
        // must name the actor, the previous holder and the lease that was cut short.
        ArgumentCaptor<ChangeLog> captor = ArgumentCaptor.forClass(ChangeLog.class);
        verify(changeLogRepository).save(captor.capture());
        ChangeLog entry = captor.getValue();
        assertThat(entry.getProjectId()).isEqualTo(1L);
        assertThat(entry.getObjectType()).isEqualTo(ObjectType.PROJECT);
        assertThat(entry.getChangeType()).isEqualTo(ChangeType.INFO);
        assertThat(entry.getSuccess()).isTrue();
        assertThat(entry.getDetails())
                .contains("admin")
                .contains("node-A")
                .contains("2026-01-01T00:00:00Z");
    }

    @Test
    void forceUnlockIsRefusedWhenNoLeaseIsHeld() {
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project(1L)));
        when(taskStore.find(1L)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.forceUnlock(1L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.lock.not.held");
        verify(lockService, never()).forceUnlock(1L);
        verify(changeLogRepository, never()).save(any());
    }

    // --- transaction follow-ups -------------------------------------------------------------

    @AfterEach
    void clearSynchronizations() {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.clearSynchronization();
        }
        SecurityContextHolder.clearContext();
    }

    @Test
    void aRolledBackDeleteRestoresTheScheduleAndTheRunningStatus() {
        Project enabled = project(1L);
        enabled.setEnabled(true);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(enabled));
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lockService.tryAcquire(1L)).thenReturn(lock);

        TransactionSynchronizationManager.initSynchronization();
        service.delete(1L, AccessGuard.system());

        // Simulate the outer transaction rolling back after delete() returned.
        for (TransactionSynchronization synchronization
                : TransactionSynchronizationManager.getSynchronizations()) {
            synchronization.afterCompletion(TransactionSynchronization.STATUS_ROLLED_BACK);
        }
        // unschedule() committed STOPPED in its own transaction; restore both halves.
        verify(taskStore).markRunning(1L);
        verify(scheduler).schedule(enabled);
    }

    @Test
    void aCommittedDeleteDoesNotRestoreTheSchedule() {
        Project enabled = project(1L);
        enabled.setEnabled(true);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(enabled));
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lockService.tryAcquire(1L)).thenReturn(lock);

        TransactionSynchronizationManager.initSynchronization();
        service.delete(1L, AccessGuard.system());

        for (TransactionSynchronization synchronization
                : TransactionSynchronizationManager.getSynchronizations()) {
            synchronization.afterCompletion(TransactionSynchronization.STATUS_COMMITTED);
        }
        verify(taskStore, never()).markRunning(any());
        verify(scheduler, never()).schedule(any());
    }

    @Test
    void aFailingPostCommitRescheduleIsContained() {
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project(1L)));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        // Spring's afterCommit dispatcher would otherwise swallow this with a framework
        // line only; the guarded callback must log it with the project id and not throw.
        org.mockito.Mockito.doThrow(new IllegalStateException("scheduler down"))
                .when(scheduler).reschedule(any());

        TransactionSynchronizationManager.initSynchronization();
        service.saveConfig(1L, new SyncConfig(), AccessGuard.system());

        for (TransactionSynchronization synchronization
                : TransactionSynchronizationManager.getSynchronizations()) {
            assertThatCode(synchronization::afterCommit).doesNotThrowAnyException();
        }
    }

    // --- cursor candidates -----------------------------------------------------------------

    @Test
    void cursorCandidatesWithoutASourceConnectionAreRejectedWithAnI18nKey() {
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project(1L)));

        // Endpoints are only mandatory at start(), so the null id would otherwise reach
        // findById(null) and leak its internal English error to the user.
        assertThatThrownBy(() -> service.listCursorCandidates(1L, "orders"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.source.required");
        verify(databaseConfigRepository, never()).findById(any());
    }

    @Test
    void tableColumnsWithoutASourceConnectionAreRejectedWithAnI18nKey() {
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project(1L)));

        // Same guard as the cursor picker: endpoints are only mandatory at start().
        assertThatThrownBy(() -> service.listTableColumns(1L, "orders"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.source.required");
        verify(databaseConfigRepository, never()).findById(any());
    }

    // --- stop bookkeeping ------------------------------------------------------------------

    /** Stopping a log-CDC project must flip the task row to STOPPED, exactly like the
     *  polling path does inside {@code SyncScheduler.unschedule}. The consumer manager
     *  only ever lifts the status to RUNNING (markCdcRunning); without this the row
     *  stays RUNNING forever after a clean stop and every status badge that reads it
     *  (project list, dashboard overview) reports a project nobody scheduled. */
    @Test
    void stoppingALogCdcProjectMarksTheTaskStopped() {
        Project project = project(7L);
        project.setEnabled(true);
        when(projectRepository.findById(7L)).thenReturn(Optional.of(project));
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        when(cdcManager.strategyOf(project))
                .thenReturn(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);

        service.stop(7L, AccessGuard.system());

        verify(cdcManager).ensureStopped(7L);
        verify(taskStore).markStopped(7L);
        // The consumer manager has its own requestStop/join; the polling runner is not involved.
        verify(taskRunner, never()).requestStop(7L);
    }

    /** Stopping a polling project must reach the cycle that is already running, not just the
     *  Quartz trigger. The in-flight round (a full load can run for minutes) keeps renewing
     *  its lease, and every config save is refused with "stop the sync first" — which the
     *  user has just done. The stop request makes the cycle abort at its next committed batch. */
    @Test
    void stoppingAPollingProjectAsksItsInFlightCycleToAbort() {
        Project project = project(7L);
        project.setEnabled(true);
        when(projectRepository.findById(7L)).thenReturn(Optional.of(project));
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        when(cdcManager.strategyOf(project))
                .thenReturn(com.qqmu.jync.model.CaptureStrategy.POLLING);

        service.stop(7L, AccessGuard.system());

        verify(taskRunner).requestStop(7L);
        verify(scheduler).unschedule(7L);
    }

    // --- running-state topology guards ------------------------------------------------------

    private Project storedProject(Long id, boolean enabled) {
        Project p = project(id);
        p.setEnabled(enabled);
        p.setSourceDbId(10L);
        p.setTargetDbId(20L);
        return p;
    }

    private Project formProject(Long id) {
        Project p = project(id);
        p.setSourceDbId(10L);
        p.setTargetDbId(20L);
        return p;
    }

    private void stubExisting(Project existing) {
        stubLookup(existing);
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
    }

    /** Only the lookups: refusal paths must not leave an unused save() stub behind. */
    private void stubLookup(Project existing) {
        when(projectRepository.findByName(existing.getName())).thenReturn(Optional.empty());
        when(projectRepository.findById(existing.getId())).thenReturn(Optional.of(existing));
    }

    @Test
    void changingEndpointsWhileEnabledIsRefusedBeforeAnythingIsPersisted() {
        Project existing = storedProject(1L, true);
        stubLookup(existing);
        Project incoming = formProject(1L);
        incoming.setSourceDbId(11L);   // 换了源库

        assertThatThrownBy(() -> service.save(incoming, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.edit.running");
        verify(projectRepository, never()).save(any());
    }

    @Test
    void changingEndpointsWhileALiveCycleHoldsTheLeaseIsRefused() {
        Project existing = storedProject(1L, false);
        stubLookup(existing);
        SyncTask running = new SyncTask();
        running.setLockOwner("node-a:8081");
        running.setLockExpiresAt(Instant.now().plusSeconds(60));
        when(taskStore.find(1L)).thenReturn(Optional.of(running));
        Project incoming = formProject(1L);
        incoming.setTargetDbId(21L);

        // The project is already stopped, so "stop it first" would be advice the user cannot
        // act on; the blocker is the round that is still wrapping up.
        assertThatThrownBy(() -> service.save(incoming, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.stillStopping");
        verify(projectRepository, never()).save(any());
    }

    @Test
    void editingDescriptiveFieldsWhileEnabledStillSaves() {
        Project existing = storedProject(1L, true);
        stubExisting(existing);
        Project incoming = formProject(1L);
        incoming.setDescription("备注改一下");

        assertThatCode(() -> service.save(incoming, AccessGuard.system())).doesNotThrowAnyException();
        verify(projectRepository).save(any());
        verify(syncEngine, never()).resetProject(any());
    }

    @Test
    void changingEndpointsWhileStoppedClearsTheOldPairsSyncState() {
        Project existing = storedProject(1L, false);
        stubExisting(existing);
        Project incoming = formProject(1L);
        incoming.setSourceDbId(11L);
        incoming.setTargetDbId(21L);

        service.save(incoming, AccessGuard.system());

        // 游标/检查点/快照/CDC 位点描述的是旧端点组合,换库后必须全部作废,否则下次
        // 增量会拿旧游标读新库,静默漏数据。
        verify(syncEngine).resetProject(1L);
        verify(checkpointRepository).deleteByProjectId(1L);
        verify(positionStore).delete(1L);
    }

    /**
     * 换源库同样要释放旧源上的 PG 逻辑槽:位点已经就地清空(下一次启动必然重跑基线),
     * 槽子却会留在旧源上无限保留 WAL —— 而项目从此再也连不到那个库,谁也不会想起它。
     */
    @Test
    void changingTheSourceOfAPgLogicalProjectReleasesTheOldSlot() throws Exception {
        Project existing = storedProject(1L, false);
        existing.setSyncConfig("{\"captureStrategy\":\"PG_LOGICAL_CDC\"}");
        stubExisting(existing);
        DatabaseConfig oldSource = new DatabaseConfig();
        oldSource.setId(10L);
        oldSource.setType(DatabaseType.POSTGRESQL);
        when(databaseConfigRepository.findById(10L)).thenReturn(Optional.of(oldSource));
        DatabaseConfig newSource = new DatabaseConfig();
        newSource.setId(11L);
        newSource.setType(DatabaseType.POSTGRESQL);
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(newSource));
        DatabaseConfig target = new DatabaseConfig();
        target.setId(20L);
        target.setType(DatabaseType.MYSQL);
        when(databaseConfigRepository.findById(20L)).thenReturn(Optional.of(target));
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        java.sql.ResultSet owned = mock(java.sql.ResultSet.class);
        when(owned.next()).thenReturn(true);
        when(owned.getBoolean(1)).thenReturn(true);
        when(st.executeQuery(anyString())).thenReturn(owned);
        when(dataSourceManager.getConnection(oldSource)).thenReturn(conn);

        Project incoming = formProject(1L);
        incoming.setSourceDbId(11L);           // 换了源库,目标不变
        service.save(incoming, AccessGuard.system());

        verify(st).execute(contains("pg_drop_replication_slot('jync_1')"));
        verify(conn).close();
    }

    /**
     * 换源时 YStream 服务留在旧源上:位点已经清空(下次启动重新基线),新源会建新服务,
     * 旧服务却再也不会有人连 —— 和 PG 逻辑槽一样的泄漏,只是换了个引擎。
     */
    @Test
    void changingTheSourceOfAYStreamProjectReleasesTheOldServices() throws Exception {
        Project existing = storedProject(1L, false);
        existing.setSyncConfig("{\"captureStrategy\":\"YSTREAM_CDC\"}");
        stubExisting(existing);
        DatabaseConfig oldSource = new DatabaseConfig();
        oldSource.setId(10L);
        oldSource.setType(DatabaseType.YASHANDB);
        when(databaseConfigRepository.findById(10L)).thenReturn(Optional.of(oldSource));
        DatabaseConfig newSource = new DatabaseConfig();
        newSource.setId(11L);
        newSource.setType(DatabaseType.YASHANDB);
        when(databaseConfigRepository.findById(11L)).thenReturn(Optional.of(newSource));
        DatabaseConfig target = new DatabaseConfig();
        target.setId(20L);
        target.setType(DatabaseType.MYSQL);
        when(databaseConfigRepository.findById(20L)).thenReturn(Optional.of(target));
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        java.sql.ResultSet rs = mock(java.sql.ResultSet.class);
        java.sql.CallableStatement cs = mock(java.sql.CallableStatement.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(any(String.class))).thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getLong("SERVER_ID")).thenReturn(7L);
        when(rs.getString("SERVER_NAME")).thenReturn("JYNC_1_0BADF00D");
        when(rs.getString("STATUS")).thenReturn("STARTED");
        when(conn.prepareCall(any(String.class))).thenReturn(cs);
        when(dataSourceManager.getConnection(oldSource)).thenReturn(conn);

        Project incoming = formProject(1L);
        incoming.setSourceDbId(11L);           // 换了源库,目标不变
        service.save(incoming, AccessGuard.system());

        verify(conn).prepareCall("{call DBMS_YSTREAM_ADM.STOP(?)}");
        verify(conn).prepareCall("{call DBMS_YSTREAM_ADM.DROP(?)}");
        verify(conn).close();
    }

    /** 轮询任务的换源不需要碰任何一台服务器:没有槽可释放。 */
    @Test
    void changingTheSourceOfAPollingProjectTouchesNoServer() throws Exception {
        Project existing = storedProject(1L, false);
        stubExisting(existing);
        Project incoming = formProject(1L);
        incoming.setSourceDbId(11L);

        service.save(incoming, AccessGuard.system());

        verify(dataSourceManager, never()).getConnection(any());
    }

    @Test
    void resettingProgressOnACdcProjectPointsAtRebaseline() {
        Project existing = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(existing));
        // CDC 任务的进度行不参与续流:基线一开始就整批清空(stateWriter.resetProject),
        // 续流只看位点。清空进度对它是空操作——「下次运行将全量重载」是假承诺,还会
        // 让用户以为已经重置,真正的入口是旁边的「重建基线」。
        when(cdcManager.strategyOf(existing)).thenReturn(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);

        assertThatThrownBy(() -> service.resetProgress(1L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.cdc.reset.use.rebaseline");
        verify(syncEngine, never()).resetProject(1L);
    }

    @Test
    void resettingProgressWhileAStoppedProjectStillHasALiveCycleIsRefused() {
        Project existing = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(existing));
        when(cdcManager.strategyOf(existing)).thenReturn(com.qqmu.jync.model.CaptureStrategy.POLLING);
        // stop() 只清 enabled:已经跑起来的周期会继续持有租约直到自己结束。此刻清游标
        // 是在和它抢同一批状态行——周期会把自己刚写的游标再写回来,重置报成功却不
        // 生效,下一次增量仍旧从旧水位继续。
        SyncTask running = new SyncTask();
        running.setLockOwner("node-a:8081");
        running.setLockExpiresAt(Instant.now().plusSeconds(60));
        when(taskStore.find(1L)).thenReturn(Optional.of(running));

        assertThatThrownBy(() -> service.resetProgress(1L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.sync.in.progress");
        verify(syncEngine, never()).resetProject(1L);
    }

    @Test
    void resettingProgressAfterALiveCycleFinishedIsAllowed() {
        Project existing = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(existing));
        when(cdcManager.strategyOf(existing)).thenReturn(com.qqmu.jync.model.CaptureStrategy.POLLING);
        // 租约过期意味着持有者已经不在了:按既有约定由 TTL 回收/强制解锁处理,
        // 不能把重置永久挡住。
        SyncTask stale = new SyncTask();
        stale.setLockOwner("node-a:8081");
        stale.setLockExpiresAt(Instant.now().minusSeconds(60));
        when(taskStore.find(1L)).thenReturn(Optional.of(stale));

        service.resetProgress(1L, AccessGuard.system());

        verify(syncEngine).resetProject(1L);
    }

    /**
     * The page promises the state was wiped; the last-run chip is state too. Leaving
     * {@code FAILED: 1 error(s) — ...} next to a freshly reset project is the same lie
     * {@code markStoppedClearingResult} exists to prevent on the strategy-switch path.
     */
    @Test
    void resettingProgressDropsTheStaleRunSummary() {
        Project existing = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(existing));
        when(cdcManager.strategyOf(existing)).thenReturn(com.qqmu.jync.model.CaptureStrategy.POLLING);
        when(taskStore.find(1L)).thenReturn(Optional.empty());

        service.resetProgress(1L, AccessGuard.system());

        verify(syncEngine).resetProject(1L);
        verify(taskStore).markStoppedClearingResult(1L);
    }

    @Test
    void keepingTheSameEndpointsDoesNotClearSyncState() {
        Project existing = storedProject(1L, false);
        stubLookup(existing);              // 内容未变:save() 不会被调用,不需要它的 stub

        service.save(formProject(1L), AccessGuard.system());

        verify(syncEngine, never()).resetProject(any());
        verify(checkpointRepository, never()).deleteByProjectId(any());
        verify(positionStore, never()).delete(any());
    }

    @Test
    void savingAnUnchangedProjectWritesNothing() {
        Project existing = storedProject(1L, true);
        stubLookup(existing);
        // lenient:未改动时根本不该走到 save(),若走到了也要让它返回实体而不是 null,
        // 这样失败原因才是 verify(never()) 而不是一次无关的 NPE。
        lenient().when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        Project result = service.save(formProject(1L), AccessGuard.system());

        assertThat(result).isSameAs(existing);
        verify(projectRepository, never()).save(any());
        verify(auditService, never()).record(any(), any());
        verify(scheduler, never()).reschedule(any());
    }

    @Test
    void aBlankDescriptionMatchesAStoredNullDescription() {
        Project existing = storedProject(1L, false);
        existing.setDescription(null);
        stubLookup(existing);
        lenient().when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        Project incoming = formProject(1L);
        incoming.setDescription("");       // 表单对空文本域提交的是空串,不是 null

        service.save(incoming, AccessGuard.system());

        verify(projectRepository, never()).save(any());
    }

    @Test
    void changingTheTableSelectionWhileEnabledIsRefused() {
        Project existing = storedProject(1L, true);
        existing.setSyncConfig("{\"tables\":[\"A\"]}");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(existing));
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("B")));

        assertThatThrownBy(() -> service.saveConfig(1L, config, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.mapping.running");
        verify(projectRepository, never()).save(any());
    }

    /**
     * 从未显式保存过同步对象的任务(配置在「对象选择」出现之前保存,或首次保存时源库
     * 列举失败)里表集合为空且不带 explicit 标记 —— 语义是「全部」。表单会把列出的每张
     * 表都勾上再提交,于是「只改同步选项」的一次保存看起来像一次拓扑变更:上一轮还在
     * 收尾时整次保存被拒,用户看到的就是开关保存后又退回原样。
     *
     * <p>实际生效的选择没有变化:「全部」只能被收窄,不可能凭空多出旧轮次没承诺的表,
     * 而收窄对已在收尾的轮次无害(它启动时已经取好了自己的表清单)。因此不能拒绝。
     */
    @Test
    void savingOptionsOnAProjectWhoseTablesWereNeverExplicitlySelectedIsNotATopologyChange() {
        Project existing = storedProject(1L, false);
        existing.setSyncConfig("{\"captureStrategy\":\"LOGMINER_CDC\"}");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(existing));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        SyncTask running = new SyncTask();
        running.setLockOwner("node-a:8081");
        running.setLockExpiresAt(Instant.now().plusSeconds(60));
        when(taskStore.find(1L)).thenReturn(Optional.of(running));
        assertThat(service.isRunning(existing))
                .as("precondition: the previous round still holds a live lease")
                .isTrue();
        // 表单提交的就是源库列出的全部表,四开关全开,其余字段与已存配置一致。
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(
                java.util.List.of("COURSE", "CLASS_INFO", "STUDENT")));
        config.setAllowDrop(true);
        config.setSyncDeletes(true);

        service.saveConfig(1L, config, AccessGuard.system());

        assertThat(config.isAllowDrop()).isTrue();
        assertThat(config.isSyncDeletes()).isTrue();
        verify(projectRepository).save(existing);
    }

    /** The counterpart of the case above: an explicit empty selection means "sync nothing",
     *  so selecting tables from it really does add topology and stays refused. */
    @Test
    void addingTablesToAnExplicitlyEmptySelectionWhileAStoppedProjectWrapsUpIsRefused() {
        Project existing = storedProject(1L, false);
        existing.setSyncConfig("{\"tables\":[],\"objectSelectionExplicit\":true}");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(existing));
        SyncTask running = new SyncTask();
        running.setLockOwner("node-a:8081");
        running.setLockExpiresAt(Instant.now().plusSeconds(60));
        when(taskStore.find(1L)).thenReturn(Optional.of(running));
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("COURSE")));
        config.setObjectSelectionExplicit(true);

        assertThatThrownBy(() -> service.saveConfig(1L, config, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.stillStopping");
        verify(projectRepository, never()).save(any());
    }

    @Test
    void changingTheTableMappingWhileEnabledIsRefused() {
        Project existing = storedProject(1L, true);
        existing.setSyncConfig("{\"tableNameMapping\":{\"A\":\"X\"}}");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(existing));
        SyncConfig config = new SyncConfig();
        config.getTableNameMapping().put("A", "Y");

        assertThatThrownBy(() -> service.saveConfig(1L, config, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.mapping.running");
        verify(projectRepository, never()).save(any());
    }

    /** A stopped project whose previous round is still wrapping up must not be told to
     *  "stop the sync" — it already is stopped. The honest message points at waiting or the
     *  force-unlock action, which is what actually ends a lease the user cannot reach. */
    @Test
    void changingTheTableMappingWhileAStoppedProjectWrapsUpSaysToWait() {
        Project existing = storedProject(1L, false);
        existing.setSyncConfig("{\"tableNameMapping\":{\"A\":\"X\"}}");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(existing));
        SyncTask running = new SyncTask();
        running.setLockOwner("node-a:8081");
        running.setLockExpiresAt(Instant.now().plusSeconds(60));
        when(taskStore.find(1L)).thenReturn(Optional.of(running));
        SyncConfig config = new SyncConfig();
        config.getTableNameMapping().put("A", "Y");

        assertThatThrownBy(() -> service.saveConfig(1L, config, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.stillStopping");
    }

    @Test
    void savingTheCursorColumnWhileAStoppedProjectWrapsUpSaysToWait() {
        Project existing = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(existing));
        SyncTask running = new SyncTask();
        running.setLockOwner("node-a:8081");
        running.setLockExpiresAt(Instant.now().plusSeconds(60));
        when(taskStore.find(1L)).thenReturn(Optional.of(running));

        assertThatThrownBy(() -> service.saveCursorColumn(1L, "T", "id", AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.stillStopping");
    }

    @Test
    void whitespaceInsideMappedTargetNamesIsRemovedBeforeSaving() {
        Project existing = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(existing));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("orders")));
        // 含普通空格、全角空格(U+3000)与制表符:浏览器侧 /\s/ 会去掉它们,
        // 服务端必须与之一致,不能只认 ASCII 空格。
        config.getTableNameMapping().put("orders", " ord\u3000ers_copy\t");

        service.saveConfig(1L, config, AccessGuard.system());

        ArgumentCaptor<SyncConfig> captor = ArgumentCaptor.forClass(SyncConfig.class);
        verify(contextFactory).serializeConfig(captor.capture());
        assertThat(captor.getValue().getTableNameMapping())
                .containsExactly(java.util.Map.entry("orders", "orders_copy"));
    }

    @Test
    void blankTargetsAndMappingsToTheSameNameAreNotPersisted() {
        Project existing = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(existing));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(
                java.util.List.of("orders", "products")));
        // A blank input means "keep the source name"; a target identical to its source is
        // the same statement written out. Neither belongs in the stored map.
        config.getTableNameMapping().put("orders", "   ");
        config.getTableNameMapping().put("products", " products ");

        service.saveConfig(1L, config, AccessGuard.system());

        ArgumentCaptor<SyncConfig> captor = ArgumentCaptor.forClass(SyncConfig.class);
        verify(contextFactory).serializeConfig(captor.capture());
        assertThat(captor.getValue().getTableNameMapping()).isEmpty();
    }

    @Test
    void aLegacyMappingThatNormalisesToNothingDoesNotBlockSavingWhileEnabled() {
        Project existing = storedProject(1L, true);
        // Hand-edited legacy value: the form resubmits exactly what it displayed, and
        // normalisation drops it on both sides, so this is not a topology change.
        existing.setSyncConfig("{\"tables\":[\"A\"],\"tableNameMapping\":{\"A\":\" A \"}}");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(existing));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("A")));
        config.getTableNameMapping().put("A", " A ");

        assertThatCode(() -> service.saveConfig(1L, config, AccessGuard.system())).doesNotThrowAnyException();
        verify(projectRepository).save(any());
    }

    @Test
    void deselectedTablesLoseTheirAccumulatedSyncState() {
        Project existing = storedProject(1L, false);
        existing.setSyncConfig("{\"tables\":[\"A\",\"B\"],\"objectSelectionExplicit\":true}");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(existing));
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        SyncConfig config = new SyncConfig();
        config.setObjectSelectionExplicit(true);
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("A")));

        service.saveConfig(1L, config, AccessGuard.system());

        verify(stateWriter).discardTableState(1L, "B");
        verify(stateWriter, never()).discardTableState(1L, "A");
    }

    @Test
    void anUnchangedMappingStillSavesWhileEnabled() {
        Project existing = storedProject(1L, true);
        existing.setSyncConfig("{\"tables\":[\"A\"]}");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(existing));
        when(contextFactory.serializeConfig(any())).thenReturn("{\"tables\":[\"A\"]}");
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("A")));
        config.setCronExpression("0 0/30 * * * ?");

        assertThatCode(() -> service.saveConfig(1L, config, AccessGuard.system())).doesNotThrowAnyException();
        verify(projectRepository).save(any());
    }

    // --- cloning a project -----------------------------------------------------------------

    @Test
    void saveAsCloneCopiesTheStoredSettingsVerbatimWhenNothingNeedsResetting() {
        Project source = project(1L);
        source.setSyncConfig("{\"tables\":[\"A\"],\"tableNameMapping\":{\"A\":\"X\"}}");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(source));
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        Project clone = project(null);
        clone.setName("proj (copy)");

        Project saved = service.saveAsClone(clone, 1L, AccessGuard.system());

        // Verbatim, not re-serialized from a parsed config: fields this version does not
        // know (a newer version's config) must survive the clone.
        assertThat(saved.getSyncConfig()).isEqualTo(source.getSyncConfig());
        // One save: the row and its settings commit together, so a failed clone cannot
        // leave an empty project behind.
        verify(projectRepository, org.mockito.Mockito.times(1)).save(any());
        // Runtime state belongs to the source's history; the clone starts from zero.
        verify(progressRepository, never()).findByProjectId(any());
        verify(checkpointRepository, never()).deleteByProjectId(any());
    }

    /**
     * {@code truncateBeforeInitialLoad} empties the target table on the clone's very first
     * run. Carried over from the source it is a one-click data wipe on a database the user
     * may not have meant to touch — the other destructive flags describe ongoing behavior
     * (drop columns on a detected diff, mirror deletions) and stay part of the copied config.
     */
    @Test
    void saveAsCloneForcesTruncateBeforeTheFirstLoadOff() throws Exception {
        Project source = project(1L);
        source.setSyncConfig("{\"tables\":[\"A\"],\"truncateBeforeInitialLoad\":true,"
                + "\"futureField\":{\"k\":1}}");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(source));
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        Project clone = project(null);
        clone.setName("proj (copy)");

        Project saved = service.saveAsClone(clone, 1L, AccessGuard.system());

        tools.jackson.databind.JsonNode node =
                new tools.jackson.databind.ObjectMapper().readTree(saved.getSyncConfig());
        assertThat(node.path("truncateBeforeInitialLoad").asBoolean()).isFalse();
        // Unknown-to-this-version fields survive the reset.
        assertThat(node.path("futureField").path("k").asInt()).isEqualTo(1);
        assertThat(node.path("tables").get(0).asString()).isEqualTo("A");
    }

    @Test
    void saveAsCloneGivesARedisProjectItsOwnKeyNamespace() throws Exception {
        // A clone copies the settings verbatim, projection included. The key prefix is a
        // namespace: two projects projecting into one Redis target must not share one, or each
        // project's writes silently overwrite the other's keys. The copy gets the default prefix
        // for its own id; the rest of the copied projection survives untouched.
        Project source = project(1L);
        source.setSyncConfig("{\"tables\":[\"A\"],\"redisProjection\":"
                + "{\"keyPrefix\":\"shared:\",\"valueFormat\":\"HASH\"}}");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(source));
        when(projectRepository.save(any())).thenAnswer(inv -> {
            Project p = inv.getArgument(0);
            if (p.getId() == null) {
                p.setId(42L);
            }
            return p;
        });
        Project clone = project(null);
        clone.setName("proj (copy)");
        clone.setSourceDbId(1L);
        clone.setTargetKind(SyncTargetKind.REDIS);
        clone.setTargetRedisId(7L);
        RedisTarget redisTarget = new RedisTarget();
        redisTarget.setName("cache");
        when(redisPolicy.requireTarget(any())).thenReturn(redisTarget);

        Project saved = service.saveAsClone(clone, 1L, AccessGuard.system());

        tools.jackson.databind.JsonNode node =
                new tools.jackson.databind.ObjectMapper().readTree(saved.getSyncConfig());
        assertThat(node.path("redisProjection").path("keyPrefix").asString())
                .isEqualTo("jync:42:");
        assertThat(node.path("redisProjection").path("valueFormat").asString())
                .isEqualTo("HASH");
        assertThat(node.path("tables").get(0).asString()).isEqualTo("A");
    }

    @Test
    void saveAsCloneGivesAJDBCCloneOfARedisProjectItsOwnKeyNamespace() throws Exception {
        // The clone form lets the user pick any target, so a Redis project can be cloned into
        // a JDBC one. The copied config then still carries the source's projection node. If
        // the clone is later switched back to Redis, start reuses that stale prefix and the
        // two projects silently overwrite each other's keys. The rekey follows the copied
        // projection, not the clone's current target kind.
        Project source = project(1L);
        source.setSyncConfig("{\"tables\":[\"A\"],\"redisProjection\":"
                + "{\"keyPrefix\":\"shared:\",\"valueFormat\":\"HASH\"}}");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(source));
        when(projectRepository.save(any())).thenAnswer(inv -> {
            Project p = inv.getArgument(0);
            if (p.getId() == null) {
                p.setId(42L);
            }
            return p;
        });
        Project clone = project(null);
        clone.setName("proj (copy)");
        clone.setSourceDbId(1L);
        clone.setTargetKind(SyncTargetKind.JDBC);
        clone.setTargetDbId(2L);

        Project saved = service.saveAsClone(clone, 1L, AccessGuard.system());

        tools.jackson.databind.JsonNode node =
                new tools.jackson.databind.ObjectMapper().readTree(saved.getSyncConfig());
        assertThat(node.path("redisProjection").path("keyPrefix").asString())
                .isEqualTo("jync:42:");
        assertThat(node.path("redisProjection").path("valueFormat").asString())
                .isEqualTo("HASH");
        assertThat(node.path("tables").get(0).asString()).isEqualTo("A");
    }

    @Test
    void aJdbcCloneOfADatabaseProjectDoesNotGainAProjectionNode() {
        // Nothing was copied to re-key: a JDBC project's settings must stay free of the
        // Redis-only node, or its config would claim a projection it never had.
        Project source = project(1L);
        source.setSyncConfig("{\"tables\":[\"A\"]}");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(source));
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        Project clone = project(null);
        clone.setName("proj (copy)");
        clone.setSourceDbId(1L);
        clone.setTargetKind(SyncTargetKind.JDBC);
        clone.setTargetDbId(2L);

        Project saved = service.saveAsClone(clone, 1L, AccessGuard.system());

        assertThat(saved.getSyncConfig()).isEqualTo("{\"tables\":[\"A\"]}");
    }

    // --- object-selection guards -------------------------------------------------------------

    private SyncConfig explicitlyEmptySelection() {
        SyncConfig config = new SyncConfig();
        config.setObjectSelectionExplicit(true);
        return config;
    }

    @Test
    void startRefusesWhenTheSavedSelectionIsEmpty() {
        Project project = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(contextFactory.parseConfig(project)).thenReturn(explicitlyEmptySelection());

        // Nothing is selected, so starting would only schedule empty cycles — refuse before
        // the enabled flag is persisted and before any consumer is launched.
        assertThatThrownBy(() -> service.start(1L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.no.objects");
        assertThat(project.getEnabled()).isNotEqualTo(Boolean.TRUE);
        verify(projectRepository, never()).save(any());
        verify(scheduler, never()).schedule(any());
        verify(cdcManager, never()).ensureStarted(any());
    }

    @Test
    void startStillRunsForALegacyEmptySelection() {
        Project project = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        when(contextFactory.parseConfig(project)).thenReturn(new SyncConfig());
        when(cdcManager.strategyOf(project)).thenReturn(com.qqmu.jync.model.CaptureStrategy.POLLING);

        service.start(1L, AccessGuard.system());

        // Legacy empty means "all" — there is still work to schedule.
        assertThat(project.getEnabled()).isTrue();
        verify(scheduler).schedule(project);
        verify(scheduler).triggerNow(1L);
    }

    @Test
    void syncNowRefusesWhenTheSavedSelectionIsEmpty() {
        Project project = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(cdcManager.strategyOf(project))
                .thenReturn(com.qqmu.jync.model.CaptureStrategy.POLLING);
        when(contextFactory.parseConfig(project)).thenReturn(explicitlyEmptySelection());

        assertThatThrownBy(() -> service.syncNow(1L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.no.objects");
        verify(taskRunner, never()).runOnce(any());
    }

    @Test
    void syncNowRefusesACacheProjectWhoseStoredStrategyIsStillPolling() {
        // Switching a polling project's target to Redis keeps the stored config; the detail
        // page no longer offers POLLING for a cache target, so this row is reachable only
        // through a stale page or a direct API call. Running a JDBC cycle here fails inside
        // the task (there is no target database) and parks an English error on the cache
        // project; the same answer start gives is the correct one.
        Project project = storedProject(1L, false);
        project.setTargetKind(SyncTargetKind.REDIS);
        project.setTargetDbId(null);
        project.setTargetRedisId(9L);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(cdcManager.strategyOf(project))
                .thenReturn(com.qqmu.jync.model.CaptureStrategy.POLLING);

        assertThatThrownBy(() -> service.syncNow(1L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.redis.cdcOnly");
        verify(taskRunner, never()).runOnce(any());
    }

    @Test
    void startRefusesAPollingProjectWhenEverySyncOptionIsOff() {
        Project project = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(contextFactory.parseConfig(project)).thenReturn(pollingWithNoOptions());

        // No enabled category can write anything: scheduling would only connect and read.
        assertThatThrownBy(() -> service.start(1L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.no.options");
        assertThat(project.getEnabled()).isNotEqualTo(Boolean.TRUE);
        verify(projectRepository, never()).save(any());
        verify(scheduler, never()).schedule(any());
        verify(cdcManager, never()).ensureStarted(any());
    }

    @Test
    void startRefusesAnInvalidStoredCronInsteadOfEnablingAProjectWithNoJob() {
        Project project = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        // A 5-field Linux cron can reach the row by clone or a direct edit; the start used to
        // commit the enabled flag and then fail in afterCommit, leaving a "running" project
        // whose cron never fires.
        SyncConfig config = new SyncConfig();
        config.setCronExpression("*/5 * * * *");
        when(contextFactory.parseConfig(project)).thenReturn(config);

        assertThatThrownBy(() -> service.start(1L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.cron.invalid");
        assertThat(project.getEnabled()).isNotEqualTo(Boolean.TRUE);
        verify(projectRepository, never()).save(any());
        verify(scheduler, never()).schedule(any());
    }

    @Test
    void startStillRunsCdcWhenEveryPollingOptionIsOff() {
        Project project = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        SyncConfig config = pollingWithNoOptions();
        config.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);
        when(contextFactory.parseConfig(project)).thenReturn(config);
        when(cdcManager.strategyOf(project))
                .thenReturn(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);

        service.start(1L, AccessGuard.system());

        // The consumer replays row events regardless of the polling switches; blocking
        // Start here would disable a mode that still has work to do.
        assertThat(project.getEnabled()).isTrue();
        verify(cdcManager).ensureStarted(project);
        verify(scheduler, never()).schedule(any());
    }

    private Connection dmSourceConnection(String rlogAppendLogic) throws Exception {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        java.sql.ResultSet rs = mock(java.sql.ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("V$DM_INI"))).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getString(1)).thenReturn(rlogAppendLogic);
        return conn;
    }

    private DatabaseConfig dmSource() {
        DatabaseConfig source = new DatabaseConfig();
        source.setId(10L);
        source.setType(DatabaseType.DM);
        when(databaseConfigRepository.findById(10L)).thenReturn(Optional.of(source));
        return source;
    }

    @Test
    void startRefusesDmLogMinerWhenRlogAppendLogicIsNeitherOneNorTwo() throws Exception {
        Project project = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        SyncConfig config = pollingWithNoOptions();
        config.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.LOGMINER_CDC);
        when(contextFactory.parseConfig(project)).thenReturn(config);
        DatabaseConfig source = dmSource();
        Connection conn = dmSourceConnection("0");
        when(dataSourceManager.getConnection(source)).thenReturn(conn);

        assertThatThrownBy(() -> service.start(1L, AccessGuard.system()))
                .isInstanceOf(com.qqmu.jync.service.cdc.DmRlogAppendLogicException.class)
                .hasMessage("error.cdc.dm.rlogAppendLogic");
        assertThat(project.getEnabled()).isNotEqualTo(Boolean.TRUE);
        verify(projectRepository, never()).save(any());
        verify(cdcManager, never()).ensureStarted(any());
    }

    @Test
    void startAllowsDmLogMinerRlogAppendLogicOneForADirectJdbcTarget() throws Exception {
        Project project = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        SyncConfig config = pollingWithNoOptions();
        config.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.LOGMINER_CDC);
        when(contextFactory.parseConfig(project)).thenReturn(config);
        when(cdcManager.strategyOf(project))
                .thenReturn(com.qqmu.jync.model.CaptureStrategy.LOGMINER_CDC);
        DatabaseConfig source = dmSource();
        Connection conn = dmSourceConnection("1");
        when(dataSourceManager.getConnection(source)).thenReturn(conn);

        service.start(1L, AccessGuard.system());

        assertThat(project.getEnabled()).isTrue();
        verify(cdcManager).ensureStarted(project);
    }

    @Test
    void oracleLogMinerStartDoesNotOpenTheDmParameterCheck() throws Exception {
        Project project = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        SyncConfig config = pollingWithNoOptions();
        config.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.LOGMINER_CDC);
        when(contextFactory.parseConfig(project)).thenReturn(config);
        when(cdcManager.strategyOf(project))
                .thenReturn(com.qqmu.jync.model.CaptureStrategy.LOGMINER_CDC);
        DatabaseConfig source = new DatabaseConfig();
        source.setId(10L);
        source.setType(DatabaseType.ORACLE);
        when(databaseConfigRepository.findById(10L)).thenReturn(Optional.of(source));

        service.start(1L, AccessGuard.system());

        assertThat(project.getEnabled()).isTrue();
        verify(dataSourceManager, never()).getConnection(any(DatabaseConfig.class));
    }

    @Test
    void startAllowsDmLogMinerWhenRlogAppendLogicIsTwo() throws Exception {
        Project project = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        SyncConfig config = pollingWithNoOptions();
        config.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.LOGMINER_CDC);
        when(contextFactory.parseConfig(project)).thenReturn(config);
        when(cdcManager.strategyOf(project))
                .thenReturn(com.qqmu.jync.model.CaptureStrategy.LOGMINER_CDC);
        DatabaseConfig source = dmSource();
        Connection conn = dmSourceConnection("2");
        when(dataSourceManager.getConnection(source)).thenReturn(conn);

        service.start(1L, AccessGuard.system());

        assertThat(project.getEnabled()).isTrue();
        verify(cdcManager).ensureStarted(project);
    }

    @Test
    void syncNowRefusesAPollingProjectWhenEverySyncOptionIsOff() {
        Project project = storedProject(1L, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(cdcManager.strategyOf(project))
                .thenReturn(com.qqmu.jync.model.CaptureStrategy.POLLING);
        when(contextFactory.parseConfig(project)).thenReturn(pollingWithNoOptions());

        assertThatThrownBy(() -> service.syncNow(1L, AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.no.options");
        verify(taskRunner, never()).runOnce(any());
    }

    /**
     * 拒绝只带走一个 i18n 键,判据本身没有落点。同一条 error.project.no.options 可能来自
     * 「五个开关全关」,也可能来自「已开启的选项在同步对象里一个都没选」——用户反馈的截图
     * 只反映页面,复现不了当时的保存态,只能对着代码猜是哪一种。把判据(策略、五个开关、
     * 显式选择、三类已选数量)写进日志,下一次反馈就有一条可对照的记录。
     */
    @Test
    void refusingAConfigWithNoWorkLogsTheStateItJudged() {
        Project project = storedProject(1L, false);
        project.setName("orders-sync");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(contextFactory.parseConfig(project)).thenReturn(pollingWithNoOptions());

        ListAppender<ILoggingEvent> logs = LogCapture.attach(ProjectService.class);
        try {
            assertThatThrownBy(() -> service.start(1L, AccessGuard.system()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("error.project.no.options");
        } finally {
            LogCapture.detach(ProjectService.class, logs);
        }

        assertThat(LogCapture.messagesAt(Level.INFO, logs))
                .as("the refusal must leave the values it judged in the log")
                .anySatisfy(message -> assertThat(message)
                        .contains("orders-sync")
                        .contains("error.project.no.options")
                        .contains("strategy=POLLING")
                        .contains("structure=false")
                        .contains("data=false")
                        .contains("explicitSelection=false")
                        .contains("selectedTables=1"));
    }

    private SyncConfig pollingWithNoOptions() {
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("orders")));
        config.setSyncStructure(false);
        config.setSyncData(false);
        config.setSyncIndexes(false);
        config.setSyncViews(false);
        config.setSyncProcedures(false);
        return config;
    }

    @Test
    void tableStatusesCarryAnIncrementalStateFromProjectAndCursorCapability() {
        Project project = project(1L);
        project.setOwnerUsername("admin");
        project.setEnabled(true);
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("ORDERS")));
        ProgressStatusRow done = new ProgressStatusRow("ORDERS", true, 0L, null,
                "TIMESTAMP", null, null, null);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(taskStore.find(1L)).thenReturn(Optional.empty());
        when(progressRepository.findStatusRowsByProjectId(1L, com.qqmu.jync.model.ObjectType.TABLE))
                .thenReturn(java.util.List.of(done));
        stubCheckpoints();

        assertThat(service.findTableSyncStatuses(1L, config).get(0).incremental())
                .isEqualTo(ProjectService.IncrementalState.RUNNING);

        project.setEnabled(false);
        assertThat(service.findTableSyncStatuses(1L, config).get(0).incremental())
                .isEqualTo(ProjectService.IncrementalState.PAUSED);

        project.setEnabled(true);
        SyncTask failed = new SyncTask();
        failed.setStatus(TaskStatus.ERROR);
        when(taskStore.find(1L)).thenReturn(Optional.of(failed));
        assertThat(service.findTableSyncStatuses(1L, config).get(0).incremental())
                .isEqualTo(ProjectService.IncrementalState.ERROR);
    }

    @Test
    void anIncompleteCdcBaselineWaitsAndAPollingCursorThatCannotDetectUpdatesIsLimited() {
        Project project = project(1L);
        project.setOwnerUsername("admin");
        project.setEnabled(true);
        SyncConfig cdc = new SyncConfig();
        cdc.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);
        cdc.setTables(new java.util.LinkedHashSet<>(java.util.List.of("ORDERS")));
        ProgressStatusRow done = new ProgressStatusRow("ORDERS", true, 0L, null,
                null, null, null, null);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(taskStore.find(1L)).thenReturn(Optional.empty());
        when(progressRepository.findStatusRowsByProjectId(1L, com.qqmu.jync.model.ObjectType.TABLE))
                .thenReturn(java.util.List.of(done));
        stubCheckpoints();
        when(positionStore.find(1L)).thenReturn(Optional.empty());

        assertThat(service.findTableSyncStatuses(1L, cdc).get(0).incremental())
                .isEqualTo(ProjectService.IncrementalState.WAITING);

        SyncConfig polling = new SyncConfig();
        polling.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.POLLING);
        polling.setTables(cdc.getTables());
        when(progressRepository.findStatusRowsByProjectId(1L, com.qqmu.jync.model.ObjectType.TABLE))
                .thenReturn(java.util.List.of(new ProgressStatusRow("ORDERS", true, 0L, null,
                        "NONE", null, null, null)));
        assertThat(service.findTableSyncStatuses(1L, polling).get(0).incremental())
                .isEqualTo(ProjectService.IncrementalState.LIMITED);
    }

    @Test
    void queuedTableIsDistinguishedFromTheTableActuallyLoading() {
        Project project = project(1L);
        project.setOwnerUsername("admin");
        project.setEnabled(true);
        SyncConfig cdc = new SyncConfig();
        cdc.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);
        cdc.setTables(new java.util.LinkedHashSet<>(
                java.util.List.of("ORDERS", "CUSTOMERS")));
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(taskStore.find(1L)).thenReturn(Optional.empty());
        when(progressRepository.findStatusRowsByProjectId(1L,
                com.qqmu.jync.model.ObjectType.TABLE)).thenReturn(java.util.List.of(
                new ProgressStatusRow("ORDERS", false, 0L, null, null, null, null, null),
                new ProgressStatusRow("CUSTOMERS", false, 0L, null, null, null, null, null)));
        stubCheckpoints();
        com.qqmu.jync.service.sync.FullLoadActivity.begin(1L, "ORDERS");
        try {
            java.util.List<ProjectService.TableSyncStatus> statuses =
                    service.findTableSyncStatuses(1L, cdc);
            ProjectService.TableSyncStatus orders = statuses.stream()
                    .filter(s -> s.name().equals("ORDERS")).findFirst().orElseThrow();
            ProjectService.TableSyncStatus customers = statuses.stream()
                    .filter(s -> s.name().equals("CUSTOMERS")).findFirst().orElseThrow();
            assertThat(orders.state()).isEqualTo(ProjectService.SyncState.IN_PROGRESS);
            assertThat(orders.queued()).isFalse();
            assertThat(customers.state()).isEqualTo(ProjectService.SyncState.IN_PROGRESS);
            assertThat(customers.queued()).isTrue();
        } finally {
            com.qqmu.jync.service.sync.FullLoadActivity.end(1L, "ORDERS");
        }
        // Without an active tracker on this node the queued flag is not guessed.
        assertThat(service.findTableSyncStatuses(1L, cdc).stream()
                .filter(s -> s.name().equals("CUSTOMERS")).findFirst().orElseThrow().queued())
                .isFalse();
    }

    @Test
    void anAdoptedExternalBaselineMarksOnlyTheTablesItCoveredComplete() {
        Project project = project(1L);
        project.setOwnerUsername("admin");
        project.setEnabled(false);
        SyncConfig cdc = new SyncConfig();
        cdc.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);
        cdc.setTables(new java.util.LinkedHashSet<>(java.util.List.of("ORDERS", "CUSTOMERS")));
        com.qqmu.jync.model.CdcPosition position = new com.qqmu.jync.model.CdcPosition();
        position.setProjectId(1L);
        position.setBaselineDone(true);
        position.setExternalBaselineTableNames(Set.of("ORDERS"));
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(taskStore.find(1L)).thenReturn(Optional.empty());
        when(progressRepository.findStatusRowsByProjectId(1L, com.qqmu.jync.model.ObjectType.TABLE))
                .thenReturn(java.util.List.of());
        stubCheckpoints();
        when(positionStore.find(1L)).thenReturn(Optional.of(position));

        java.util.List<ProjectService.TableSyncStatus> statuses =
                service.findTableSyncStatuses(1L, cdc);

        ProjectService.TableSyncStatus orders = statuses.stream()
                .filter(s -> s.name().equals("ORDERS")).findFirst().orElseThrow();
        ProjectService.TableSyncStatus customers = statuses.stream()
                .filter(s -> s.name().equals("CUSTOMERS")).findFirst().orElseThrow();
        assertThat(orders.state()).isEqualTo(ProjectService.SyncState.COMPLETED);
        assertThat(orders.externalBaseline()).isTrue();
        assertThat(orders.incremental()).isEqualTo(ProjectService.IncrementalState.PAUSED);
        assertThat(orders.rowsSyncedTotal()).isNull();
        assertThat(orders.fullLoadPercent()).isNull();
        assertThat(customers.state()).isEqualTo(ProjectService.SyncState.NOT_STARTED);
        assertThat(customers.externalBaseline()).isFalse();
        assertThat(customers.incremental()).isEqualTo(ProjectService.IncrementalState.NOT_STARTED);

        project.setEnabled(true);
        assertThat(service.findTableSyncStatuses(1L, cdc).stream()
                .filter(s -> s.name().equals("ORDERS")).findFirst().orElseThrow().incremental())
                .isEqualTo(ProjectService.IncrementalState.RUNNING);
    }

    @Test
    void aReloadOverAnExternallySeededTableIsNotStillShownAsExternal() {
        Project project = project(1L);
        project.setOwnerUsername("admin");
        project.setEnabled(true);
        SyncConfig cdc = new SyncConfig();
        cdc.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);
        cdc.setTables(new java.util.LinkedHashSet<>(java.util.List.of("ORDERS")));
        com.qqmu.jync.model.CdcPosition position = new com.qqmu.jync.model.CdcPosition();
        position.setProjectId(1L);
        position.setBaselineDone(true);
        position.setExternalBaselineTableNames(Set.of("ORDERS"));
        ProgressStatusRow reloading = new ProgressStatusRow("ORDERS", false, 0L, null,
                "TIMESTAMP", "UPDATED_AT", true, false);
        SyncTask running = new SyncTask();
        running.setLockOwner("node-a");
        running.setLockExpiresAt(java.time.Instant.now().plusSeconds(60));
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(taskStore.find(1L)).thenReturn(Optional.of(running));
        when(positionStore.find(1L)).thenReturn(Optional.of(position));
        when(progressRepository.findStatusRowsByProjectId(1L, com.qqmu.jync.model.ObjectType.TABLE))
                .thenReturn(java.util.List.of(reloading));
        stubCheckpoints(summary("ORDERS", 1, 0, 50, 0, java.time.Instant.now(), 0));

        ProjectService.TableSyncStatus status = service.findTableSyncStatuses(1L, cdc).get(0);

        assertThat(status.externalBaseline()).isFalse();
        assertThat(status.state()).isEqualTo(ProjectService.SyncState.IN_PROGRESS);
        assertThat(status.rowsCopied()).isEqualTo(50L);
        assertThat(status.rowsSyncedTotal()).isEqualTo(50L);
    }

    @Test
    void aClassicReloadOfAnExternallySeededTableIsNotStillShownAsExternal() {
        Project project = project(1L);
        project.setOwnerUsername("admin");
        project.setEnabled(false);
        SyncConfig cdc = new SyncConfig();
        cdc.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);
        cdc.setTables(new java.util.LinkedHashSet<>(java.util.List.of("ORDERS")));
        com.qqmu.jync.model.CdcPosition position = new com.qqmu.jync.model.CdcPosition();
        position.setProjectId(1L);
        position.setBaselineDone(true);
        position.setExternalBaselineTableNames(Set.of("ORDERS"));
        ProgressStatusRow reloading = new ProgressStatusRow("ORDERS", false, 0L, null,
                "TIMESTAMP", "UPDATED_AT", true, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(positionStore.find(1L)).thenReturn(Optional.of(position));
        when(progressRepository.findStatusRowsByProjectId(1L, com.qqmu.jync.model.ObjectType.TABLE))
                .thenReturn(java.util.List.of(reloading));
        stubCheckpoints();

        ProjectService.TableSyncStatus status = service.findTableSyncStatuses(1L, cdc).get(0);

        assertThat(status.externalBaseline()).isFalse();
        assertThat(status.state()).isEqualTo(ProjectService.SyncState.INCOMPLETE);
    }

    @Test
    void anAllTablesConfigUsesTheAdoptedExternalScopeForItsTableList() {
        Project project = project(1L);
        project.setOwnerUsername("admin");
        project.setEnabled(false);
        SyncConfig cdc = new SyncConfig();
        cdc.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);
        // Legacy "all tables": no names and no explicit selection; progress was cleared at
        // adoption, so the recorded external scope is the only table list available.
        com.qqmu.jync.model.CdcPosition position = new com.qqmu.jync.model.CdcPosition();
        position.setProjectId(1L);
        position.setBaselineDone(true);
        position.setExternalBaselineTableNames(Set.of("ORDERS"));
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(taskStore.find(1L)).thenReturn(Optional.empty());
        when(progressRepository.findStatusRowsByProjectId(1L, com.qqmu.jync.model.ObjectType.TABLE))
                .thenReturn(java.util.List.of());
        stubCheckpoints();
        when(positionStore.find(1L)).thenReturn(Optional.of(position));

        ProjectService.TableSyncStatus status = service.findTableSyncStatuses(1L, cdc).get(0);

        assertThat(status.name()).isEqualTo("ORDERS");
        assertThat(status.state()).isEqualTo(ProjectService.SyncState.COMPLETED);
        assertThat(status.externalBaseline()).isTrue();
    }

    @Test
    void aProgressRowBeforeTheFirstCheckpointIsInProgressWhileTheProjectRuns() {
        Project project = project(1L);
        project.setOwnerUsername("admin");
        project.setEnabled(true);
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("COURSE")));
        ProgressStatusRow started = new ProgressStatusRow("COURSE", false, 0L, null,
                null, null, null, null);
        SyncTask running = new SyncTask();
        running.setLockOwner("node-a");
        running.setLockExpiresAt(java.time.Instant.now().plusSeconds(60));
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(taskStore.find(1L)).thenReturn(Optional.of(running));
        when(progressRepository.findStatusRowsByProjectId(1L, com.qqmu.jync.model.ObjectType.TABLE))
                .thenReturn(java.util.List.of(started));
        stubCheckpoints();

        ProjectService.TableSyncStatus status = service.findTableSyncStatuses(1L, config).get(0);

        assertThat(status.state()).isEqualTo(ProjectService.SyncState.IN_PROGRESS);
        assertThat(status.incremental()).isEqualTo(ProjectService.IncrementalState.NOT_STARTED);
        assertThat(status.rowsCopied()).isNull();
    }

    @Test
    void aCheckpointStoredInDifferentCaseStillMarksTheTableInProgress() {
        Project project = project(1L);
        project.setOwnerUsername("admin");
        project.setEnabled(true);
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("orders")));
        ProgressStatusRow started = new ProgressStatusRow("orders", false, 0L, null,
                null, null, null, null);
        SyncTask running = new SyncTask();
        running.setLockOwner("node-a");
        running.setLockExpiresAt(java.time.Instant.now().plusSeconds(60));
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(taskStore.find(1L)).thenReturn(Optional.of(running));
        when(progressRepository.findStatusRowsByProjectId(1L, com.qqmu.jync.model.ObjectType.TABLE))
                .thenReturn(java.util.List.of(started));
        stubCheckpoints(summary("ORDERS", 1, 0, 100, 0, java.time.Instant.now(), 0));

        ProjectService.TableSyncStatus status = service.findTableSyncStatuses(1L, config).get(0);

        assertThat(status.state()).isEqualTo(ProjectService.SyncState.IN_PROGRESS);
        assertThat(status.rowsCopied()).isEqualTo(100L);
        assertThat(status.rowsSyncedTotal()).isEqualTo(100L);
    }

    @Test
    void anActiveFullLoadAddsItsInFlightRowsToTheAlreadyPersistedTotal() {
        Project project = project(1L);
        project.setOwnerUsername("admin");
        project.setEnabled(true);
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("ORDERS")));
        ProgressStatusRow started = new ProgressStatusRow("ORDERS", false, 1200L, null,
                null, null, null, null);
        SyncTask running = new SyncTask();
        running.setLockOwner("node-a");
        running.setLockExpiresAt(java.time.Instant.now().plusSeconds(60));
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(taskStore.find(1L)).thenReturn(Optional.of(running));
        when(progressRepository.findStatusRowsByProjectId(1L, com.qqmu.jync.model.ObjectType.TABLE))
                .thenReturn(java.util.List.of(started));
        java.time.Instant chunkAt = java.time.Instant.parse("2026-11-27T15:10:22Z");
        stubCheckpoints(summary("ORDERS", 1, 0, 300, 0, chunkAt, 0));

        ProjectService.TableSyncStatus status = service.findTableSyncStatuses(1L, config).get(0);

        // The persisted total only moves when the load commits; the checkpoint rows are the
        // rows this load has actually written so far. Its timestamp is the last committed
        // chunk, so 上次同步 moves while the load is still running.
        assertThat(status.rowsSyncedTotal()).isEqualTo(1500L);
        assertThat(status.rowsCopied()).isEqualTo(300L);
        assertThat(status.lastSyncTime()).isEqualTo(chunkAt);
    }

    @Test
    void anActiveFullLoadReportsAPercentageFromTheStoredStatisticsEstimate() {
        Project project = project(1L);
        project.setOwnerUsername("admin");
        project.setEnabled(true);
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("ORDERS")));
        ProgressStatusRow started = new ProgressStatusRow("ORDERS", false, 0L, null,
                null, null, null, null, 200L, null);
        SyncTask running = new SyncTask();
        running.setLockOwner("node-a");
        running.setLockExpiresAt(java.time.Instant.now().plusSeconds(60));
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(taskStore.find(1L)).thenReturn(Optional.of(running));
        when(progressRepository.findStatusRowsByProjectId(1L, com.qqmu.jync.model.ObjectType.TABLE))
                .thenReturn(java.util.List.of(started));
        stubCheckpoints(summary("ORDERS", 1, 0, 50, 0, java.time.Instant.now(), 0));

        ProjectService.TableSyncStatus status = service.findTableSyncStatuses(1L, config).get(0);

        assertThat(status.state()).isEqualTo(ProjectService.SyncState.IN_PROGRESS);
        assertThat(status.fullLoadPercent()).isEqualTo(25);
    }

    @Test
    void aTableWhoseCursorWasClearedIsNotReportedAsCompletedAtOneHundred() {
        Project project = project(1L);
        project.setOwnerUsername("admin");
        project.setEnabled(false);
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("ORDERS")));
        // clearCursor: initialLoadDone stays true, the cursor is null, and the table is
        // waiting for the reload the audit/cursor change requested.
        ProgressStatusRow cleared = new ProgressStatusRow("ORDERS", true, 100L, null,
                "TIMESTAMP", "UPDATED_AT", true, false, null, null, false);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(taskStore.find(1L)).thenReturn(Optional.empty());
        when(progressRepository.findStatusRowsByProjectId(1L, com.qqmu.jync.model.ObjectType.TABLE))
                .thenReturn(java.util.List.of(cleared));
        stubCheckpoints();

        ProjectService.TableSyncStatus status = service.findTableSyncStatuses(1L, config).get(0);

        assertThat(status.state()).isEqualTo(ProjectService.SyncState.INCOMPLETE);
        assertThat(status.fullLoadPercent()).isNull();
    }

    @Test
    void aCompletedFullLoadStillReportsOneHundredPercentAfterItsCheckpointsAreGone() {
        Project project = project(1L);
        project.setOwnerUsername("admin");
        project.setEnabled(true);
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("ORDERS")));
        ProgressStatusRow done = new ProgressStatusRow("ORDERS", true, 2_300_000L, null,
                null, null, null, null, null, java.time.Instant.now());
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(taskStore.find(1L)).thenReturn(Optional.empty());
        when(progressRepository.findStatusRowsByProjectId(1L, com.qqmu.jync.model.ObjectType.TABLE))
                .thenReturn(java.util.List.of(done));
        stubCheckpoints();

        ProjectService.TableSyncStatus status = service.findTableSyncStatuses(1L, config).get(0);

        assertThat(status.state()).isEqualTo(ProjectService.SyncState.COMPLETED);
        assertThat(status.fullLoadPercent()).isEqualTo(100);
        assertThat(status.rowsSyncedTotal()).isEqualTo(2_300_000L);
    }

    @Test
    void checkpointsOnAStoppedProjectAreIncompleteNotStillRunning() {
        Project project = project(1L);
        project.setOwnerUsername("admin");
        project.setEnabled(false);
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(java.util.List.of("ORDERS")));
        ProgressStatusRow partial = new ProgressStatusRow("ORDERS", false, 0L, null,
                null, null, null, null);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(taskStore.find(1L)).thenReturn(Optional.empty());
        when(progressRepository.findStatusRowsByProjectId(1L, com.qqmu.jync.model.ObjectType.TABLE))
                .thenReturn(java.util.List.of(partial));
        stubCheckpoints(summary("ORDERS", 1, 0, 10, 0, java.time.Instant.now(), 0));

        ProjectService.TableSyncStatus status = service.findTableSyncStatuses(1L, config).get(0);

        assertThat(status.state()).isEqualTo(ProjectService.SyncState.INCOMPLETE);
        assertThat(status.incremental()).isEqualTo(ProjectService.IncrementalState.NOT_STARTED);
        assertThat(status.rowsCopied()).isEqualTo(10L);
    }

    @Test
    void tuningIsRefusedWhileTheProjectIsRunning() {
        Project running = project(1L);
        running.setEnabled(true);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(running));

        assertThatThrownBy(() -> service.updateTunables(1L, Map.of("batchSize", 1000L),
                AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.config.running");
        verify(projectRepository, never()).save(any());
    }

    @Test
    void tuningChangesOnlyTheWhitelistedFieldsAndKeepsTheRestOfTheConfig() {
        Project stopped = project(1L);
        stopped.setEnabled(false);
        SyncConfig stored = new SyncConfig();
        stored.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.POLLING);
        stored.setSyncDeletes(true);
        stored.setTables(new java.util.LinkedHashSet<>(java.util.List.of("orders")));
        stored.setBatchSize(500);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(stopped));
        when(taskStore.find(1L)).thenReturn(Optional.empty());
        when(contextFactory.parseConfig(stopped)).thenReturn(stored);
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        service.updateTunables(1L, Map.of("batchSize", 1000L, "fullLoadParallelism", 4L),
                AccessGuard.system());

        assertThat(stored.getBatchSize()).isEqualTo(1000);
        assertThat(stored.getFullLoadParallelism()).isEqualTo(4);
        assertThat(stored.isSyncDeletes()).isTrue();
        assertThat(stored.getTables()).containsExactly("orders");
        verify(projectRepository).save(stopped);
    }

    @Test
    void parallelThresholdUpdatePersistsAndCanBeCleared() {
        Project stopped = project(1L);
        stopped.setEnabled(false);
        SyncConfig stored = new SyncConfig();
        stored.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.POLLING);
        stored.setTables(new java.util.LinkedHashSet<>(java.util.List.of("orders")));
        when(projectRepository.findById(1L)).thenReturn(Optional.of(stopped));
        when(taskStore.find(1L)).thenReturn(Optional.empty());
        when(contextFactory.parseConfig(stopped)).thenReturn(stored);
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        service.updateParallelThreshold(1L, 5000, AccessGuard.system());
        assertThat(stored.getIncrementalParallelMinRows()).isEqualTo(5000);

        service.updateParallelThreshold(1L, 0, AccessGuard.system());
        assertThat(stored.getIncrementalParallelMinRows()).isZero();

        service.updateParallelThreshold(1L, null, AccessGuard.system());
        assertThat(stored.getIncrementalParallelMinRows()).isNull();
        assertThatThrownBy(() -> service.updateParallelThreshold(1L, -1,
                AccessGuard.system())).hasMessage("error.project.parallelThreshold.range");
    }

    @Test
    void parallelThresholdUpdateIsRefusedWhileTheProjectIsRunning() {
        Project running = project(1L);
        running.setEnabled(true);
        when(projectRepository.findById(1L)).thenReturn(Optional.of(running));

        assertThatThrownBy(() -> service.updateParallelThreshold(1L, 1000,
                AccessGuard.system()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.config.running");
        verify(projectRepository, never()).save(any());
    }

    @Test
    void parallelThresholdUpdateIsRejectedForCdcAndFullCompare() {
        for (com.qqmu.jync.model.CaptureStrategy strategy : java.util.List.of(
                com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC,
                com.qqmu.jync.model.CaptureStrategy.FULL_COMPARE)) {
            Project stopped = project(1L);
            stopped.setEnabled(false);
            SyncConfig stored = new SyncConfig();
            stored.setCaptureStrategy(strategy);
            when(projectRepository.findById(1L)).thenReturn(Optional.of(stopped));
            when(taskStore.find(1L)).thenReturn(Optional.empty());
            when(contextFactory.parseConfig(stopped)).thenReturn(stored);

            assertThatThrownBy(() -> service.updateParallelThreshold(1L, 1000,
                    AccessGuard.system()))
                    .as("strategy %s", strategy)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("error.project.parallelThreshold.unsupported");
        }
        verify(projectRepository, never()).save(any());
    }

    @Test
    void batchCursorSettingsAreSavedAndTheAffectedCursorIsCleared() {
        Project project = project(7L);
        SyncConfig stored = new SyncConfig();
        stored.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.POLLING);
        stored.setTables(new java.util.LinkedHashSet<>(java.util.List.of("ORDERS", "ITEMS")));
        when(projectRepository.findById(7L)).thenReturn(Optional.of(project));
        when(taskStore.find(7L)).thenReturn(Optional.empty());
        when(contextFactory.parseConfig(project)).thenReturn(stored);
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        service.saveCursorSettings(7L, Map.of("orders", "UPDATED_AT"),
                java.util.List.of("UPDATE_TIME"), AccessGuard.system());

        assertThat(stored.cursorColumnFor("ORDERS")).isEqualTo("UPDATED_AT");
        assertThat(stored.getCursorColumnPriority()).containsExactly("UPDATE_TIME");
        verify(stateWriter).clearCursor(7L, "ORDERS");
    }

    @Test
    void aCursorChangeOnALogCdcProjectIsRefused() {
        Project project = project(7L);
        SyncConfig stored = new SyncConfig();
        stored.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);
        when(projectRepository.findById(7L)).thenReturn(Optional.of(project));
        when(taskStore.find(7L)).thenReturn(Optional.empty());
        when(contextFactory.parseConfig(project)).thenReturn(stored);

        assertThatThrownBy(() -> service.saveCursorSettings(7L, Map.of("ORDERS", "ID"),
                null, AccessGuard.system()))
                .hasMessage("error.project.cursor.not.polling");
        verify(projectRepository, never()).save(any());
    }

    @Test
    void aCronChangeIsSavedThroughTheOrdinaryConfigPath() {
        Project project = project(7L);
        SyncConfig stored = new SyncConfig();
        stored.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.POLLING);
        when(projectRepository.findById(7L)).thenReturn(Optional.of(project));
        when(taskStore.find(7L)).thenReturn(Optional.empty());
        when(contextFactory.parseConfig(project)).thenReturn(stored);
        when(contextFactory.serializeConfig(any())).thenReturn("{}");
        when(projectRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        service.updateSchedule(7L, "0 0/5 * * * ?", AccessGuard.system());

        assertThat(stored.getCronExpression()).isEqualTo("0 0/5 * * * ?");
        verify(scheduler).reschedule(any());
    }

    @Test
    void enablingAutoSyncSnapshotsTheSourceTablesImmediately() {
        ProjectService spyService = spy(service);
        ProjectService.SourceObjects objects = new ProjectService.SourceObjects();
        objects.getTables().add("ORDERS");
        objects.getTables().add("CUSTOMERS");
        doReturn(objects).when(spyService).listSourceObjects(5L);

        assertThat(spyService.autoSyncSnapshotTables(5L))
                .containsExactly("ORDERS", "CUSTOMERS");
    }

    @Test
    void anUnreachableSourceLeavesAutoSyncOnTheLazySnapshot() {
        ProjectService spyService = spy(service);
        doThrow(new IllegalStateException("source down"))
                .when(spyService).listSourceObjects(5L);

        assertThat(spyService.autoSyncSnapshotTables(5L)).isNull();
    }

    @Test
    void saveAsCloneRefusesAnUnknownSourceWithoutSaving() {
        when(projectRepository.findById(9L)).thenReturn(Optional.empty());
        Project clone = project(null);
        clone.setName("proj (copy)");

        assertThatThrownBy(() -> service.saveAsClone(clone, 9L, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.project.not.found");
        verify(projectRepository, never()).save(any());
    }
}
