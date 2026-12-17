package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * LogMinerCdcConsumer lifecycle tests with a scripted fake session. Mirrors CdcConsumerTest:
 * lease-loss quiet exit, requestStop mid-cycle, missing-SCN fatal park.
 */
class LogMinerCdcConsumerTest {

    private static Project project(long id) {
        Project p = new Project();
        p.setId(id);
        p.setName("lm-" + id);
        return p;
    }

    /** Fake session that returns a scripted list of batches, then drains. */
    private static final class FakeSession extends LogMinerSession {
        final List<List<LogMinerSession.Row>> batches;
        int closed;

        @SafeVarargs
        FakeSession(List<LogMinerSession.Row>... batches) {
            super(null, 0L, 0L, null, null);
            this.batches = new ArrayList<>(java.util.Arrays.asList(batches));
        }

        /** Third ctor arg is currentScnAtOpen — the session's high water. */
        @SafeVarargs
        FakeSession(long highWaterScn, List<LogMinerSession.Row>... batches) {
            super(null, 0L, highWaterScn, null, null);
            this.batches = new ArrayList<>(java.util.Arrays.asList(batches));
        }

        @Override
        public List<LogMinerSession.Row> nextBatch() {
            if (batches.isEmpty()) {
                return Collections.emptyList();
            }
            return batches.remove(0);
        }

        @Override
        public void close() {
            closed++;
        }
    }

    private static CdcPosition scnPosition(long projectId, long scn) {
        CdcPosition p = new CdcPosition();
        p.setProjectId(projectId);
        p.setScn(scn);
        p.setBaselineDone(true);
        return p;
    }

    @Test
    void leaseLossExitsQuietlyWithoutError() throws Exception {
        Project project = project(7L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(false);
        SyncContext ctx = SyncContext.builder().project(project)
                .config(new SyncConfig()).build();
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(7L)).thenReturn(Optional.of(scnPosition(7L, 500L)));
        CdcBaselineService baselineService = mock(CdcBaselineService.class);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncStateWriter stateWriter = mock(SyncStateWriter.class);
        DataSourceManager dataSourceManager = mock(DataSourceManager.class);
        LogMinerSessionFactory factory = (c, s, b) -> {
            throw new UnsupportedOperationException("no session needed");
        };

        LogMinerCdcConsumer consumer = new LogMinerCdcConsumer(project, lock, ctx,
                positionStore, baselineService, taskStore, stateWriter, dataSourceManager,
                new CdcRuntimeStats(), new SyncProperties(), factory);

        Thread t = new Thread(consumer, "lm-test-7");
        t.start();
        t.join(5_000);

        assertThat(t.isAlive()).isFalse();
        verify(baselineService, never()).runBaseline(any(), any(), any());
        verify(taskStore, never()).recordCdcFailure(anyLong(), any());
        verify(stateWriter, never()).recordLog(anyLong(), any(), anyString(),
                eq(ChangeType.ERROR), anyString(), anyBoolean(), anyLong());
        verify(stateWriter).recordLog(eq(7L), eq(ObjectType.PROJECT), eq("lm-7"),
                eq(ChangeType.INFO), eq("LogMiner consumer stopped: lease lost"),
                eq(true), eq(0L));
        // 启动行与停机行配对,重启不再看起来像崩溃。
        verify(stateWriter).recordLog(eq(7L), eq(ObjectType.PROJECT), eq("lm-7"),
                eq(ChangeType.INFO), eq("LogMiner consumer started"), eq(true), eq(0L));
        verify(lock).close();
    }

    @Test
    void missingScnAfterBaselineParksInError() throws Exception {
        Project project = project(8L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true);
        SyncContext ctx = SyncContext.builder().project(project)
                .config(new SyncConfig()).build();
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        // Baseline completed but no SCN recorded (null) — must refuse to mine.
        CdcPosition noScn = new CdcPosition();
        noScn.setProjectId(8L);
        noScn.setBaselineDone(true);
        noScn.setScn(null);
        when(positionStore.find(8L)).thenReturn(Optional.of(noScn));
        CdcBaselineService baselineService = mock(CdcBaselineService.class);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncStateWriter stateWriter = mock(SyncStateWriter.class);
        DataSourceManager dataSourceManager = mock(DataSourceManager.class);
        LogMinerSessionFactory factory = (c, s, b) -> {
            throw new UnsupportedOperationException();
        };

        LogMinerCdcConsumer consumer = new LogMinerCdcConsumer(project, lock, ctx,
                positionStore, baselineService, taskStore, stateWriter, dataSourceManager,
                new CdcRuntimeStats(), new SyncProperties(), factory);

        Thread t = new Thread(consumer);
        t.start();
        t.join(5_000);

        assertThat(t.isAlive()).isFalse();
        verify(taskStore).recordCdcFailure(eq(8L), anyString());
        verify(stateWriter).recordLog(eq(8L), eq(ObjectType.PROJECT), eq("lm-8"),
                eq(ChangeType.ERROR), anyString(), eq(false), eq(0L));
    }

    @Test
    void requestStopMidCycleQuietExits() throws Exception {
        Project project = project(9L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true);
        SyncConfig cfg = new SyncConfig();
        SyncContext ctx = SyncContext.builder().project(project).config(cfg).build();
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(9L)).thenReturn(Optional.of(scnPosition(9L, 100L)));
        CdcBaselineService baselineService = mock(CdcBaselineService.class);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncStateWriter stateWriter = mock(SyncStateWriter.class);
        DataSourceManager dataSourceManager = mock(DataSourceManager.class);

        FakeSession session = new FakeSession(Collections.emptyList());
        LogMinerSessionFactory factory = (c, s, b) -> session;
        Connection sourceConn = mock(Connection.class);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);

        LogMinerCdcConsumer consumer = new LogMinerCdcConsumer(project, lock, ctx,
                positionStore, baselineService, taskStore, stateWriter, dataSourceManager,
                new CdcRuntimeStats(), new SyncProperties(), factory);

        Thread t = new Thread(consumer);
        t.start();
        Thread.sleep(300);
        consumer.requestStop();
        t.join(5_000);

        assertThat(t.isAlive()).isFalse();
        verify(taskStore, never()).recordCdcFailure(anyLong(), any());
        verify(lock).close();
    }

    /**
     * A healthy session with no tracked DML (idle tables, only untracked traffic) never
     * reaches flushTransaction, so the persisted SCN used to stay at the last committed CSCN
     * while the archive retention clock kept running. A restart then opened LogMiner at a
     * purged SCN (ORA-01291 → PURGED) and parked the project over data that was never lost.
     * The drained session's high water must be persisted even when nothing was applied.
     */
    @Test
    void anIdleDrainStillPersistsTheSessionHighWater() throws Exception {
        Project project = project(12L);
        SyncLockService.LockHandle lock = boundedLock(2);
        SyncContext ctx = SyncContext.builder().project(project)
                .config(new SyncConfig()).sourceConfig(new DatabaseConfig()).build();
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(12L)).thenReturn(Optional.of(scnPosition(12L, 100L)));
        DataSourceManager dataSourceManager = mock(DataSourceManager.class);
        // The CDB probe runs on the source connection before the session opens; an empty
        // result set answers "not a CDB" (or "no con_id") without a live server.
        Connection sourceConn = mock(Connection.class);
        Statement probeStmt = mock(Statement.class);
        ResultSet emptyRs = mock(ResultSet.class);
        when(emptyRs.next()).thenReturn(false);
        when(probeStmt.executeQuery(anyString())).thenReturn(emptyRs);
        when(sourceConn.createStatement()).thenReturn(probeStmt);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);

        FakeSession session = new FakeSession(500L,
                java.util.Collections.<LogMinerSession.Row>emptyList());
        LogMinerSessionFactory factory = (c, s, b) -> session;
        SyncProperties properties = new SyncProperties();
        properties.getCdc().setReconnectBackoffMs(1L);
        properties.getCdc().setReconnectBackoffMaxMs(1L);
        properties.getCdc().getLogminer().setIdlePollMs(1);

        LogMinerCdcConsumer consumer = new LogMinerCdcConsumer(project, lock, ctx,
                positionStore, mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), dataSourceManager, new CdcRuntimeStats(),
                properties, factory);
        Thread t = new Thread(consumer);
        t.start();
        Thread.sleep(300);
        consumer.requestStop();
        t.join(5_000);

        // The idle loop may open several sessions in the test window; every drained one must
        // report its high water.
        verify(positionStore, org.mockito.Mockito.atLeastOnce()).advanceScn(12L, 500L);
    }

    @Test
    void aTableWithoutAPrimaryKeyIsInspectedOnceNotOncePerRow() throws Exception {
        // 无主键表的事件无法应用(BindingSupplier 返回 null),但空结果不进缓存:每一条
        // 事件都重新开源连接、重读元数据、再打一行同样的 WARN。SqlServerCdcConsumer 已用
        // 哨兵缓存空结果;LogMiner 漏了同一处。
        Project project = project(10L);
        SyncLockService.LockHandle lock = boundedLock(2);
        MetadataReader reader = mock(MetadataReader.class);
        TableMeta noPk = new TableMeta();
        noPk.setName("OG_LOB");
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.BIGINT);
        noPk.getColumns().add(id);
        when(reader.readTable(any(), anyString(), anyString())).thenReturn(noPk);

        SyncContext ctx = SyncContext.builder().project(project)
                .config(new SyncConfig()).sourceConfig(new DatabaseConfig())
                .sourceReader(reader).build();
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(10L)).thenReturn(Optional.of(scnPosition(10L, 100L)));
        DataSourceManager dataSourceManager = mock(DataSourceManager.class);
        Connection sourceConn = mock(Connection.class);
        Statement probeStmt = mock(Statement.class);
        ResultSet emptyRs = mock(ResultSet.class);
        when(emptyRs.next()).thenReturn(false);
        when(probeStmt.executeQuery(anyString())).thenReturn(emptyRs);
        when(sourceConn.createStatement()).thenReturn(probeStmt);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);

        Timestamp now = new Timestamp(System.currentTimeMillis());
        FakeSession session = new FakeSession(List.of(
                new LogMinerSession.Row("rs1", 101L, "INSERT", "SRC", "OG_LOB",
                        "insert into \"SRC\".\"OG_LOB\"(\"ID\") values ('1');", now, 0),
                new LogMinerSession.Row("rs2", 102L, "INSERT", "SRC", "OG_LOB",
                        "insert into \"SRC\".\"OG_LOB\"(\"ID\") values ('2');", now, 0)));
        SyncProperties properties = new SyncProperties();
        properties.getCdc().setReconnectBackoffMs(1L);
        properties.getCdc().setReconnectBackoffMaxMs(1L);
        properties.getCdc().getLogminer().setIdlePollMs(1);

        LogMinerCdcConsumer consumer = new LogMinerCdcConsumer(project, lock, ctx,
                positionStore, mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), dataSourceManager, new CdcRuntimeStats(),
                properties, (c, s, b) -> session);

        Thread t = new Thread(consumer);
        t.start();
        t.join(5_000);

        assertThat(t.isAlive()).isFalse();
        verify(reader, times(1)).readTable(any(), eq("SRC"), eq("OG_LOB"));
    }

    @Test
    void aSkippedDdlIsFiledUnderTheTableNotJustTheSchema() throws Exception {
        Project project = project(11L);
        SyncLockService.LockHandle lock = boundedLock(3);
        SyncConfig cfg = new SyncConfig();
        cfg.getTables().add("ORDERS");
        SyncContext ctx = SyncContext.builder().project(project).config(cfg)
                .sourceConfig(new DatabaseConfig()).sourceSchema("SRC").build();
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(11L)).thenReturn(Optional.of(scnPosition(11L, 100L)));
        SyncStateWriter stateWriter = mock(SyncStateWriter.class);
        DataSourceManager dataSourceManager = mock(DataSourceManager.class);
        Connection sourceConn = mock(Connection.class);
        Statement probeStmt = mock(Statement.class);
        ResultSet emptyRs = mock(ResultSet.class);
        when(emptyRs.next()).thenReturn(false);
        when(probeStmt.executeQuery(anyString())).thenReturn(emptyRs);
        when(sourceConn.createStatement()).thenReturn(probeStmt);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        Timestamp now = new Timestamp(System.currentTimeMillis());
        String ddl = "ALTER TABLE \"SRC\".\"ORDERS\" ADD (\"NOTE\" VARCHAR2(64));";
        FakeSession session = new FakeSession(List.of(
                new LogMinerSession.Row("rs1", 101L, "DDL", "SRC", "ORDERS", ddl, now, 0)));
        SyncProperties properties = new SyncProperties();
        properties.getCdc().setReconnectBackoffMs(1L);
        properties.getCdc().setReconnectBackoffMaxMs(1L);
        properties.getCdc().getLogminer().setIdlePollMs(1);

        LogMinerCdcConsumer consumer = new LogMinerCdcConsumer(project, lock, ctx,
                positionStore, mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                stateWriter, dataSourceManager, new CdcRuntimeStats(), properties,
                (c, s, b) -> session);
        Thread t = new Thread(consumer);
        t.start();
        t.join(5_000);

        // The schema alone names every table at once; the operator needs the table.
        // The commit SCN rides as the event position: dedup then stays status-blind (a
        // replayed, already-processed statement is not re-filed) while a genuinely repeated
        // statement at a later SCN still gets its own task.
        verify(stateWriter).recordSkippedDdl(eq(11L), eq("ORDERS"), eq(ddl),
                eq("SCN"), org.mockito.ArgumentMatchers.anyLong());
    }

    @Test
    void aDmDdlWithNullSegOwnerIsStillFiledUnderTheTable() throws Exception {
        Project project = project(12L);
        SyncLockService.LockHandle lock = boundedLock(3);
        SyncConfig cfg = new SyncConfig();
        cfg.getTables().add("ORDERS");
        SyncContext ctx = SyncContext.builder().project(project).config(cfg)
                .sourceConfig(new DatabaseConfig()).sourceSchema("SRC").build();
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(12L)).thenReturn(Optional.of(scnPosition(12L, 100L)));
        SyncStateWriter stateWriter = mock(SyncStateWriter.class);
        DataSourceManager dataSourceManager = mock(DataSourceManager.class);
        Connection sourceConn = mock(Connection.class);
        Statement probeStmt = mock(Statement.class);
        ResultSet emptyRs = mock(ResultSet.class);
        when(emptyRs.next()).thenReturn(false);
        when(probeStmt.executeQuery(anyString())).thenReturn(emptyRs);
        when(sourceConn.createStatement()).thenReturn(probeStmt);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        Timestamp now = new Timestamp(System.currentTimeMillis());
        String ddl = "ALTER TABLE \"ORDERS\" ADD (\"NOTE\" VARCHAR(64));";
        FakeSession session = new FakeSession(List.of(
                new LogMinerSession.Row("rs1", 101L, "DDL", null, "ORDERS", ddl, now, 0)));
        SyncProperties properties = new SyncProperties();
        properties.getCdc().setReconnectBackoffMs(1L);
        properties.getCdc().setReconnectBackoffMaxMs(1L);
        properties.getCdc().getLogminer().setIdlePollMs(1);

        LogMinerCdcConsumer consumer = new LogMinerCdcConsumer(project, lock, ctx,
                positionStore, mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                stateWriter, dataSourceManager, new CdcRuntimeStats(), properties,
                (c, s, b) -> session);
        Thread t = new Thread(consumer);
        t.start();
        t.join(5_000);

        verify(stateWriter).recordSkippedDdl(eq(12L), eq("ORDERS"), eq(ddl),
                eq("SCN"), org.mockito.ArgumentMatchers.anyLong());
    }

    @Test
    void aStorageOnlyDdlDoesNotOpenAPendingTaskOrRaiseTheSkippedCounter() throws Exception {
        Project project = project(11L);
        SyncLockService.LockHandle lock = boundedLock(20);
        SyncContext ctx = SyncContext.builder().project(project)
                .config(new SyncConfig())
                .sourceConfig(new DatabaseConfig()).sourceSchema("SRC").build();
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(11L)).thenReturn(Optional.of(scnPosition(11L, 100L)));
        SyncStateWriter stateWriter = mock(SyncStateWriter.class);
        DataSourceManager dataSourceManager = mock(DataSourceManager.class);
        Connection sourceConn = mock(Connection.class);
        Statement probeStmt = mock(Statement.class);
        ResultSet emptyRs = mock(ResultSet.class);
        when(emptyRs.next()).thenReturn(false);
        when(probeStmt.executeQuery(anyString())).thenReturn(emptyRs);
        when(sourceConn.createStatement()).thenReturn(probeStmt);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        Timestamp now = new Timestamp(System.currentTimeMillis());
        FakeSession session = new FakeSession(List.of(
                new LogMinerSession.Row("rs1", 101L, "DDL", "SRC", "ORDERS",
                        "ALTER TABLE \"SRC\".\"ORDERS\" SHRINK SPACE CHECK", now, 0)));
        SyncProperties properties = new SyncProperties();
        properties.getCdc().setReconnectBackoffMs(1L);
        properties.getCdc().setReconnectBackoffMaxMs(1L);
        properties.getCdc().getLogminer().setIdlePollMs(1);
        CdcRuntimeStats stats = new CdcRuntimeStats();

        LogMinerCdcConsumer consumer = new LogMinerCdcConsumer(project, lock, ctx,
                positionStore, mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                stateWriter, dataSourceManager, stats, properties,
                (c, s, b) -> session);
        Thread t = new Thread(consumer);
        t.start();
        t.join(5_000);

        verify(stateWriter, never()).recordSkippedDdl(anyLong(), any(), any(), any(), any());
        assertThat(stats.getSkippedDdl()).isZero();
    }

    /** Lock that allows {@code grants} renews, then reports the least lost. */
    private static SyncLockService.LockHandle boundedLock(int grants) {
        java.util.concurrent.atomic.AtomicInteger remaining =
                new java.util.concurrent.atomic.AtomicInteger(grants);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenAnswer(inv -> remaining.decrementAndGet() >= 0);
        return lock;
    }
}
