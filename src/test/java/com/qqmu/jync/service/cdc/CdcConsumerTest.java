package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.XidEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDataDeserializationException;
import com.github.shyiko.mysql.binlog.network.ServerException;
import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.sync.LockLostException;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * B6/B7 消费者线程的两条控制器裁定:
 *
 * <ul>
 *   <li>R1 —— 租约丢失必须安静退出(INFO 日志 + 释放锁),绝不 recordCdcFailure/ERROR:
 *       接管节点可能已把状态标成 RUNNING,ERROR 会把它踩掉并让所有节点的 supervise
 *       因 ERROR-skip 冻结。</li>
 *   <li>R3 —— 消费者构造 applier 时必须带上 DataSyncService 同源的查询超时
 *       (SyncProperties.queryTimeoutSeconds),经 3 参构造传给每条语句。</li>
 * </ul>
 */
class CdcConsumerTest {

    private static Project project(long id) {
        Project project = new Project();
        project.setId(id);
        project.setName("cdc-" + id);
        return project;
    }

    private static CdcPosition baselineDonePosition(long projectId, String file) {
        CdcPosition position = new CdcPosition();
        position.setProjectId(projectId);
        position.setBinlogFile(file);
        position.setBinlogPos(4L);
        position.setBaselineDone(true);
        return position;
    }

    @Test
    void leaseLossExitsQuietlyWithoutError() throws Exception {
        Project project = project(7L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(false);                 // 租约已被他节点接管
        SyncContext ctx = SyncContext.builder()
                .project(project).config(new SyncConfig()).build();
        BinlogClientFactory clientFactory = mock(BinlogClientFactory.class);
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(7L))
                .thenReturn(Optional.of(baselineDonePosition(7L, "mysql-bin.000004")));
        CdcBaselineService baselineService = mock(CdcBaselineService.class);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncStateWriter stateWriter = mock(SyncStateWriter.class);
        DataSourceManager dataSourceManager = mock(DataSourceManager.class);

        CdcConsumer consumer = new CdcConsumer(project, lock, ctx, clientFactory, positionStore,
                baselineService, taskStore, stateWriter, dataSourceManager,
                new CdcRuntimeStats(), new SyncProperties());

        Thread thread = new Thread(consumer, "cdc-test-7");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();               // 快速安静退出
        verify(baselineService, never()).runBaseline(any(), any(), any()); // 基线已完成,不重跑
        verify(clientFactory, never()).createClient(any(), anyLong(), any()); // 不再建流
        verify(taskStore, never()).recordCdcFailure(anyLong(), any());        // 绝不是致命错
        verify(stateWriter, never()).recordLog(anyLong(), any(), anyString(),
                eq(ChangeType.ERROR), anyString(), anyBoolean(), anyLong());  // 绝不写 ERROR
        verify(stateWriter).recordLog(7L, ObjectType.PROJECT, "cdc-7", ChangeType.INFO,
                "CDC consumer stopped: lease lost", true, 0L);
        // 停机行必须有一条启动行与之配对:否则重启后的变更日志里只有「停止」，
        // 看起来像反复崩溃,而不是一次正常的进程重启。
        verify(stateWriter).recordLog(7L, ObjectType.PROJECT, "cdc-7", ChangeType.INFO,
                "CDC consumer started", true, 0L);
        verify(lock).close();                                  // 租约句柄仍按 owner 守卫释放
    }

    @Test
    void leaseLostInTheStreamHandlerExitsQuietlyWithoutReconnectOrBackoff() throws Exception {
        Project project = project(24L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true);
        SyncContext ctx = SyncContext.builder()
                .project(project).config(new SyncConfig()).build();
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(24L))
                .thenReturn(Optional.of(baselineDonePosition(24L, "mysql-bin.000004")));
        doThrow(new LockLostException("lease lost during commit")).when(positionStore)
                .advance(eq(24L), anyString(), anyLong(), anyString(), any(), anyBoolean());
        BinlogClientFactory factory = mock(BinlogClientFactory.class);
        BinaryLogClient client = mock(BinaryLogClient.class);
        when(client.getGtidSet()).thenReturn(
                "11111111-1111-1111-1111-111111111111:1-2");
        AtomicBoolean connected = new AtomicBoolean();
        AtomicInteger connects = new AtomicInteger();
        AtomicReference<BinaryLogClient.EventListener> listener = new AtomicReference<>();
        AtomicReference<BinaryLogClient.LifecycleListener> lifecycle = new AtomicReference<>();
        doAnswer(inv -> {
            listener.set(inv.getArgument(0));
            return null;
        }).when(client).registerEventListener(any());
        doAnswer(inv -> {
            lifecycle.set(inv.getArgument(0));
            return null;
        }).when(client).registerLifecycleListener(any());
        when(client.isConnected()).thenAnswer(inv -> connected.get());
        doAnswer(inv -> {
            connects.incrementAndGet();
            connected.set(true);
            lifecycle.get().onConnect(client);
            EventHeaderV4 header = new EventHeaderV4();
            header.setEventType(EventType.XID);
            header.setNextPosition(100L);
            header.setTimestamp(0L);
            try {
                listener.get().onEvent(new Event(header, new XidEventData()));
            } catch (RuntimeException swallowed) {
                // the binlog client swallows listener exceptions too
            }
            connected.set(false);
            return null;
        }).when(client).connect(anyLong());
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncStateWriter stateWriter = mock(SyncStateWriter.class);
        SyncProperties props = new SyncProperties();
        props.getCdc().setReconnectBackoffMs(1L);
        props.getCdc().setReconnectBackoffMaxMs(2L);
        CdcConsumer consumer = new CdcConsumer(project, lock, ctx, factory, positionStore,
                mock(CdcBaselineService.class), taskStore, stateWriter,
                mock(DataSourceManager.class), new CdcRuntimeStats(), props);

        Thread thread = new Thread(consumer, "cdc-test-24");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();
        assertThat(connects.get()).isEqualTo(1);
        verify(taskStore, never()).recordCdcFailure(anyLong(), anyString());
        verify(stateWriter).recordLog(24L, ObjectType.PROJECT, "cdc-24", ChangeType.INFO,
                "CDC consumer stopped: lease lost", true, 0L);
        verify(lock).close();
    }

    @Test
    void idleTargetCheckDetectsADroppedSelectedTableAndSkipsHealthyOnes() throws Exception {
        String url = "jdbc:h2:mem:cdc_idle_missing_" + System.nanoTime()
                + ";DB_CLOSE_DELAY=-1;CASE_INSENSITIVE_IDENTIFIERS=TRUE";
        com.qqmu.jync.model.DatabaseConfig target = new com.qqmu.jync.model.DatabaseConfig();
        target.setId(2L);
        target.setType(com.qqmu.jync.model.DatabaseType.H2);
        com.qqmu.jync.dto.SyncConfig config = new com.qqmu.jync.dto.SyncConfig();
        config.setObjectSelectionExplicit(true);
        config.getTables().add("ORDERS");
        Project project = project(19L);
        MetadataReader targetReader = mock(MetadataReader.class);
        when(targetReader.listTableNames(any(), any()))
                .thenAnswer(inv -> {
                    java.util.List<String> names = new java.util.ArrayList<>();
                    try (Connection c = (Connection) inv.getArgument(0);
                         java.sql.ResultSet rs = c.getMetaData().getTables(
                                 null, null, "%", new String[] {"TABLE"})) {
                        while (rs.next()) {
                            names.add(rs.getString("TABLE_NAME"));
                        }
                    }
                    return names;
                });
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(config)
                .targetConfig(target)
                .targetReader(targetReader)
                .targetDialect(new GenericSqlDialect())
                .targetType(com.qqmu.jync.model.DatabaseType.H2)
                .build();
        DataSourceManager dsm = mock(DataSourceManager.class);
        when(dsm.getConnection(target))
                .thenAnswer(inv -> java.sql.DriverManager.getConnection(url, "sa", ""));
        CdcTargetRepairService repair = new CdcTargetRepairService(dsm,
                mock(com.qqmu.jync.service.sync.SyncEngine.class),
                mock(SyncStateWriter.class),
                mock(CdcDdlTaskReconciler.class), new SyncProperties());
        CdcConsumer consumer = new CdcConsumer(project, mock(SyncLockService.LockHandle.class),
                ctx, mock(BinlogClientFactory.class), mock(CdcPositionStore.class),
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), dsm, new CdcRuntimeStats(), new SyncProperties(),
                new CdcTargetTransactionFactory(new CdcRuntimeStats(), 30), repair);

        CdcTargetTableMissingException missing = consumer.detectMissingTargetTable();
        assertThat((Object) missing).isNotNull();
        assertThat(missing.targetTable()).isEqualTo("ORDERS");
        try (Connection c = java.sql.DriverManager.getConnection(url, "sa", "");
             java.sql.Statement st = c.createStatement()) {
            st.execute("CREATE TABLE ORDERS (id BIGINT PRIMARY KEY)");
        }
        assertThat((Object) consumer.detectMissingTargetTable()).isNull();
    }

    @Test
    void baselineLeaseLossExitsQuietlyWithoutError() throws Exception {
        // 基线期间租约被接管:runBaseline 抛 LockLostException。R1 要求安静退出 ——
        // 旧代码的 catch-all 会 recordCdcFailure + ERROR 行,把接管节点刚标好的 RUNNING
        // 踩成 ERROR,并借 B7 的 ERROR-skip 冻结所有节点的 supervise。
        Project project = project(9L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(false);
        SyncContext ctx = SyncContext.builder()
                .project(project).config(new SyncConfig()).build();
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(9L)).thenReturn(Optional.empty());   // 基线还没做
        CdcBaselineService baselineService = mock(CdcBaselineService.class);
        doThrow(new LockLostException("lease lost mid-baseline"))
                .when(baselineService).runBaseline(any(), any(), any());
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncStateWriter stateWriter = mock(SyncStateWriter.class);

        CdcConsumer consumer = new CdcConsumer(project, lock, ctx,
                mock(BinlogClientFactory.class), positionStore, baselineService, taskStore,
                stateWriter, mock(DataSourceManager.class), new CdcRuntimeStats(),
                new SyncProperties());

        Thread thread = new Thread(consumer, "cdc-test-9");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();
        verify(taskStore, never()).recordCdcFailure(anyLong(), any());   // 绝不是致命错
        verify(stateWriter, never()).recordLog(anyLong(), any(), anyString(),
                eq(ChangeType.ERROR), anyString(), anyBoolean(), anyLong());
        verify(lock).close();
    }

    @Test
    void targetTransactionsUseTheConfiguredQueryTimeout() throws SQLException {
        // R3:applier 的超时值与 DataSyncService 同源——SyncProperties.queryTimeoutSeconds。
        SyncProperties properties = new SyncProperties();
        properties.setQueryTimeoutSeconds(45);
        Project project = project(8L);
        Connection target = mock(Connection.class);
        when(target.getAutoCommit()).thenReturn(true);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        when(ps.executeQuery()).thenReturn(rs);
        when(target.prepareStatement(anyString())).thenReturn(ps);
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .batchSize(100)
                .connectionProvider(config -> target)
                .build();

        try (JdbcCdcTargetTransaction tx = new JdbcCdcTargetTransaction(ctx,
                new CdcRuntimeStats(), properties.getQueryTimeoutSeconds())) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("id", 1L);
            row.put("name", "a");
            tx.applyUpserts(pkBinding(), List.of(row));
        }

        verify(ps, atLeastOnce()).setQueryTimeout(45);
    }

    @Test
    void aCommittedTransactionReturnsItsTargetConnectionToThePool() throws Exception {
        // 每次成功提交都从目标池借一个连接；不归还的话，池在十来个事务后耗尽，
        // 同一目标上的全量/轮询任务一起卡死。
        Project project = project(11L);
        Connection target = mock(Connection.class);
        when(target.getAutoCommit()).thenReturn(true);
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .connectionProvider(config -> target)
                .build();
        CdcConsumer consumer = new CdcConsumer(project, mock(SyncLockService.LockHandle.class),
                ctx, mock(BinlogClientFactory.class), mock(CdcPositionStore.class),
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), mock(DataSourceManager.class),
                new CdcRuntimeStats(), legacyCdcProperties());

        consumer.sinkForTest().apply(List.of(),
                new CdcPositionMark("mysql-bin.000004", 120L, null));

        verify(target).commit();
        verify(target).close();
    }

    @Test
    void aCommittedTransactionDoesNotEraseTheLagMeasuredByItsEvents() throws Exception {
        // binlog 事件头带源时间戳(handler 每条都 touchEvent);事务提交时再按「现在」
        // touch 一次会把刚量到的落后量抹成 0,面板与 Prometheus 永远显示「跟上了」。
        AtomicLong clock = new AtomicLong(1_700_000_000_000L);
        CdcRuntimeStats stats = new CdcRuntimeStats(clock::get);
        stats.setConnected(true);
        long eventAt = clock.get();
        clock.addAndGet(90_000L);
        stats.touchEvent(eventAt);
        assertThat(stats.lagSeconds()).isEqualTo(90L);

        Project project = project(12L);
        Connection target = mock(Connection.class);
        when(target.getAutoCommit()).thenReturn(true);
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .connectionProvider(config -> target)
                .build();
        CdcConsumer consumer = new CdcConsumer(project, mock(SyncLockService.LockHandle.class),
                ctx, mock(BinlogClientFactory.class), mock(CdcPositionStore.class),
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), mock(DataSourceManager.class),
                stats, new SyncProperties());

        consumer.sinkForTest().apply(List.of(),
                new CdcPositionMark("mysql-bin.000004", 130L, null));

        assertThat(stats.lagSeconds()).isEqualTo(90L);
    }

    @Test
    void aSkippedDdlIsFiledInTheFileItWasSeenIn() throws Exception {
        // The consumer's lastFile only advances when a transaction commits. A DDL written
        // right after a rotation, before any row transaction, belongs to the NEW file;
        // filed under the old one its identity is wrong — dedupe can collide with another
        // event and the gap window starts in the wrong file.
        Project project = project(23L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true, false);
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(new SyncConfig())
                .sourceSchema("app")
                .build();

        AtomicBoolean connected = new AtomicBoolean();
        BinaryLogClient client = mock(BinaryLogClient.class);
        AtomicReference<BinaryLogClient.EventListener> listener = new AtomicReference<>();
        AtomicReference<BinaryLogClient.LifecycleListener> lifecycle = new AtomicReference<>();
        doAnswer(inv -> {
            listener.set(inv.getArgument(0));
            return null;
        }).when(client).registerEventListener(any());
        doAnswer(inv -> {
            lifecycle.set(inv.getArgument(0));
            return null;
        }).when(client).registerLifecycleListener(any());
        when(client.isConnected()).thenAnswer(inv -> connected.get());
        String ddl = "ALTER TABLE `app`.`orders` ADD COLUMN `note` VARCHAR(64)";
        doAnswer(inv -> {
            connected.set(true);
            lifecycle.get().onConnect(client);
            RotateEventData rotate = new RotateEventData();
            rotate.setBinlogFilename("binlog.000010");
            rotate.setBinlogPosition(4L);
            listener.get().onEvent(event(EventType.ROTATE, rotate, 100L));
            QueryEventData query = new QueryEventData();
            query.setDatabase("app");
            query.setSql(ddl);
            listener.get().onEvent(event(EventType.QUERY, query, 4100L));
            connected.set(false);
            return null;
        }).when(client).connect(anyLong());
        BinlogClientFactory factory = mock(BinlogClientFactory.class);
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(23L)).thenReturn(
                Optional.of(baselineDonePosition(23L, "mysql-bin.000009")));
        SyncStateWriter stateWriter = mock(SyncStateWriter.class);
        CdcConsumer consumer = new CdcConsumer(project, lock, ctx, factory, positionStore,
                mock(CdcBaselineService.class), mock(SyncTaskStore.class), stateWriter,
                mock(DataSourceManager.class), new CdcRuntimeStats(), new SyncProperties());

        Thread thread = new Thread(consumer, "cdc-test-23");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();
        verify(stateWriter).recordSkippedDdl(23L, "app", ddl, "binlog.000010", 4100L);
    }

    private static Event event(EventType type, EventData data, long nextPosition) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(type);
        header.setNextPosition(nextPosition);
        header.setTimestamp(0L);
        return new Event(header, data);
    }

    @Test
    void aSkippedDdlDoesNotDescribeAFlushFailureFromALaterTransaction() throws Exception {
        // The skipped-DDL note explains the failures that follow it until the target
        // catches up. Once a transaction commits — the projection is now in effect — the
        // old statement has nothing to say about a later, unrelated flush failure; keeping
        // it makes every such failure look like the same DDL never got applied, and the
        // operator chases an already-solved problem.
        Project project = project(21L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true, false);
        Connection target = mock(Connection.class);
        when(target.getAutoCommit()).thenReturn(true);
        AtomicInteger commits = new AtomicInteger();
        doAnswer(inv -> {
            if (commits.getAndIncrement() > 0) {
                throw new SQLException("target down");
            }
            return null;
        }).when(target).commit();
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .batchSize(100)
                .connectionProvider(config -> target)
                .build();

        AtomicBoolean connected = new AtomicBoolean();
        AtomicReference<CdcConsumer> consumerRef = new AtomicReference<>();
        BinaryLogClient client = mock(BinaryLogClient.class);
        AtomicReference<BinaryLogClient.EventListener> listener = new AtomicReference<>();
        AtomicReference<BinaryLogClient.LifecycleListener> lifecycle = new AtomicReference<>();
        doAnswer(inv -> {
            listener.set(inv.getArgument(0));
            return null;
        }).when(client).registerEventListener(any());
        doAnswer(inv -> {
            lifecycle.set(inv.getArgument(0));
            return null;
        }).when(client).registerLifecycleListener(any());
        when(client.isConnected()).thenAnswer(inv -> connected.get());
        AtomicInteger connects = new AtomicInteger();
        doAnswer(inv -> {
            connected.set(true);
            lifecycle.get().onConnect(client);
            if (connects.getAndIncrement() == 0) {
                QueryEventData ddl = new QueryEventData();
                ddl.setDatabase("app");
                ddl.setSql("ALTER TABLE `app`.`orders` ADD COLUMN `note` VARCHAR(64)");
                EventHeaderV4 header = new EventHeaderV4();
                header.setEventType(EventType.QUERY);
                header.setNextPosition(500L);
                header.setTimestamp(0L);
                listener.get().onEvent(new Event(header, ddl));
                CdcConsumer consumer = consumerRef.get();
                // First transaction succeeds: the target is current again.
                consumer.sinkForTest().apply(List.of(),
                        new CdcPositionMark("mysql-bin.000009", 500L, null));
                try {
                    consumer.sinkForTest().apply(List.of(),
                            new CdcPositionMark("mysql-bin.000009", 600L, null));
                } catch (Exception classifiedByTheRunLoop) {
                    // swallowed the way the client swallows a listener rethrow
                }
            }
            connected.set(false);
            return null;
        }).when(client).connect(anyLong());
        BinlogClientFactory factory = mock(BinlogClientFactory.class);
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);

        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(21L)).thenReturn(
                Optional.of(baselineDonePosition(21L, "mysql-bin.000009")));
        SyncStateWriter stateWriter = mock(SyncStateWriter.class);
        CdcConsumer consumer = new CdcConsumer(project, lock, ctx, factory, positionStore,
                mock(CdcBaselineService.class), mock(SyncTaskStore.class), stateWriter,
                mock(DataSourceManager.class), new CdcRuntimeStats(),
                legacyCdcProperties());
        consumerRef.set(consumer);

        Thread thread = new Thread(consumer, "cdc-test-21");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();
        ArgumentCaptor<String> details = ArgumentCaptor.forClass(String.class);
        verify(stateWriter, atLeastOnce())
                .recordCdcFailureLog(eq(21L), eq("cdc-21"), details.capture());
        assertThat(details.getAllValues().toString())
                .contains("target down")
                .doesNotContain("ALTER TABLE");
    }

    // —— FIX B(评审 Important):supplier 不得吞掉瞬态元数据失败 ——
    // 返回 null =「表不受支持」→ handler 跳过该表行事件,事务照常提交、位点照常前进
    // = 静默永久丢行(at-least-once 被打破)。瞬态失败必须抛出:异常经监听器 →
    // onCommunicationFailure → TRANSIENT 分类 → 断连重连,从上次位点整事务重放。

    @Test
    void supplierPropagatesTransientMetadataFailureInsteadOfReturningNull() throws Exception {
        Project project = project(9L);
        SyncContext ctx = SyncContext.builder().project(project).config(new SyncConfig()).build();
        DataSourceManager dataSourceManager = mock(DataSourceManager.class);
        SQLException poolDown = new SQLException("pool exhausted");
        when(dataSourceManager.getConnection(any())).thenThrow(poolDown);
        CdcConsumer consumer = new CdcConsumer(project, mock(SyncLockService.LockHandle.class),
                ctx, mock(BinlogClientFactory.class), mock(CdcPositionStore.class),
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), dataSourceManager,
                new CdcRuntimeStats(), new SyncProperties());

        assertThatThrownBy(() -> consumer.supplierForTest().binding("src", "orders"))
                .isInstanceOf(RuntimeException.class)
                .hasCause(poolDown);                             // 抛出(带原因),绝不返回 null
    }

    @Test
    void supplierStillReturnsNullForAGenuinelyAbsentTable() throws Exception {
        // 唯一合法的 null:表真的不在(information_schema 查无,例如流中途被 DROP)
        // → handler 按 unsupported 跳过该表行事件,流继续。
        Project project = project(10L);
        SyncContext ctx = SyncContext.builder().project(project).config(new SyncConfig()).build();
        DataSourceManager dataSourceManager = mock(DataSourceManager.class);
        Connection conn = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        when(dataSourceManager.getConnection(any())).thenReturn(conn);
        when(conn.prepareStatement(anyString())).thenReturn(ps);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.next()).thenReturn(false);                       // 表不存在
        CdcConsumer consumer = new CdcConsumer(project, mock(SyncLockService.LockHandle.class),
                ctx, mock(BinlogClientFactory.class), mock(CdcPositionStore.class),
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), dataSourceManager,
                new CdcRuntimeStats(), new SyncProperties());

        assertThat(consumer.supplierForTest().binding("src", "gone")).isNull();
    }

    // —— DDL 漂移:重启时 catalog 可能已经不是位点写入时那套布局。行镜像按位置解码,
    // 列序对不上就必须停车(一次重新基线),绝不能把值写进错列。——
    //
    // 记录的是「上次事务解码用的布局」;连接开始时拿它与当前 catalog 比,DDL 出现在
    // 本次连接内时关掉比较(catalog 已确定新于旧镜像,handler 逐 TABLE_MAP 校验)。

    private static TableMeta tableMeta(String... columnNames) {
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        for (String name : columnNames) {
            ColumnMeta column = new ColumnMeta();
            column.setName(name);
            column.setJdbcType(Types.VARCHAR);
            column.setPrimaryKey("id".equalsIgnoreCase(name));
            meta.getColumns().add(column);
        }
        meta.getPrimaryKeys().add("id");
        return meta;
    }

    private static String layoutOf(TableMeta meta) {
        return CdcTableBinding.of("src", "orders", meta, "orders", null).getLayoutSignature();
    }

    private static CdcConsumer consumerSeeing(long projectId, TableMeta catalog)
            throws SQLException {
        Project project = project(projectId);
        Connection conn = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        DataSourceManager dataSourceManager = mock(DataSourceManager.class);
        when(dataSourceManager.getConnection(any())).thenReturn(conn);
        when(conn.prepareStatement(anyString())).thenReturn(ps);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.next()).thenReturn(true, false, true, false);
        when(rs.getString(1)).thenReturn("orders");
        MetadataReader reader = mock(MetadataReader.class);
        when(reader.readTable(conn, "src", "orders")).thenReturn(catalog);
        SyncContext ctx = SyncContext.builder().project(project).config(new SyncConfig())
                .sourceReader(reader).build();
        return new CdcConsumer(project, mock(SyncLockService.LockHandle.class), ctx,
                mock(BinlogClientFactory.class), mock(CdcPositionStore.class),
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), dataSourceManager,
                new CdcRuntimeStats(), new SyncProperties());
    }

    private static String persistedLayout(TableMeta asDecoded) {
        return CdcPositionStore.encodeLayoutSignatures(
                Map.of("src.orders", layoutOf(asDecoded)));
    }

    @Test
    void aBindingThatStillMatchesTheResumeLayoutIsAccepted() throws Exception {
        TableMeta catalog = tableMeta("id", "name");
        CdcConsumer consumer = consumerSeeing(13L, catalog);
        consumer.supplierForTest().beginStream(persistedLayout(tableMeta("id", "name")));

        assertThat(consumer.supplierForTest().binding("src", "orders")).isNotNull();
    }

    @Test
    void aCatalogThatChangedSinceTheResumePositionParksBeforeAnyRowIsDecoded()
            throws Exception {
        CdcConsumer consumer = consumerSeeing(14L, tableMeta("id", "name", "phone"));
        consumer.supplierForTest().beginStream(persistedLayout(tableMeta("id", "name")));

        assertThatThrownBy(() -> consumer.supplierForTest().binding("src", "orders"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(CdcSchemaDrift.MARKER)
                .hasMessageContaining("src.orders");
    }

    @Test
    void aDdlSeenOnThisConnectionLiftsTheComparison() throws Exception {
        // DDL 之后 catalog 必然新于旧镜像;再比就会在 DDL 根本没碰的表上误报。
        CdcConsumer consumer = consumerSeeing(15L, tableMeta("id", "name", "phone"));
        consumer.supplierForTest().beginStream(persistedLayout(tableMeta("id", "name")));
        consumer.supplierForTest().invalidate(null, null);

        assertThat(consumer.supplierForTest().binding("src", "orders")).isNotNull();
    }

    @Test
    void theNextConnectionRestoresTheComparison() throws Exception {
        CdcConsumer consumer = consumerSeeing(16L, tableMeta("id", "name", "phone"));
        consumer.supplierForTest().beginStream(persistedLayout(tableMeta("id", "name")));
        consumer.supplierForTest().invalidate(null, null);
        consumer.supplierForTest().binding("src", "orders");     // DDL 后:放行并缓存

        consumer.supplierForTest().beginStream(persistedLayout(tableMeta("id", "name")));

        assertThatThrownBy(() -> consumer.supplierForTest().binding("src", "orders"))
                .hasMessageContaining(CdcSchemaDrift.MARKER);
    }

    // —— 裁定 R1(choke 路径端到端):handler 抛 → 自行断连 → consumer 先查 handler 失败
    // 引用(再查 lastFailure)→ 走既有 strike-out/分类逻辑。0.41.5 吞监听器异常且自愿断连
    // 不触发 onCommunicationFailure,所以引用是唯一真因载体 —— 不查它就是「静默挂死」。——

    /**
     * A mock client whose {@code connect()} synchronously feeds the registered handler a
     * poison TABLE_MAP event: the consumer's internal BindingSupplier trips over
     * {@code dataSourceManager.getConnection} (mocked to throw), the handler's choke path
     * stores the failure, "disconnects" and rethrows — the catch below mimics the real
     * 0.41.5 client swallowing the rethrow ("choked on", loop continues). Only the first
     * {@code poisonFirstNConnects} connects poison; later ones are clean connect→drop.
     */
    private static BinaryLogClient clientThatChokesOnConnect(AtomicBoolean connected,
            AtomicInteger connects, int poisonFirstNConnects) throws Exception {
        BinaryLogClient client = mock(BinaryLogClient.class);
        AtomicReference<BinaryLogClient.EventListener> listener = new AtomicReference<>();
        AtomicReference<BinaryLogClient.LifecycleListener> lifecycle = new AtomicReference<>();
        doAnswer(inv -> {
            listener.set(inv.getArgument(0));
            return null;
        }).when(client).registerEventListener(any());
        doAnswer(inv -> {
            lifecycle.set(inv.getArgument(0));
            return null;
        }).when(client).registerLifecycleListener(any());
        when(client.isConnected()).thenAnswer(inv -> connected.get());
        doAnswer(inv -> {
            int n = connects.incrementAndGet();
            connected.set(true);
            lifecycle.get().onConnect(client);
            if (n <= poisonFirstNConnects) {
                TableMapEventData data = new TableMapEventData();
                data.setTableId(11L);
                data.setDatabase("app");
                data.setTable("orders");
                EventHeaderV4 header = new EventHeaderV4();
                header.setEventType(EventType.TABLE_MAP);
                header.setNextPosition(100L);
                header.setTimestamp(0L);
                try {
                    listener.get().onEvent(new Event(header, data));
                } catch (RuntimeException swallowed) {
                    // exactly what 0.41.5's notifyEventListeners does with it
                }
            }
            connected.set(false);
            return null;
        }).when(client).connect(anyLong());
        return client;
    }

    private static CdcConsumer chokeConsumer(Project project, SyncLockService.LockHandle lock,
                                             BinlogClientFactory factory,
                                             CdcPositionStore positionStore,
                                             SyncTaskStore taskStore, DataSourceManager dsm,
                                             SyncProperties props) {
        return chokeConsumer(project, lock, factory, positionStore, taskStore, dsm, props,
                new CdcRuntimeStats());
    }

    /** Same rig, but the caller keeps the stats reference (fix-round-1 assertions). */
    private static CdcConsumer chokeConsumer(Project project, SyncLockService.LockHandle lock,
                                             BinlogClientFactory factory,
                                             CdcPositionStore positionStore,
                                             SyncTaskStore taskStore, DataSourceManager dsm,
                                             SyncProperties props, CdcRuntimeStats stats) {
        SyncConfig config = new SyncConfig();
        config.getTables().add("orders");
        SyncContext ctx = SyncContext.builder().project(project).config(config)
                .sourceSchema("app").build();
        when(positionStore.find(project.getId())).thenReturn(
                Optional.of(baselineDonePosition(project.getId(), "mysql-bin.000009")));
        return new CdcConsumer(project, lock, ctx, factory, positionStore,
                mock(CdcBaselineService.class), taskStore, mock(SyncStateWriter.class), dsm,
                stats, props);
    }

    @Test
    void handlerChokeIsConsultedBeforeCommFailureAndClassifiedPurged() throws Exception {
        Project project = project(11L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true);                     // 租约始终健康:排除退出干扰
        DataSourceManager dsm = mock(DataSourceManager.class);
        // 分类走既有 PURGED 模式;MySQL 8 GTID 新措辞属裁定 R3,由其自带测试钉住
        when(dsm.getConnection(any())).thenThrow(new SQLException(
                "The slave is connecting using CHANGE MASTER TO MASTER_AUTO_POSITION = 1, but"
                        + " the master has purged binary logs containing GTIDs that the slave"
                        + " requires"));
        BinlogClientFactory factory = mock(BinlogClientFactory.class);
        BinaryLogClient client = clientThatChokesOnConnect(new AtomicBoolean(),
                new AtomicInteger(), Integer.MAX_VALUE);
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        CdcConsumer consumer = chokeConsumer(project, lock, factory,
                mock(CdcPositionStore.class), taskStore, dsm, new SyncProperties());

        Thread thread = new Thread(consumer, "cdc-test-11");
        thread.start();
        thread.join(10_000);

        // 不查 handler 引用时本轮 failure 为 null(自愿断连不触发 onCommunicationFailure)
        // → TRANSIENT → 租约永真 → 无限重连,线程不可能结束。线程退出本身即证明引用被
        // 优先查询并进入了分类:purge 措辞 → PURGED → 致命停车。
        assertThat(thread.isAlive()).isFalse();
        ArgumentCaptor<String> detail = ArgumentCaptor.forClass(String.class);
        verify(taskStore).recordCdcFailure(eq(11L), detail.capture());
        assertThat(detail.getValue()).startsWith("PURGED:")
                .contains("master has purged binary logs");
        verify(client, atLeastOnce()).disconnect();              // choke 时 handler 已强制断连
    }

    @Test
    void repeatedPoisonEventsStrikeOutIntoFatalPark() throws Exception {
        Project project = project(12L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true);
        DataSourceManager dsm = mock(DataSourceManager.class);
        when(dsm.getConnection(any())).thenThrow(new SQLException("target down"));
        BinlogClientFactory factory = mock(BinlogClientFactory.class);
        AtomicInteger connects = new AtomicInteger();
        BinaryLogClient client = clientThatChokesOnConnect(new AtomicBoolean(), connects,
                Integer.MAX_VALUE);
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncProperties props = new SyncProperties();
        props.getCdc().setReconnectBackoffMs(1L);                // 单测节奏:1ms 起步
        props.getCdc().setReconnectBackoffMaxMs(2L);
        CdcConsumer consumer = chokeConsumer(project, lock, factory,
                mock(CdcPositionStore.class), taskStore, dsm, props);

        Thread thread = new Thread(consumer, "cdc-test-12");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();
        // 既有 strike-out 语义原样保留:>5 连败(其间无成功事务清零)才致命;
        // 第 1..5 次照常退避重连,第 6 次停车。
        assertThat(connects.get()).isEqualTo(6);
        ArgumentCaptor<String> detail = ArgumentCaptor.forClass(String.class);
        verify(taskStore).recordCdcFailure(eq(12L), detail.capture());
        assertThat(detail.getValue()).startsWith("DESERIALIZATION_STRIKE_OUT:")
                .contains("target down");
        // 每次 choke 都当场断连(6 次);每轮的循环 finally 再断一次本轮 client(6 次,
        // 关掉它的 keepalive 线程);退出时 finally 兜底再断一次。
        verify(client, times(13)).disconnect();
    }

    @Test
    void aDeserializationFailureDropsTheStreamInsteadOfSkippingTheEvent() throws Exception {
        Project project = project(13L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true);
        DataSourceManager dsm = mock(DataSourceManager.class);
        BinlogClientFactory factory = mock(BinlogClientFactory.class);
        AtomicInteger connects = new AtomicInteger();
        AtomicBoolean connected = new AtomicBoolean();
        BinaryLogClient client = mock(BinaryLogClient.class);
        AtomicReference<BinaryLogClient.LifecycleListener> lifecycle = new AtomicReference<>();
        doAnswer(inv -> {
            lifecycle.set(inv.getArgument(0));
            return null;
        }).when(client).registerLifecycleListener(any());
        when(client.isConnected()).thenAnswer(inv -> connected.get());
        doAnswer(inv -> {
            connected.set(false);
            return null;
        }).when(client).disconnect();
        doAnswer(inv -> {
            connects.incrementAndGet();
            connected.set(true);
            lifecycle.get().onConnect(client);
            EventHeaderV4 header = new EventHeaderV4();
            header.setEventType(EventType.WRITE_ROWS);
            header.setNextPosition(500L);
            // The connector only calls the listener and continues to the next event; the
            // consumer must force the disconnect itself so the position cannot pass it.
            lifecycle.get().onEventDeserializationFailure(client,
                    new EventDataDeserializationException(header,
                            new java.io.IOException("unsupported binlog row")));
            return null;
        }).when(client).connect(anyLong());
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncProperties props = new SyncProperties();
        props.getCdc().setReconnectBackoffMs(1L);
        props.getCdc().setReconnectBackoffMaxMs(1L);
        CdcConsumer consumer = chokeConsumer(project, lock, factory,
                mock(CdcPositionStore.class), taskStore, dsm, props);

        Thread thread = new Thread(consumer, "cdc-test-13");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();
        assertThat(connects.get()).isEqualTo(6);
        verify(client, atLeastOnce()).disconnect();
        ArgumentCaptor<String> detail = ArgumentCaptor.forClass(String.class);
        verify(taskStore).recordCdcFailure(eq(13L), detail.capture());
        assertThat(detail.getValue()).startsWith("DESERIALIZATION_STRIKE_OUT:")
                .contains("unsupported binlog row");
    }

    @Test
    void repeatedSchemaMismatchesParkUnderTheirOwnReason() throws Exception {
        // A target that keeps rejecting rows for a column the source has is not a
        // deserialization failure. Parking it under DESERIALIZATION_STRIKE_OUT sends the
        // operator after the binlog format instead of the missing column, and hides the
        // one action that would fix it (align the target).
        Project project = project(22L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true);
        Connection target = mock(Connection.class);
        when(target.getAutoCommit()).thenReturn(true);
        doThrow(new SQLException("cdc schema mismatch: target lacks column note"))
                .when(target).commit();
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .batchSize(100)
                .connectionProvider(config -> target)
                .build();

        AtomicBoolean connected = new AtomicBoolean();
        AtomicReference<CdcConsumer> consumerRef = new AtomicReference<>();
        BinaryLogClient client = mock(BinaryLogClient.class);
        AtomicReference<BinaryLogClient.LifecycleListener> lifecycle = new AtomicReference<>();
        doAnswer(inv -> {
            lifecycle.set(inv.getArgument(0));
            return null;
        }).when(client).registerLifecycleListener(any());
        when(client.isConnected()).thenAnswer(inv -> connected.get());
        doAnswer(inv -> {
            connected.set(true);
            lifecycle.get().onConnect(client);
            try {
                consumerRef.get().sinkForTest().apply(List.of(),
                        new CdcPositionMark("mysql-bin.000009", 700L, null));
            } finally {
                // The failure rethrows into connect(), exactly as a choking listener does:
                // the run loop's catch stores it and classifies it.
                connected.set(false);
            }
            return null;
        }).when(client).connect(anyLong());
        BinlogClientFactory factory = mock(BinlogClientFactory.class);
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncProperties props = new SyncProperties();
        props.getCdc().setReconnectBackoffMs(1L);
        props.getCdc().setReconnectBackoffMaxMs(1L);
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(22L)).thenReturn(
                Optional.of(baselineDonePosition(22L, "mysql-bin.000009")));
        CdcConsumer consumer = new CdcConsumer(project, lock, ctx, factory, positionStore,
                mock(CdcBaselineService.class), taskStore, mock(SyncStateWriter.class),
                mock(DataSourceManager.class), new CdcRuntimeStats(), props);
        consumerRef.set(consumer);

        Thread thread = new Thread(consumer, "cdc-test-22");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();
        ArgumentCaptor<String> detail = ArgumentCaptor.forClass(String.class);
        verify(taskStore).recordCdcFailure(eq(22L), detail.capture());
        assertThat(detail.getValue())
                .startsWith("SCHEMA_MISMATCH_STRIKE_OUT:")
                .doesNotContain("DESERIALIZATION")
                .contains("cdc schema mismatch");
    }

    @Test
    void repeatedTargetWriteFailuresParkUnderApplyStrikeOut() throws Exception {
        // The target keeps failing to commit (failover, full disk, a partition that
        // outlasts the backoff). That is an apply failure, not a binlog deserialization
        // failure: parking it as DESERIALIZATION_STRIKE_OUT sends the operator after the
        // replication format instead of the target — the other three engines already
        // report it as APPLY_STRIKE_OUT.
        Project project = project(23L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true);
        Connection target = mock(Connection.class);
        when(target.getAutoCommit()).thenReturn(true);
        doThrow(new SQLException("Data too long for column 'name'")).when(target).commit();
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .batchSize(100)
                .connectionProvider(config -> target)
                .build();

        AtomicBoolean connected = new AtomicBoolean();
        AtomicReference<CdcConsumer> consumerRef = new AtomicReference<>();
        BinaryLogClient client = mock(BinaryLogClient.class);
        AtomicReference<BinaryLogClient.LifecycleListener> lifecycle = new AtomicReference<>();
        doAnswer(inv -> {
            lifecycle.set(inv.getArgument(0));
            return null;
        }).when(client).registerLifecycleListener(any());
        when(client.isConnected()).thenAnswer(inv -> connected.get());
        doAnswer(inv -> {
            connected.set(true);
            lifecycle.get().onConnect(client);
            try {
                consumerRef.get().sinkForTest().apply(List.of(),
                        new CdcPositionMark("mysql-bin.000009", 700L, null));
            } finally {
                connected.set(false);
            }
            return null;
        }).when(client).connect(anyLong());
        BinlogClientFactory factory = mock(BinlogClientFactory.class);
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncProperties props = new SyncProperties();
        props.getCdc().setReconnectBackoffMs(1L);
        props.getCdc().setReconnectBackoffMaxMs(1L);
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(23L)).thenReturn(
                Optional.of(baselineDonePosition(23L, "mysql-bin.000009")));
        CdcConsumer consumer = new CdcConsumer(project, lock, ctx, factory, positionStore,
                mock(CdcBaselineService.class), taskStore, mock(SyncStateWriter.class),
                mock(DataSourceManager.class), new CdcRuntimeStats(), props);
        consumerRef.set(consumer);

        Thread thread = new Thread(consumer, "cdc-test-23");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();
        ArgumentCaptor<String> detail = ArgumentCaptor.forClass(String.class);
        verify(taskStore).recordCdcFailure(eq(23L), detail.capture());
        assertThat(detail.getValue())
                .startsWith("APPLY_STRIKE_OUT:")
                .doesNotContain("DESERIALIZATION")
                .contains("Data too long");
    }

    @Test
    void immediateDropsEscalateBackoffInsteadOfHotLoopReset() throws Exception {
        // 裁定 R3b:连上立刻被踢(存活 ~0ms)绝不许触发 backoff.reset —— 旧代码在
        // onConnect 无条件清零,accept-then-kick 的服务器把重试钉死在 1s 热循环;
        // 现在退避必须逐级爬升(1s→2s→4s…→60s 封顶)。
        Project project = project(14L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true, true, false);        // 第 3 轮租约丢失:安静退出
        BinlogClientFactory factory = mock(BinlogClientFactory.class);
        AtomicInteger connects = new AtomicInteger();
        BinaryLogClient client = clientThatChokesOnConnect(new AtomicBoolean(), connects, 0);
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncProperties props = new SyncProperties();
        props.getCdc().setReconnectBackoffMs(1L);                // 单测节奏:毫秒级退避
        props.getCdc().setReconnectBackoffMaxMs(2L);
        CdcConsumer consumer = chokeConsumer(project, lock, factory,
                mock(CdcPositionStore.class), taskStore, mock(DataSourceManager.class), props);

        Thread thread = new Thread(consumer, "cdc-test-14");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();
        assertThat(connects.get()).isEqualTo(2);                 // 干净断连:failure=null → TRANSIENT
        verify(taskStore, never()).recordCdcFailure(anyLong(), any());
        // 干净断连不喂毒事件、不清零:两次重试各把退避推进一级(1ms→2ms)。
        // 旧代码 onConnect 无条件 reset,退出时 attempt 只会是 1(甚至 0)。
        assertThat(consumer.backoffForTest().attemptForTest()).isEqualTo(2);
        assertThat(consumer.backoffForTest().nextDelayMs()).isEqualTo(2L); // 已爬到 2ms 封顶
    }

    @Test
    void singleTransientChokeReconnectsWithoutFatalPark() throws Exception {
        Project project = project(13L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true, true, false);        // 第 3 轮租约丢失:安静退出
        DataSourceManager dsm = mock(DataSourceManager.class);
        when(dsm.getConnection(any())).thenThrow(new SQLException("target down"));
        BinlogClientFactory factory = mock(BinlogClientFactory.class);
        AtomicInteger connects = new AtomicInteger();
        BinaryLogClient client = clientThatChokesOnConnect(new AtomicBoolean(), connects, 1);
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncProperties props = new SyncProperties();
        props.getCdc().setReconnectBackoffMs(1L);
        props.getCdc().setReconnectBackoffMaxMs(2L);
        CdcConsumer consumer = chokeConsumer(project, lock, factory,
                mock(CdcPositionStore.class), taskStore, dsm, props);

        Thread thread = new Thread(consumer, "cdc-test-13");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();
        // 单次瞬态失败:分类 TRANSIENT → 退避重连(第 2 次 connect 干净)→ 绝不致命停车
        verify(taskStore, never()).recordCdcFailure(anyLong(), any());
        assertThat(connects.get()).isEqualTo(2);
    }

    // —— Fix round 1(C3 真实性):markStarted/setLastError 此前零生产调用者,面板上
    // 「吞吐」永远 0.0、「最近错误」永远不渲染。接线:onConnect → markStarted +
    // setLastError(null)(窗口从真实建流起算、重连即清除过期错误);三个失败落点
    // (瞬态重试、fatalStop、catch-all)→ setLastError(与 taskStore 同款 describe 措辞)。——

    /** Polls until the condition holds; every use below runs while the consumer thread is parked on a gate, so this waits, never races. */
    private static void pollUntil(BooleanSupplier condition, String what)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                fail("timed out waiting for " + what);
            }
            Thread.sleep(20);
        }
    }

    @Test
    void connectStampsTheThroughputWindowSoTheRateBecomesObservable() throws Exception {
        Project project = project(15L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true, false);              // 一轮干净建流后租约丢失退出
        BinlogClientFactory factory = mock(BinlogClientFactory.class);
        BinaryLogClient client = clientThatChokesOnConnect(new AtomicBoolean(),
                new AtomicInteger(), 0);                          // 干净 connect→drop
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);
        SyncProperties props = new SyncProperties();
        props.getCdc().setReconnectBackoffMs(1L);
        props.getCdc().setReconnectBackoffMaxMs(2L);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        CdcConsumer consumer = chokeConsumer(project, lock, factory,
                mock(CdcPositionStore.class), mock(SyncTaskStore.class),
                mock(DataSourceManager.class), props, stats);

        Thread thread = new Thread(consumer, "cdc-test-15");
        thread.start();
        thread.join(10_000);
        assertThat(thread.isAlive()).isFalse();

        // 被测接线是 onConnect 里的 markStarted():rows 由测试喂入只为让速率可观察。
        // eventsPerSecond() 有 1 秒地板(首秒恒 0.0),所以「>0」只能等过 1 秒断言——
        // 本文件唯一的一次 sleep;对照组(从未 markStarted)同睡同行数,恒 0.0。
        stats.addUpserts(5);
        CdcRuntimeStats neverStarted = new CdcRuntimeStats();
        neverStarted.addUpserts(5);
        Thread.sleep(1_050);
        assertThat(stats.eventsPerSecond()).isGreaterThan(0.0);
        assertThat(neverStarted.eventsPerSecond()).isEqualTo(0.0);
    }

    @Test
    void fatalParkPublishesTheSameLastErrorIntoTheSnapshot() throws Exception {
        Project project = project(16L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true);
        DataSourceManager dsm = mock(DataSourceManager.class);
        when(dsm.getConnection(any())).thenThrow(new SQLException(
                "The slave is connecting using CHANGE MASTER TO MASTER_AUTO_POSITION = 1, but"
                        + " the master has purged binary logs containing GTIDs that the slave"
                        + " requires"));
        BinlogClientFactory factory = mock(BinlogClientFactory.class);
        BinaryLogClient client = clientThatChokesOnConnect(new AtomicBoolean(),
                new AtomicInteger(), Integer.MAX_VALUE);
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        CdcConsumer consumer = chokeConsumer(project, lock, factory,
                mock(CdcPositionStore.class), taskStore, dsm, new SyncProperties(), stats);

        Thread thread = new Thread(consumer, "cdc-test-16");
        thread.start();
        thread.join(10_000);
        assertThat(thread.isAlive()).isFalse();                  // PURGED → fatalStop 停车

        ArgumentCaptor<String> detail = ArgumentCaptor.forClass(String.class);
        verify(taskStore).recordCdcFailure(eq(16L), detail.capture());
        assertThat(detail.getValue()).startsWith("PURGED:");
        // 面板与 sync_task 收到同一份措辞;snapshot 是面板的消费面。
        assertThat(stats.getLastError()).isEqualTo(detail.getValue());
        assertThat(stats.snapshot().get("lastError")).isEqualTo(detail.getValue());
    }

    @Test
    void transientFailureSetsLastErrorAndTheReconnectClearsIt() throws Exception {
        Project project = project(17L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true, true, false);        // 第 3 轮租约丢失:安静退出
        DataSourceManager dsm = mock(DataSourceManager.class);
        when(dsm.getConnection(any())).thenThrow(new SQLException("target down"));
        BinlogClientFactory factory = mock(BinlogClientFactory.class);

        // 定制 mock 客户端:第 1 次 connect 喂毒事件(choke → TRANSIENT → 重试路径写
        // lastError);第 2 次 connect 先停在 gate1(测试断言错误可见),放行后 onConnect
        // 清空 lastError,再停在 gate2(测试断言清空)。两个断言点线程都停在门上——零竞态。
        BinaryLogClient client = mock(BinaryLogClient.class);
        AtomicBoolean connected = new AtomicBoolean();
        AtomicInteger connects = new AtomicInteger();
        AtomicReference<BinaryLogClient.EventListener> listener = new AtomicReference<>();
        AtomicReference<BinaryLogClient.LifecycleListener> lifecycle = new AtomicReference<>();
        CountDownLatch gate1 = new CountDownLatch(1);
        CountDownLatch gate2 = new CountDownLatch(1);
        doAnswer(inv -> {
            listener.set(inv.getArgument(0));
            return null;
        }).when(client).registerEventListener(any());
        doAnswer(inv -> {
            lifecycle.set(inv.getArgument(0));
            return null;
        }).when(client).registerLifecycleListener(any());
        when(client.isConnected()).thenAnswer(inv -> connected.get());
        doAnswer(inv -> {
            int n = connects.incrementAndGet();
            if (n == 2) {
                gate1.await(10, TimeUnit.SECONDS);
            }
            connected.set(true);
            lifecycle.get().onConnect(client);
            if (n == 1) {
                TableMapEventData data = new TableMapEventData();
                data.setTableId(11L);
                data.setDatabase("app");
                data.setTable("orders");
                EventHeaderV4 header = new EventHeaderV4();
                header.setEventType(EventType.TABLE_MAP);
                header.setNextPosition(100L);
                header.setTimestamp(0L);
                try {
                    listener.get().onEvent(new Event(header, data));
                } catch (RuntimeException swallowed) {
                    // exactly what 0.41.5's notifyEventListeners does with it
                }
            }
            if (n == 2) {
                gate2.await(10, TimeUnit.SECONDS);
            }
            connected.set(false);
            return null;
        }).when(client).connect(anyLong());
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);

        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncProperties props = new SyncProperties();
        props.getCdc().setReconnectBackoffMs(1L);
        props.getCdc().setReconnectBackoffMaxMs(2L);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        CdcConsumer consumer = chokeConsumer(project, lock, factory,
                mock(CdcPositionStore.class), taskStore, dsm, props, stats);

        Thread thread = new Thread(consumer, "cdc-test-17");
        thread.start();

        // ① 断流期间(线程停在 gate1):lastError 必须可见,措辞即 describe 的根因消息。
        pollUntil(() -> stats.getLastError() != null, "lastError to be set");
        assertThat(stats.getLastError()).contains("target down");
        assertThat(stats.snapshot().get("lastError")).isEqualTo(stats.getLastError());

        // ② 放行:第 2 次 onConnect 清空 lastError(线程随后停在 gate2,清空态稳定)。
        gate1.countDown();
        pollUntil(() -> stats.getLastError() == null, "lastError to be cleared on reconnect");

        gate2.countDown();
        thread.join(10_000);
        assertThat(thread.isAlive()).isFalse();
        assertThat(connects.get()).isEqualTo(2);
        verify(taskStore, never()).recordCdcFailure(anyLong(), any()); // 瞬态:绝不 ERROR 停车
    }

    // —— 终审 FIX 2:stop-requested 的基线中止必须安静退出 ——
    // ensureStopped 的 interrupt 落在基线分块全量中途:中止沿 runCycle(折成失败 result)
    // → runBaseline(保留中断位重抛)传到 run() 的 catch-all。此时 running=false 或中断位
    // 在 → 绝不是致命错:不 ERROR 帽子、不 recordCdcFailure、不写 ERROR ChangeLog;
    // 基线保持 not-done,租约照常释放,下次启动重跑全量。

    @Test
    void interruptedBaselineExitsQuietlyWithoutFatalPark() throws Exception {
        Project project = project(18L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(18L)).thenReturn(Optional.empty());  // 无位点 → 先跑基线
        CdcBaselineService baselineService = mock(CdcBaselineService.class);
        doAnswer(inv -> {
            Thread.currentThread().interrupt();                      // ensureStopped 的 interrupt
            throw new IllegalStateException(
                    "CDC baseline full load failed: stop requested (thread interrupted)");
        }).when(baselineService).runBaseline(any(), any(), any());
        BinlogClientFactory clientFactory = mock(BinlogClientFactory.class);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncStateWriter stateWriter = mock(SyncStateWriter.class);
        SyncContext ctx = SyncContext.builder()
                .project(project).config(new SyncConfig()).build();

        CdcConsumer consumer = new CdcConsumer(project, lock, ctx, clientFactory, positionStore,
                baselineService, taskStore, stateWriter, mock(DataSourceManager.class),
                new CdcRuntimeStats(), new SyncProperties());

        Thread thread = new Thread(consumer, "cdc-test-18");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();                      // 安静快速退出
        verify(taskStore, never()).recordCdcFailure(anyLong(), any());        // 绝不 ERROR 帽子
        verify(stateWriter, never()).recordLog(anyLong(), any(), anyString(),
                eq(ChangeType.ERROR), anyString(), anyBoolean(), anyLong());  // 绝不写 ERROR
        verify(clientFactory, never()).createClient(any(), anyLong(), any()); // 未进入流式阶段
        verify(lock).close();                                        // finally 照常释放租约
        verify(stateWriter).recordLog(18L, ObjectType.PROJECT, "cdc-18", ChangeType.INFO,
                "CDC consumer stopped", true, 0L);                   // 普通 INFO 停机行
    }

    // —— 生产事故(2026-10-24):SERVER_ID_CONFLICT 把项目停成 ERROR 后,消费者线程已退出,
    // 但 keepalive 线程仍在每 ~2 分钟自动重连(日志可见),已停车的项目继续占着源端
    // binlog 连接,还会把另一实例的消费者踢掉。根因是 finally/requestStop 只在
    // isConnected() 为真时才 disconnect();被踢时它恰好是 false,keepalive 线程就留了下来。
    // disconnect() 会 shutdownNow keepalive 执行器,所以停车/停机必须无条件调用。——

    @Test
    void fatalParkShutsDownTheClientEvenWhenItReportsDisconnected() throws Exception {
        Project project = project(19L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true);
        BinlogClientFactory factory = mock(BinlogClientFactory.class);
        BinaryLogClient client = mock(BinaryLogClient.class);
        when(client.isConnected()).thenReturn(false);            // 已被源端踢掉
        doThrow(new ServerException(
                "A replica with the same server_uuid/server_id as this replica has connected"
                        + " to the source", 1236, "HY000"))
                .when(client).connect(anyLong());
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        CdcConsumer consumer = chokeConsumer(project, lock, factory,
                mock(CdcPositionStore.class), taskStore, mock(DataSourceManager.class),
                new SyncProperties());

        Thread thread = new Thread(consumer, "cdc-test-19");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();
        ArgumentCaptor<String> detail = ArgumentCaptor.forClass(String.class);
        verify(taskStore).recordCdcFailure(eq(19L), detail.capture());
        assertThat(detail.getValue()).startsWith("SERVER_ID_CONFLICT:");
        // 本轮循环 finally 断一次(keepalive 就此关掉),退出 finally 兜底再断一次。
        verify(client, times(2)).disconnect();
    }

    @Test
    void stopRequestShutsDownTheClientEvenWhileItIsReconnecting() throws Exception {
        Project project = project(20L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true);
        BinlogClientFactory factory = mock(BinlogClientFactory.class);
        BinaryLogClient client = mock(BinaryLogClient.class);
        CountDownLatch enteredConnect = new CountDownLatch(1);
        CountDownLatch releaseConnect = new CountDownLatch(1);
        when(client.isConnected()).thenReturn(false);            // 断流期间:keepalive 正重连
        doAnswer(inv -> {
            enteredConnect.countDown();
            releaseConnect.await(5, TimeUnit.SECONDS);
            return null;
        }).when(client).connect(anyLong());
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);
        CdcConsumer consumer = chokeConsumer(project, lock, factory,
                mock(CdcPositionStore.class), mock(SyncTaskStore.class),
                mock(DataSourceManager.class), new SyncProperties());

        Thread thread = new Thread(consumer, "cdc-test-20");
        thread.start();
        assertThat(enteredConnect.await(5, TimeUnit.SECONDS)).isTrue();

        consumer.requestStop();
        verify(client, atLeastOnce()).disconnect();              // 不能看 isConnected() 才停

        releaseConnect.countDown();
        thread.join(10_000);
        assertThat(thread.isAlive()).isFalse();
    }

    private static CdcTableBinding pkBinding() {
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        ColumnMeta id = new ColumnMeta();
        id.setName("id");
        id.setJdbcType(Types.BIGINT);
        id.setPrimaryKey(true);
        ColumnMeta name = new ColumnMeta();
        name.setName("name");
        name.setJdbcType(Types.VARCHAR);
        meta.getColumns().add(id);
        meta.getColumns().add(name);
        meta.getPrimaryKeys().add("id");
        return CdcTableBinding.of("src", "orders", meta, "orders", null);
    }

    // —— 每轮重连必须断开本轮自己的 client ——
    // 旧代码只在退出时断 this.client:上一轮的 BinaryLogClient 连同它的 keepalive 线程
    // 被直接丢弃。keepalive 用同一个 server_id 每分钟自动重连,与当前连接互踢
    // (SERVER_ID_CONFLICT),最终把项目钉死在 ERROR。disconnect() 是唯一关掉 keepalive
    // 线程的入口,所以每轮结束必须自己断开。

    @Test
    void eachReconnectDisconnectsItsOwnClientSoTheOldKeepaliveStops() throws Exception {
        Project project = project(13L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true, true, false);      // 两轮建流后第三轮租约失败退出
        SyncContext ctx = SyncContext.builder()
                .project(project).config(new SyncConfig()).build();
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(13L)).thenReturn(Optional.of(
                baselineDonePosition(13L, "mysql-bin.000004")));
        BinaryLogClient first = mock(BinaryLogClient.class);
        BinaryLogClient second = mock(BinaryLogClient.class);
        BinlogClientFactory clientFactory = mock(BinlogClientFactory.class);
        when(clientFactory.createClient(any(), anyLong(), any())).thenReturn(first, second);
        SyncProperties props = new SyncProperties();
        props.getCdc().setReconnectBackoffMs(1L);
        props.getCdc().setReconnectBackoffMaxMs(1L);

        CdcConsumer consumer = new CdcConsumer(project, lock, ctx, clientFactory, positionStore,
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), mock(DataSourceManager.class),
                new CdcRuntimeStats(), props);
        Thread thread = new Thread(consumer, "cdc-test-13");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();
        verify(first, times(1)).disconnect();                 // 本轮 finally 必断
        verify(second, times(2)).disconnect();                // 本轮 finally + 退出兜底
    }

    // —— 空事务推进位点 ——
    // 事务没触及任何被追踪的表时没有数据要应用,但位点必须前进:否则空闲期后的重启
    // 仍从很久以前的位点找起,源库轮转/purge 后直接 PURGED 停车。

    @Test
    void anEmptyTransactionAdvancesTheStoredPosition() throws Exception {
        Project project = project(14L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true, false);
        SyncContext ctx = SyncContext.builder()
                .project(project).config(new SyncConfig()).build();
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(14L)).thenReturn(Optional.of(
                baselineDonePosition(14L, "mysql-bin.000009")));

        BinaryLogClient client = mock(BinaryLogClient.class);
        when(client.getGtidSet()).thenReturn("uuid:1-7");
        AtomicReference<BinaryLogClient.EventListener> listener = new AtomicReference<>();
        AtomicReference<BinaryLogClient.LifecycleListener> lifecycle = new AtomicReference<>();
        doAnswer(inv -> {
            listener.set(inv.getArgument(0));
            return null;
        }).when(client).registerEventListener(any());
        doAnswer(inv -> {
            lifecycle.set(inv.getArgument(0));
            return null;
        }).when(client).registerLifecycleListener(any());
        doAnswer(inv -> {
            lifecycle.get().onConnect(client);
            RotateEventData rotate = new RotateEventData();
            rotate.setBinlogFilename("mysql-bin.000010");
            listener.get().onEvent(event(EventType.ROTATE, rotate, 4L));
            listener.get().onEvent(event(EventType.XID, new XidEventData(), 250L));
            return null;
        }).when(client).connect(anyLong());
        BinlogClientFactory clientFactory = mock(BinlogClientFactory.class);
        when(clientFactory.createClient(any(), anyLong(), any())).thenReturn(client);

        CdcConsumer consumer = new CdcConsumer(project, lock, ctx, clientFactory, positionStore,
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), mock(DataSourceManager.class),
                new CdcRuntimeStats(), new SyncProperties());
        Thread thread = new Thread(consumer, "cdc-test-14");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();
        verify(positionStore).advance(eq(14L), eq("mysql-bin.000010"), eq(250L),
                eq("uuid:1-7"), any(), eq(false));
    }

    @Test
    void aDownTargetRetriesInsteadOfStrikingOutSoRecoveryNeedsNoHuman() throws Exception {
        // The incident shape from the field: the target process is gone, every replay cycle
        // meets "connection refused". Striking those out parked projects through the outage
        // and kept them parked after recovery; connectivity loss must ride the backoff loop.
        Project project = project(24L);
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true);
        Connection target = mock(Connection.class);
        when(target.getAutoCommit()).thenReturn(true);
        doThrow(new SQLException("Communications link failure",
                new java.net.ConnectException("Connection refused")))
                .when(target).commit();
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .batchSize(100)
                .connectionProvider(config -> target)
                .build();
        AtomicBoolean connected = new AtomicBoolean();
        AtomicReference<CdcConsumer> consumerRef = new AtomicReference<>();
        BinaryLogClient client = mock(BinaryLogClient.class);
        AtomicReference<BinaryLogClient.LifecycleListener> lifecycle = new AtomicReference<>();
        doAnswer(inv -> {
            lifecycle.set(inv.getArgument(0));
            return null;
        }).when(client).registerLifecycleListener(any());
        when(client.isConnected()).thenAnswer(inv -> connected.get());
        doAnswer(inv -> {
            connected.set(true);
            lifecycle.get().onConnect(client);
            try {
                consumerRef.get().sinkForTest().apply(List.of(),
                        new CdcPositionMark("mysql-bin.000009", 700L, null));
            } finally {
                connected.set(false);
            }
            return null;
        }).when(client).connect(anyLong());
        BinlogClientFactory factory = mock(BinlogClientFactory.class);
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncProperties props = new SyncProperties();
        props.getCdc().setReconnectBackoffMs(1L);
        props.getCdc().setReconnectBackoffMaxMs(1L);
        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.find(24L)).thenReturn(
                Optional.of(baselineDonePosition(24L, "mysql-bin.000009")));
        CdcConsumer consumer = new CdcConsumer(project, lock, ctx, factory, positionStore,
                mock(CdcBaselineService.class), taskStore, mock(SyncStateWriter.class),
                mock(DataSourceManager.class), new CdcRuntimeStats(), props);
        consumerRef.set(consumer);

        Thread thread = new Thread(consumer, "cdc-test-24");
        thread.start();
        try {
            // Plenty of cycles for the old strike budget (5) to have parked it.
            Thread.sleep(1500);
            assertThat(thread.isAlive()).isTrue();
            verify(taskStore, never()).recordCdcFailure(eq(24L), anyString());
        } finally {
            consumer.requestStop();
            thread.join(10_000);
        }
        assertThat(thread.isAlive()).isFalse();
    }

    /**
     * The reconnect loop used to charge every handler failure to the deserialization
     * budget, including a target outage the sink had already classified (and counted in
     * its own budget). Six such reconnects parked the project and left it parked after the
     * target recovered.
     */
    @Test
    void aTargetFailureIsNotChargedToTheDeserializationBudget() {
        assertThat(CdcConsumer.countsAsDeserialization(
                new SQLException("boom", new java.net.ConnectException("refused")), false))
                .isFalse();
        assertThat(CdcConsumer.countsAsDeserialization(new SQLException("disk full"), true))
                .isFalse();
        assertThat(CdcConsumer.countsAsDeserialization(
                new IllegalStateException("unknown binlog event"), false))
                .isTrue();
        assertThat(CdcConsumer.countsAsDeserialization(null, false)).isFalse();
    }


    /** Per-transaction semantics predating the default-on scoped connection / group commit. */
    private static SyncProperties legacyCdcProperties() {
        SyncProperties properties = new SyncProperties();
        properties.getCdc().setJdbcScopedConnection(false);
        properties.getCdc().setMysqlGroupCommit(false);
        return properties;
    }
}
