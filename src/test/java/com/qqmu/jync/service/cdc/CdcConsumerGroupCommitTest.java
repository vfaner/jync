package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * MySQL binlog group commit: several source transactions share one target transaction and
 * one commit, with the position written once to the LAST transaction's mark. The default
 * (one commit per source transaction) must stay unchanged.
 */
class CdcConsumerGroupCommitTest {

    private static CdcTableBinding binding() {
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
        return CdcTableBinding.of("db", "orders", meta, "orders_tgt", null);
    }

    private static CdcEventStreamHandler.TableChange change(long id) throws Exception {
        return change(id, "n" + id);
    }

    @SuppressWarnings("unchecked")
    private static final CdcTableBinding BINDING = binding();

    private static CdcEventStreamHandler.TableChange change(long id, Object name)
            throws Exception {
        CdcEventStreamHandler.TableChange change =
                new CdcEventStreamHandler.TableChange(BINDING);
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("name", name);
        Field upserts = CdcEventStreamHandler.TableChange.class.getDeclaredField("upserts");
        upserts.setAccessible(true);
        ((Map<List<Object>, Map<String, Object>>) upserts.get(change)).put(List.of(id), row);
        return change;
    }

    @SuppressWarnings("unchecked")
    private static CdcEventStreamHandler.TableChange partialChange(long id, Object name)
            throws Exception {
        CdcEventStreamHandler.TableChange change = change(id, name);
        Field partialKeys = CdcEventStreamHandler.TableChange.class
                .getDeclaredField("partialKeys");
        partialKeys.setAccessible(true);
        ((Set<List<Object>>) partialKeys.get(change)).add(List.of(id));
        return change;
    }

    private static CdcConsumer consumer(boolean groupCommit, SyncProperties properties,
                                        CdcTargetTransactionFactory factory,
                                        CdcPositionStore positions) {
        Project project = new Project();
        project.setId(1L);
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .connectionProvider(cfg -> null)
                .build();
        properties.getCdc().setMysqlGroupCommit(groupCommit);
        properties.getCdc().setMysqlGroupCommitTransactions(2);
        properties.getCdc().setMysqlGroupCommitMaxRows(0);
        properties.getCdc().setMysqlGroupCommitFlushMs(60_000);
        return new CdcConsumer(project, mock(SyncLockService.LockHandle.class), ctx,
                mock(BinlogClientFactory.class), positions, mock(CdcBaselineService.class),
                mock(SyncTaskStore.class), mock(SyncStateWriter.class),
                mock(DataSourceManager.class), new CdcRuntimeStats(), properties,
                factory);
    }

    @Test
    void twoSourceTransactionsShareOneTargetCommitAndTheLastPosition() throws Exception {
        CdcTargetTransactionFactory factory = mock(CdcTargetTransactionFactory.class);
        CdcTargetTransaction target = mock(CdcTargetTransaction.class);
        when(factory.open(any(), any())).thenReturn(target);
        CdcPositionStore positions = mock(CdcPositionStore.class);
        SyncProperties properties = new SyncProperties();
        CdcConsumer consumer = consumer(true, properties, factory, positions);

        consumer.sinkForTest().apply(List.of(change(1L)),
                new CdcPositionMark("mysql-bin.000007", 100L, null));
        verify(target, never()).commit();
        // Rows are folded, not written, until the group flushes.
        verify(target, never()).applyUpserts(any(), any());

        consumer.sinkForTest().apply(List.of(change(2L)),
                new CdcPositionMark("mysql-bin.000007", 200L, null));

        verify(target, times(1)).commit();
        org.mockito.ArgumentCaptor<List<Map<String, Object>>> rows =
                org.mockito.ArgumentCaptor.forClass(List.class);
        verify(target, times(1)).applyUpserts(any(), rows.capture());
        assertThat(rows.getValue()).hasSize(2);
        verify(positions, times(1)).advance(anyLong(), anyString(), anyLong(), any(),
                any(), anyBoolean());
    }

    @Test
    void aTransactionCarryingASpilledLobIsAppliedBeforeTheHandlerReleasesIt() throws Exception {
        CdcTargetTransactionFactory factory = mock(CdcTargetTransactionFactory.class);
        CdcTargetTransaction target = mock(CdcTargetTransaction.class);
        when(factory.open(any(), any())).thenReturn(target);
        SyncProperties properties = new SyncProperties();
        CdcConsumer consumer = consumer(true, properties, factory,
                mock(CdcPositionStore.class));

        consumer.sinkForTest().apply(List.of(change(1L)),
                new CdcPositionMark("mysql-bin.000007", 100L, null));
        Object lob = com.qqmu.jync.service.lob.LobValues.text("spilled");
        consumer.sinkForTest().apply(List.of(change(2L, lob)),
                new CdcPositionMark("mysql-bin.000007", 200L, null));

        org.mockito.ArgumentCaptor<List<Map<String, Object>>> rows =
                org.mockito.ArgumentCaptor.forClass(List.class);
        verify(target, times(2)).applyUpserts(any(), rows.capture());
        assertThat(rows.getAllValues().get(0)).extracting(r -> r.get("id"))
                .containsExactly(1L);
        assertThat(rows.getAllValues().get(1)).extracting(r -> r.get("name"))
                .containsExactly(lob);
        verify(target).commit();
    }

    @Test
    void aGracefulStopFlushesThePositionOfTheCommittedGroup() throws Exception {
        CdcTargetTransactionFactory factory = mock(CdcTargetTransactionFactory.class);
        CdcTargetTransaction target = mock(CdcTargetTransaction.class);
        when(factory.open(any(), any())).thenReturn(target);
        CdcPositionStore positions = mock(CdcPositionStore.class);
        CdcConsumer consumer = consumer(true, new SyncProperties(), factory, positions);

        consumer.sinkForTest().apply(List.of(change(1L)),
                new CdcPositionMark("mysql-bin.000007", 100L, null));
        verify(positions, never()).advance(anyLong(), anyString(), anyLong(), any(),
                any(), anyBoolean());

        consumer.flushGroupOnStopForTest();

        verify(positions, times(1)).advance(anyLong(), anyString(), anyLong(), any(),
                any(), anyBoolean());
        verify(positions, times(1)).flush(1L);
    }

    @Test
    void anUntrackedEmptyTransactionAfterGroupedRowsAdvancesTheCommittedMark()
            throws Exception {
        CdcTargetTransactionFactory factory = mock(CdcTargetTransactionFactory.class);
        CdcTargetTransaction target = mock(CdcTargetTransaction.class);
        when(factory.open(any(), any())).thenReturn(target);
        CdcPositionStore positions = mock(CdcPositionStore.class);
        SyncProperties properties = new SyncProperties();
        CdcConsumer consumer = consumer(true, properties, factory, positions);

        consumer.sinkForTest().apply(List.of(change(1L)),
                new CdcPositionMark("mysql-bin.000007", 100L, null));
        verify(target, never()).commit();

        // An untracked transaction after grouped rows is folded into the group's final
        // mark; no separate position write happens while the target transaction is open.
        consumer.emptyTransactionSinkForTest().accept(
                new CdcPositionMark("mysql-bin.000007", 150L, null));
        verify(positions, never()).advance(anyLong(), anyString(), anyLong(), any(),
                any(), anyBoolean());
        verify(target, never()).commit();

        consumer.flushGroupOnStopForTest();

        org.mockito.ArgumentCaptor<Long> position = org.mockito.ArgumentCaptor.forClass(
                Long.class);
        verify(positions, times(1)).advance(anyLong(), anyString(), position.capture(),
                any(), any(), anyBoolean());
        assertThat(position.getValue()).isEqualTo(150L);
        verify(target, times(1)).commit();
    }

    @Test
    void groupTimerReleasesTheGroupLockBeforeDisconnectingOnFlushFailure() throws Exception {
        CdcTargetTransactionFactory factory = mock(CdcTargetTransactionFactory.class);
        CdcTargetTransaction target = mock(CdcTargetTransaction.class);
        when(factory.open(any(), any())).thenReturn(target);
        org.mockito.Mockito.doThrow(new java.sql.SQLException("target down"))
                .when(target).commit();
        SyncProperties properties = new SyncProperties();
        properties.getCdc().setMysqlGroupCommit(true);
        properties.getCdc().setMysqlGroupCommitTransactions(2);
        properties.getCdc().setMysqlGroupCommitMaxRows(0);
        properties.getCdc().setMysqlGroupCommitFlushMs(20);
        Project project = new Project();
        project.setId(1L);
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .connectionProvider(cfg -> null)
                .build();
        CdcConsumer consumer = new CdcConsumer(project, mock(SyncLockService.LockHandle.class),
                ctx, mock(BinlogClientFactory.class), mock(CdcPositionStore.class),
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), mock(DataSourceManager.class),
                new CdcRuntimeStats(), properties, factory);

        BinaryLogClient client = mock(BinaryLogClient.class);
        Field clientField = CdcConsumer.class.getDeclaredField("client");
        clientField.setAccessible(true);
        clientField.set(consumer, client);
        Field lockField = CdcConsumer.class.getDeclaredField("groupLock");
        lockField.setAccessible(true);
        Object groupLock = lockField.get(consumer);
        CountDownLatch disconnected = new CountDownLatch(1);
        AtomicBoolean heldLockDuringDisconnect = new AtomicBoolean(true);
        doAnswer(invocation -> {
            heldLockDuringDisconnect.set(Thread.holdsLock(groupLock));
            disconnected.countDown();
            return null;
        }).when(client).disconnect();

        java.lang.reflect.Method start = CdcConsumer.class.getDeclaredMethod("startGroupTimer");
        start.setAccessible(true);
        start.invoke(consumer);
        try {
            consumer.sinkForTest().apply(List.of(change(1L)),
                    new CdcPositionMark("mysql-bin.000007", 100L, null));

            assertThat(disconnected.await(5, TimeUnit.SECONDS)).isTrue();
            // client.disconnect() waits for the reader thread; the reader may be waiting on
            // groupLock to fold its next transaction, so holding it across disconnect deadlocks.
            assertThat(heldLockDuringDisconnect).isFalse();
        } finally {
            java.lang.reflect.Method stop = CdcConsumer.class.getDeclaredMethod(
                    "stopGroupTimer");
            stop.setAccessible(true);
            stop.invoke(consumer);
        }
    }

    @Test
    void aPartialUpdateIsAppliedThroughTheUpdateOnlyPath() throws Exception {
        CdcTargetTransactionFactory factory = mock(CdcTargetTransactionFactory.class);
        CdcTargetTransaction target = mock(CdcTargetTransaction.class);
        when(factory.open(any(), any())).thenReturn(target);
        SyncProperties properties = new SyncProperties();
        CdcConsumer consumer = consumer(false, properties, factory,
                mock(CdcPositionStore.class));

        consumer.sinkForTest().apply(List.of(partialChange(1L, "n1")),
                new CdcPositionMark("mysql-bin.000007", 100L, null));

        verify(target, never()).applyUpserts(any(), any());
        verify(target, times(1)).applyPartialUpdates(any(), any());
        verify(target, times(1)).commit();
    }

    @Test
    void groupCommitFoldsPartialAndFullUpdatesSeparately() throws Exception {
        CdcTargetTransactionFactory factory = mock(CdcTargetTransactionFactory.class);
        CdcTargetTransaction target = mock(CdcTargetTransaction.class);
        when(factory.open(any(), any())).thenReturn(target);
        SyncProperties properties = new SyncProperties();
        CdcConsumer consumer = consumer(true, properties, factory,
                mock(CdcPositionStore.class));

        consumer.sinkForTest().apply(List.of(partialChange(1L, "p")),
                new CdcPositionMark("mysql-bin.000007", 100L, null));
        verify(target, never()).applyPartialUpdates(any(), any());
        consumer.sinkForTest().apply(List.of(change(2L, "f")),
                new CdcPositionMark("mysql-bin.000007", 200L, null));

        verify(target, times(1)).applyUpserts(any(), any());
        verify(target, times(1)).applyPartialUpdates(any(), any());
        verify(target, times(1)).commit();
    }

    @Test
    void theDefaultStillCommitsEverySourceTransaction() throws Exception {
        CdcTargetTransactionFactory factory = mock(CdcTargetTransactionFactory.class);
        CdcTargetTransaction target = mock(CdcTargetTransaction.class);
        when(factory.open(any(), any())).thenReturn(target);
        CdcPositionStore positions = mock(CdcPositionStore.class);
        CdcConsumer consumer = consumer(false, new SyncProperties(), factory, positions);

        consumer.sinkForTest().apply(List.of(change(1L)),
                new CdcPositionMark("mysql-bin.000007", 100L, null));
        consumer.sinkForTest().apply(List.of(change(2L)),
                new CdcPositionMark("mysql-bin.000007", 200L, null));

        verify(target, times(2)).commit();
    }
}
