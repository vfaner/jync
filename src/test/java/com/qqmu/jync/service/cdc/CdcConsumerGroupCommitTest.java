package com.qqmu.jync.service.cdc;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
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

    @SuppressWarnings("unchecked")
    private static CdcEventStreamHandler.TableChange change(long id) throws Exception {
        CdcEventStreamHandler.TableChange change =
                new CdcEventStreamHandler.TableChange(binding());
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("name", "n" + id);
        Field upserts = CdcEventStreamHandler.TableChange.class.getDeclaredField("upserts");
        upserts.setAccessible(true);
        ((Map<List<Object>, Map<String, Object>>) upserts.get(change)).put(List.of(id), row);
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

        consumer.sinkForTest().apply(List.of(change(2L)),
                new CdcPositionMark("mysql-bin.000007", 200L, null));

        verify(target, times(1)).commit();
        verify(target, times(2)).applyUpserts(any(), any());
        verify(positions, times(1)).advance(anyLong(), anyString(), anyLong(), any(),
                any(), anyBoolean());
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
