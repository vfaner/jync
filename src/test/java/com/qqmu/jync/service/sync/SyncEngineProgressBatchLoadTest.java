package com.qqmu.jync.service.sync;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Types;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.DatabaseMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.monitor.ChangeDetector;
import com.qqmu.jync.service.monitor.CursorStrategy;
import com.qqmu.jync.service.monitor.CursorStrategyResolver;

/**
 * The polling cycle reads every table's cursor row once per cycle; at 100 tables and a 2 s
 * interval that was 50 indexed SELECTs a second against the metadata store. The cycle now
 * batch-loads them in one query and only a first-sight table falls back to the single-row
 * load-or-create.
 */
class SyncEngineProgressBatchLoadTest {

    private static final long PROJECT_ID = 42L;

    private DataSourceManager dataSourceManager;
    private SyncStateWriter stateWriter;
    private DataSyncService dataSync;
    private MetadataReader sourceReader;
    private MetadataReader targetReader;
    private SyncEngine engine;
    private Connection sourceConn;
    private Connection targetConn;
    private final DatabaseConfig sourceCfg = new DatabaseConfig();
    private final DatabaseConfig targetCfg = new DatabaseConfig();
    private Project project;

    @BeforeEach
    void setUp() throws Exception {
        dataSourceManager = mock(DataSourceManager.class);
        stateWriter = mock(SyncStateWriter.class);
        dataSync = mock(DataSyncService.class);
        sourceReader = mock(MetadataReader.class);
        targetReader = mock(MetadataReader.class);
        CursorStrategyResolver cursorResolver = mock(CursorStrategyResolver.class);
        when(cursorResolver.resolve(any(), any()))
                .thenReturn(CursorStrategy.identity("ID", Types.BIGINT, "test"));
        StructureSyncService structureSync = mock(StructureSyncService.class);
        ChangeDetector changeDetector = mock(ChangeDetector.class);
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of());
        engine = new SyncEngine(dataSourceManager, changeDetector, cursorResolver,
                structureSync, dataSync, stateWriter, new SyncProperties());

        sourceConn = DriverManager.getConnection("jdbc:h2:mem:progress_batch_src", "sa", "");
        targetConn = DriverManager.getConnection("jdbc:h2:mem:progress_batch_tgt", "sa", "");
        when(dataSourceManager.getConnectionOrDefer(sourceCfg)).thenReturn(sourceConn);
        when(dataSourceManager.getConnectionOrDefer(targetCfg)).thenReturn(targetConn);

        project = new Project();
        project.setId(PROJECT_ID);
        project.setName("progress-batch");

        TableMeta orders = table("ORDERS");
        TableMeta items = table("ITEMS");
        DatabaseMeta meta = new DatabaseMeta();
        meta.setTables(List.of(orders, items));
        when(sourceReader.readAllForData(any(), any(), any(), any(), any(), eq(false), eq(false)))
                .thenReturn(meta);
        when(sourceReader.readAllForDataWithForeignKeys(any(), any(), any(), any(), any(),
                eq(false), eq(false))).thenReturn(meta);
        when(targetReader.listTableNames(any(), any())).thenReturn(List.of());
        when(structureSync.sortByDependency(any())).thenReturn(List.of(orders, items));
        when(structureSync.hasPendingIndexes(eq(PROJECT_ID), anyString())).thenReturn(false);

        DataSyncService.TableSyncResult result = mock(DataSyncService.TableSyncResult.class);
        when(result.isInitialLoad()).thenReturn(false);
        when(result.isSuccess()).thenReturn(true);
        when(result.isSkipped()).thenReturn(false);
        when(result.getRowsChanged()).thenReturn(0L);
        when(dataSync.syncTable(any(), any(), any(), any(), any(), any())).thenReturn(result);
        when(dataSync.syncDeletions(any(), any(), any(), any())).thenReturn(0);
    }

    @AfterEach
    void tearDown() throws Exception {
        sourceConn.close();
        targetConn.close();
    }

    @Test
    void aCycleReadsEveryCursorRowInOneQuery() throws Exception {
        when(stateWriter.loadProgressByTable(PROJECT_ID))
                .thenReturn(Map.of("ORDERS", progress("ORDERS"), "ITEMS", progress("ITEMS")));

        engine.runCycle(ctx());

        // The whole point: one batched read per cycle, and no per-table fallback for rows
        // the batch already carried. (Whether a table then copies rows depends on the
        // watermark mocks, not on the progress read.)
        verify(stateWriter, times(1)).loadProgressByTable(PROJECT_ID);
        verify(stateWriter, never()).loadOrCreateProgress(any(), anyString());
    }

    @Test
    void aTableFirstSeenMidCycleFallsBackToTheSingleRowLoad() throws Exception {
        when(stateWriter.loadProgressByTable(PROJECT_ID))
                .thenReturn(Map.of("ORDERS", progress("ORDERS")));
        when(stateWriter.loadOrCreateProgress(eq(PROJECT_ID), eq("ITEMS")))
                .thenReturn(progress("ITEMS"));

        engine.runCycle(ctx());

        verify(stateWriter, times(1)).loadOrCreateProgress(PROJECT_ID, "ITEMS");
        verify(stateWriter, never()).loadOrCreateProgress(PROJECT_ID, "ORDERS");
    }

    @Test
    void aCaseMismatchedStoredRowIsReusedInsteadOfDuplicated() throws Exception {
        // The stored rows spell "orders" / "items" while this cycle's source metadata says
        // ORDERS / ITEMS: on a case-sensitive store a second progress row would scramble
        // the cursor, so the unique ignore-case match must reuse the stored row.
        when(stateWriter.loadProgressByTable(PROJECT_ID))
                .thenReturn(Map.of("orders", progress("orders"), "items", progress("items")));

        engine.runCycle(ctx());

        verify(stateWriter, never()).loadOrCreateProgress(any(), anyString());
    }

    private SyncProgress progress(String table) {
        SyncProgress progress = new SyncProgress();
        progress.setProjectId(PROJECT_ID);
        progress.setObjectType(ObjectType.TABLE);
        progress.setObjectName(table);
        progress.setInitialLoadDone(true);
        progress.setLastSyncValue("1");
        return progress;
    }

    private SyncContext ctx() {
        SyncConfig config = new SyncConfig();
        config.setSyncStructure(false);
        config.setSyncData(true);
        config.setSyncDeletes(false);
        config.setCaptureStrategy(CaptureStrategy.POLLING);
        config.setSyncViews(false);
        config.setSyncProcedures(false);
        return SyncContext.builder()
                .project(project)
                .config(config)
                .sourceConfig(sourceCfg)
                .targetConfig(targetCfg)
                .sourceType(DatabaseType.MYSQL)
                .targetType(DatabaseType.MYSQL)
                .sourceSchema("APP")
                .sourceReader(sourceReader)
                .targetReader(targetReader)
                .sourceDialect(new GenericSqlDialect())
                .targetDialect(new GenericSqlDialect())
                .batchSize(50)
                .deferSecondaryIndexes(true)
                .build();
    }

    private static TableMeta table(String name) {
        TableMeta table = new TableMeta();
        table.setName(name);
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.BIGINT);
        id.setPrimaryKey(true);
        table.setColumns(List.of(id));
        table.setPrimaryKeys(List.of("ID"));
        return table;
    }
}
