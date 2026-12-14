package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Types;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.ChangeEvent;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.DatabaseMeta;
import com.qqmu.jync.dto.meta.IndexMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.DatabaseConfig;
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
 * The per-table snapshot is the detector's memory: writing it after a change failed or was
 * skipped tells the detector the change landed, and it is never retried. These tests pin the
 * withholding rules —
 *
 * <ul>
 *   <li>a table-shaped event (TABLE/COLUMN/INDEX) that failed or was skipped blocks the whole
 *       table's snapshot update, no matter what else succeeded for that table;</li>
 *   <li>views and routines keep their immediate per-object snapshotting;</li>
 *   <li>the data phase must not undo the withholding with its own end-of-table refresh, and
 *       must not refresh at all while structure sync is off (that would silently consume
 *       structural diffs the user has not asked to apply);</li>
 *   <li>a lost lock lease aborts the cycle before the next table's writes.</li>
 * </ul>
 */
class SyncEngineSnapshotGuardTest {

    private static final long PROJECT_ID = 7L;

    private DataSourceManager dataSourceManager;
    private ChangeDetector changeDetector;
    private CursorStrategyResolver cursorResolver;
    private StructureSyncService structureSync;
    private DataSyncService dataSync;
    private SyncStateWriter stateWriter;
    private SyncEngine engine;

    private Connection sourceConn;
    private Connection targetConn;
    private TableMeta orders;
    private DatabaseMeta meta;
    private Project project;

    @BeforeEach
    void setUp() throws Exception {
        dataSourceManager = mock(DataSourceManager.class);
        changeDetector = mock(ChangeDetector.class);
        cursorResolver = mock(CursorStrategyResolver.class);
        structureSync = mock(StructureSyncService.class);
        dataSync = mock(DataSyncService.class);
        stateWriter = mock(SyncStateWriter.class);
        engine = new SyncEngine(dataSourceManager, changeDetector, cursorResolver, structureSync,
                dataSync, stateWriter, new SyncProperties());

        sourceConn = DriverManager.getConnection("jdbc:h2:mem:eng_src;DB_CLOSE_DELAY=-1", "sa", "");
        targetConn = DriverManager.getConnection("jdbc:h2:mem:eng_tgt;DB_CLOSE_DELAY=-1", "sa", "");
        DatabaseConfig sourceCfg = new DatabaseConfig();
        DatabaseConfig targetCfg = new DatabaseConfig();
        when(dataSourceManager.getConnectionOrDefer(sourceCfg)).thenReturn(sourceConn);
        when(dataSourceManager.getConnectionOrDefer(targetCfg)).thenReturn(targetConn);

        orders = new TableMeta();
        orders.setName("ORDERS");
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.BIGINT);
        orders.setColumns(List.of(id));

        // Physical target: ensureTargetTableExists now verifies column shapes against the real
        // target, so a mock listing saying "ORDERS exists" needs an actual compatible table.
        try (java.sql.Statement st = targetConn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS ORDERS");
            st.execute("CREATE TABLE ORDERS (ID BIGINT)");
        }
        meta = new DatabaseMeta();
        meta.setTables(List.of(orders));

        MetadataReader reader = mock(MetadataReader.class);
        when(reader.readAll(any(), any(), any(), any(), any(), eq(false), eq(false)))
                .thenReturn(meta);
        // Structure sync is off, but the generic target cannot switch constraints off, so the
        // engine keeps the foreign-key dictionary for the parent-first load order.
        when(reader.readAllForData(any(), any(), any(), any(), any(), eq(false), eq(false)))
                .thenReturn(meta);
        when(reader.readAllForDataWithForeignKeys(any(), any(), any(), any(), any(),
                eq(false), eq(false))).thenReturn(meta);
        when(reader.estimateRowCount(any(), any(), anyString())).thenReturn(0L);

        // 目标端 reader：syncData 现在每周期先 listTableNames 一次，命中的表跳过 CREATE。
        // 默认 mock 返回空清单 = 每张表都走老的 CREATE 路径，测试语义与改造前一致。
        targetReader = mock(MetadataReader.class);

        project = new Project();
        project.setId(PROJECT_ID);
        project.setName("demo");

        when(structureSync.logType(any())).thenAnswer(inv -> inv.getArgument(0));
        when(structureSync.sortByDependency(any())).thenReturn(List.of(orders));

        // Keep these reachable from every test's builder call.
        this.sourceCfg = sourceCfg;
        this.targetCfg = targetCfg;
        this.reader = reader;
    }

    private DatabaseConfig sourceCfg;
    private DatabaseConfig targetCfg;
    private MetadataReader reader;
    private MetadataReader targetReader;

    @AfterEach
    void tearDown() throws Exception {
        sourceConn.close();
        targetConn.close();
    }

    private SyncContext ctx(boolean syncStructure, boolean syncData) {
        SyncConfig config = new SyncConfig();
        config.setSyncStructure(syncStructure);
        config.setSyncData(syncData);
        config.setSyncViews(false);
        config.setSyncProcedures(false);
        return SyncContext.builder()
                .project(project)
                .config(config)
                .sourceConfig(sourceCfg)
                .targetConfig(targetCfg)
                .sourceReader(reader)
                .targetReader(targetReader)
                .sourceDialect(new GenericSqlDialect())
                .targetDialect(new GenericSqlDialect())
                .batchSize(50)
                .build();
    }

    private ChangeEvent columnAlter() {
        ColumnMeta col = new ColumnMeta();
        col.setName("AMOUNT");
        ChangeEvent event = ChangeEvent.of(ObjectType.COLUMN, ChangeType.ALTER, "ORDERS",
                "Column AMOUNT changed", col);
        event.setDetailName("AMOUNT");
        return event;
    }

    // --- structure phase ---------------------------------------------------------------

    @Test
    void aFailedColumnChangeWithholdsTheTableSnapshot() throws Exception {
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of(columnAlter()));
        when(structureSync.apply(any(), any(), any()))
                .thenReturn(StructureSyncService.ApplyOutcome.failed("ORA-01442 boom"));

        SyncResult result = engine.runCycle(ctx(true, false));

        assertThat(result.isSuccess()).isFalse();
        // The snapshot is the retry record: saving the new shape here would lose the change.
        verify(stateWriter, never()).saveSnapshot(anyLong(), any(), anyString(), any());
        verify(stateWriter).recordLog(eq(PROJECT_ID), eq(ObjectType.COLUMN), eq("ORDERS"),
                eq(ChangeType.ALTER), eq("ORA-01442 boom"), eq(false), anyLong());
    }

    @Test
    void aSkippedColumnChangeWithholdsTheTableSnapshotToo() throws Exception {
        // A skip means the target still holds the old shape — the same lie would be told.
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of(columnAlter()));
        when(structureSync.apply(any(), any(), any()))
                .thenReturn(StructureSyncService.ApplyOutcome
                        .skipped("Target dialect cannot alter column types in place"));

        engine.runCycle(ctx(true, false));

        verify(stateWriter, never()).saveSnapshot(anyLong(), any(), anyString(), any());
    }

    @Test
    void anAppliedColumnChangeRefreshesTheTableSnapshot() throws Exception {
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of(columnAlter()));
        when(structureSync.apply(any(), any(), any()))
                .thenReturn(StructureSyncService.ApplyOutcome.ok("Modified column AMOUNT"));

        engine.runCycle(ctx(true, false));

        // A column event refreshes the whole table snapshot, keyed by the table name.
        verify(stateWriter).saveSnapshot(PROJECT_ID, ObjectType.TABLE, "ORDERS", orders);
    }

    @Test
    void anIdempotentCreateThatFoundTheTableAlreadyThereWritesNoCreateRow() throws Exception {
        ChangeEvent create = ChangeEvent.of(ObjectType.TABLE, ChangeType.CREATE, "ORDERS",
                "New table", orders);
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any()))
                .thenReturn(List.of(create));
        when(structureSync.apply(any(), any(), any()))
                .thenReturn(StructureSyncService.ApplyOutcome.ok("Table already present: ORDERS"));

        SyncResult result = engine.runCycle(ctx(true, false));

        // 表本来就在、也没有补列补索引：不写“新建”行，也不计入结构变更。
        verify(stateWriter, never()).recordLog(eq(PROJECT_ID), eq(ObjectType.TABLE),
                eq("ORDERS"), eq(ChangeType.CREATE), anyString(), anyBoolean(), anyLong());
        assertThat(result.getStructureChanges()).isZero();
        // 快照仍要保存，否则下一轮还会把它当成新表再试一次。
        verify(stateWriter).saveSnapshot(eq(PROJECT_ID), eq(ObjectType.TABLE), eq("ORDERS"),
                any());
    }

    /**
     * The only path that re-detects an existing table every cycle: an index creation failed
     * and its retry queue keeps the snapshot withheld. The no-op CREATE row is suppressed,
     * but the snapshot must still be withheld so the missing index stays retryable.
     */
    @Test
    void aPendingIndexRetryKeepsTheExistingTableSnapshotWithheld() throws Exception {
        ChangeEvent create = ChangeEvent.of(ObjectType.TABLE, ChangeType.CREATE, "ORDERS",
                "New table", orders);
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any()))
                .thenReturn(List.of(create));
        when(structureSync.apply(any(), any(), any()))
                .thenReturn(StructureSyncService.ApplyOutcome.ok("Table already present: ORDERS"));
        when(structureSync.hasPendingIndexes(PROJECT_ID, "ORDERS")).thenReturn(true);

        SyncResult result = engine.runCycle(ctx(true, false));

        verify(stateWriter, never()).recordLog(eq(PROJECT_ID), eq(ObjectType.TABLE),
                eq("ORDERS"), eq(ChangeType.CREATE), anyString(), anyBoolean(), anyLong());
        verify(stateWriter, never()).saveSnapshot(eq(PROJECT_ID), eq(ObjectType.TABLE),
                eq("ORDERS"), any());
        assertThat(result.getStructureChanges()).isZero();
    }

    @Test
    void anExistingTableThatGainedColumnsOrIndexesIsLoggedAsAnAlter() throws Exception {
        ChangeEvent create = ChangeEvent.of(ObjectType.TABLE, ChangeType.CREATE, "ORDERS",
                "New table", orders);
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any()))
                .thenReturn(List.of(create));
        when(structureSync.apply(any(), any(), any())).thenReturn(
                StructureSyncService.ApplyOutcome.ok(
                        "Table already present: ORDERS, added column(s) NAME with 1 index(es)"));

        SyncResult result = engine.runCycle(ctx(true, false));

        verify(stateWriter).recordLog(eq(PROJECT_ID), eq(ObjectType.TABLE), eq("ORDERS"),
                eq(ChangeType.ALTER), anyString(), eq(true), anyLong());
        assertThat(result.getStructureChanges()).isEqualTo(1);
    }

    @Test
    void oneFailedEventBlocksTheWholeTableEvenIfAnotherSucceeded() throws Exception {
        ChangeEvent indexEvent = ChangeEvent.of(ObjectType.INDEX, ChangeType.CREATE, "ORDERS",
                "New index", new IndexMeta());
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any()))
                .thenReturn(List.of(columnAlter(), indexEvent));
        when(structureSync.apply(any(), any(), any()))
                .thenReturn(StructureSyncService.ApplyOutcome.ok("Modified column AMOUNT"))
                .thenReturn(StructureSyncService.ApplyOutcome.failed("index rejected"));

        engine.runCycle(ctx(true, false));

        // The table is half-converged; its snapshot must keep the remainder detectable.
        verify(stateWriter, never()).saveSnapshot(anyLong(), any(), anyString(), any());
    }

    /**
     * The pending-index queue is in memory, so the snapshot must stay unconverged for as long
     * as an index is queued: after a restart the queue is gone, and a saved snapshot would tell
     * the detector the index landed — the target would keep running without it forever.
     */
    @Test
    void anOutstandingIndexRetryWithholdsTheTableSnapshot() throws Exception {
        ChangeEvent indexEvent = ChangeEvent.of(ObjectType.INDEX, ChangeType.CREATE, "ORDERS",
                "New index", new IndexMeta());
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of(indexEvent));
        when(structureSync.apply(any(), any(), any()))
                .thenReturn(StructureSyncService.ApplyOutcome.ok("Created index IX_ORDERS"));
        when(structureSync.hasPendingIndexes(PROJECT_ID, "ORDERS")).thenReturn(true);

        engine.runCycle(ctx(true, false));

        verify(stateWriter, never()).saveSnapshot(anyLong(), any(), anyString(), any());
    }

    @Test
    void anOutstandingIndexRetryAlsoBlocksTheDataPhaseSnapshot() throws Exception {
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of());
        stubSuccessfulDataPhase();
        when(targetReader.listTableNames(any(), any())).thenReturn(List.of("ORDERS"));
        when(structureSync.hasPendingIndexes(PROJECT_ID, "ORDERS")).thenReturn(true);

        engine.runCycle(ctx(true, true), () -> true);

        verify(stateWriter, never()).saveSnapshot(anyLong(), any(), anyString(), any());
        // A snapshot saved earlier in the cycle (the table was just auto-created) would hide
        // the missing index from the next cycle's detector; it has to go.
        verify(stateWriter).deleteSnapshot(PROJECT_ID, ObjectType.TABLE, "ORDERS");
    }

    @Test
    void anAutoCreatedTableWithAnOutstandingIndexRetryDoesNotSaveItsSnapshot() throws Exception {
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of());
        stubSuccessfulDataPhase();
        when(targetReader.listTableNames(any(), any())).thenReturn(List.of());
        when(structureSync.apply(any(),
                argThat(e -> e != null && e.getObjectType() == ObjectType.TABLE), any()))
                .thenReturn(StructureSyncService.ApplyOutcome.ok("Created table ORDERS"));
        when(structureSync.hasPendingIndexes(PROJECT_ID, "ORDERS")).thenReturn(true);

        engine.runCycle(ctx(true, true), () -> true);

        verify(stateWriter, never()).saveSnapshot(anyLong(), any(), anyString(), any());
    }

    @Test
    void aSkippedIndexAttachedToATableBecomesAnInfoRow() throws Exception {
        ChangeEvent create = ChangeEvent.of(ObjectType.TABLE, ChangeType.CREATE, "ORDERS",
                "New table", orders);
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any()))
                .thenReturn(List.of(create));
        when(structureSync.apply(any(), any(), any())).thenReturn(
                StructureSyncService.ApplyOutcome.ok("Created table ORDERS",
                        List.of("Index IDX_PARTIAL skipped: partial index")));

        engine.runCycle(ctx(true, false));

        verify(stateWriter).recordLog(eq(PROJECT_ID), eq(ObjectType.INDEX), eq("ORDERS"),
                eq(ChangeType.INFO), contains("IDX_PARTIAL skipped"), eq(true), eq(0L));
    }

    @Test
    void aPermanentlyUnsupportedIndexStillLetsTheTableSnapshotAdvance() throws Exception {
        ChangeEvent indexEvent = ChangeEvent.of(ObjectType.INDEX, ChangeType.CREATE, "ORDERS",
                "partial index", orders.secondaryIndexes().isEmpty()
                        ? new IndexMeta() : orders.secondaryIndexes().get(0));
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any()))
                .thenReturn(List.of(indexEvent));
        when(structureSync.apply(any(), any(), any())).thenReturn(
                StructureSyncService.ApplyOutcome.skippedPermanently("cannot express WHERE"));

        engine.runCycle(ctx(true, false));

        // 永久性跳过（目标方言表达不了部分索引）不能每轮重试：快照必须前进，
        // 同时留下一条 INFO 行说明目标为什么没有这个索引。
        verify(stateWriter).saveSnapshot(eq(PROJECT_ID), eq(ObjectType.TABLE), eq("ORDERS"),
                any());
        verify(stateWriter).recordLog(eq(PROJECT_ID), eq(ObjectType.INDEX), eq("ORDERS"),
                eq(ChangeType.INFO), contains("cannot express WHERE"), eq(true), anyLong());
    }

    /**
     * A settled skip (a partial/expression index the target can never recreate) used to save
     * the owning table's snapshot immediately. That snapshot also declares every OTHER change
     * of the table done, so a retryable index/column failure in the same cycle became
     * undetectable. The settled index must share the deferred/withheld path.
     */
    @Test
    void aSettledIndexDoesNotAdvanceASnapshotBlockedByAnotherChange() throws Exception {
        ChangeEvent settled = ChangeEvent.of(ObjectType.INDEX, ChangeType.CREATE, "ORDERS",
                "partial index", new IndexMeta());
        ChangeEvent failed = ChangeEvent.of(ObjectType.INDEX, ChangeType.CREATE, "ORDERS",
                "normal index", new IndexMeta());
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any()))
                .thenReturn(List.of(settled, failed));
        when(structureSync.apply(any(), any(), any()))
                .thenReturn(StructureSyncService.ApplyOutcome
                        .skippedPermanently("cannot express WHERE"))
                .thenReturn(StructureSyncService.ApplyOutcome.failed("lock timeout"));

        engine.runCycle(ctx(true, false));

        verify(stateWriter, never()).saveSnapshot(anyLong(), any(), anyString(), any());
        // The settled notice is withheld with the snapshot; otherwise every retry cycle
        // would append the same INFO row.
        verify(stateWriter, never()).recordLog(eq(PROJECT_ID), eq(ObjectType.INDEX),
                eq("ORDERS"), eq(ChangeType.INFO), anyString(), anyBoolean(), anyLong());
    }

    @Test
    void viewsSnapshotImmediatelyEvenWhileATableIsBlocked() throws Exception {
        ViewMeta view = new ViewMeta();
        view.setName("V_ORDERS");
        view.setDefinition("SELECT 1");
        ChangeEvent viewEvent = ChangeEvent.of(ObjectType.VIEW, ChangeType.CREATE, "V_ORDERS",
                "New view", view);

        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any()))
                .thenReturn(List.of(columnAlter(), viewEvent));
        when(structureSync.apply(any(), any(), any()))
                .thenReturn(StructureSyncService.ApplyOutcome.failed("boom"))
                .thenReturn(StructureSyncService.ApplyOutcome.ok("Created view V_ORDERS"));

        engine.runCycle(ctx(true, false));

        // Views are per-object snapshots: one blocked table must not hold them hostage.
        verify(stateWriter).saveSnapshot(PROJECT_ID, ObjectType.VIEW, "V_ORDERS", view);
        verify(stateWriter, never())
                .saveSnapshot(eq(PROJECT_ID), eq(ObjectType.TABLE), anyString(), any());
    }

    // --- data phase ---------------------------------------------------------------------

    private void stubSuccessfulDataPhase() throws Exception {
        SyncProgress progress = new SyncProgress();
        progress.setInitialLoadDone(true);
        when(stateWriter.loadOrCreateProgress(PROJECT_ID, "ORDERS")).thenReturn(progress);
        // The auto-CREATE path resets the table's cursor; hand the same instance back as the
        // real writer does so the cycle continues with it.
        when(stateWriter.forceReload(any())).thenAnswer(inv -> inv.getArgument(0));
        when(cursorResolver.resolve(any(), any()))
                .thenReturn(CursorStrategy.identity("ID", Types.BIGINT, "test"));
        when(structureSync.apply(any(),
                argThat(e -> e != null && e.getObjectType() == ObjectType.TABLE), any()))
                .thenReturn(StructureSyncService.ApplyOutcome.ok("Table already present: ORDERS"));
        when(dataSync.syncTable(any(), any(), any(), any(), any(), any()))
                .thenReturn(new DataSyncService.TableSyncResult());
    }

    @Test
    void theDataPhaseDoesNotRefreshABlockedTablesSnapshot() throws Exception {
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of(columnAlter()));
        when(structureSync.apply(any(),
                argThat(e -> e != null && e.getObjectType() == ObjectType.COLUMN), any()))
                .thenReturn(StructureSyncService.ApplyOutcome.failed("boom"));
        stubSuccessfulDataPhase();

        engine.runCycle(ctx(true, true));

        // Data moved fine, but the failed structural change must stay detectable: the
        // end-of-table refresh may not launder the withheld snapshot back in.
        verify(stateWriter, never()).saveSnapshot(anyLong(), any(), anyString(), any());
    }

    @Test
    void theDataPhaseDoesNotRefreshSnapshotsWhileStructureSyncIsOff() throws Exception {
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of());
        stubSuccessfulDataPhase();

        engine.runCycle(ctx(false, true));

        // Refreshing while structure sync is off would mark every pending source-side
        // structural change as seen, so turning structure sync on later would apply none
        // of them.
        verify(stateWriter, never()).saveSnapshot(anyLong(), any(), anyString(), any());
    }

    @Test
    void aListedTargetTableSkipsThePerCycleCreate() throws Exception {
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of());
        stubSuccessfulDataPhase();
        // 目标端清单里有这张表：不该再发那个注定被「已存在」拒绝的 CREATE
        when(targetReader.listTableNames(any(), any())).thenReturn(List.of("ORDERS"));

        SyncResult result = engine.runCycle(ctx(false, true), () -> true);

        assertThat(result.isSuccess()).isTrue();
        verify(structureSync, never()).apply(any(),
                argThat(e -> e != null && e.getObjectType() == ObjectType.TABLE), any());
        verify(dataSync).syncTable(any(), any(), any(), any(), any(), any());
    }

    @Test
    void anUnlistedTargetTableStillTakesTheCreatePath() throws Exception {
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of());
        stubSuccessfulDataPhase();
        // 清单为空 = 目标端确实没有这张表（比如被手动删了）：必须走 CREATE 补建
        when(targetReader.listTableNames(any(), any())).thenReturn(List.of());

        engine.runCycle(ctx(false, true), () -> true);

        verify(structureSync).apply(any(),
                argThat(e -> e != null && e.getObjectType() == ObjectType.TABLE), any());
        verify(dataSync).syncTable(any(), any(), any(), any(), any(), any());
    }

    @Test
    void aListedTableMissingASourceColumnIsBlockedBeforeDataMoves() throws Exception {
        // A pre-existing table of the right name but wrong shape: source gained NAME,
        // the manually-created target never had it.
        ColumnMeta name = new ColumnMeta();
        name.setName("NAME");
        name.setJdbcType(Types.VARCHAR);
        orders.setColumns(List.of(orders.getColumns().get(0), name));

        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of());
        stubSuccessfulDataPhase();
        when(targetReader.listTableNames(any(), any())).thenReturn(List.of("ORDERS"));

        SyncResult result = engine.runCycle(ctx(false, true), () -> true);

        assertThat(result.isSuccess()).isFalse();
        verify(dataSync, never()).syncTable(any(), any(), any(), any(), any(), any());
        verify(stateWriter).recordLog(eq(PROJECT_ID), eq(ObjectType.TABLE), eq("ORDERS"),
                eq(ChangeType.ERROR), contains("missing column NAME"), eq(false), eq(0L));
        // 结构同步关着 = 不许改人家的目标库结构，这种情况只能报告，不能补列。
        verify(structureSync, never()).addMissingColumns(any(), any(), any(), any(), anyBoolean());
    }

    @Test
    void aListedTableMissingASourceColumnIsRepairedWhenStructureSyncIsOn() throws Exception {
        // 同一张缺列的表，结构同步打开时不该再卡住：缺列是纯增量差异，补上就能继续。
        ColumnMeta name = new ColumnMeta();
        name.setName("NAME");
        name.setJdbcType(Types.VARCHAR);
        orders.setColumns(List.of(orders.getColumns().get(0), name));

        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of());
        stubSuccessfulDataPhase();
        when(targetReader.listTableNames(any(), any())).thenReturn(List.of("ORDERS"));
        // 让 mock 真的在目标库上补列：校验是拿真实元数据复核的，只返回个名字不够。
        when(structureSync.addMissingColumns(any(), any(), any(), any(), anyBoolean())).thenAnswer(inv -> {
            try (java.sql.Statement st = targetConn.createStatement()) {
                st.execute("ALTER TABLE ORDERS ADD COLUMN NAME VARCHAR(50)");
            }
            return List.of("NAME");
        });

        SyncResult result = engine.runCycle(ctx(true, true), () -> true);

        assertThat(result.isSuccess()).isTrue();
        verify(dataSync).syncTable(any(), any(), any(), any(), any(), any());
        verify(stateWriter, never()).recordLog(eq(PROJECT_ID), eq(ObjectType.TABLE), eq("ORDERS"),
                eq(ChangeType.ERROR), anyString(), eq(false), anyLong());
    }

    @Test
    void aListedTableWithAnIncompatibleColumnTypeIsNotRepaired() throws Exception {
        // 类型不符补列解决不了：不许因为「能补列」就去改列类型。
        ColumnMeta amount = new ColumnMeta();
        amount.setName("AMOUNT");
        amount.setJdbcType(Types.VARCHAR);
        orders.setColumns(List.of(orders.getColumns().get(0), amount));
        try (java.sql.Statement st = targetConn.createStatement()) {
            st.execute("ALTER TABLE ORDERS ADD COLUMN AMOUNT INT");
        }
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of());
        stubSuccessfulDataPhase();
        when(targetReader.listTableNames(any(), any())).thenReturn(List.of("ORDERS"));
        when(structureSync.addMissingColumns(any(), any(), any(), any(), anyBoolean())).thenReturn(List.of());

        SyncResult result = engine.runCycle(ctx(true, true), () -> true);

        assertThat(result.isSuccess()).isFalse();
        verify(dataSync, never()).syncTable(any(), any(), any(), any(), any(), any());
        verify(stateWriter).recordLog(eq(PROJECT_ID), eq(ObjectType.TABLE), eq("ORDERS"),
                eq(ChangeType.ERROR), contains("incompatible type"), eq(false), eq(0L));
    }

    @Test
    void aListedTableWithAnIncompatibleColumnTypeIsBlockedBeforeDataMoves() throws Exception {
        ColumnMeta amount = new ColumnMeta();
        amount.setName("AMOUNT");
        amount.setJdbcType(Types.VARCHAR);
        orders.setColumns(List.of(orders.getColumns().get(0), amount));
        try (java.sql.Statement st = targetConn.createStatement()) {
            st.execute("ALTER TABLE ORDERS ADD COLUMN AMOUNT INT");
        }

        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of());
        stubSuccessfulDataPhase();
        when(targetReader.listTableNames(any(), any())).thenReturn(List.of("ORDERS"));

        SyncResult result = engine.runCycle(ctx(false, true), () -> true);

        assertThat(result.isSuccess()).isFalse();
        verify(dataSync, never()).syncTable(any(), any(), any(), any(), any(), any());
        verify(stateWriter).recordLog(eq(PROJECT_ID), eq(ObjectType.TABLE), eq("ORDERS"),
                eq(ChangeType.ERROR), contains("incompatible type"), eq(false), eq(0L));
    }

    @Test
    void aTableSkippedByDataSyncIsNamedInTheResultWithoutFailingIt() throws Exception {
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of());
        stubSuccessfulDataPhase();
        com.qqmu.jync.service.sync.DataSyncService.TableSyncResult skipped =
                mock(com.qqmu.jync.service.sync.DataSyncService.TableSyncResult.class);
        when(skipped.isSkipped()).thenReturn(true);
        when(skipped.getSkipReason()).thenReturn("No incremental cursor column available");
        when(dataSync.syncTable(any(), any(), any(), any(), any(), any())).thenReturn(skipped);

        SyncResult result = engine.runCycle(ctx(false, true), () -> true);

        assertThat(result.isSuccess()).isTrue();
        assertThat(result.getSkippedTables())
                .extracting(SyncResult.SkippedTable::table, SyncResult.SkippedTable::reason)
                .containsExactly(org.assertj.core.groups.Tuple.tuple(
                        "ORDERS", "No incremental cursor column available"));
        // A skipped table is not processed, and the cursor must not be advanced.
        verify(stateWriter, never()).queueAdvance(any(), any(), any());
    }

    // --- name-mapping collision guard ----------------------------------------------------

    @Test
    void aMappingCollisionAgainstRealSourceTablesAbortsBeforeAnyWrite() throws Exception {
        // Source also holds ARCHIVE_ORDERS, mapped onto ORDERS: both tables would write the
        // same target. The save-time check cannot see this (the unmapped source exists only
        // in the live database), so the cycle must catch it after metadata is read.
        TableMeta archive = new TableMeta();
        archive.setName("ARCHIVE_ORDERS");
        archive.setColumns(orders.getColumns());
        meta.setTables(List.of(orders, archive));

        SyncContext ctx = ctx(false, true);
        ctx.getConfig().getTableNameMapping().put("ARCHIVE_ORDERS", "ORDERS");

        SyncResult result = engine.runCycle(ctx, () -> true);

        assertThat(result.isSuccess()).isFalse();
        // Nothing may run: no structural events, no data movement.
        verify(changeDetector, never()).detect(anyLong(), any(), any(), any());
        verify(dataSync, never()).syncTable(any(), any(), any(), any(), any(), any());
        verify(stateWriter).recordLog(eq(PROJECT_ID), eq(ObjectType.TABLE), eq("demo"),
                eq(ChangeType.ERROR), contains("same target table"), eq(false), eq(0L));
    }

    // --- lock lease ----------------------------------------------------------------------

    @Test
    void aLostLockAbortsTheCycleBeforeTheNextTable() throws Exception {
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of());
        stubSuccessfulDataPhase();

        SyncResult result = engine.runCycle(ctx(false, true), () -> false);

        assertThat(result.isSuccess()).isFalse();
        verify(dataSync, never()).syncTable(any(), any(), any(), any(), any(), any());
        verify(stateWriter).recordLog(eq(PROJECT_ID), eq(ObjectType.PROJECT), eq("demo"),
                eq(ChangeType.ERROR), contains("Sync lock lost"), eq(false), eq(0L));
    }

    @Test
    void aHealthyLockRenewalLetsTheCycleFinish() throws Exception {
        when(changeDetector.detect(eq(PROJECT_ID), any(), any(), any())).thenReturn(List.of());
        stubSuccessfulDataPhase();

        SyncResult result = engine.runCycle(ctx(false, true), () -> true);

        assertThat(result.isSuccess()).isTrue();
        verify(dataSync).syncTable(any(), any(), any(), any(), any(), any());
    }
}
