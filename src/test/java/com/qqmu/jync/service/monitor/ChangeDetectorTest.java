package com.qqmu.jync.service.monitor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Types;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.ChangeEvent;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.DatabaseMeta;
import com.qqmu.jync.dto.meta.IndexMeta;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.service.metadata.MetadataSnapshotService;

/**
 * An object whose body could not be read from the source still EXISTS at the source. Treating
 * it as unseen used to let the drop detection conclude it vanished, and with allowDrop on the
 * target's copy was destroyed — a permissions hiccup at the source deleting real objects at
 * the target.
 */
class ChangeDetectorTest {

    private MetadataSnapshotService snapshotService;
    private ChangeDetector detector;

    @BeforeEach
    void setUp() {
        snapshotService = mock(MetadataSnapshotService.class);
        detector = new ChangeDetector(snapshotService);
    }

    private static ColumnMeta column(String name, String remarks) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        column.setTypeName("VARCHAR");
        column.setJdbcType(Types.VARCHAR);
        column.setSize(50);
        column.setRemarks(remarks);
        return column;
    }

    private SyncConfig config() {
        SyncConfig config = new SyncConfig();
        config.setSyncStructure(false);
        config.setSyncViews(false);
        config.setSyncProcedures(false);
        config.setAllowDrop(true);
        return config;
    }

    @Test
    void aViewWithAnUnreadableBodyIsNotReportedAsDropped() {
        ViewMeta stored = new ViewMeta();
        stored.setName("V_ORDERS");
        stored.setDefinition("SELECT 1");
        when(snapshotService.loadAll(1L, ObjectType.VIEW, ViewMeta.class))
                .thenReturn(Map.of("V_ORDERS", stored));

        ViewMeta live = new ViewMeta();
        live.setName("V_ORDERS");
        live.setDefinition(null); // a transient failure to read the body
        DatabaseMeta current = new DatabaseMeta();
        current.setViews(List.of(live));

        SyncConfig config = config();
        config.setSyncViews(true);
        List<ChangeEvent> events = detector.detect(1L, current, config);

        assertThat(events).isEmpty();
    }

    @Test
    void aRoutineWithAnUnreadableBodyIsNotReportedAsDropped() {
        ProcedureMeta stored = new ProcedureMeta();
        stored.setName("P_CALC");
        stored.setDefinition("BEGIN END");
        when(snapshotService.loadAll(1L, ObjectType.PROCEDURE, ProcedureMeta.class))
                .thenReturn(Map.of("P_CALC", stored));

        ProcedureMeta live = new ProcedureMeta();
        live.setName("P_CALC");
        live.setDefinition(""); // e.g. the account lacks rights to read routine source
        DatabaseMeta current = new DatabaseMeta();
        current.setProcedures(List.of(live));

        SyncConfig config = config();
        config.setSyncProcedures(true);
        List<ChangeEvent> events = detector.detect(1L, current, config);

        assertThat(events).isEmpty();
    }

    @Test
    void anUpgradedSnapshotFlagsOnlyColumnsOverridingTheirTableCollation() {
        TableMeta stored = new TableMeta();
        stored.setName("ORDERS");
        stored.setCollation("utf8mb4_general_ci");
        stored.getColumns().add(column("ID", null));
        ColumnMeta storedCode = column("CODE", null);
        stored.getColumns().add(storedCode);

        TableMeta live = new TableMeta();
        live.setName("ORDERS");
        live.setCollation("utf8mb4_general_ci");
        live.getColumns().add(column("ID", null));
        ColumnMeta liveId = live.getColumns().get(0);
        liveId.setCollation("utf8mb4_general_ci");
        ColumnMeta liveCode = column("CODE", null);
        liveCode.setCollation("utf8mb4_bin");
        live.getColumns().add(liveCode);

        when(snapshotService.loadAll(1L, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of("ORDERS", stored));
        DatabaseMeta current = new DatabaseMeta();
        current.setTables(List.of(live));
        SyncConfig config = config();
        config.setSyncStructure(true);

        List<ChangeEvent> events = detector.detect(1L, current, config);

        assertThat(events).hasSize(1);
        assertThat(events.get(0).getChangeType()).isEqualTo(ChangeType.ALTER);
        assertThat(events.get(0).getDetailName()).isEqualTo("CODE");
    }

    @Test
    void aColumnCollationChangeAfterTheSnapshotIsStillDetected() {
        TableMeta stored = new TableMeta();
        stored.setName("ORDERS");
        stored.setCollation("utf8mb4_general_ci");
        ColumnMeta oldCode = column("CODE", null);
        oldCode.setCollation("utf8mb4_general_ci");
        stored.getColumns().add(oldCode);

        TableMeta live = new TableMeta();
        live.setName("ORDERS");
        live.setCollation("utf8mb4_general_ci");
        ColumnMeta newCode = column("CODE", null);
        newCode.setCollation("utf8mb4_bin");
        live.getColumns().add(newCode);

        when(snapshotService.loadAll(1L, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of("ORDERS", stored));
        DatabaseMeta current = new DatabaseMeta();
        current.setTables(List.of(live));
        SyncConfig config = config();
        config.setSyncStructure(true);

        List<ChangeEvent> events = detector.detect(1L, current, config);

        assertThat(events).hasSize(1);
        assertThat(events.get(0).getDetailName()).isEqualTo("CODE");
    }

    @Test
    void aTableThatFailedToLoadIsNotReportedAsDropped() {
        // readTable() threw for a table the listing proved exists (revoked grant, lock timeout):
        // readAll records it as unreadable. allowDrop must not destroy the target table.
        TableMeta stored = new TableMeta();
        stored.setName("ORDERS");
        when(snapshotService.loadAll(1L, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of("ORDERS", stored));

        DatabaseMeta current = new DatabaseMeta();
        current.addUnreadableTable("ORDERS");

        SyncConfig config = config();
        config.setSyncStructure(true);
        List<ChangeEvent> events = detector.detect(1L, current, config);

        assertThat(events).isEmpty();
    }

    @Test
    void aTableThatReallyDisappearedIsStillDropped() {
        // The guard must not disable legitimate drop detection: one table vanishing while
        // the enumeration still returns others is unambiguous, so the DROP goes through.
        TableMeta stored = new TableMeta();
        stored.setName("ORDERS");
        when(snapshotService.loadAll(1L, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of("ORDERS", stored));

        // A surviving table proves the enumeration itself worked. It is excluded from the
        // project's selection so it produces no CREATE event.
        TableMeta survivor = new TableMeta();
        survivor.setName("OTHER");
        DatabaseMeta current = new DatabaseMeta();
        current.setTables(List.of(survivor));

        SyncConfig config = config();
        config.setSyncStructure(true);
        config.setTables(new java.util.LinkedHashSet<>(List.of("ORDERS")));
        List<ChangeEvent> events = detector.detect(1L, current, config);

        assertThat(events).hasSize(1);
        assertThat(events.get(0).getChangeType()).isEqualTo(ChangeType.DROP);
        assertThat(events.get(0).getObjectName()).isEqualTo("ORDERS");
    }

    @Test
    void anEmptyTableEnumerationSuppressesEveryDrop() {
        // P0-5: 改名后的 schema / 被收回的权限让枚举返回空集 —— 旧逻辑把"读不到"当成
        // "全部已删除"，allowDrop 下目标端所有表被 DROP。
        TableMeta a = new TableMeta();
        a.setName("T1");
        TableMeta b = new TableMeta();
        b.setName("T2");
        when(snapshotService.loadAll(1L, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of("T1", a, "T2", b));

        DatabaseMeta current = new DatabaseMeta(); // enumeration empty, no unreadable rows

        SyncConfig config = config();
        config.setSyncStructure(true);
        List<ChangeEvent> events = detector.detect(1L, current, config);

        assertThat(events).isEmpty();
    }

    @Test
    void aViewWhoseWholeReadFailedIsNotReportedAsDropped() {
        // Distinct from an unreadable body: readView() itself threw, so readAll recorded it as
        // unreadable rather than adding it to the views list.
        ViewMeta stored = new ViewMeta();
        stored.setName("V_ORDERS");
        stored.setDefinition("SELECT 1");
        when(snapshotService.loadAll(1L, ObjectType.VIEW, ViewMeta.class))
                .thenReturn(Map.of("V_ORDERS", stored));

        DatabaseMeta current = new DatabaseMeta();
        current.addUnreadableView("V_ORDERS");

        SyncConfig config = config();
        config.setSyncViews(true);
        List<ChangeEvent> events = detector.detect(1L, current, config);

        assertThat(events).isEmpty();
    }

    @Test
    void aViewThatReallyDisappearedIsStillDropped() {
        // As with tables: the enumeration still returns a surviving view, so dropping the
        // one that vanished is unambiguous.
        ViewMeta stored = new ViewMeta();
        stored.setName("V_GONE");
        stored.setDefinition("SELECT 1");
        when(snapshotService.loadAll(1L, ObjectType.VIEW, ViewMeta.class))
                .thenReturn(Map.of("V_GONE", stored));

        ViewMeta survivor = new ViewMeta();
        survivor.setName("V_OTHER");
        survivor.setDefinition("SELECT 2");
        DatabaseMeta current = new DatabaseMeta();
        current.setViews(List.of(survivor));

        SyncConfig config = config();
        config.setSyncViews(true);
        config.setViews(new java.util.LinkedHashSet<>(List.of("V_GONE")));
        List<ChangeEvent> events = detector.detect(1L, current, config);

        assertThat(events).hasSize(1);
        assertThat(events.get(0).getChangeType()).isEqualTo(ChangeType.DROP);
        assertThat(events.get(0).getObjectName()).isEqualTo("V_GONE");
    }

    @Test
    void anEmptyViewEnumerationSuppressesEveryDrop() {
        ViewMeta stored = new ViewMeta();
        stored.setName("V_ORDERS");
        stored.setDefinition("SELECT 1");
        when(snapshotService.loadAll(1L, ObjectType.VIEW, ViewMeta.class))
                .thenReturn(Map.of("V_ORDERS", stored));

        DatabaseMeta current = new DatabaseMeta(); // zero views listed

        SyncConfig config = config();
        config.setSyncViews(true);
        assertThat(detector.detect(1L, current, config)).isEmpty();
    }

    @Test
    void anEmptyRoutineEnumerationSuppressesEveryDrop() {
        ProcedureMeta stored = new ProcedureMeta();
        stored.setName("P_CALC");
        stored.setDefinition("BEGIN END");
        when(snapshotService.loadAll(1L, ObjectType.PROCEDURE, ProcedureMeta.class))
                .thenReturn(Map.of("P_CALC", stored));

        DatabaseMeta current = new DatabaseMeta(); // zero routines listed

        SyncConfig config = config();
        config.setSyncProcedures(true);
        assertThat(detector.detect(1L, current, config)).isEmpty();
    }

    @Test
    void anIndexEventCarriesItsTableSoTheTargetCanAdaptTheIndex() {
        ColumnMeta column = new ColumnMeta();
        column.setName("C1");
        column.setTypeName("VARCHAR");
        column.setJdbcType(Types.VARCHAR);
        column.setSize(4000);

        TableMeta stored = new TableMeta();
        stored.setName("WIDE");
        stored.getColumns().add(column);
        when(snapshotService.loadAll(1L, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of("WIDE", stored));

        IndexMeta index = new IndexMeta();
        index.setName("IDX_C1");
        index.setColumns(List.of("C1"));
        TableMeta live = new TableMeta();
        live.setName("WIDE");
        live.getColumns().add(column);
        live.setIndexes(List.of(index));
        DatabaseMeta current = new DatabaseMeta();
        current.getTables().add(live);

        SyncConfig config = config();
        config.setSyncStructure(true);
        config.setSyncIndexes(true);
        List<ChangeEvent> events = detector.detect(1L, current, config);

        // MySQL builds the index from the table: a column this table had narrowed to
        // LONGTEXT needs a key length, and only the table tells the dialect that.
        assertThat(events)
                .filteredOn(e -> e.getObjectType() == ObjectType.INDEX)
                .singleElement()
                .satisfies(e -> assertThat(e.getSourceTable()).isSameAs(live));
    }

    @Test
    void anEnumLabelChangeIsDetectedWhenTheJdbcSignatureIsUnchanged() {
        ColumnMeta storedColumn = column("STATUS", null);
        storedColumn.setTypeName("ENUM");
        storedColumn.setTypeDeclaration("enum('a','b')");
        TableMeta stored = new TableMeta();
        stored.setName("T");
        stored.getColumns().add(storedColumn);
        when(snapshotService.loadAll(1L, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of("T", stored));

        ColumnMeta liveColumn = column("STATUS", null);
        liveColumn.setTypeName("ENUM");
        liveColumn.setTypeDeclaration("enum('a','b','c')");
        TableMeta live = new TableMeta();
        live.setName("T");
        live.getColumns().add(liveColumn);
        DatabaseMeta current = new DatabaseMeta();
        current.getTables().add(live);

        SyncConfig config = config();
        config.setSyncStructure(true);

        assertThat(detector.detect(1L, current, config))
                .filteredOn(e -> e.getObjectType() == ObjectType.COLUMN)
                .singleElement()
                .satisfies(e -> assertThat(e.getChangeType()).isEqualTo(ChangeType.ALTER));
    }

    @Test
    void aSnapshotWithoutTheNewDeclarationDoesNotRewriteEveryEnumColumnOnUpgrade() {
        ColumnMeta storedColumn = column("STATUS", null);
        storedColumn.setTypeName("ENUM");
        TableMeta stored = new TableMeta();
        stored.setName("T");
        stored.getColumns().add(storedColumn);
        when(snapshotService.loadAll(1L, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of("T", stored));

        ColumnMeta liveColumn = column("STATUS", null);
        liveColumn.setTypeName("ENUM");
        liveColumn.setTypeDeclaration("enum('a','b')");
        TableMeta live = new TableMeta();
        live.setName("T");
        live.getColumns().add(liveColumn);
        DatabaseMeta current = new DatabaseMeta();
        current.getTables().add(live);

        SyncConfig config = config();
        config.setSyncStructure(true);

        assertThat(detector.detect(1L, current, config)).isEmpty();
    }

    @Test
    void aColumnEventCarriesItsTableSoTheTargetCanAdaptTheColumnType() {
        TableMeta stored = new TableMeta();
        stored.setName("WIDE");
        stored.getColumns().add(column("C1", "old comment"));
        when(snapshotService.loadAll(1L, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of("WIDE", stored));

        TableMeta live = new TableMeta();
        live.setName("WIDE");
        live.getColumns().add(column("C1", "new comment"));
        DatabaseMeta current = new DatabaseMeta();
        current.getTables().add(live);

        SyncConfig config = config();
        config.setSyncStructure(true);
        List<ChangeEvent> events = detector.detect(1L, current, config);

        // A comment edit reissues the column definition; on MySQL the table says whether
        // that column was narrowed to LONGTEXT, and reissuing the wide type would fail.
        assertThat(events)
                .filteredOn(e -> e.getObjectType() == ObjectType.COLUMN)
                .singleElement()
                .satisfies(e -> assertThat(e.getSourceTable()).isSameAs(live));
    }

    @Test
    void aTableWhoseColumnsCameBackEmptyIsNotDiffedIntoDestructiveDrops() {
        // A table still named in the saved selection but dropped at the source comes back from
        // readTable() as an empty TableMeta: JDBC returns no rows and throws nothing. Diffing
        // that against its snapshot reports every stored column and index as removed, and with
        // allowDrop on the target loses its shape one DDL statement at a time.
        TableMeta stored = new TableMeta();
        stored.setName("ORDERS");
        stored.getColumns().add(column("ID", null));
        stored.getColumns().add(column("NAME", null));
        IndexMeta index = new IndexMeta();
        index.setName("IDX_NAME");
        index.setColumns(List.of("NAME"));
        stored.setIndexes(List.of(index));
        when(snapshotService.loadAll(1L, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of("ORDERS", stored));

        TableMeta live = new TableMeta();
        live.setName("ORDERS"); // no columns: the table is gone, or the columns are unreadable
        DatabaseMeta current = new DatabaseMeta();
        current.getTables().add(live);

        SyncConfig config = config();
        config.setSyncStructure(true);
        config.setSyncIndexes(true);
        config.setTables(new java.util.LinkedHashSet<>(List.of("ORDERS")));
        List<ChangeEvent> events = detector.detect(1L, current, config);

        assertThat(events).isEmpty();
    }

    @Test
    void aSelectedTableConfirmedAbsentByTheListingIsDropped() {
        // 零列本身不能证明表被删了（权限收回、字典抖动也是零列），但 reader 会用一次非空的
        // 表名清单核对：清单里没有它，才是"源库真的删了"。这时 allowDrop 打开就要删目标表，
        // 否则「允许执行删除」对整表删除永远不生效，目标和用户预期静默背离。
        TableMeta stored = new TableMeta();
        stored.setName("ORDERS");
        when(snapshotService.loadAll(1L, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of("ORDERS", stored));

        TableMeta live = new TableMeta();
        live.setName("ORDERS"); // zero columns
        DatabaseMeta current = new DatabaseMeta();
        current.getTables().add(live);
        current.addAbsentTable("ORDERS");

        SyncConfig config = config();
        config.setSyncStructure(true);
        config.setAllowDrop(true);
        config.setTables(new java.util.LinkedHashSet<>(List.of("ORDERS")));
        List<ChangeEvent> events = detector.detect(1L, current, config);

        assertThat(events).hasSize(1);
        assertThat(events.get(0).getChangeType()).isEqualTo(ChangeType.DROP);
        assertThat(events.get(0).getObjectName()).isEqualTo("ORDERS");
    }

    @Test
    void anAbsentTableIsKeptWhenDropsAreNotAllowed() {
        TableMeta stored = new TableMeta();
        stored.setName("ORDERS");
        when(snapshotService.loadAll(1L, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of("ORDERS", stored));

        DatabaseMeta current = new DatabaseMeta();
        TableMeta live = new TableMeta();
        live.setName("ORDERS");
        current.getTables().add(live);
        current.addAbsentTable("ORDERS");

        SyncConfig config = config();
        config.setSyncStructure(true);
        config.setAllowDrop(false);
        config.setTables(new java.util.LinkedHashSet<>(List.of("ORDERS")));
        List<ChangeEvent> events = detector.detect(1L, current, config);

        assertThat(events).isEmpty();
    }

    // ── 全库可见性：清单里的缺项到底是不是"源库删了" ─────────────────────────────

    @Test
    void aVanishedTableIsKeptWhenTheAccountCannotSeeTheWholeSchema() {
        // 遗留的"空清单枚举"配置下，reader 的清单核对不运行（没有选中表可核对）；
        // 枚举里少一张表既可能是源库删表，也可能是这张表的授权被收回。非全库可见的账户
        // 上二者无法区分，所以保留目标表，而不是把无法撤销的 DROP 发给目标端。
        TableMeta stored = new TableMeta();
        stored.setName("ORDERS");
        when(snapshotService.loadAll(1L, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of("ORDERS", stored));

        TableMeta survivor = new TableMeta();
        survivor.setName("OTHER");
        DatabaseMeta current = new DatabaseMeta();
        current.setTables(List.of(survivor));

        SyncConfig config = config();
        config.setSyncStructure(true);
        config.setTables(new java.util.LinkedHashSet<>(List.of("ORDERS")));
        List<ChangeEvent> events = detector.detect(1L, current, config, () -> false);

        assertThat(events).isEmpty();
    }

    @Test
    void aVanishedTableIsStillDroppedWhenTheAccountSeesTheWholeSchema() {
        // 全库可见时应保持原行为：真删表照常传播到目标端。
        TableMeta stored = new TableMeta();
        stored.setName("ORDERS");
        when(snapshotService.loadAll(1L, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of("ORDERS", stored));

        TableMeta survivor = new TableMeta();
        survivor.setName("OTHER");
        DatabaseMeta current = new DatabaseMeta();
        current.setTables(List.of(survivor));

        SyncConfig config = config();
        config.setSyncStructure(true);
        config.setTables(new java.util.LinkedHashSet<>(List.of("ORDERS")));
        List<ChangeEvent> events = detector.detect(1L, current, config, () -> true);

        assertThat(events).hasSize(1);
        assertThat(events.get(0).getChangeType()).isEqualTo(ChangeType.DROP);
        assertThat(events.get(0).getObjectName()).isEqualTo("ORDERS");
    }

    @Test
    void aVanishedViewAndRoutineAreKeptWhenTheAccountCannotSeeTheWholeSchema() {
        // 视图和存储过程走同一份可见性判定；一次检测只问一次源库（表/视图/过程共用）。
        ViewMeta storedView = new ViewMeta();
        storedView.setName("V_GONE");
        storedView.setDefinition("SELECT 1");
        when(snapshotService.loadAll(1L, ObjectType.VIEW, ViewMeta.class))
                .thenReturn(Map.of("V_GONE", storedView));

        ProcedureMeta storedProc = new ProcedureMeta();
        storedProc.setName("P_GONE");
        storedProc.setDefinition("BEGIN END");
        when(snapshotService.loadAll(1L, ObjectType.PROCEDURE, ProcedureMeta.class))
                .thenReturn(Map.of("P_GONE", storedProc));

        TableMeta storedTable = new TableMeta();
        storedTable.setName("ORDERS");
        when(snapshotService.loadAll(1L, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of("ORDERS", storedTable));

        ViewMeta survivorView = new ViewMeta();
        survivorView.setName("V_OTHER");
        survivorView.setDefinition("SELECT 2");
        ProcedureMeta survivorProc = new ProcedureMeta();
        survivorProc.setName("P_OTHER");
        survivorProc.setDefinition("BEGIN END");
        TableMeta survivorTable = new TableMeta();
        survivorTable.setName("OTHER");

        DatabaseMeta current = new DatabaseMeta();
        current.setTables(List.of(survivorTable));
        current.setViews(List.of(survivorView));
        current.setProcedures(List.of(survivorProc));

        SyncConfig config = config();
        config.setSyncStructure(true);
        config.setSyncViews(true);
        config.setSyncProcedures(true);
        config.setTables(new java.util.LinkedHashSet<>(List.of("ORDERS")));
        config.setViews(new java.util.LinkedHashSet<>(List.of("V_GONE")));
        config.setProcedures(new java.util.LinkedHashSet<>(List.of("P_GONE")));

        java.util.concurrent.atomic.AtomicInteger probes =
                new java.util.concurrent.atomic.AtomicInteger();
        List<ChangeEvent> events = detector.detect(1L, current, config, () -> {
            probes.incrementAndGet();
            return false;
        });

        assertThat(events).isEmpty();
        assertThat(probes).hasValue(1);
    }

    @Test
    void theVisibilityProbeIsNotConsultedWhenNothingIsMissing() {
        // 性能契约：健康轮次（没有删表候选）不产生任何额外源库查询。
        TableMeta stored = new TableMeta();
        stored.setName("ORDERS");
        stored.getColumns().add(column("ID", null));
        when(snapshotService.loadAll(1L, ObjectType.TABLE, TableMeta.class))
                .thenReturn(Map.of("ORDERS", stored));

        TableMeta live = new TableMeta();
        live.setName("ORDERS");
        live.getColumns().add(column("ID", null));
        DatabaseMeta current = new DatabaseMeta();
        current.setTables(List.of(live));

        SyncConfig config = config();
        config.setSyncStructure(true);

        java.util.concurrent.atomic.AtomicInteger probes =
                new java.util.concurrent.atomic.AtomicInteger();
        List<ChangeEvent> events = detector.detect(1L, current, config, () -> {
            probes.incrementAndGet();
            return true;
        });

        assertThat(events).isEmpty();
        assertThat(probes).hasValue(0);
    }

    @Test
    void aViewWithAReadableBodyStillDiffsNormally() {
        ViewMeta stored = new ViewMeta();
        stored.setName("V_ORDERS");
        stored.setDefinition("SELECT 1");
        when(snapshotService.loadAll(1L, ObjectType.VIEW, ViewMeta.class))
                .thenReturn(Map.of("V_ORDERS", stored));

        ViewMeta live = new ViewMeta();
        live.setName("V_ORDERS");
        live.setDefinition("SELECT 2"); // changed body
        DatabaseMeta current = new DatabaseMeta();
        current.setViews(List.of(live));

        SyncConfig config = config();
        config.setSyncViews(true);
        List<ChangeEvent> events = detector.detect(1L, current, config);

        assertThat(events).hasSize(1);
        assertThat(events.get(0).getChangeType()).isEqualTo(ChangeType.ALTER);
    }
}
