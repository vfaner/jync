package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.GaussDbDialect;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.lob.LobValue;
import com.qqmu.jync.service.lob.LobValues;
import com.qqmu.jync.service.sync.SyncContext;

/**
 * B5 写入侧:CDC 行事件经方言 upsert / delete-by-pk 落目标库,与轮询写引擎同一套
 * SQL 约定(幂等 upsert 吸收重叠区)。applier 不开不关事务、不 commit——XID 边界的
 * 提交与位点持久化在 consumer/handler 层(先写数据后推位点)。
 */
class CdcEventApplierTest {

    private Connection target;
    private CdcEventApplier applier;
    private CdcTableBinding binding;
    private CdcRuntimeStats stats;

    private static ColumnMeta column(String name, int jdbcType, boolean pk) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        column.setJdbcType(jdbcType);
        column.setPrimaryKey(pk);
        return column;
    }

    @BeforeEach
    void setUp() throws SQLException {
        target = DriverManager.getConnection(
                "jdbc:h2:mem:cdc_apply;DB_CLOSE_DELAY=-1;CASE_INSENSITIVE_IDENTIFIERS=TRUE", "sa", "");
        try (Statement st = target.createStatement()) {
            // Quoted: the projection reads the target dictionary by the exact configured
            // name, and H2's metadata lookup is case-sensitive while an unquoted name is
            // stored upper-cased.
            st.execute("CREATE TABLE \"orders\" (id BIGINT PRIMARY KEY, name VARCHAR(64), amount DECIMAL(10,2))");
        }
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        meta.getColumns().add(column("id", Types.BIGINT, true));
        meta.getColumns().add(column("name", Types.VARCHAR, false));
        meta.getColumns().add(column("amount", Types.DECIMAL, false));
        meta.getPrimaryKeys().add("id");
        binding = CdcTableBinding.of("src", "orders", meta, "orders", null);
        stats = new CdcRuntimeStats();
        SyncContext ctx = SyncContext.builder()
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .batchSize(2)
                .build();
        applier = new CdcEventApplier(ctx, stats);
        target.setAutoCommit(false);
    }

    @AfterEach
    void tearDown() throws SQLException {
        try (Statement st = target.createStatement()) {
            st.execute("DROP ALL OBJECTS");
        }
        target.close();
    }

    private static Map<String, Object> row(long id, String name, String amount) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("name", name);
        row.put("amount", amount == null ? null : new java.math.BigDecimal(amount));
        return row;
    }

    private List<Map<String, Object>> rows() throws SQLException {
        List<Map<String, Object>> out = new ArrayList<>();
        try (Statement st = target.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, name, amount FROM orders ORDER BY id")) {
            while (rs.next()) {
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("id", rs.getLong("id"));
                row.put("name", rs.getString("name"));
                row.put("amount", rs.getBigDecimal("amount"));
                out.add(row);
            }
        }
        return out;
    }

    @Test
    void upsertsInsertThenUpdateIdempotently() throws SQLException {
        applier.applyUpserts(target, binding, List.of(row(1L, "a", "1.50"), row(2L, "b", "2.50")));
        target.commit();
        assertThat(rows()).containsExactly(row(1L, "a", "1.50"), row(2L, "b", "2.50"));

        // 同一行再放一次(重叠区回放)= 幂等更新,不翻倍
        applier.applyUpserts(target, binding, List.of(row(1L, "a2", "9.99")));
        target.commit();
        assertThat(rows()).containsExactly(row(1L, "a2", "9.99"), row(2L, "b", "2.50"));
        assertThat(stats.snapshot().get("rowsApplied")).isEqualTo(3L);
    }

    @Test
    void deletesRemoveByPkAndTolerateMissingRows() throws SQLException {
        applier.applyUpserts(target, binding, List.of(row(1L, "a", null), row(2L, "b", null)));
        target.commit();

        applier.applyDeletes(target, binding, List.of(row(1L, null, null), row(404L, null, null)));
        target.commit();
        assertThat(rows()).containsExactly(row(2L, "b", null));
    }

    @Test
    void appliedRowsAccumulatePerSourceTableForTheChangeLogWindow() throws SQLException {
        // 变更日志按表聚合用的是绑定里的源表名(binding.getTable()),不是目标表名;
        // upsert/delete 分两个计数,空批次不产生窗口。
        applier.applyUpserts(target, binding, List.of(row(1L, "a", null), row(2L, "b", null)));
        applier.applyDeletes(target, binding, List.of(row(1L, null, null)));
        applier.applyUpserts(target, binding, List.of());
        applier.applyDeletes(target, binding, List.of());
        target.commit();

        List<CdcRuntimeStats.TableChange> windows = stats.drainAllWindows();
        assertThat(windows).hasSize(1);
        assertThat(windows.get(0).table()).isEqualTo("orders");
        assertThat(windows.get(0).upserts()).isEqualTo(2L);
        assertThat(windows.get(0).deletes()).isEqualTo(1L);
    }

    @Test
    void batchSizeFlushesMidwayWithoutCommitting() throws SQLException {
        // batchSize=2:5 行 → 中途两次 executeBatch,但未 commit 前目标库读不到
        List<Map<String, Object>> five = List.of(row(1L, "a", null), row(2L, "b", null),
                row(3L, "c", null), row(4L, "d", null), row(5L, "e", null));
        applier.applyUpserts(target, binding, five);
        try (Statement st = target.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM orders")) {
            rs.next();
            // 同连接内可见(未提交事务读自身),commit 后才对外可见
            assertThat(rs.getInt(1)).isEqualTo(5);
        }
        target.rollback();
        try (Statement st = target.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM orders")) {
            rs.next();
            assertThat(rs.getInt(1)).isZero(); // rollback 完整回滚整个事务
        }
    }

    @Test
    void anUnchangedRowWhoseUpdateReportsZeroIsANoOpOnRedelivery() throws SQLException {
        // MySQL's executeUpdate reports CHANGED rows: an overlapping baseline replay that
        // sets the same values answers 0, the insert hits the duplicate key, and the retry
        // update answers 0 again. The row is present, so this is a no-op, not a failure.
        Connection conn = mock(Connection.class);
        PreparedStatement update = mock(PreparedStatement.class);
        PreparedStatement insert = mock(PreparedStatement.class);
        PreparedStatement exists = mock(PreparedStatement.class);
        ResultSet present = mock(ResultSet.class);
        when(conn.prepareStatement(startsWith("UPDATE"))).thenReturn(update);
        when(conn.prepareStatement(startsWith("INSERT"))).thenReturn(insert);
        when(conn.prepareStatement(startsWith("SELECT"))).thenReturn(exists);
        when(update.executeUpdate()).thenReturn(0);
        when(insert.executeUpdate()).thenThrow(new SQLException(
                "Duplicate entry '1' for key 'orders.PRIMARY'", "23000", 1062));
        when(exists.executeQuery()).thenReturn(present);
        when(present.next()).thenReturn(true);

        applier.applyUpserts(conn, binding, List.of(row(1L, "same", "1.00")));

        verify(exists).executeQuery();
    }

    @Test
    void aNotNullViolationIsNotMistakenForAUniqueConflict() throws SQLException {
        // 目标比源端更严格:INSERT 撞 NOT NULL(23502)曾被当成"行已存在"重试 UPDATE,
        // UPDATE 命中 0 行后这行就无声消失了。必须把约束错误抛给 consumer,让位点不前进。
        try (Statement st = target.createStatement()) {
            st.execute("ALTER TABLE orders ALTER COLUMN name SET NOT NULL");
        }

        assertThatThrownBy(() -> applier.applyUpserts(target, binding,
                List.of(row(1L, null, "1.00"))))
                .isInstanceOf(SQLException.class);
    }

    @Test
    void aUniqueConflictOnAnotherUniqueKeyWithoutThePkRowSurfaces() throws SQLException {
        // 目标表的另一条唯一索引已占住这个 name,但 PK=5 的行并不存在(源端与目标端
        // 的唯一约束不一致)。INSERT 撞重复 → 回退 UPDATE 命中 0 行,这行既写不进去
        // 也没有任何错误:位点照常前进,数据永久丢失。必须把冲突抛给 consumer。
        try (Statement st = target.createStatement()) {
            st.execute("CREATE UNIQUE INDEX uq_orders_name ON orders(name)");
            st.execute("INSERT INTO orders (id, name, amount) VALUES (7, 'dup', 1.00)");
        }

        assertThatThrownBy(() -> applier.applyUpserts(target, binding,
                List.of(row(5L, "dup", "2.00"))))
                .isInstanceOf(SQLException.class);
    }

    @Test
    void aForeignKeyStyle23000OnAKeyOnlyTableSurfacesWhenTheRowIsAbsent() throws SQLException {
        // 全主键表(update 为 null)的 INSERT 报 23000 时,原实现一律当成"行已存在"的
        // 重投。MySQL/Oracle/SQL Server 的外键、CHECK、NOT NULL 也都是 23000,于是
        // 一条引用尚未同步父行的记录会被无声吞掉。只有确认该主键确实在目标库存在,
        // 重投才是 no-op。
        CdcTableBinding keyOnly = keyOnlyBinding();
        Map<String, Object> link = new LinkedHashMap<>();
        link.put("a", 1L);
        link.put("b", 2L);

        Connection conn = mock(Connection.class);
        PreparedStatement insert = mock(PreparedStatement.class);
        PreparedStatement exists = mock(PreparedStatement.class);
        ResultSet noRows = mock(ResultSet.class);
        when(conn.prepareStatement(startsWith("INSERT"))).thenReturn(insert);
        when(conn.prepareStatement(startsWith("SELECT"))).thenReturn(exists);
        when(insert.executeUpdate()).thenThrow(new SQLException(
                "Cannot add or update a child row: a foreign key constraint fails",
                "23000", 1452));
        when(exists.executeQuery()).thenReturn(noRows);
        when(noRows.next()).thenReturn(false);

        assertThatThrownBy(() -> applier.applyUpserts(conn, keyOnly, List.of(link)))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("foreign key");
    }

    @Test
    void aKeyOnlyTableRedeliveryOfARowThatIsPresentIsStillANoOp() throws SQLException {
        // 保护修复的另一半:真正已经存在的行重投仍然必须是 no-op,否则 MySQL(重复键
        // 同样是 23000)上的全主键表会被永久卡死。
        try (Statement st = target.createStatement()) {
            st.execute("CREATE TABLE links (a BIGINT, b BIGINT, PRIMARY KEY (a, b))");
        }
        CdcTableBinding keyOnly = keyOnlyBinding();
        Map<String, Object> link = new LinkedHashMap<>();
        link.put("a", 1L);
        link.put("b", 2L);

        applier.applyUpserts(target, keyOnly, List.of(link));
        applier.applyUpserts(target, keyOnly, List.of(new LinkedHashMap<>(link)));

        try (Statement st = target.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM links")) {
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(1);
        }
    }

    private static CdcTableBinding keyOnlyBinding() {
        TableMeta meta = new TableMeta();
        meta.setName("links");
        meta.getColumns().add(column("a", Types.BIGINT, true));
        meta.getColumns().add(column("b", Types.BIGINT, true));
        meta.getPrimaryKeys().add("a");
        meta.getPrimaryKeys().add("b");
        return CdcTableBinding.of("src", "links", meta, "links", null);
    }

    // —— 原生 upsert 方言(MySQL 等生产主路径)走批量 executeBatch 分支 ——

    private CdcEventApplier applierWithNativeUpsert(CdcRuntimeStats nativeStats) {
        SyncContext ctx = SyncContext.builder()
                .config(new SyncConfig())
                .targetDialect(new MergeDialect())
                .batchSize(2)
                .build();
        return new CdcEventApplier(ctx, nativeStats);
    }

    @Test
    void nativeUpsertsBatchInsertThenUpdateIdempotently() throws SQLException {
        CdcRuntimeStats nativeStats = new CdcRuntimeStats();
        CdcEventApplier nativeApplier = applierWithNativeUpsert(nativeStats);

        // batchSize=2,3 行 → 中途 executeBatch + 尾批;MERGE 单语句即幂等 upsert
        nativeApplier.applyUpserts(target, binding,
                List.of(row(1L, "a", "1.50"), row(2L, "b", "2.50"), row(3L, "c", "3.50")));
        target.commit();
        assertThat(rows()).containsExactly(
                row(1L, "a", "1.50"), row(2L, "b", "2.50"), row(3L, "c", "3.50"));

        // 同一行再放一次(重叠区回放)= 幂等更新,不翻倍——且走的是原生批量分支
        nativeApplier.applyUpserts(target, binding, List.of(row(1L, "a2", "9.99")));
        target.commit();
        assertThat(rows()).containsExactly(
                row(1L, "a2", "9.99"), row(2L, "b", "2.50"), row(3L, "c", "3.50"));
        assertThat(nativeStats.snapshot().get("rowsApplied")).isEqualTo(4L);
    }

    @Test
    void nativeBatchFlushesMidwayAndRollbackDiscardsAll() throws SQLException {
        CdcRuntimeStats nativeStats = new CdcRuntimeStats();
        CdcEventApplier nativeApplier = applierWithNativeUpsert(nativeStats);

        // batchSize=2,3 行 → 两次 executeBatch(2+1);executeBatch 不得隐含 commit
        nativeApplier.applyUpserts(target, binding,
                List.of(row(1L, "a", null), row(2L, "b", null), row(3L, "c", null)));
        try (Statement st = target.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM orders")) {
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(3); // 同连接内可见(未提交事务读自身)
        }
        target.rollback();
        try (Statement st = target.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM orders")) {
            rs.next();
            assertThat(rs.getInt(1)).isZero(); // 一次 rollback 完整回退两个批次
        }
    }

    // —— R3(T8 裁定落地):查询超时与 DataSyncService 同源(SyncProperties.queryTimeoutSeconds),
    //    经 3 参构造传入,applier 对每条语句调 JdbcUtil.applyQueryTimeout;2 参构造保持无超时 ——

    @Test
    void threeArgConstructorAppliesTheQueryTimeoutToStatements() throws SQLException {
        SyncContext timedCtx = SyncContext.builder()
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .batchSize(2)
                .build();
        CdcEventApplier timed = new CdcEventApplier(timedCtx, new CdcRuntimeStats(), 45);
        Connection conn = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        when(conn.prepareStatement(anyString())).thenReturn(ps);

        timed.applyDeletes(conn, binding, List.of(row(1L, null, null)));

        verify(ps).setQueryTimeout(45);
    }

    @Test
    void reusesPreparedStatementsOnTheSameConnection() throws SQLException {
        SyncContext nativeCtx = SyncContext.builder()
                .config(new SyncConfig())
                .targetDialect(new MergeDialect())
                .batchSize(100)
                .build();
        CdcEventApplier cached = new CdcEventApplier(nativeCtx, new CdcRuntimeStats());
        Connection conn = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        when(conn.prepareStatement(anyString())).thenReturn(ps);

        cached.applyUpserts(conn, binding, List.of(row(1L, "a", "1.00")));
        cached.applyUpserts(conn, binding, List.of(row(2L, "b", "2.00")));
        verify(conn, times(1)).prepareStatement(anyString());

        cached.applyDeletes(conn, binding, List.of(row(1L, null, null)));
        cached.applyDeletes(conn, binding, List.of(row(2L, null, null)));
        verify(conn, times(2)).prepareStatement(anyString());
    }

    @Test
    void twoArgConstructorDelegatesWithNoTimeout() throws SQLException {
        Connection conn = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        when(conn.prepareStatement(anyString())).thenReturn(ps);

        applier.applyDeletes(conn, binding, List.of(row(1L, null, null))); // setUp 的 2 参构造

        verify(ps, never()).setQueryTimeout(anyInt());
    }

    /**
     * 原生 upsert 目标的替身:H2 的 {@code MERGE INTO ... KEY(...)} 与 MySQL 的
     * {@code INSERT ... ON DUPLICATE KEY UPDATE} 同为单语句幂等 upsert;
     * {@code supportsNativeUpsert()=true} 使 applier 走 executeBatch 批量分支
     * 而非 Generic 的逐行 update-then-insert 仿真。
     */
    private static final class MergeDialect extends GenericSqlDialect {
        @Override
        public String getUpsertSql(String schema, String table, List<String> columns,
                                   List<String> pkColumns) {
            return "MERGE INTO " + qualify(schema, table) + " (" + quotedList(columns)
                    + ") KEY (" + quotedList(pkColumns) + ") VALUES ("
                    + placeholders(columns.size()) + ")";
        }

        @Override
        public boolean supportsNativeUpsert() {
            return true;
        }
    }

    private CdcEventApplier projectingApplier() {
        SyncContext ctx = SyncContext.builder()
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .targetType(DatabaseType.MYSQL)
                .batchSize(2)
                .build();
        // The projection only runs when the stream has seen a DDL (or a write proved the
        // target drifted) — otherwise the dictionary read would be pure overhead.
        stats.addSkippedDdl(1);
        return new CdcEventApplier(ctx, stats);
    }

    @Test
    void withoutADdlTheTargetDictionaryIsNotReadAtAll() throws SQLException {
        // The steady state: no DDL in the stream, so the target layout equals the source
        // one and no dictionary query may be issued per transaction.
        SyncContext ctx = SyncContext.builder()
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .targetType(DatabaseType.MYSQL)
                .batchSize(2)
                .build();
        Connection target = mock(Connection.class);

        // The write itself is not the point of this test — a bare mock connection cannot
        // finish a real upsert. What matters is that the projection never asks it for
        // column metadata.
        try {
            new CdcEventApplier(ctx, stats).applyUpserts(target, binding,
                    List.of(row(1L, "a", null)));
        } catch (Exception ignored) {
            // Expected with a bare mock connection.
        }

        verify(target, never()).getMetaData();
    }

    @Test
    void aTargetMissingAColumnTurnsTheProjectionOnAndFailsTheTransactionForReplay()
            throws SQLException {
        // The target lost a column the source has (a DDL ran after this consumer started).
        // The write is rejected, the projection is switched on and the transaction is
        // failed with the sentinel, so the replayed transaction gets the column projected
        // away instead of failing again.
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        meta.getColumns().add(column("id", Types.BIGINT, true));
        meta.getColumns().add(column("name", Types.VARCHAR, false));
        meta.getColumns().add(column("suffix", Types.VARCHAR, false));
        meta.getPrimaryKeys().add("id");
        CdcTableBinding withNewColumn =
                CdcTableBinding.of("src", "orders", meta, "orders", null);
        Map<String, Object> row = row(1L, "a", null);
        row.put("suffix", "txt");
        SyncContext ctx = SyncContext.builder()
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .targetType(DatabaseType.MYSQL)
                .batchSize(2)
                .build();
        CdcEventApplier applier = new CdcEventApplier(ctx, stats);

        assertThatThrownBy(() -> applier.applyUpserts(target, withNewColumn, List.of(row)))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("cdc schema mismatch");

        assertThat(stats.getSchemaMismatches()).isEqualTo(1L);
        assertThat(stats.projectionRequired()).isTrue();
    }

    @Test
    void aSourceColumnTheTargetLacksIsProjectedAwayInsteadOfFailingTheStream()
            throws SQLException {
        // The source gained `suffix` through a DDL the CDC stream skipped; the target table
        // created in setUp has only id/name/amount. Writing the source layout verbatim is
        // what used to raise `Unknown column 'suffix'` and park the project in ERROR.
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        meta.getColumns().add(column("id", Types.BIGINT, true));
        meta.getColumns().add(column("name", Types.VARCHAR, false));
        meta.getColumns().add(column("amount", Types.DECIMAL, false));
        meta.getColumns().add(column("suffix", Types.VARCHAR, false));
        meta.getPrimaryKeys().add("id");
        CdcTableBinding withNewColumn =
                CdcTableBinding.of("src", "orders", meta, "orders", null);
        Map<String, Object> row = row(1L, "a", "1.00");
        row.put("suffix", "txt");

        projectingApplier().applyUpserts(target, withNewColumn, List.of(row));

        try (Statement st = target.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, name, amount FROM orders")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong("id")).isEqualTo(1L);
        }
        // The omission is visible, never silent.
        assertThat(stats.getPrunedColumns()).isEqualTo(1L);
        assertThat(stats.snapshot()).containsEntry("prunedColumns", 1L);
        // ... and it names the table and the column a replay has to bring over.
        assertThat(stats.prunedGaps()).containsOnlyKeys("orders");
        assertThat(stats.prunedGaps().get("orders")).containsExactly("suffix");
    }

    @Test
    void aDroppedTargetTableIsReportedAsItsOwnFaultSoItIsNotRetriedForever() throws SQLException {
        // The target table was dropped while the project ran. A raw SQLException falls
        // through the classifier as TRANSIENT, so the consumer reconnects and replays the
        // same transaction forever without ever saying what is wrong. The dedicated fault
        // names the source and target table so the consumer can recreate exactly that one
        // table and replay from the same position.
        try (Statement st = target.createStatement()) {
            st.execute("DROP TABLE \"orders\"");
        }

        assertThatThrownBy(() -> applier.applyUpserts(target, binding,
                List.of(row(1L, "a", "1.00"))))
                .isInstanceOf(CdcTargetTableMissingException.class)
                .hasMessageStartingWith(CdcTargetTableMissingException.PREFIX)
                .satisfies(thrown -> {
                    CdcTargetTableMissingException missing =
                            (CdcTargetTableMissingException) thrown;
                    assertThat(missing.sourceTable()).isEqualTo("orders");
                    assertThat(missing.targetTable()).isEqualTo("orders");
                });
    }

    @Test
    void aDroppedTargetTableIsReportedOnDeleteOnlyTrafficToo() throws SQLException {
        // A stream that only carries deletes must reach the same verdict; otherwise the
        // reconnect loop stays invisible until an insert happens to arrive.
        try (Statement st = target.createStatement()) {
            st.execute("DROP TABLE \"orders\"");
        }

        assertThatThrownBy(() -> applier.applyDeletes(target, binding,
                List.of(Map.of("id", 1L))))
                .isInstanceOf(CdcTargetTableMissingException.class)
                .hasMessageStartingWith(CdcTargetTableMissingException.PREFIX);
    }

    @Test
    void aMissingPrimaryKeyColumnIsNeverProjectedAway() {
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        meta.getColumns().add(column("missing_pk", Types.BIGINT, true));
        meta.getColumns().add(column("name", Types.VARCHAR, false));
        meta.getPrimaryKeys().add("missing_pk");
        CdcTableBinding unmatched =
                CdcTableBinding.of("src", "orders", meta, "orders", null);
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("missing_pk", 1L);
        row.put("name", "a");

        // Projecting the key away would make upserts and deletes target nothing, so the
        // database must still reject the write and keep the position where it is.
        assertThatThrownBy(() -> projectingApplier()
                .applyUpserts(target, unmatched, List.of(row)))
                .isInstanceOf(SQLException.class);
        assertThat(stats.getPrunedColumns()).isZero();
    }

    /**
     * openGauss/GaussDB materialize spilled binary LOBs at bind time and the byte[] stays
     * alive until {@code executeBatch}. Without a byte budget a CDC transaction carrying
     * many large values would hold all of them on the heap at once.
     */
    @Test
    void materializedBinaryLobsAreFlushedBySizeNotJustByRowCount(@TempDir Path dir)
            throws Exception {
        TableMeta meta = new TableMeta();
        meta.setName("docs");
        meta.getColumns().add(column("id", Types.BIGINT, true));
        meta.getColumns().add(column("payload", Types.BLOB, false));
        meta.getPrimaryKeys().add("id");
        CdcTableBinding docs = CdcTableBinding.of("src", "docs", meta, "docs", null);

        SyncContext ctx = SyncContext.builder()
                .config(new SyncConfig())
                .targetDialect(new GaussDbDialect())
                .targetType(DatabaseType.GAUSSDB)
                .batchSize(100)
                .build();
        Connection conn = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        when(conn.prepareStatement(anyString())).thenReturn(ps);
        when(ps.executeBatch()).thenReturn(new int[0]);

        Path file = Files.write(dir.resolve("payload.bin"), new byte[40]);
        LobValue blob = LobValues.spilled(file, LobValue.Kind.BINARY, 40);
        List<Map<String, Object>> rows = new ArrayList<>();
        for (long id = 1; id <= 3; id++) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("id", id);
            row.put("payload", blob);
            rows.add(row);
        }
        // 40 + 40 fits the 100-byte budget; the third row needs a flush first. The final
        // executeBatch closes the tail.
        CdcEventApplier applier = new CdcEventApplier(ctx, stats, 0,
                new CdcWritePlanCache(ctx), true, () -> 100, 100L);

        applier.applyUpserts(conn, docs, rows);

        verify(ps, times(2)).executeBatch();
    }
}
