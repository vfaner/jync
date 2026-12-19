package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.converter.SqlDialect;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.sync.ConnectionProvider;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * 捕获实例的变更表缺列时必须停车,绝不能用 NULL 覆盖目标端,也不能跳过并推进水位。
 *
 * <p>SQL Server 的 {@code sp_cdc_enable_table @captured_column_list} 可以只捕获部分列,
 * 表在实例创建之后新增的列也不在变更表里。应用端按 binding.columnNames() 绑定全部列,
 * map 里没有的键会被 JdbcRowMapper 显式绑定成 NULL:UPDATE 静默抹掉目标值,INSERT 可能
 * 撞 NOT NULL。跳过整个窗口并把水位推进会把这张表永久变成“看不见”,因此现在抛
 * SCHEMA_DRIFT 停车,要求重建捕获实例。
 */
class SqlServerCdcConsumerMissingColumnsTest {

    private static final String FROM_LSN = "0x00000000000000000000";
    private static final String MAX_LSN  = "0x0000002857ae025800ff";
    private static final String TX_LSN   = "0x0000002857ae025800a0";

    private Connection sourceConn;
    private Connection targetConn;
    private MetadataReader reader;
    private CdcRuntimeStats stats;
    private SqlServerCdcConsumer consumer;

    /** Which columns the (mocked) capture instance's change table actually carries. */
    private List<String> capturedColumns;
    /** Whether the mocked source table still has the amount column. */
    private boolean sourceHasAmount = true;
    /** Capture-table rows returned by the next scan, in order. */
    private List<ScriptedRow> scriptedRows;
    /** SQL strings the target connection was asked to prepare. */
    private List<String> targetSql;
    private SyncConfig config;
    private SyncContext ctx;
    private Project project;
    private DataSourceManager dsm;

    private record ScriptedRow(int op, Map<String, Object> values) {
    }

    @BeforeEach
    void setUp() throws SQLException {
        sourceConn = mock(Connection.class);
        targetConn = mock(Connection.class);
        capturedColumns = new ArrayList<>(List.of("id", "name")); // amount is NOT captured
        scriptedRows = new ArrayList<>();
        Map<String, Object> defaultValues = new LinkedHashMap<>();
        defaultValues.put("id", 1);
        defaultValues.put("name", "x");
        defaultValues.put("amount", 10);
        scriptedRows.add(new ScriptedRow(2, defaultValues));
        targetSql = new ArrayList<>();

        PreparedStatement maxPs = mock(PreparedStatement.class);
        ResultSet maxRs = mock(ResultSet.class);
        when(maxRs.next()).thenReturn(true);
        when(maxRs.getString(1)).thenReturn(MAX_LSN);
        when(maxPs.executeQuery()).thenReturn(maxRs);
        when(sourceConn.prepareStatement(contains("fn_cdc_get_max_lsn"))).thenReturn(maxPs);

        PreparedStatement discoveryPs = mock(PreparedStatement.class);
        when(discoveryPs.executeQuery()).thenAnswer(inv -> {
            ResultSet rs = mock(ResultSet.class);
            when(rs.next()).thenReturn(true, false);
            when(rs.getString(1)).thenReturn("dbo");
            when(rs.getString(2)).thenReturn("t1");
            when(rs.getString(3)).thenReturn("dbo_t1");
            when(rs.getString(4)).thenReturn("0x0000002857a000000000");
            return rs;
        });
        when(sourceConn.prepareStatement(contains("cdc.change_tables"))).thenReturn(discoveryPs);

        PreparedStatement ddlPs = mock(PreparedStatement.class);
        ResultSet ddlRs = mock(ResultSet.class);
        when(ddlRs.next()).thenReturn(false);
        when(ddlPs.executeQuery()).thenReturn(ddlRs);
        when(sourceConn.prepareStatement(contains("cdc.ddl_history"))).thenReturn(ddlPs);

        PreparedStatement changesPs = mock(PreparedStatement.class);
        when(changesPs.executeQuery()).thenAnswer(inv -> {
            ResultSet rs = mock(ResultSet.class);
            ResultSetMetaData md = mock(ResultSetMetaData.class);
            List<String> columns = new ArrayList<>(List.of("__$start_lsn", "__$operation"));
            columns.addAll(capturedColumns);
            when(md.getColumnCount()).thenReturn(columns.size());
            for (int i = 0; i < columns.size(); i++) {
                when(md.getColumnName(i + 1)).thenReturn(columns.get(i));
            }
            when(rs.getMetaData()).thenReturn(md);
            int[] cursor = {0};
            when(rs.next()).thenAnswer(n -> {
                if (cursor[0] >= scriptedRows.size()) {
                    return false;
                }
                cursor[0]++;
                return true;
            });
            when(rs.getString(1)).thenAnswer(n -> TX_LSN);
            when(rs.getInt(2)).thenAnswer(n -> scriptedRows.get(cursor[0] - 1).op());
            when(rs.findColumn(anyString())).thenAnswer(n -> {
                String wanted = n.getArgument(0);
                for (int i = 0; i < columns.size(); i++) {
                    if (columns.get(i).equalsIgnoreCase(wanted)) {
                        return i + 1;
                    }
                }
                throw new SQLException("column not found: " + wanted);
            });
            when(rs.getObject(anyInt())).thenAnswer(n -> {
                int index = n.getArgument(0);
                String column = columns.get(index - 1);
                return scriptedRows.get(cursor[0] - 1).values().get(column);
            });
            return rs;
        });
        when(sourceConn.prepareStatement(contains("fn_cdc_get_all_changes_")))
                .thenReturn(changesPs);

        // —— 元数据:dbo.t1 = id(PK) + name + amount ——
        reader = mock(MetadataReader.class);
        TableMeta meta = metaWithAmount();
        TableMeta withoutAmount = metaWithoutAmount();
        when(reader.readTable(any(), anyString(), anyString()))
                .thenAnswer(inv -> sourceHasAmount ? meta : withoutAmount);
        dsm = mock(DataSourceManager.class);
        when(dsm.getConnection(any())).thenReturn(mock(Connection.class));

        ctx = mock(SyncContext.class);
        config = mock(SyncConfig.class);
        when(config.includesTable("t1")).thenReturn(true);
        when(config.targetTableName("t1")).thenReturn("t1");
        when(ctx.getConfig()).thenReturn(config);
        when(ctx.getSourceReader()).thenReturn(reader);
        SqlDialect dialect = mock(SqlDialect.class);
        when(dialect.getUpsertSql(any(), any(), anyList(), anyList()))
                .thenReturn("MERGE INTO t1 ...");
        when(dialect.getUpsertSql(any(), any(), anyList(), anyList(), any()))
                .thenReturn("MERGE INTO t1 ...");
        when(dialect.getUpsertSql(any(), any(), anyList(), anyList(), any(),
                anyBoolean(), any()))
                .thenReturn("MERGE INTO t1 ...");
        when(dialect.upsertBindOrder(anyList(), anyList()))
                .thenAnswer(inv -> inv.getArgument(0));
        when(dialect.getUpdateByPkSql(any(), any(), anyList(), anyList(), anyBoolean()))
                .thenReturn("UPDATE t1 SET name = ? WHERE id = ?");
        when(ctx.getTargetDialect()).thenReturn(dialect);
        when(ctx.getBatchSize()).thenReturn(100);
        ConnectionProvider provider = mock(ConnectionProvider.class);
        when(provider.open(any())).thenReturn(targetConn);
        when(ctx.getConnectionProvider()).thenReturn(provider);
        when(targetConn.getAutoCommit()).thenReturn(true);
        when(targetConn.prepareStatement(anyString())).thenAnswer(inv -> {
            targetSql.add(inv.getArgument(0));
            PreparedStatement ps = mock(PreparedStatement.class);
            when(ps.executeUpdate()).thenReturn(1);
            return ps;
        });

        stats = new CdcRuntimeStats();
        project = new Project();
        project.setId(1L);
        project.setName("mssql-1");
        consumer = newConsumer();
    }

    private SqlServerCdcConsumer newConsumer() {
        return new SqlServerCdcConsumer(project,
                mock(SyncLockService.LockHandle.class), ctx,
                mock(CdcPositionStore.class), mock(CdcBaselineService.class),
                mock(SyncTaskStore.class), mock(SyncStateWriter.class),
                dsm, stats, new SyncProperties());
    }

    private static TableMeta metaWithAmount() {
        return tableMeta(true);
    }

    private static TableMeta metaWithoutAmount() {
        return tableMeta(false);
    }

    private static TableMeta tableMeta(boolean withAmount) {
        TableMeta meta = new TableMeta();
        meta.setName("t1");
        meta.setSchema("dbo");
        ColumnMeta id = column("id", java.sql.Types.INTEGER);
        id.setPrimaryKey(true);
        List<ColumnMeta> cols = new ArrayList<>(List.of(id,
                column("name", java.sql.Types.VARCHAR)));
        if (withAmount) {
            cols.add(column("amount", java.sql.Types.DECIMAL));
        }
        meta.setColumns(cols);
        meta.setPrimaryKeys(new ArrayList<>(List.of("id")));
        return meta;
    }

    private static ColumnMeta column(String name, int jdbcType) {
        ColumnMeta c = new ColumnMeta();
        c.setName(name);
        c.setJdbcType(jdbcType);
        return c;
    }

    @Test
    void captureInstanceMissingANonKeyColumnSkipsInsertsAndCountsThem() throws Exception {
        consumer.drain(sourceConn, FROM_LSN);

        // INSERT cannot be applied partially and must never bind amount as NULL; skip and count.
        verify(targetConn, never()).prepareStatement(anyString());
        verify(targetConn, never()).commit();
        assertThat(stats.getSkippedMissingLob()).isEqualTo(1);
        assertThat(stats.snapshot().get("skippedUnsupported")).isEqualTo(1L);
    }

    @Test
    void captureInstanceMissingAPrimaryKeyColumnStillParks() throws Exception {
        capturedColumns = new ArrayList<>(List.of("name"));
        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> consumer.drain(sourceConn, FROM_LSN))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("CDC schema drift")
                .hasMessageContaining("does not capture primary key column(s) id");

        verify(targetConn, never()).prepareStatement(anyString());
        verify(targetConn, never()).commit();
    }

    @Test
    void aPartialCaptureUpdateAfterImageIsAppliedAsAnUpdateOnlyStatement() throws Exception {
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("id", 1);
        values.put("name", "updated");
        scriptedRows.clear();
        scriptedRows.add(new ScriptedRow(4, values)); // update-after

        consumer.drain(sourceConn, FROM_LSN);

        verify(targetConn, times(1)).commit();
        assertThat(targetSql).anySatisfy(sql -> assertThat(sql)
                .contains("UPDATE t1 SET name")
                .doesNotContain("amount"));
        assertThat(stats.getSkippedMissingLob()).isZero();
        assertThat(stats.snapshot().get("skippedUnsupported")).isEqualTo(0L);
    }

    @Test
    void fanoutTargetsSkipPartialUpdatesInsteadOfPublishingIncompleteEvents() throws Exception {
        when(config.getFanoutTargetDbIds()).thenReturn(List.of(9L));
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("id", 1);
        values.put("name", "updated");
        scriptedRows.clear();
        scriptedRows.add(new ScriptedRow(3, Map.of("id", 1))); // update-before
        scriptedRows.add(new ScriptedRow(4, values));           // update-after
        consumer = newConsumer();   // capability is resolved at construction

        consumer.drain(sourceConn, FROM_LSN);

        verify(targetConn, never()).prepareStatement(anyString());
        verify(targetConn, never()).commit();
        assertThat(stats.getSkippedMissingLob()).isEqualTo(1);
        assertThat(stats.snapshot().get("skippedUnsupported")).isEqualTo(1L);
    }

    @Test
    void aPartialCaptureUpdateThatMovedThePrimaryKeyIsSkippedAndCounted() throws Exception {
        Map<String, Object> before = new LinkedHashMap<>();
        before.put("id", 1);
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("id", 2);
        after.put("name", "moved");
        scriptedRows.clear();
        scriptedRows.add(new ScriptedRow(3, before)); // update-before
        scriptedRows.add(new ScriptedRow(4, after));  // update-after

        consumer.drain(sourceConn, FROM_LSN);

        verify(targetConn, never()).prepareStatement(anyString());
        verify(targetConn, never()).commit();
        assertThat(stats.getSkippedMissingLob()).isEqualTo(1);
        assertThat(stats.snapshot().get("skippedUnsupported")).isEqualTo(1L);
    }

    @Test
    void aComputedSourceColumnIsNotTreatedAsAMissingCapturedColumn() throws Exception {
        // SQL Server CDC carries computed columns as always-NULL change columns. Dropping
        // them from the CDC binding keeps updates/inserts flowing and prevents writing NULL
        // over the target value.
        TableMeta withComputed = metaWithAmount();
        withComputed.column("amount").orElseThrow().setGenerated(true);
        when(reader.readTable(any(), anyString(), anyString())).thenReturn(withComputed);

        consumer.drain(sourceConn, FROM_LSN);

        verify(targetConn, times(1)).commit();
        assertThat(stats.getSkippedMissingLob()).isZero();
        assertThat(stats.snapshot().get("skippedUnsupported")).isEqualTo(0L);
        assertThat(targetSql).anySatisfy(sql -> assertThat(sql).contains("MERGE INTO t1"));
    }

    @Test
    void aDroppedSourceColumnRefreshesTheStaleBindingInsteadOfParking() throws Exception {
        // Prime the binding cache with amount, then simulate a source DROP COLUMN plus a
        // capture table that no longer carries it. The stale binding must be refreshed
        // once and the window applied; only a genuine capture-instance subset parks.
        capturedColumns.add("amount");
        consumer.drain(sourceConn, FROM_LSN);
        verify(targetConn, times(1)).commit();

        sourceHasAmount = false;
        capturedColumns.remove("amount");
        consumer.drain(sourceConn, "0x00000000000000000001");

        verify(targetConn, times(2)).commit();
    }

    @Test
    void completeCaptureInstanceStillApplies() throws Exception {
        // 守护:表格齐全时门禁不得误伤,照常落库。
        capturedColumns.add("amount");
        PreparedStatement targetPs = mock(PreparedStatement.class);
        when(targetConn.prepareStatement(anyString())).thenReturn(targetPs);

        consumer.drain(sourceConn, FROM_LSN);

        verify(targetConn, times(1)).commit();
        assertThat(stats.unsupportedTables()).isEmpty();
        assertThat(stats.snapshot().get("skippedUnsupported")).isEqualTo(0L);
    }
}
