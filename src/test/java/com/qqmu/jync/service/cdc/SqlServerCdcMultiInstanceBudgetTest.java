package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * A shared row budget across several SQL Server capture instances must not let one
 * instance spend the whole budget and leave the others unscanned while the watermark
 * advances past their changes.
 */
class SqlServerCdcMultiInstanceBudgetTest {

    private static final String FROM = "0x00000000000000000000";
    private static final String MAX = "0x000000000000000000ff";

    private record Row(String lsn, int id) {
    }

    @Test
    void everyCaptureInstanceAdvancesWithItsOwnFairShare() throws Exception {
        Connection sourceConn = mock(Connection.class);
        PreparedStatement maxPs = mock(PreparedStatement.class);
        ResultSet maxRs = mock(ResultSet.class);
        when(maxRs.next()).thenReturn(true);
        when(maxRs.getString(1)).thenReturn(MAX);
        when(maxPs.executeQuery()).thenReturn(maxRs);

        PreparedStatement discoveryPs = mock(PreparedStatement.class);
        when(discoveryPs.executeQuery()).thenAnswer(inv -> {
            ResultSet rs = mock(ResultSet.class);
            when(rs.next()).thenReturn(true, true, false);
            when(rs.getString(1)).thenReturn("dbo", "dbo");
            when(rs.getString(2)).thenReturn("t1", "t2");
            when(rs.getString(3)).thenReturn("dbo_t1", "dbo_t2");
            when(rs.getString(4)).thenReturn(
                    "0x00000000000000000001", "0x00000000000000000001");
            return rs;
        });

        List<Row> t1Rows = List.of(
                new Row("0x00000000000000000010", 1),
                new Row("0x00000000000000000030", 2),
                new Row("0x00000000000000000050", 3));
        List<Row> t2Rows = List.of(
                new Row("0x00000000000000000020", 10),
                new Row("0x00000000000000000040", 11),
                new Row("0x00000000000000000060", 12));
        ChangesStub t1Changes = new ChangesStub(t1Rows);
        ChangesStub t2Changes = new ChangesStub(t2Rows);

        PreparedStatement ddlPs = mock(PreparedStatement.class);
        ResultSet ddlRs = emptyRs();
        when(ddlPs.executeQuery()).thenReturn(ddlRs);
        PreparedStatement retentionPs = mock(PreparedStatement.class);
        ResultSet retentionRs = mock(ResultSet.class);
        when(retentionRs.next()).thenReturn(true);
        when(retentionRs.getLong(1)).thenReturn(4320L);
        when(retentionPs.executeQuery()).thenReturn(retentionRs);
        PreparedStatement lagPs = mock(PreparedStatement.class);
        ResultSet lagRs = emptyRs();
        when(lagPs.executeQuery()).thenReturn(lagRs);

        when(sourceConn.prepareStatement(anyString())).thenAnswer(inv -> {
            String sql = inv.getArgument(0);
            if (sql.contains("fn_cdc_get_max_lsn")) return maxPs;
            if (sql.contains("cdc.change_tables")) return discoveryPs;
            if (sql.contains("cdc.ddl_history")) return ddlPs;
            if (sql.contains("msdb.dbo.cdc_jobs")) return retentionPs;
            if (sql.contains("cdc.lsn_time_mapping")) return lagPs;
            if (sql.contains("fn_cdc_get_all_changes_dbo_t1")) return t1Changes.statement();
            if (sql.contains("fn_cdc_get_all_changes_dbo_t2")) return t2Changes.statement();
            throw new AssertionError("unexpected SQL: " + sql);
        });

        List<Integer> applied = new ArrayList<>();
        CdcTargetTransaction target = mock(CdcTargetTransaction.class);
        doAnswer(inv -> {
            @SuppressWarnings("unchecked")
            List<java.util.Map<String, Object>> rows = inv.getArgument(1);
            for (java.util.Map<String, Object> row : rows) {
                applied.add(((Number) row.get("id")).intValue());
            }
            return null;
        }).when(target).applyUpserts(any(), any());
        CdcTargetTransactionFactory factory = mock(CdcTargetTransactionFactory.class);
        when(factory.open(any(), any())).thenReturn(target);

        MetadataReader reader = mock(MetadataReader.class);
        when(reader.readTable(any(), anyString(), anyString())).thenAnswer(inv -> {
            String table = inv.getArgument(2);
            return tableMeta(table);
        });
        DataSourceManager dsm = mock(DataSourceManager.class);
        when(dsm.getConnection(any())).thenReturn(mock(Connection.class));

        SyncConfig config = new SyncConfig();
        config.getTables().addAll(List.of("t1", "t2"));
        SyncContext ctx = mock(SyncContext.class);
        when(ctx.getConfig()).thenReturn(config);
        when(ctx.getSourceConfig()).thenReturn(new DatabaseConfig());
        when(ctx.getSourceSchema()).thenReturn("dbo");
        when(ctx.getSourceReader()).thenReturn(reader);

        SyncProperties properties = new SyncProperties();
        properties.getCdc().getMssql().setMaxRowsPerCycle(2L);
        properties.getLob().setStreamingEnabled(false);

        Project project = new Project();
        project.setId(41L);
        project.setName("mssql-budget");
        SqlServerCdcConsumer consumer = new SqlServerCdcConsumer(project,
                mock(SyncLockService.LockHandle.class), ctx, mock(CdcPositionStore.class),
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), dsm, new CdcRuntimeStats(), properties, factory);

        String cursor = FROM;
        for (int cycle = 0; cycle < 20 && !cursor.equalsIgnoreCase(MAX); cycle++) {
            SqlServerCdcConsumer.DrainResult result = consumer.drain(sourceConn, cursor);
            assertThat(result.nextLsn).as("each cycle must make progress").isNotNull();
            cursor = result.nextLsn;
        }

        assertThat(cursor).isEqualToIgnoringCase(MAX);
        assertThat(applied)
                .containsExactlyInAnyOrder(1, 2, 3, 10, 11, 12)
                .hasSize(6);
    }

    private static TableMeta tableMeta(String name) {
        TableMeta meta = new TableMeta();
        meta.setName(name);
        meta.setSchema("dbo");
        ColumnMeta id = new ColumnMeta();
        id.setName("id");
        id.setJdbcType(Types.INTEGER);
        id.setPrimaryKey(true);
        meta.setColumns(new ArrayList<>(List.of(id)));
        meta.setPrimaryKeys(new ArrayList<>(List.of("id")));
        return meta;
    }

    private static ResultSet emptyRs() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        ResultSetMetaData md = mock(ResultSetMetaData.class);
        when(md.getColumnCount()).thenReturn(0);
        when(rs.getMetaData()).thenReturn(md);
        when(rs.next()).thenReturn(false);
        return rs;
    }

    /** One prepared statement whose result rows depend on the bound from_lsn. */
    private static final class ChangesStub {
        private final List<Row> rows;
        private final AtomicReference<String> fromBind = new AtomicReference<>();

        ChangesStub(List<Row> rows) {
            this.rows = rows;
        }

        PreparedStatement statement() throws SQLException {
            PreparedStatement ps = mock(PreparedStatement.class);
            doAnswer(inv -> {
                int index = inv.getArgument(0);
                if (index == 1) {
                    fromBind.set(inv.getArgument(1));
                }
                return null;
            }).when(ps).setString(anyInt(), anyString());
            when(ps.executeQuery()).thenAnswer(inv -> rowsRs());
            return ps;
        }

        private ResultSet rowsRs() throws SQLException {
            String from = fromBind.get();
            List<Row> visible = new ArrayList<>();
            for (Row row : rows) {
                if (from == null || row.lsn.compareToIgnoreCase(from) > 0) {
                    visible.add(row);
                }
            }
            ResultSet rs = mock(ResultSet.class);
            ResultSetMetaData md = mock(ResultSetMetaData.class);
            when(md.getColumnCount()).thenReturn(3);
            when(md.getColumnName(1)).thenReturn("__$start_lsn");
            when(md.getColumnName(2)).thenReturn("__$operation");
            when(md.getColumnName(3)).thenReturn("id");
            when(rs.getMetaData()).thenReturn(md);
            when(rs.findColumn("id")).thenReturn(3);
            int[] index = {-1};
            when(rs.next()).thenAnswer(inv -> ++index[0] < visible.size());
            when(rs.getString(1)).thenAnswer(inv -> visible.get(index[0]).lsn);
            when(rs.getInt(2)).thenAnswer(inv -> 2);
            when(rs.getObject(3)).thenAnswer(inv -> visible.get(index[0]).id);
            return rs;
        }
    }
}
