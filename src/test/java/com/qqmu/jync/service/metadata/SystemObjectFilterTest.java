package com.qqmu.jync.service.metadata;

import static org.assertj.core.api.Assertions.assertThat;

import static org.mockito.Mockito.mock;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.DatabaseMeta;
import com.qqmu.jync.dto.meta.IndexMeta;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.ObjectType;

class SystemObjectFilterTest {

    private final GenericMetadataReader generic = new GenericMetadataReader();
    private final KeylessEngineMetadataReader keyless = new KeylessEngineMetadataReader();
    private final MySQLMetadataReader mysql = new MySQLMetadataReader();
    private final SqlServerMetadataReader sqlServer = new SqlServerMetadataReader();

    @Test
    void systemSchemasAndCatalogsAreFiltered() {
        assertThat(generic.isSystemObject("oceanbase", null, "t")).isTrue();
        assertThat(generic.isSystemObject(null, "sys_catalog", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "_SYS_BIC", "v")).isTrue();
        assertThat(generic.isSystemObject(null, "SYSIBMADM", "v")).isTrue();
        assertThat(generic.isSystemObject(null, "OJVMSYS", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "DBE_PERF", "v")).isTrue();
        assertThat(generic.isSystemObject("system", null, "t")).isFalse();
        assertThat(generic.isSystemObject(null, "DVF", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "DIP", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "SYSAUDITOR", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "SYSSSO", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "CTISYS", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "AUDITOR", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "SECURITOR", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "XA_SYS", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "SYSDBA", "orders")).isFalse();
        assertThat(generic.isSystemObject(null, "SYSPUBLIC", "v")).isTrue();
        assertThat(generic.isSystemObject(null, "PERFORMANCE_SCHEMA", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "VECSYS", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "BAASSYS", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "GGSHAREDCAP", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "DGPDB_INT", "t")).isTrue();
        assertThat(generic.isSystemObject(null, "ANON", "all_policy")).isTrue();
        assertThat(generic.isSystemObject(null, "PERF", "t")).isTrue();
        assertThat(new OracleMetadataReader().isSystemObject(null, "APP", "RUPD$_T1"))
                .isTrue();
        assertThat(new OracleMetadataReader().isSystemObject(null, "APP", "MVIEW$_123"))
                .isTrue();
        assertThat(new OracleMetadataReader().isSystemObject(null, "APP", "SYS_IOT_OVER_123"))
                .isTrue();
    }

    @Test
    void mysqlFamilyInternalDatabasesAndSqlServerDiagramTableAreFiltered() {
        assertThat(mysql.isSystemObject("__recyclebin", null, "t")).isTrue();
        assertThat(mysql.isSystemObject("__tencentdb__", null, "t")).isTrue();
        assertThat(mysql.isSystemObject("TIDB_MONITOR", null, "t")).isTrue();
        assertThat(mysql.isSystemObject("shop", null, "orders")).isFalse();
        assertThat(mysql.isSystemObject("__biz_app", null, "orders")).isFalse();
        assertThat(sqlServer.isSystemObject("db", "dbo", "sysdiagrams")).isTrue();
        assertThat(sqlServer.isSystemObject("db", "dbo", "orders")).isFalse();
    }

    @Test
    void explicitSelectionsAlsoSkipBuiltInObjects() throws Exception {
        GenericMetadataReader reader = new GenericMetadataReader() {
            @Override
            protected TableMeta readTable(Connection conn, String schema, String tableName,
                                          boolean includeDetail, boolean includeForeignKeys) {
                TableMeta table = new TableMeta();
                table.setName(tableName);
                return table;
            }

            @Override
            public ViewMeta readView(Connection conn, String schema, String viewName) {
                ViewMeta view = new ViewMeta();
                view.setName(viewName);
                return view;
            }

            @Override
            public ProcedureMeta readProcedure(Connection conn, String schema,
                                               String procedureName) {
                ProcedureMeta proc = new ProcedureMeta();
                proc.setName(procedureName);
                return proc;
            }
        };
        Connection conn = mock(Connection.class);
        DatabaseMeta meta = reader.readAllForData(conn, "APP",
                java.util.List.of("sqlite_t1", "ORDERS"),
                java.util.List.of("sqlite_v1", "ORDER_VIEW"),
                java.util.List.of("sqlite_p1", "ORDER_PROC"), true, true);

        assertThat(meta.getTables()).extracting(TableMeta::getName)
                .containsExactly("ORDERS");
        assertThat(meta.getViews()).extracting(ViewMeta::getName)
                .containsExactly("ORDER_VIEW");
        assertThat(meta.getProcedures()).extracting(ProcedureMeta::getName)
                .containsExactly("ORDER_PROC");
        assertThat(meta.getUnreadableTables()).contains("SQLITE_T1");
        assertThat(meta.getUnreadableViews()).contains("SQLITE_V1");
        assertThat(meta.getUnreadableProcedures()).contains("SQLITE_P1");
    }

    @Test
    void keylessEnginesFilterTheirBuiltInDatabases() {
        assertThat(keyless.isSystemObject("system", null, "t")).isTrue();
        assertThat(keyless.isSystemObject("_impala_builtins", null, "f")).isTrue();
        assertThat(keyless.isSystemObject("__internal_schema", null, "audit")).isTrue();
        assertThat(keyless.isSystemObject("_temporary_and_external_tables", null, "t"))
                .isTrue();
        assertThat(keyless.isSystemObject("default", null, "orders")).isFalse();
    }

    @Test
    void directReadTableReturnsEmptyForBuiltInObjects() throws Exception {
        TableMeta skipped = generic.readTable(mock(Connection.class), "APP",
                "sqlite_sequence");
        assertThat(skipped.getColumns()).isEmpty();
        assertThat(skipped.getPrimaryKeys()).isEmpty();
    }

    @Test
    void sqlServerMsShippedObjectsAreFilteredWithoutHidingBusinessOnes() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        ResultSet tables = mock(ResultSet.class);
        when(tables.next()).thenReturn(true, true, true, true, false);
        when(tables.getString("TABLE_NAME"))
                .thenReturn("MSmerge_contents", "MSmerge_business", "sysdiagrams", "ORDERS");
        when(tables.getString("TABLE_CAT")).thenReturn("db", "db", "db", "db");
        when(tables.getString("TABLE_SCHEM")).thenReturn("dbo", "dbo", "dbo", "dbo");
        when(md.getTables(any(), any(), any(), any())).thenReturn(tables);

        PreparedStatement shippedPs = mock(PreparedStatement.class);
        ResultSet shippedRs = mock(ResultSet.class);
        when(shippedRs.next()).thenReturn(true, false);
        when(shippedRs.getString(1)).thenReturn("MSmerge_contents");
        when(shippedRs.getString(2)).thenReturn("U");
        when(shippedPs.executeQuery()).thenReturn(shippedRs);
        when(conn.prepareStatement(
                org.mockito.ArgumentMatchers.contains("is_ms_shipped")))
                .thenReturn(shippedPs);

        assertThat(sqlServer.listTableNames(conn, "dbo"))
                .containsExactly("MSmerge_business", "ORDERS");
    }

    @Test
    void mysqlRoutineListingComesFromStoredRoutinesOnly() throws Exception {
        Connection conn = mock(Connection.class);
        when(conn.getCatalog()).thenReturn("shop");
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true, true, false);
        when(rs.getString(1)).thenReturn("sp_order", "fn_total");
        when(ps.executeQuery()).thenReturn(rs);
        when(conn.prepareStatement(org.mockito.ArgumentMatchers.contains(
                "information_schema.ROUTINES"))).thenReturn(ps);

        assertThat(mysql.listProcedureNames(conn, "shop"))
                .containsExactly("fn_total", "sp_order");
    }

    @Test
    void oracleInternalIndexesAreFilteredButBusinessIndexesStay() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true, true, true, false);
        when(rs.getShort("TYPE")).thenReturn((short) 3);
        when(rs.getString("TABLE_NAME")).thenReturn("ORDERS");
        when(rs.getString("TABLE_SCHEM")).thenReturn("APP");
        when(rs.getString("INDEX_NAME"))
                .thenReturn("SYS_IL000123$$", "IDX_NAME", "BIN$XYZ123");
        when(rs.getString("COLUMN_NAME")).thenReturn("NAME");
        when(rs.getBoolean("NON_UNIQUE")).thenReturn(false);
        when(md.getIndexInfo(any(), any(), anyString(), anyBoolean(), anyBoolean()))
                .thenReturn(rs);

        assertThat(new OracleMetadataReader()
                .readIndexes(conn, "APP", "ORDERS", java.util.Set.of()))
                .extracting(IndexMeta::getName)
                .containsExactly("IDX_NAME");
    }

    @Test
    void ordinaryBusinessNamesAreNotFiltered() {
        assertThat(generic.isSystemObject(null, "public", "sys_user")).isFalse();
        assertThat(generic.isSystemObject(null, "public", "system_config")).isFalse();
        assertThat(generic.isSystemObject("app", null, "orders")).isFalse();
    }
}
