package com.qqmu.jync.service.metadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.ObjectType;

class DmSystemObjectFilterTest {

    private static ResultSet rows(String... values) throws Exception {
        ResultSet rs = mock(ResultSet.class);
        java.util.concurrent.atomic.AtomicInteger index =
                new java.util.concurrent.atomic.AtomicInteger(-1);
        when(rs.next()).thenAnswer(inv -> index.incrementAndGet() < values.length);
        org.mockito.stubbing.Answer<String> value = inv -> {
            int i = index.get();
            return i >= 0 && i < values.length ? values[i] : null;
        };
        when(rs.getString(anyString())).thenAnswer(value);
        when(rs.getString(org.mockito.ArgumentMatchers.anyInt())).thenAnswer(value);
        return rs;
    }

    private static Connection dmConnection(String... generatedRoutines) throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        when(md.getDatabaseProductName()).thenReturn("DM DBMS");
        ResultSet tables = rows("##HISTOGRAMS_TABLE", "##PLAN_TABLE", "ORDERS");
        ResultSet procedures = rows("DM_LOWER_FUNC", "SP_ARCH_BAKSET_REMOVE_BATCH", "MY_PROC");
        ResultSet functions = rows();
        when(md.getTables(any(), any(), any(), any())).thenReturn(tables);
        when(md.getProcedures(any(), any(), any())).thenReturn(procedures);
        when(md.getFunctions(any(), any(), any())).thenReturn(functions);

        PreparedStatement ps = mock(PreparedStatement.class);
        when(conn.prepareStatement(anyString())).thenReturn(ps);
        when(ps.executeQuery()).thenAnswer(inv -> rows(generatedRoutines));
        return conn;
    }

    @Test
    void dmInternalTablesAndGeneratedProceduresAreHidden() throws Exception {
        Connection conn = dmConnection("SP_ARCH_BAKSET_REMOVE_BATCH",
                "SP_DROP_CONS_AND_OBJ_REFS_WHEN_DROP_SCHEMA");
        OracleMetadataReader reader = new OracleMetadataReader();

        assertThat(reader.listTableNames(conn, "SYSDBA")).containsExactly("ORDERS");
        assertThat(reader.listProcedureNames(conn, "SYSDBA"))
                .containsExactly("DM_LOWER_FUNC", "MY_PROC");
        assertThat(reader.isExcludedObject(conn, "SYSDBA", ObjectType.TABLE,
                "##PLAN_TABLE")).isTrue();
        assertThat(reader.isExcludedObject(conn, "SYSDBA", ObjectType.PROCEDURE,
                "SP_ARCH_BAKSET_REMOVE_BATCH")).isTrue();
        assertThat(reader.isExcludedObject(conn, "SYSDBA", ObjectType.PROCEDURE,
                "MY_PROC")).isFalse();
    }

    @Test
    void oracleListingsAreNotFilteredByTheDmRule() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        when(md.getDatabaseProductName()).thenReturn("Oracle");
        ResultSet tables = rows("##USER_TABLE");
        when(md.getTables(any(), any(), any(), any())).thenReturn(tables);
        OracleMetadataReader reader = new OracleMetadataReader();

        assertThat(reader.listTableNames(conn, "APP")).containsExactly("##USER_TABLE");
    }
}
