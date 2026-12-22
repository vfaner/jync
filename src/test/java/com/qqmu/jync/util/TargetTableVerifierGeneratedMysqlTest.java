package com.qqmu.jync.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Types;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;

/**
 * MySQL 8 reports {@code IS_GENERATEDCOLUMN=YES} for a column as ordinary as
 * {@code updated_at DATETIME DEFAULT CURRENT_TIMESTAMP} (the driver derives it from
 * {@code EXTRA LIKE '%GENERATED%'}, and the extra flag is {@code DEFAULT_GENERATED}). The
 * write filter must therefore read {@code information_schema} instead of the JDBC flag, or
 * that column would be silently dropped from every INSERT/UPDATE.
 */
class TargetTableVerifierGeneratedMysqlTest {

    @Test
    void mysqlGeneratedColumnsComeFromInformationSchemaNotTheJdbcFlag() throws Exception {
        Connection conn = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.prepareStatement(anyString())).thenReturn(ps);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getString(1)).thenReturn("total");

        assertThat(TargetTableVerifier.generatedColumnsByUpperName(conn, "db", "t",
                DatabaseType.MYSQL, false)).containsExactly("TOTAL");
        // The JDBC metadata path would have labelled DEFAULT_GENERATED columns generated.
        verify(conn, never()).getMetaData();
    }

    @Test
    void anUnreadableInformationSchemaDropsNoColumn() throws Exception {
        Connection conn = mock(Connection.class);
        when(conn.prepareStatement(anyString()))
                .thenThrow(new java.sql.SQLSyntaxErrorException("no GENERATION_EXPRESSION"));

        assertThat(TargetTableVerifier.generatedColumnsByUpperName(conn, "db", "t",
                DatabaseType.MYSQL, false)).isEmpty();
    }

    @Test
    void columnsSnapshotDoesNotTreatMysqlDefaultGeneratedAsGenerated() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData metaData = mock(DatabaseMetaData.class);
        ResultSet columns = mock(ResultSet.class);
        when(conn.getMetaData()).thenReturn(metaData);
        when(metaData.getColumns(org.mockito.ArgumentMatchers.eq("db"),
                org.mockito.ArgumentMatchers.isNull(),
                org.mockito.ArgumentMatchers.eq("t"),
                org.mockito.ArgumentMatchers.anyString())).thenReturn(columns);
        when(columns.next()).thenReturn(true, true, false);
        when(columns.getString("TABLE_NAME")).thenReturn("t", "t");
        when(columns.getString("COLUMN_NAME")).thenReturn("id", "created_at");
        when(columns.getInt("DATA_TYPE")).thenReturn(Types.BIGINT, Types.TIMESTAMP);
        when(columns.getInt("COLUMN_SIZE")).thenReturn(19, 19);
        when(columns.getString("TYPE_NAME")).thenReturn("BIGINT", "DATETIME");
        when(columns.getString("IS_NULLABLE")).thenReturn("NO", "YES");
        when(columns.getString("COLUMN_DEF")).thenReturn(null, "CURRENT_TIMESTAMP");
        when(columns.getString("IS_AUTOINCREMENT")).thenReturn("NO", "NO");
        // Connector/J's flag for a column with DEFAULT CURRENT_TIMESTAMP.
        when(columns.getString("IS_GENERATEDCOLUMN")).thenReturn("NO", "YES");
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet generated = mock(ResultSet.class);
        when(conn.prepareStatement(anyString())).thenReturn(ps);
        when(ps.executeQuery()).thenReturn(generated);
        when(generated.next()).thenReturn(false);

        Map<String, TargetTableVerifier.TargetColumnSnapshot> snapshot =
                TargetTableVerifier.columnsSnapshot(conn, "db", "t", DatabaseType.MYSQL, false);

        assertThat(snapshot.get("ID").generated()).isFalse();
        assertThat(snapshot.get("CREATED_AT").generated()).isFalse();
    }
}
