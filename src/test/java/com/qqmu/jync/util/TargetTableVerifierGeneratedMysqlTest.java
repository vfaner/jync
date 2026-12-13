package com.qqmu.jync.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;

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
}
