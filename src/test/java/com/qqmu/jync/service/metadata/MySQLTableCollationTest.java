package com.qqmu.jync.service.metadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Map;

import org.junit.jupiter.api.Test;

/**
 * MySQL 表级字符集/校对规则：自动建表要继承源表，而不是固定 utf8mb4。
 */
class MySQLTableCollationTest {

    @Test
    void collationsComeFromInformationSchemaWithAnExactAndCaseFoldedKey() throws Exception {
        Connection conn = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.prepareStatement(anyString())).thenReturn(ps);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.next()).thenReturn(true, true, false);
        when(rs.getString(1)).thenReturn("STUDENT", "orders");
        when(rs.getString(2)).thenReturn("utf8mb4_general_ci", "gbk_chinese_ci");

        Map<String, String> collations = MySQLMetadataReader.readTableCollations(conn, "school");

        assertThat(collations).containsEntry("STUDENT", "utf8mb4_general_ci")
                .containsEntry("student", "utf8mb4_general_ci")
                .containsEntry("orders", "gbk_chinese_ci");
    }

    @Test
    void theCacheKeyIsNotSentAsTheInformationSchemaName() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData meta = mock(DatabaseMetaData.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.getCatalog()).thenReturn("school");
        when(conn.getMetaData()).thenReturn(meta);
        when(meta.getURL()).thenReturn("jdbc:mysql://db.example:3306/school");
        when(conn.prepareStatement(anyString())).thenReturn(ps);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getString(1)).thenReturn("ORDERS");
        when(rs.getString(2)).thenReturn("utf8mb4_general_ci");

        Map<String, String> collations = new MySQLMetadataReader().collationsFor(conn, "school");

        assertThat(collations).containsEntry("ORDERS", "utf8mb4_general_ci");
        verify(ps).setString(1, "school");
    }

    @Test
    void aTableCreatedAfterTheCachedSchemaReadTriggersARefresh() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData meta = mock(DatabaseMetaData.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet first = mock(ResultSet.class);
        ResultSet second = mock(ResultSet.class);
        when(conn.getCatalog()).thenReturn("school");
        when(conn.getMetaData()).thenReturn(meta);
        when(meta.getURL()).thenReturn("jdbc:mysql://db.example:3306/school");
        when(conn.prepareStatement(anyString())).thenReturn(ps);
        when(ps.executeQuery()).thenReturn(first, second);
        when(first.next()).thenReturn(true, false);
        when(first.getString(1)).thenReturn("OLD_TABLE");
        when(first.getString(2)).thenReturn("utf8mb4_general_ci");
        when(second.next()).thenReturn(true, true, false);
        when(second.getString(1)).thenReturn("OLD_TABLE", "NEW_TABLE");
        when(second.getString(2)).thenReturn("utf8mb4_general_ci", "utf8mb4_0900_ai_ci");

        MySQLMetadataReader reader = new MySQLMetadataReader();
        assertThat(reader.collationsFor(conn, "school"))
                .containsEntry("OLD_TABLE", "utf8mb4_general_ci");
        assertThat(reader.resolveTableCollation(conn, "school", "new_table"))
                .isEqualTo("utf8mb4_0900_ai_ci");
        verify(conn, org.mockito.Mockito.times(2)).prepareStatement(anyString());
    }

    @Test
    void theCharsetIsTheCollationPrefix() {
        assertThat(MySQLMetadataReader.charsetOf("utf8mb4_0900_ai_ci")).isEqualTo("utf8mb4");
        assertThat(MySQLMetadataReader.charsetOf("gbk_chinese_ci")).isEqualTo("gbk");
        assertThat(MySQLMetadataReader.charsetOf("binary")).isEqualTo("binary");
    }

    @Test
    void columnCollationsComeFromInformationSchemaPerTableAndColumn() throws Exception {
        Connection conn = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.prepareStatement(anyString())).thenReturn(ps);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.next()).thenReturn(true, true, false);
        when(rs.getString(1)).thenReturn("ORDERS", "orders");
        when(rs.getString(2)).thenReturn("code", "note");
        when(rs.getString(3)).thenReturn("utf8mb4", "utf8mb4");
        when(rs.getString(4)).thenReturn("utf8mb4_bin", "utf8mb4_general_ci");

        Map<String, Map<String, MySQLMetadataReader.ColumnCollation>> columns =
                MySQLMetadataReader.readColumnCollations(conn, "school");

        assertThat(columns.get("ORDERS")).containsEntry("CODE",
                new MySQLMetadataReader.ColumnCollation("utf8mb4", "utf8mb4_bin"));
        assertThat(columns.get("orders")).containsEntry("NOTE",
                new MySQLMetadataReader.ColumnCollation("utf8mb4", "utf8mb4_general_ci"));
    }

    @Test
    void aSourceWithoutInformationSchemaKeepsTheReadAlive() throws Exception {
        Connection conn = mock(Connection.class);
        when(conn.prepareStatement(anyString())).thenThrow(new SQLException("denied"));

        assertThat(MySQLMetadataReader.readTableCollations(conn, "school")).isEmpty();
    }
}
