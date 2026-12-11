package com.qqmu.jync.service.metadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Map;

import org.junit.jupiter.api.Test;

/**
 * MySQL 5.7 源的表注释：Connector/J 不回填 getTables().REMARKS，回落到
 * information_schema.TABLES.TABLE_COMMENT（Gitee #IL270F）。
 */
class MySQLTableCommentFallbackTest {

    @Test
    void commentsComeFromInformationSchemaWithAnExactAndCaseFoldedKey() throws Exception {
        Connection conn = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.prepareStatement(anyString())).thenReturn(ps);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.next()).thenReturn(true, true, false);
        when(rs.getString(1)).thenReturn("STUDENT", "orders");
        when(rs.getString(2)).thenReturn("学生表", "订单主表");

        Map<String, String> comments = MySQLMetadataReader.readTableComments(conn, "school");

        assertThat(comments).containsEntry("STUDENT", "学生表")
                .containsEntry("student", "学生表")
                .containsEntry("orders", "订单主表");
    }

    @Test
    void aSourceWithoutInformationSchemaKeepsTheReadAlive() throws Exception {
        Connection conn = mock(Connection.class);
        when(conn.prepareStatement(anyString())).thenThrow(new SQLException("denied"));

        assertThat(MySQLMetadataReader.readTableComments(conn, "school")).isEmpty();
    }
}
