package com.qqmu.jync.service.sync;

import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.sql.PreparedStatement;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

/**
 * SQL Server presets run with {@code sendStringParametersAsUnicode=false} (so varchar
 * predicates keep their index seeks). A string bound through {@code setObject} would then
 * be encoded in the server collation's codepage and silently replace characters outside it
 * (emoji, rare CJK on a Latin collation). NVARCHAR/NCHAR targets must bind through
 * {@code setNString}; VARCHAR targets keep the codepage binding.
 */
class JdbcRowMapperUnicodeBindTest {

    private final PreparedStatement ps = mock(PreparedStatement.class);

    private void bind(String value, int targetJdbcType) throws Exception {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("c", value);
        Map<String, Integer> types = new LinkedHashMap<>();
        types.put("c", targetJdbcType);
        JdbcRowMapper.bind(ps, row, List.of("c"), types);
    }

    @Test
    void nvarcharTargetsBindAsNString() throws Exception {
        String text = "宝宝😀";
        bind(text, Types.NVARCHAR);
        verify(ps).setNString(1, text);
    }

    @Test
    void ncharAndLongNvarcharTargetsBindAsNString() throws Exception {
        bind("x", Types.NCHAR);
        verify(ps).setNString(1, "x");
        bind("y", Types.LONGNVARCHAR);
        verify(ps).setNString(1, "y");
    }

    @Test
    void varcharTargetsKeepTheCodepageBinding() throws Exception {
        bind("abc", Types.VARCHAR);
        verify(ps).setObject(1, "abc");
        verify(ps, never()).setNString(anyInt(), org.mockito.ArgumentMatchers.anyString());
    }

    @Test
    void keysetParameterWithNonAsciiTextUsesNStringOnSqlServer() throws Exception {
        java.sql.PreparedStatement ps = org.mockito.Mockito.mock(
                java.sql.PreparedStatement.class);
        com.qqmu.jync.service.converter.SqlServerDialect dialect =
                new com.qqmu.jync.service.converter.SqlServerDialect();
        String boundary = "客户-😀-尾";
        JdbcRowMapper.bindParameter(ps, 1, boundary, dialect);
        org.mockito.Mockito.verify(ps).setNString(1, boundary);
        org.mockito.Mockito.verify(ps, org.mockito.Mockito.never())
                .setObject(org.mockito.ArgumentMatchers.anyInt(),
                        org.mockito.ArgumentMatchers.any());
    }

    @Test
    void asciiKeysetParameterKeepsTheVarcharFastPathOnSqlServer() throws Exception {
        java.sql.PreparedStatement ps = org.mockito.Mockito.mock(
                java.sql.PreparedStatement.class);
        JdbcRowMapper.bindParameter(ps, 1, "order-001",
                new com.qqmu.jync.service.converter.SqlServerDialect());
        org.mockito.Mockito.verify(ps).setObject(1, "order-001");
        org.mockito.Mockito.verify(ps, org.mockito.Mockito.never())
                .setNString(org.mockito.ArgumentMatchers.anyInt(),
                        org.mockito.ArgumentMatchers.anyString());
    }
}
