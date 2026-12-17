package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.math.BigInteger;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.sql.Types;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlTask;

/** ETL reads go through the shared JDBC reader for driver-specific BIT encodings. */
class JdbcEtlSourceCursorTest {

    @Test
    void postgresBitTextIsDecodedInsteadOfLeakingAPgObject() throws Exception {
        ResultSet resultSet = resultSet("flags", Types.BIT, "bit", 4);
        when(resultSet.getString(1)).thenReturn("0101");

        JdbcEtlSourceCursor cursor = cursor(resultSet, DatabaseType.POSTGRESQL);

        assertThat(cursor.getObject(1)).isEqualTo(new BigInteger("5"));
    }

    @Test
    void mysqlTinyIntOneKeepsItsNumericValue() throws Exception {
        ResultSet resultSet = resultSet("status", Types.BIT, "BIT", 1);
        when(resultSet.getObject(1)).thenReturn(Boolean.TRUE);
        when(resultSet.getInt(1)).thenReturn(5);

        JdbcEtlSourceCursor cursor = cursor(resultSet, DatabaseType.MYSQL);

        assertThat(cursor.getObject(1)).isEqualTo(5);
    }

    private static JdbcEtlSourceCursor cursor(ResultSet resultSet, DatabaseType sourceType)
            throws Exception {
        return new JdbcEtlSourceCursor(mock(Statement.class), resultSet, new EtlTask(), false,
                sourceType);
    }

    private static ResultSet resultSet(String label, int jdbcType, String typeName, int precision)
            throws Exception {
        ResultSet resultSet = mock(ResultSet.class);
        ResultSetMetaData meta = mock(ResultSetMetaData.class);
        when(resultSet.getMetaData()).thenReturn(meta);
        when(meta.getColumnCount()).thenReturn(1);
        when(meta.getColumnLabel(1)).thenReturn(label);
        when(meta.getColumnType(1)).thenReturn(jdbcType);
        when(meta.getColumnTypeName(1)).thenReturn(typeName);
        when(meta.getPrecision(1)).thenReturn(precision);
        when(meta.getScale(1)).thenReturn(0);
        when(meta.isNullable(1)).thenReturn(ResultSetMetaData.columnNullable);
        return resultSet;
    }
}
