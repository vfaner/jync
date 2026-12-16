package com.qqmu.jync.service.iotdb;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import org.junit.jupiter.api.Test;

class IotdbJdbcSupportTest {

    @Test
    void acceptsTheMillisecondPrecisionJyncBinds() throws Exception {
        Connection conn = variables("TimestampPrecision", "ms");

        assertThatCode(() -> IotdbJdbcSupport.requireMillisecondPrecision(conn))
                .doesNotThrowAnyException();
    }

    @Test
    void rejectsMicrosecondPrecision() throws Exception {
        Connection conn = variables("TimestampPrecision", "us");

        assertThatThrownBy(() -> IotdbJdbcSupport.requireMillisecondPrecision(conn))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("timestamp_precision=us")
                .hasMessageContaining("ms");
    }

    @Test
    void rejectsNanosecondPrecision() throws Exception {
        Connection conn = variables("TimestampPrecision", "ns");

        assertThatThrownBy(() -> IotdbJdbcSupport.requireMillisecondPrecision(conn))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("timestamp_precision=ns");
    }

    @Test
    void fallsBackToTheServerClockWhenTimestampPrecisionIsAbsent() throws Exception {
        ResultSet vars = mock(ResultSet.class);
        when(vars.next()).thenReturn(true, false);
        when(vars.getString(1)).thenReturn("ClusterName");
        when(vars.getString(2)).thenReturn("defaultCluster");
        ResultSet now = mock(ResultSet.class);
        when(now.next()).thenReturn(true);
        when(now.getLong(1)).thenReturn(System.currentTimeMillis());
        when(now.wasNull()).thenReturn(false);
        Statement statement = mock(Statement.class);
        when(statement.executeQuery("SHOW VARIABLES")).thenReturn(vars);
        when(statement.executeQuery(
                "SELECT now() FROM information_schema.databases LIMIT 1")).thenReturn(now);
        Connection conn = mock(Connection.class);
        when(conn.createStatement()).thenReturn(statement);

        assertThatCode(() -> IotdbJdbcSupport.requireMillisecondPrecision(conn))
                .doesNotThrowAnyException();
    }

    @Test
    void fallsBackToTheServerClockWhenShowVariablesNeedsSystemPrivilege() throws Exception {
        Connection conn = nowFallback(new SQLException("Access Denied: need SYSTEM", "803"),
                System.currentTimeMillis(), null);

        assertThatCode(() -> IotdbJdbcSupport.requireMillisecondPrecision(conn))
                .doesNotThrowAnyException();
    }

    @Test
    void microsecondPrecisionIsRejectedThroughTheNowFallback() throws Exception {
        Connection conn = nowFallback(new SQLException("Access Denied: need SYSTEM", "803"),
                System.currentTimeMillis() * 1000L, null);

        assertThatThrownBy(() -> IotdbJdbcSupport.requireMillisecondPrecision(conn))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("timestamp_precision=us");
    }

    @Test
    void failsClosedWhenBothPrecisionProbesFail() throws Exception {
        Connection conn = nowFallback(new SQLException("Access Denied: need SYSTEM", "803"),
                null, new SQLException("now() probe failed", "HY000"));

        assertThatThrownBy(() -> IotdbJdbcSupport.requireMillisecondPrecision(conn))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("now() probe failed");
    }

    private static Connection variables(String name, String value) throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true, false);
        when(rs.getString(1)).thenReturn(name);
        when(rs.getString(2)).thenReturn(value);
        Statement statement = mock(Statement.class);
        when(statement.executeQuery("SHOW VARIABLES")).thenReturn(rs);
        Connection conn = mock(Connection.class);
        when(conn.createStatement()).thenReturn(statement);
        return conn;
    }

    private static Connection nowFallback(SQLException showFailure, Long nowValue,
                                          SQLException nowFailure) throws Exception {
        Statement statement = mock(Statement.class);
        if (showFailure != null) {
            when(statement.executeQuery("SHOW VARIABLES")).thenThrow(showFailure);
        }
        ResultSet now = mock(ResultSet.class);
        when(now.next()).thenReturn(true);
        if (nowFailure != null) {
            when(statement.executeQuery(
                    "SELECT now() FROM information_schema.databases LIMIT 1"))
                    .thenThrow(nowFailure);
        } else {
            when(now.getLong(1)).thenReturn(nowValue);
            when(now.wasNull()).thenReturn(false);
            when(statement.executeQuery(
                    "SELECT now() FROM information_schema.databases LIMIT 1"))
                    .thenReturn(now);
        }
        Connection conn = mock(Connection.class);
        when(conn.createStatement()).thenReturn(statement);
        return conn;
    }
}
