package com.qqmu.jync.service.iotdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class IotdbJdbcSupportTest {

    @AfterEach
    void clearCache() {
        IotdbJdbcSupport.clearPrecisionCache();
    }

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

    @Test
    void remembersAnAcceptedProbeForTheSameJdbcUrl() throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true, false);
        when(rs.getString(1)).thenReturn("TimestampPrecision");
        when(rs.getString(2)).thenReturn("ms");
        Statement statement = mock(Statement.class);
        when(statement.executeQuery("SHOW VARIABLES")).thenReturn(rs);
        Connection conn = withUrl("jdbc:iotdb://db:6667/app?sql_dialect=table", statement);

        IotdbJdbcSupport.requireMillisecondPrecision(conn);
        IotdbJdbcSupport.requireMillisecondPrecision(conn);

        verify(statement, times(1)).executeQuery("SHOW VARIABLES");
    }

    @Test
    void doesNotCacheARejectedPrecisionSoAFixedServerRecovers() throws Exception {
        ResultSet micro = mock(ResultSet.class);
        when(micro.next()).thenReturn(true, false);
        when(micro.getString(1)).thenReturn("TimestampPrecision");
        when(micro.getString(2)).thenReturn("us");
        ResultSet millis = mock(ResultSet.class);
        when(millis.next()).thenReturn(true, false);
        when(millis.getString(1)).thenReturn("TimestampPrecision");
        when(millis.getString(2)).thenReturn("ms");
        Statement statement = mock(Statement.class);
        when(statement.executeQuery("SHOW VARIABLES")).thenReturn(micro, millis);
        Connection conn = withUrl("jdbc:iotdb://db:6667/app?sql_dialect=table", statement);

        assertThatThrownBy(() -> IotdbJdbcSupport.requireMillisecondPrecision(conn))
                .isInstanceOf(SQLException.class);
        assertThatCode(() -> IotdbJdbcSupport.requireMillisecondPrecision(conn))
                .doesNotThrowAnyException();
        verify(statement, times(2)).executeQuery("SHOW VARIABLES");
    }

    @Test
    void validationQueryFailsWhenTheServerReturnsNoRow() throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(false);
        Statement statement = mock(Statement.class);
        when(statement.executeQuery(IotdbJdbcSupport.VALIDATION_QUERY)).thenReturn(rs);
        Connection conn = mock(Connection.class);
        when(conn.createStatement()).thenReturn(statement);

        assertThatThrownBy(() -> IotdbJdbcSupport.validateConnection(conn, 5))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("validation");
    }

    @Test
    void validationQueryAcceptsARow() throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true);
        Statement statement = mock(Statement.class);
        when(statement.executeQuery(IotdbJdbcSupport.VALIDATION_QUERY)).thenReturn(rs);
        Connection conn = mock(Connection.class);
        when(conn.createStatement()).thenReturn(statement);

        assertThatCode(() -> IotdbJdbcSupport.validateConnection(conn, 5))
                .doesNotThrowAnyException();
        verify(statement).setQueryTimeout(5);
    }

    @Test
    void inlinesBoundValuesAndLeavesPlaceholdersInsideQuotesAlone() throws Exception {
        String sql = "SELECT \'?\' FROM \"t?\" WHERE \"time\" > ? AND \"site\" = ?"
                + " AND \"val\" > ?";

        String inlined = IotdbJdbcSupport.inlineParameters(sql, List.of(
                Timestamp.valueOf("2026-01-02 00:00:00"), "a'b", 5L));

        assertThat(inlined).isEqualTo("SELECT \'?\' FROM \"t?\" WHERE \"time\" >"
                + " 2026-01-02T00:00:00 AND \"site\" = \'a\'\'b\' AND \"val\" > 5");
    }

    @Test
    void inlineParametersKeepsPlaceholdersAlignedAfterBackslashBeforeQuote() throws Exception {
        String inlined = IotdbJdbcSupport.inlineParameters(
                "SELECT * FROM t WHERE \"s\" = ? AND \"n\" = ?",
                List.of("a\\'b", 7L));
        assertThat(inlined).isEqualTo(
                "SELECT * FROM t WHERE \"s\" = 'a\\''b' AND \"n\" = 7");
    }

    @Test
    void rejectsAParameterCountMismatch() {
        assertThatThrownBy(() -> IotdbJdbcSupport.inlineParameters(
                "SELECT * FROM t WHERE a = ?", List.of()))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("placeholder");
        assertThatThrownBy(() -> IotdbJdbcSupport.inlineParameters(
                "SELECT * FROM t", List.of("x")))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("does not match");
    }

    private static Connection withUrl(String url, Statement statement) throws Exception {
        DatabaseMetaData meta = mock(DatabaseMetaData.class);
        when(meta.getURL()).thenReturn(url);
        Connection conn = mock(Connection.class);
        when(conn.getMetaData()).thenReturn(meta);
        when(conn.createStatement()).thenReturn(statement);
        return conn;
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
