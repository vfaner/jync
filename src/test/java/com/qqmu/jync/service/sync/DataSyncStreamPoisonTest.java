package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.service.iotdb.IotdbJdbcSupport;

/**
 * The field incident: a streaming read died mid-row, the shared cycle connection kept the
 * driver's streaming state, and every following table on that connection failed with
 * "Streaming result set ... still active". The retry classifier must treat that wording as
 * retryable, and the chunk retry must quarantine the poisoned connection.
 */
class DataSyncStreamPoisonTest {

    @Test
    void aStreamingResultSetActiveFailureIsRetryableOnFreshConnections() {
        assertThat(DataSyncService.isRetryableCopyFailure(new SQLException(
                "Streaming result set com.mysql.cj.protocol.a.result.ResultsetRowsStreaming"
                        + "@34c2c5eb is still active. No statements may be issued when any"
                        + " streaming result sets are open")))
                .isTrue();
    }

    @Test
    void stopAndLeaseSignalsStayNonRetryable() {
        assertThat(DataSyncService.isRetryableCopyFailure(
                new StopRequestedException("stop"))).isFalse();
        assertThat(DataSyncService.isRetryableCopyFailure(
                new LockLostException("lease"))).isFalse();
    }

    @Test
    void quarantineClosesAConnectionThatFailsTheProbe() throws Exception {
        Connection conn = mock(Connection.class);
        when(conn.isClosed()).thenReturn(false);
        when(conn.isValid(2)).thenReturn(false);

        DataSyncService.quarantineIfUnusable(conn);

        verify(conn).close();
    }

    @Test
    void quarantineClosesWhenTheProbeItselfThrows() throws Exception {
        Connection conn = mock(Connection.class);
        when(conn.isClosed()).thenReturn(false);
        when(conn.isValid(2)).thenThrow(
                new SQLException("Streaming result set is still active"));

        DataSyncService.quarantineIfUnusable(conn);

        verify(conn).close();
    }

    @Test
    void quarantineLeavesAHealthyConnectionAlone() throws Exception {
        Connection conn = mock(Connection.class);
        when(conn.isClosed()).thenReturn(false);
        when(conn.isValid(2)).thenReturn(true);

        DataSyncService.quarantineIfUnusable(conn);

        verify(conn, never()).close();
    }

    @Test
    void quarantineRunsTheRealProbeForAnIotdbConnectionWhoseIsValidIsLocalOnly()
            throws Exception {
        Connection conn = mock(Connection.class);
        when(conn.isClosed()).thenReturn(false);
        when(conn.isValid(2)).thenReturn(true);
        DatabaseMetaData meta = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(meta);
        when(meta.getURL()).thenReturn("jdbc:iotdb://db:6667/app?sql_dialect=table");
        Statement statement = mock(Statement.class);
        when(conn.createStatement()).thenReturn(statement);
        ResultSet rows = mock(ResultSet.class);
        when(statement.executeQuery(IotdbJdbcSupport.VALIDATION_QUERY)).thenReturn(rows);
        when(rows.next()).thenReturn(true);

        DataSyncService.quarantineIfUnusable(conn);

        verify(statement).executeQuery(IotdbJdbcSupport.VALIDATION_QUERY);
        verify(conn, never()).close();
    }

    @Test
    void quarantineClosesAnIotdbConnectionThatFailsTheRealProbe() throws Exception {
        Connection conn = mock(Connection.class);
        when(conn.isClosed()).thenReturn(false);
        when(conn.isValid(2)).thenReturn(true);
        DatabaseMetaData meta = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(meta);
        when(meta.getURL()).thenReturn("jdbc:iotdb://db:6667/app?sql_dialect=table");
        Statement statement = mock(Statement.class);
        when(conn.createStatement()).thenReturn(statement);
        ResultSet rows = mock(ResultSet.class);
        when(statement.executeQuery(IotdbJdbcSupport.VALIDATION_QUERY)).thenReturn(rows);
        when(rows.next()).thenReturn(false);

        DataSyncService.quarantineIfUnusable(conn);

        verify(conn).close();
    }

    @Test
    void quarantineIgnoresBorrowedConnectionsTheRetryAlreadyCloses() throws Exception {
        DataSyncService.quarantineIfUnusable(null);
        // no exception, nothing to verify: the borrowed pair is closed by the retry finally
    }
}
