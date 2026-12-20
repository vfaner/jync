package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class CdcConnectionLivenessTest {

    @AfterEach
    void resetOverride() {
        CdcConnectionLiveness.clearIdleProbeForTest();
    }

    @Test
    void recentUseSkipsTheProbeOnTheHotPath() throws Exception {
        Connection connection = mock(Connection.class);
        when(connection.isClosed()).thenReturn(false);
        when(connection.isValid(anyInt())).thenReturn(false);

        long now = System.nanoTime();
        assertThat(CdcConnectionLiveness.isUsable(connection, now, now)).isTrue();
        verify(connection, never()).isValid(anyInt());
    }

    @Test
    void anIdleConnectionReportedInvalidIsReplaced() throws Exception {
        CdcConnectionLiveness.setIdleProbeMsForTest(0L);
        Connection connection = mock(Connection.class);
        when(connection.isClosed()).thenReturn(false);
        when(connection.isValid(anyInt())).thenReturn(false);

        assertThat(CdcConnectionLiveness.isUsable(connection, 0L, System.nanoTime()))
                .isFalse();
    }

    @Test
    void anIdleConnectionThatPassesTheProbeIsReused() throws Exception {
        CdcConnectionLiveness.setIdleProbeMsForTest(0L);
        Connection connection = mock(Connection.class);
        when(connection.isClosed()).thenReturn(false);
        when(connection.isValid(anyInt())).thenReturn(true);

        assertThat(CdcConnectionLiveness.isUsable(connection, 0L, System.nanoTime()))
                .isTrue();
    }

    @Test
    void aProbeThatThrowsMeansTheHandleIsBroken() throws Exception {
        CdcConnectionLiveness.setIdleProbeMsForTest(0L);
        Connection connection = mock(Connection.class);
        when(connection.isClosed()).thenReturn(false);
        when(connection.isValid(anyInt())).thenThrow(new SQLException("gone"));

        assertThat(CdcConnectionLiveness.isUsable(connection, 0L, System.nanoTime()))
                .isFalse();
    }

    @Test
    void aDriverWithoutValidationKeepsTheConnection() throws Exception {
        CdcConnectionLiveness.setIdleProbeMsForTest(0L);
        Connection connection = mock(Connection.class);
        when(connection.isClosed()).thenReturn(false);
        when(connection.isValid(anyInt()))
                .thenThrow(new SQLFeatureNotSupportedException("not supported"));

        assertThat(CdcConnectionLiveness.isUsable(connection, 0L, System.nanoTime()))
                .isTrue();
    }

    @Test
    void aClosedConnectionIsNeverReused() throws Exception {
        Connection connection = mock(Connection.class);
        when(connection.isClosed()).thenReturn(true);

        assertThat(CdcConnectionLiveness.isUsable(connection, System.nanoTime(),
                System.nanoTime())).isFalse();
    }

    @Test
    void aNegativeOverrideDisablesProbing() throws Exception {
        CdcConnectionLiveness.setIdleProbeMsForTest(-1L);
        Connection connection = mock(Connection.class);
        when(connection.isClosed()).thenReturn(false);
        when(connection.isValid(anyInt())).thenReturn(false);

        assertThat(CdcConnectionLiveness.isUsable(connection, 0L, System.nanoTime()))
                .isTrue();
    }
}
