package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import org.junit.jupiter.api.Test;

/**
 * Oracle archive discovery, continuity preflight and continuous floor. The preflight must
 * turn Oracle's bare ORA-01291 into an exact thread/sequence/SCN verdict, and the floor
 * must stop at the last archive gap instead of reporting a stale pre-gap FIRST_CHANGE#.
 */
class OracleLogMinerDialectTest {

    private record Archive(String name, int thread, long sequence, long first, long next) {
    }

    private record Redo(int group, String member, int thread, long sequence, long first) {
    }

    private static ResultSet rows(Object[][] data, Class<?>... columnTypes) throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        Boolean[] nexts = new Boolean[data.length + 1];
        java.util.Arrays.fill(nexts, 0, data.length, Boolean.TRUE);
        nexts[data.length] = Boolean.FALSE;
        when(rs.next()).thenReturn(nexts[0], java.util.Arrays.copyOfRange(nexts, 1, nexts.length));
        for (int col = 0; col < columnTypes.length; col++) {
            Class<?> type = columnTypes[col];
            Object[] values = new Object[data.length];
            for (int row = 0; row < data.length; row++) {
                values[row] = data[row][col];
            }
            if (type == String.class) {
                String[] first = new String[]{(String) values[0]};
                if (values.length > 1) {
                    when(rs.getString(col + 1)).thenReturn((String) values[0],
                            java.util.Arrays.copyOfRange(
                                    java.util.Arrays.stream(values).map(v -> (String) v)
                                            .toArray(String[]::new), 1, values.length));
                } else {
                    when(rs.getString(col + 1)).thenReturn((String) values[0]);
                }
            } else if (type == Integer.class) {
                Integer[] ints = new Integer[values.length];
                for (int i = 0; i < values.length; i++) {
                    ints[i] = ((Number) values[i]).intValue();
                }
                when(rs.getInt(col + 1)).thenReturn(ints[0],
                        java.util.Arrays.copyOfRange(ints, 1, ints.length));
            } else {
                Long[] longs = new Long[values.length];
                for (int i = 0; i < values.length; i++) {
                    longs[i] = ((Number) values[i]).longValue();
                }
                when(rs.getLong(col + 1)).thenReturn(longs[0],
                        java.util.Arrays.copyOfRange(longs, 1, longs.length));
            }
        }
        return rs;
    }

    private record ConnFixture(Connection conn, PreparedStatement archivePs, Statement st,
                               ResultSet archiveRs, ResultSet redoRs) {
    }

    private static ConnFixture fixture(Archive[] archives, Redo[] redo) throws SQLException {
        Connection conn = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        Statement st = mock(Statement.class);
        when(conn.prepareStatement(LogMinerSession.Q_ARCHIVED_LOGS_SINCE)).thenReturn(ps);
        Object[][] archiveRows = new Object[archives.length][];
        for (int i = 0; i < archives.length; i++) {
            Archive a = archives[i];
            archiveRows[i] = new Object[]{a.name(), a.thread(), a.sequence(), a.first(),
                    a.next(), 1};
        }
        ResultSet archiveRs = archiveRows.length == 0 ? emptyRows()
                : rows(archiveRows, String.class, Integer.class, Long.class, Long.class,
                        Long.class, Integer.class);
        when(ps.executeQuery()).thenReturn(archiveRs);
        Object[][] redoRows = new Object[redo.length][];
        for (int i = 0; i < redo.length; i++) {
            Redo r = redo[i];
            redoRows[i] = new Object[]{r.group(), r.member(), r.thread(), r.sequence(), r.first()};
        }
        ResultSet redoRs = redoRows.length == 0 ? emptyRows()
                : rows(redoRows, Integer.class, String.class, Integer.class, Long.class,
                        Long.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(LogMinerSession.Q_CURRENT_REDO_MEMBERS)).thenReturn(redoRs);
        return new ConnFixture(conn, ps, st, archiveRs, redoRs);
    }

    private static ResultSet emptyRows() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(false);
        return rs;
    }

    @Test
    void oldestContinuousFloorStopsAtTheLastArchiveGap() throws SQLException {
        Connection conn = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        Statement st = mock(Statement.class);
        when(conn.prepareStatement(LogMinerSession.Q_ARCHIVED_LOGS_SINCE)).thenReturn(ps);
        when(conn.createStatement()).thenReturn(st);

        ResultSet archiveRs = rows(new Object[][]{
                {"/arch/1.log", 1, 1L, 100L, 200L, 1},
                {"/arch/3.log", 1, 3L, 300L, 400L, 1}
        }, String.class, Integer.class, Long.class, Long.class, Long.class, Integer.class);
        when(ps.executeQuery()).thenReturn(archiveRs);
        ResultSet redoRs = rows(new Object[][]{
                {1, "/redo/current.log", 1, 4L, 400L}
        }, Integer.class, String.class, Integer.class, Long.class, Long.class);
        when(st.executeQuery(LogMinerSession.Q_CURRENT_REDO_MEMBERS)).thenReturn(redoRs);

        assertThat(OracleLogMinerDialect.INSTANCE.oldestMineableScn(conn))
                .as("the chain after the 200..300 gap starts at 300, not the stale 100")
                .isEqualTo(300L);
        verify(ps).setLong(1, 0L);
        verify(ps).setLong(2, Long.MAX_VALUE);
    }

    @Test
    void noLogsMeansUnknownFloorNotZero() throws SQLException {
        ConnFixture fx = fixture(new Archive[0], new Redo[0]);
        assertThat(OracleLogMinerDialect.INSTANCE.oldestMineableScn(fx.conn())).isNull();
    }

    @Test
    void queryFailuresReachTheCaller() throws SQLException {
        Connection conn = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        when(conn.prepareStatement(LogMinerSession.Q_ARCHIVED_LOGS_SINCE)).thenThrow(
                new SQLException("ORA-00942"));
        assertThatThrownBy(() -> OracleLogMinerDialect.INSTANCE.oldestMineableScn(conn))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("ORA-00942");
    }

    @Test
    void archiveCoverageChecksArchivedAndCurrentRedoInCurrentIncarnation() throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("FIRST_CHANGE#"))).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getLong(1)).thenReturn(1L);

        assertThat(OracleLogMinerDialect.INSTANCE.archiveCovers(conn, 1_000L)).isTrue();
        verify(conn.createStatement(), org.mockito.Mockito.atLeastOnce())
                .executeQuery(contains("V$ARCHIVED_LOG"));
        verify(conn.createStatement(), org.mockito.Mockito.atLeastOnce())
                .executeQuery(contains("V$LOG"));
        verify(conn.createStatement(), org.mockito.Mockito.atLeastOnce())
                .executeQuery(contains("STANDBY_DEST"));
        verify(conn.createStatement(), org.mockito.Mockito.atLeastOnce())
                .executeQuery(contains("RESETLOGS_CHANGE#"));
        verify(conn.createStatement(), org.mockito.Mockito.atLeastOnce())
                .executeQuery(contains("CURRENT_SCN FROM V$DATABASE) >= 1000"));
    }

    @Test
    void continuousChainPassesPreflight() throws SQLException {
        ConnFixture fx = fixture(new Archive[]{
                new Archive("/arch/1.log", 1, 1L, 100L, 200L),
                new Archive("/arch/2.log", 1, 2L, 200L, 300L)
        }, new Redo[]{new Redo(1, "/redo/current.log", 1, 3L, 300L)});

        MiningDialect.ArchiveSelection selection =
                OracleLogMinerDialect.INSTANCE.selectArchiveLogs(fx.conn(), 150L, 350L);

        assertThat(selection.logfiles()).containsExactly("/arch/1.log", "/arch/2.log",
                "/redo/current.log");
    }

    @Test
    void anInactiveRacThreadMayEndBeforeCurrentHighWater() throws SQLException {
        ConnFixture fx = fixture(new Archive[]{
                new Archive("/arch/t1-1.log", 1, 10L, 100L, 300L),
                new Archive("/arch/t2-1.log", 2, 20L, 120L, 450L)
        }, new Redo[]{new Redo(1, "/redo/t1-current.log", 1, 11L, 300L)});

        MiningDialect.ArchiveSelection selection =
                OracleLogMinerDialect.INSTANCE.selectArchiveLogs(fx.conn(), 150L, 500L);

        assertThat(selection.logfiles()).contains("/arch/t1-1.log", "/arch/t2-1.log",
                "/redo/t1-current.log");
    }

    @Test
    void aMiddleGapIsReportedAsPurgedWithExactThreadSequenceAndScn() throws SQLException {
        ConnFixture fx = fixture(new Archive[]{
                new Archive("/arch/1.log", 1, 1L, 100L, 200L),
                new Archive("/arch/3.log", 1, 3L, 300L, 400L)
        }, new Redo[]{new Redo(1, "/redo/current.log", 1, 4L, 400L)});

        assertThatThrownBy(
                () -> OracleLogMinerDialect.INSTANCE.selectArchiveLogs(fx.conn(), 150L, 500L))
                .isInstanceOf(LogMinerSession.ArchiveCoverageException.class)
                .hasMessageContaining("No archived or online redo logs cover SCN 200")
                .hasMessageContaining("thread 1")
                .hasMessageContaining("sequence 3")
                .hasMessageContaining("oldest continuous redo starts at SCN 300");
        assertThat(CdcFailureClassifier.classify(new SQLException(
                "No archived or online redo logs cover SCN 200 between mining start SCN 150"
                        + " and current SCN 500")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
    }

    @Test
    void activeTransactionFloorCanBeNarrowedToTrackedTablesAndFallsBackOnFailure()
            throws SQLException {
        Connection conn = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.prepareStatement(contains("V$LOCK"))).thenReturn(ps);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getLong(1)).thenReturn(700L);
        LogMinerSession.ContentsFilter filter =
                new LogMinerSession.ContentsFilter("APP", List.of("ORDERS"));

        assertThat(OracleLogMinerDialect.INSTANCE.oldestActiveTransactionScn(conn, filter))
                .isEqualTo(700L);
        verify(ps).setString(1, "APP");
        verify(ps).setString(2, "ORDERS");

        Connection failing = mock(Connection.class);
        when(failing.prepareStatement(anyString())).thenThrow(new SQLException("ORA-00942"));
        Statement st = mock(Statement.class);
        ResultSet fallback = mock(ResultSet.class);
        when(failing.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("V$TRANSACTION"))).thenReturn(fallback);
        when(fallback.next()).thenReturn(true);
        when(fallback.getLong(1)).thenReturn(800L);
        assertThat(OracleLogMinerDialect.INSTANCE.oldestActiveTransactionScn(failing, filter))
                .as("a missing V$LOCK grant must fall back to the all-transaction floor")
                .isEqualTo(800L);
    }
}
