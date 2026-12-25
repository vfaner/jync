package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

/**
 * LogMinerSession open-sequence and RS_ID continuation-merge tests. All JDBC is mocked —
 * the real ARCHIVELOG pipeline is covered by Task 7 ITs.
 */
class LogMinerSessionTest {

    /** One V$ARCHIVED_LOG row: the file, its identity and its SCN span. */
    private record Archived(String name, int thread, long sequence, long firstChange,
                            long nextChange) {
        Archived(String name, int thread, long sequence) {
            // Plain fixtures describe a file that covers every test range; range-specific
            // tests use the five-argument constructor.
            this(name, thread, sequence, 0L, Long.MAX_VALUE / 4);
        }
    }

    /** One V$LOGFILE/V$LOG row for a CURRENT redo group. */
    private record Redo(int group, String member, int thread, long sequence,
                        long firstChange) {
        Redo(int group, String member, int thread, long sequence) {
            this(group, member, thread, sequence, 0L);
        }
    }

    /**
     * Wire a mock connection that answers: CURRENT_SCN, archived-log list (bind?), current
     * redo members, and the V$LOGMNR_CONTENTS cursor. Returns the cursor so tests can drive
     * nextBatch.
     */
    private static final class Fixture {
        final Connection conn = mock(Connection.class);
        final DatabaseMetaData meta = mock(DatabaseMetaData.class);
        final Statement st = mock(Statement.class);
        final PreparedStatement cursor = mock(PreparedStatement.class);
        final PreparedStatement archivePs = mock(PreparedStatement.class);
        final ResultSet rows = mock(ResultSet.class);
        final ResultSet scnRs = mock(ResultSet.class);
        final ResultSet archiveRs = mock(ResultSet.class);
        final ResultSet redoRs = mock(ResultSet.class);

        Fixture(long currentScn, String[] archivedLogs, String[] redoMembers) throws SQLException {
            this(currentScn, archivedLogs, redoMembers, 23);
        }

        Fixture(long currentScn, String[] archivedLogs, String[] redoMembers,
                int databaseMajorVersion) throws SQLException {
            this(currentScn, archived(archivedLogs), redo(redoMembers), databaseMajorVersion);
        }

        Fixture(long currentScn, Archived[] archivedLogs, Redo[] redoMembers)
                throws SQLException {
            this(currentScn, archivedLogs, redoMembers, 23);
        }

        Fixture(long currentScn, Archived[] archivedLogs, Redo[] redoMembers,
                int databaseMajorVersion) throws SQLException {
            when(conn.getMetaData()).thenReturn(meta);
            when(meta.getDatabaseMajorVersion()).thenReturn(databaseMajorVersion);
            when(conn.createStatement()).thenReturn(st);
            when(st.executeQuery(LogMinerSession.Q_CURRENT_SCN)).thenReturn(scnRs);
            when(scnRs.next()).thenReturn(true);
            when(scnRs.getLong(1)).thenReturn(currentScn);
            ResultSet activeRs = mock(ResultSet.class);
            when(activeRs.next()).thenReturn(false);
            when(st.executeQuery(contains("V$TRANSACTION"))).thenReturn(activeRs);

            // Archived logs query — since v1.7.1 it is a PreparedStatement with the SCN
            // bound (instead of a string-substituted Statement.executeQuery). The result
            // carries NAME, THREAD# and SEQUENCE# so the open sequence can tell whether the
            // current online member is already covered by an archived copy.
            when(conn.prepareStatement(LogMinerSession.Q_ARCHIVED_LOGS_SINCE))
                    .thenReturn(archivePs);
            when(archivePs.executeQuery()).thenReturn(archiveRs);
            stubRows(archiveRs, archivedLogs.length);
            if (archivedLogs.length > 0) {
                when(archiveRs.getString(1)).thenReturn(archivedLogs[0].name(),
                        archivedNames(archivedLogs));
                when(archiveRs.getInt(2)).thenReturn(archivedLogs[0].thread(),
                        archivedThreads(archivedLogs));
                when(archiveRs.getLong(3)).thenReturn(archivedLogs[0].sequence(),
                        archivedSequences(archivedLogs));
                when(archiveRs.getLong(4)).thenReturn(archivedLogs[0].firstChange(),
                        archivedFirstChanges(archivedLogs));
                when(archiveRs.getLong(5)).thenReturn(archivedLogs[0].nextChange(),
                        archivedNextChanges(archivedLogs));
                when(archiveRs.getInt(6)).thenReturn(1, repeatedInts(archivedLogs.length));
            }

            when(st.executeQuery(LogMinerSession.Q_CURRENT_REDO_MEMBERS)).thenReturn(redoRs);
            stubRows(redoRs, redoMembers.length);
            if (redoMembers.length > 0) {
                // getString(1) keeps the pre-dedupe contract readable during the RED step;
                // the production query returns GROUP#, MEMBER, THREAD#, SEQUENCE#.
                when(redoRs.getString(1)).thenReturn(redoMembers[0].member(),
                        redoMembers(redoMembers));
                when(redoRs.getInt(1)).thenReturn(redoMembers[0].group(), redoGroups(redoMembers));
                when(redoRs.getString(2)).thenReturn(redoMembers[0].member(),
                        redoMembers(redoMembers));
                when(redoRs.getInt(3)).thenReturn(redoMembers[0].thread(),
                        redoThreads(redoMembers));
                when(redoRs.getLong(4)).thenReturn(redoMembers[0].sequence(),
                        redoSequences(redoMembers));
                when(redoRs.getLong(5)).thenReturn(redoMembers[0].firstChange(),
                        redoFirstChanges(redoMembers));
            }

            when(conn.prepareStatement(LogMinerSession.Q_CONTENTS)).thenReturn(cursor);
            when(cursor.executeQuery()).thenReturn(rows);
        }

        private static void stubRows(ResultSet rs, int count) throws SQLException {
            if (count == 0) {
                when(rs.next()).thenReturn(false);
                return;
            }
            Boolean[] answers = new Boolean[count + 1];
            for (int i = 0; i < count; i++) {
                answers[i] = Boolean.TRUE;
            }
            answers[count] = Boolean.FALSE;
            when(rs.next()).thenReturn(answers[0],
                    java.util.Arrays.copyOfRange(answers, 1, answers.length));
        }

        /** Sequence below the redo defaults so plain fixtures never look like an overlap. */
        private static Archived[] archived(String[] names) {
            Archived[] out = new Archived[names.length];
            for (int i = 0; i < names.length; i++) {
                out[i] = new Archived(names[i], 1, 100L + i);
            }
            return out;
        }

        private static Redo[] redo(String[] members) {
            Redo[] out = new Redo[members.length];
            for (int i = 0; i < members.length; i++) {
                out[i] = new Redo(1, members[i], 1, 1000L + i);
            }
            return out;
        }

        private static String[] archivedNames(Archived[] rows) {
            String[] out = new String[rows.length - 1];
            for (int i = 1; i < rows.length; i++) {
                out[i - 1] = rows[i].name();
            }
            return out;
        }

        private static Long[] archivedFirstChanges(Archived[] rows) {
            Long[] out = new Long[rows.length - 1];
            for (int i = 1; i < rows.length; i++) {
                out[i - 1] = rows[i].firstChange();
            }
            return out;
        }

        private static Long[] archivedNextChanges(Archived[] rows) {
            Long[] out = new Long[rows.length - 1];
            for (int i = 1; i < rows.length; i++) {
                out[i - 1] = rows[i].nextChange();
            }
            return out;
        }

        private static Integer[] repeatedInts(int count) {
            Integer[] out = new Integer[count];
            java.util.Arrays.fill(out, 1);
            return out;
        }

        private static Integer[] archivedThreads(Archived[] rows) {
            Integer[] out = new Integer[rows.length - 1];
            for (int i = 1; i < rows.length; i++) {
                out[i - 1] = rows[i].thread();
            }
            return out;
        }

        private static Long[] archivedSequences(Archived[] rows) {
            Long[] out = new Long[rows.length - 1];
            for (int i = 1; i < rows.length; i++) {
                out[i - 1] = rows[i].sequence();
            }
            return out;
        }

        private static String[] redoMembers(Redo[] rows) {
            String[] out = new String[rows.length - 1];
            for (int i = 1; i < rows.length; i++) {
                out[i - 1] = rows[i].member();
            }
            return out;
        }

        private static Integer[] redoGroups(Redo[] rows) {
            Integer[] out = new Integer[rows.length - 1];
            for (int i = 1; i < rows.length; i++) {
                out[i - 1] = rows[i].group();
            }
            return out;
        }

        private static Integer[] redoThreads(Redo[] rows) {
            Integer[] out = new Integer[rows.length - 1];
            for (int i = 1; i < rows.length; i++) {
                out[i - 1] = rows[i].thread();
            }
            return out;
        }

        private static Long[] redoSequences(Redo[] rows) {
            Long[] out = new Long[rows.length - 1];
            for (int i = 1; i < rows.length; i++) {
                out[i - 1] = rows[i].sequence();
            }
            return out;
        }

        private static Long[] redoFirstChanges(Redo[] rows) {
            Long[] out = new Long[rows.length - 1];
            for (int i = 1; i < rows.length; i++) {
                out[i - 1] = rows[i].firstChange();
            }
            return out;
        }
    }

    @Test
    void aCurrentLogPathAlreadyReturnedByTheArchivedQueryIsAddedOnce() throws SQLException {
        // V$ARCHIVED_LOG also carries a row for the current redo group, and on a FRA
        // database that row's NAME is the online member path. Adding it a second time from
        // V$LOGFILE raises ORA-01289 on a live database.
        Fixture fx = new Fixture(1000L,
                new Archived[]{new Archived("/arch/1.log", 1, 100L),
                        new Archived("/redo/cur.log", 1, 101L)},
                new Redo[]{new Redo(1, "/redo/cur.log", 1, 101L)});

        LogMinerSession.openDefault(fx.conn, 500L, 1000).close();

        verify(fx.st, times(2)).execute(Mockito.contains("DBMS_LOGMNR.ADD_LOGFILE"));
        verify(fx.st, times(1)).execute(Mockito.argThat(sql -> sql.contains("/redo/cur.log")));
    }

    @Test
    void aMultiplexedCurrentGroupContributesOnlyOneMember() throws SQLException {
        // Oracle only requires one member of a multiplexed group; LogMiner identifies the
        // group by thread+sequence, so the second member is a duplicate (ORA-01289).
        Fixture fx = new Fixture(1000L,
                new Archived[]{new Archived("/arch/1.log", 1, 100L)},
                new Redo[]{new Redo(1, "/redo/m1.log", 1, 101L),
                        new Redo(1, "/redo/m2.log", 1, 101L)});

        LogMinerSession.openDefault(fx.conn, 500L, 1000).close();

        verify(fx.st, times(2)).execute(Mockito.contains("DBMS_LOGMNR.ADD_LOGFILE"));
        verify(fx.st, never()).execute(Mockito.contains("/redo/m2.log"));
    }

    @Test
    void anOnlineMemberWhoseSequenceIsAlreadyArchivedIsNotAddedAgain() throws SQLException {
        // ARCHIVE LOG CURRENT archives the group without switching it: the archived copy
        // covers the sequence while V$LOGFILE still reports the online member for the same
        // thread+sequence. Adding the online path again is the duplicate ORA-01289 rejects.
        Fixture fx = new Fixture(1000L,
                new Archived[]{new Archived("/arch/1_101.arc", 1, 101L)},
                new Redo[]{new Redo(1, "/redo/cur.log", 1, 101L)});

        LogMinerSession.openDefault(fx.conn, 500L, 1000).close();

        verify(fx.st, times(1)).execute(Mockito.contains("DBMS_LOGMNR.ADD_LOGFILE"));
        verify(fx.st, never()).execute(Mockito.contains("/redo/cur.log"));
    }

    @Test
    void openSequenceReadsScnAddsLogsAndStartsLogmnr() throws SQLException {
        Fixture fx = new Fixture(1000L,
                new String[]{"/oracle/arch/1_1.log", "/oracle/arch/1_2.log"},
                new String[]{"/oracle/redo/current01.log"});

        LogMinerSession session = LogMinerSession.openDefault(fx.conn, 500L, 1000);

        assertThat(session.startScn()).isEqualTo(500L);
        assertThat(session.highWaterScn()).isEqualTo(1000L);

        // ADD_LOGFILE called once per logfile (3 total: 2 archives + 1 online), NEW on the first.
        verify(fx.st, times(3)).execute(Mockito.contains("DBMS_LOGMNR.ADD_LOGFILE"));
        verify(fx.st).execute(Mockito.contains("NEW"));
        verify(fx.st, times(2)).execute(Mockito.contains("ADDFILE"));
        // START_LOGMNR carries startScn, currentScn and the two option flags.
        verify(fx.st).execute(Mockito.argThat((String sql) ->
                sql.contains("START_LOGMNR") && sql.contains("startScn => 500")
                        && sql.contains("endScn => 1000")
                        && sql.contains("DICT_FROM_ONLINE_CATALOG")
                        && sql.contains("COMMITTED_DATA_ONLY")));
        // Cursor bound with CSCN > startScn and fetchSize set.
        verify(fx.cursor).setLong(1, 500L);
        verify(fx.cursor).setFetchSize(1000);

        session.close();
        verify(fx.st).execute(Mockito.contains("END_LOGMNR"));
    }

    @Test
    void theMiningSessionPinsLocaleIndependentNlsBeforeMiningStarts() throws SQLException {
        // docker 实测(OracleToOpenGaussIT.streamedTimestampReachesANonOracleTarget):SQL_REDO
        // 的字面量按"挖掘会话的 NLS"渲染。容器默认的中文 NLS 把 TIMESTAMP 渲染成
        // TO_TIMESTAMP('04-3月 -27 05.06.07.123456 上午'),openGauss 报
        // invalid input syntax for type timestamp,CDC 任务因 APPLY_STRIKE_OUT 停车 ——
        // 该项目的增量在这一列上永久断流。会话必须在 START_LOGMNR 之前把 NLS 钉成与
        // 语言/区域无关的形态,并且数值小数点也要一并钉死(否则小数会渲染成 1,5)。
        Fixture fx = new Fixture(1000L,
                new String[]{"/oracle/arch/1_1.log"}, new String[]{"/oracle/redo/current01.log"});

        LogMinerSession.openDefault(fx.conn, 500L, 1000);

        InOrder order = Mockito.inOrder(fx.st);
        order.verify(fx.st).execute("ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'");
        order.verify(fx.st).execute(
                "ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9'");
        order.verify(fx.st).execute(
                "ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM'");
        order.verify(fx.st).execute("ALTER SESSION SET NLS_DATE_LANGUAGE = 'AMERICAN'");
        order.verify(fx.st).execute("ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'");
        order.verify(fx.st).execute(Mockito.contains("START_LOGMNR"));
    }

    @Test
    void openWithoutAnyLogfileFails() throws SQLException {
        // No archived logs AND no current online members → mining has nothing to read.
        Fixture fx = new Fixture(1000L, new String[0], new String[0]);
        try {
            LogMinerSession.openDefault(fx.conn, 500L, 1000);
            org.assertj.core.api.Assertions.fail("expected SQLException for empty log list");
        } catch (SQLException e) {
            assertThat(e.getMessage()).contains("ARCHIVELOG");
        }
    }

    @Test
    void aFailureAfterStartLogmnrEndsTheMiningSessionOnTheSameConnection() throws SQLException {
        // docs/dm-logminer-spike.md: ADD_LOGFILE → START_LOGMNR → 读游标 → END_LOGMNR 必须
        // 全程在同一条连接上,异常路径也要 END_LOGMNR。open 在 START_LOGMNR 之后还有
        // 建语句/执行查询两步,任一步失败都会抛异常;消费方(LogMinerCdcConsumer)只在 open
        // 正常返回后才给 currentSession 赋值,它 finally 里的 close() 到不了这里。于是
        // 一个仍在运行的 LogMiner 会话跟着池化的物理连接回到连接池,下一轮 ADD_LOGFILE /
        // START_LOGMNR 撞在残留会话上。
        Connection conn = mock(Connection.class);
        MiningDialect dialect = mock(MiningDialect.class);
        when(dialect.highWaterScn(conn)).thenReturn(2000L);
        when(dialect.selectArchiveLogs(conn, 1000L, 2000L))
                .thenReturn(new MiningDialect.ArchiveSelection(List.of("/arch/1.log")));
        when(dialect.contentsQuery(conn)).thenReturn("SELECT 1 FROM V$LOGMNR_CONTENTS");
        when(conn.prepareStatement(anyString())).thenThrow(new SQLException("ORA-01034"));

        assertThatThrownBy(() -> LogMinerSession.open(conn, 1000L, 100, dialect))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("ORA-01034");

        verify(dialect).startMining(conn, List.of("/arch/1.log"), 1000L, 2000L);
        verify(dialect).endMining(conn);
    }

    @Test
    void aConcurrentRmanDeletionRefreshesTheLogListAndRetriesOnce() throws SQLException {
        Connection conn = mock(Connection.class);
        MiningDialect dialect = mock(MiningDialect.class);
        PreparedStatement cursor = mock(PreparedStatement.class);
        ResultSet rows = mock(ResultSet.class);
        when(dialect.highWaterScn(conn)).thenReturn(2_000L);
        when(dialect.selectArchiveLogs(conn, 1_000L, 2_000L))
                .thenReturn(new MiningDialect.ArchiveSelection(List.of("/arch/old.log")),
                        new MiningDialect.ArchiveSelection(List.of("/arch/new.log")));
        org.mockito.Mockito.doThrow(new SQLException(
                "LogMiner cannot add archive file '/arch/old.log' (missing, deleted or not"
                        + " locally accessible on the source)"))
                .when(dialect).startMining(conn, List.of("/arch/old.log"), 1_000L, 2_000L);
        when(dialect.contentsQuery(conn)).thenReturn("SELECT 1 FROM V$LOGMNR_CONTENTS");
        when(conn.prepareStatement("SELECT 1 FROM V$LOGMNR_CONTENTS")).thenReturn(cursor);
        when(cursor.executeQuery()).thenReturn(rows);

        LogMinerSession session = LogMinerSession.open(conn, 1_000L, 100, dialect);

        verify(dialect).startMining(conn, List.of("/arch/old.log"), 1_000L, 2_000L);
        verify(dialect).startMining(conn, List.of("/arch/new.log"), 1_000L, 2_000L);
        verify(dialect, times(1)).endMining(conn);
        session.close();
    }

    @Test
    void aMissingArchiveIsNotRetriedWhenTheRefreshedListIsUnchanged() throws SQLException {
        Connection conn = mock(Connection.class);
        MiningDialect dialect = mock(MiningDialect.class);
        when(dialect.highWaterScn(conn)).thenReturn(2_000L);
        when(dialect.selectArchiveLogs(conn, 1_000L, 2_000L))
                .thenReturn(new MiningDialect.ArchiveSelection(List.of("/arch/old.log")));
        org.mockito.Mockito.doThrow(new SQLException(
                "LogMiner cannot add archive file '/arch/old.log' (missing, deleted or not"
                        + " locally accessible on the source)"))
                .when(dialect).startMining(conn, List.of("/arch/old.log"), 1_000L, 2_000L);

        assertThatThrownBy(() -> LogMinerSession.open(conn, 1_000L, 100, dialect))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("LogMiner cannot add archive file");
        verify(dialect, times(1)).startMining(any(), any(), anyLong(), anyLong());
        verify(dialect, times(1)).endMining(conn);
    }

    @Test
    void nextBatchEmitsCompleteRows() throws SQLException {
        Fixture fx = new Fixture(1000L,
                new String[]{"/arch/1.log"}, new String[]{"/redo/cur.log"});
        LogMinerSession session = LogMinerSession.openDefault(fx.conn, 500L, 1000);

        // Two complete rows in the cursor: one INSERT, one UPDATE. Both end with ';'.
        when(fx.rows.next()).thenReturn(true, true, false);
        when(fx.rows.getString(1)).thenReturn("100", "101");
        when(fx.rows.getLong(2)).thenReturn(501L, 502L);
        when(fx.rows.getString(3)).thenReturn("tx1", "tx2");
        when(fx.rows.getString(4)).thenReturn("INSERT", "UPDATE");
        when(fx.rows.getString(5)).thenReturn("SRC", "SRC");
        when(fx.rows.getString(6)).thenReturn("T", "T");
        when(fx.rows.getString(7))
                .thenReturn("insert into \"SRC\".\"T\"(\"ID\") values ('1');",
                        "update \"SRC\".\"T\" set \"V\" = 'x' where \"ID\" = '1';");
        when(fx.rows.getTimestamp(8)).thenReturn(new Timestamp(1_000L), new Timestamp(2_000L));

        List<LogMinerSession.Row> batch = session.nextBatch();
        assertThat(batch).hasSize(2);
        assertThat(batch.get(0).operation).isEqualTo("INSERT");
        assertThat(batch.get(0).csn).isEqualTo(501L);
        assertThat(batch.get(1).operation).isEqualTo("UPDATE");
        assertThat(batch.get(1).csn).isEqualTo(502L);
        session.close();
    }

    @Test
    void rowPreFilterDropsUnselectedTablesBeforeSqlRedoIsFetched() throws SQLException {
        Connection conn = mock(Connection.class);
        PreparedStatement cursor = mock(PreparedStatement.class);
        ResultSet rows = mock(ResultSet.class);
        LogMinerSession session = new LogMinerSession(conn, 500L, 1000L, cursor, rows,
                OracleLogMinerDialect.INSTANCE, null, true);
        session.setRowFilter(new LogMinerSession.ContentsFilter("APP",
                List.of(), 0, List.of("ORDERS")));

        when(rows.next()).thenReturn(true, true, true, false);
        when(rows.getString(1)).thenReturn("100", "101", "102");
        when(rows.getLong(2)).thenReturn(501L, 502L, 503L);
        when(rows.getString(4)).thenReturn("INSERT", "INSERT", "UPDATE");
        when(rows.getString(5)).thenReturn("APP", "APP", "APP");
        when(rows.getString(6)).thenReturn("ORDERS", "NOISE", "ORDERS");
        when(rows.getString(7)).thenReturn("insert into t values (1);",
                "update t set v = 'x' where id = 1;");

        List<LogMinerSession.Row> batch = session.nextBatch();

        assertThat(batch).extracting(row -> row.tableName).containsExactly("ORDERS", "ORDERS");
        verify(rows, times(2)).getString(7);
        session.close();
    }

    @Test
    void nextBatchMergesContinuationRowsSharingRsId() throws SQLException {
        Fixture fx = new Fixture(1000L,
                new String[]{"/arch/1.log"}, new String[]{"/redo/cur.log"});
        LogMinerSession session = LogMinerSession.openDefault(fx.conn, 500L, 1000);

        // Same RS_ID on three rows; only the third ends with ';'.
        when(fx.rows.next()).thenReturn(true, true, true, true, false);
        // Row A (continuation 1)
        when(fx.rows.getString(1)).thenReturn("77", "77", "77", "78");
        when(fx.rows.getLong(2)).thenReturn(510L, 510L, 510L, 511L);
        when(fx.rows.getString(3)).thenReturn("txA", "txA", "txA", "txB");
        when(fx.rows.getString(4)).thenReturn("INSERT", "INSERT", "INSERT", "DELETE");
        when(fx.rows.getString(5)).thenReturn("SRC", "SRC", "SRC", "SRC");
        when(fx.rows.getString(6)).thenReturn("BIG", "BIG", "BIG", "T");
        when(fx.rows.getString(7))
                .thenReturn("insert into \"SRC\".\"BIG\"(\"ID\",\"V\")",
                        " values ('1', 'a very long value",
                        " that continues here');",
                        "delete from \"SRC\".\"T\" where \"ID\" = '9';");
        when(fx.rows.getTimestamp(8)).thenReturn(new Timestamp(0L));

        List<LogMinerSession.Row> batch = session.nextBatch();
        assertThat(batch).hasSize(2);
        // First row: all three fragments concatenated.
        LogMinerSession.Row big = batch.get(0);
        assertThat(big.rsId).isEqualTo("77");
        assertThat(big.sqlRedo).contains("insert into");
        assertThat(big.sqlRedo).contains("values");
        assertThat(big.sqlRedo).contains("continues here");
        assertThat(big.sqlRedo.trim().endsWith(";")).isTrue();
        // Second row arrives immediately (RS_ID 78 already terminated).
        assertThat(batch.get(1).rsId).isEqualTo("78");
        assertThat(batch.get(1).operation).isEqualTo("DELETE");
        session.close();
    }

    /**
     * 切在字符串字面量内的 ';' 不能被当成语句终止符（否则产出半截语句 + 后续残片再拼假语句），
     * 续片也须逐字拼接、不注入 '\n'（Oracle 按 4000 字节任意偏移切片，换行会写进源值）。
     */
    @Test
    void aSemicolonInsideAStringLiteralDoesNotEndTheStatementEarlyNorInjectANewline()
            throws SQLException {
        Fixture fx = new Fixture(1000L,
                new String[]{"/arch/1.log"}, new String[]{"/redo/cur.log"});
        LogMinerSession session = LogMinerSession.openDefault(fx.conn, 500L, 1000);

        when(fx.rows.next()).thenReturn(true, true, false);
        when(fx.rows.getString(1)).thenReturn("77", "77");
        when(fx.rows.getLong(2)).thenReturn(510L, 510L);
        when(fx.rows.getString(3)).thenReturn("txA", "txA");
        when(fx.rows.getString(4)).thenReturn("INSERT", "INSERT");
        when(fx.rows.getString(5)).thenReturn("SRC", "SRC");
        when(fx.rows.getString(6)).thenReturn("T", "T");
        when(fx.rows.getString(7)).thenReturn(
                "insert into \"SRC\".\"T\" values ('a;", "b');");
        when(fx.rows.getTimestamp(8)).thenReturn(new Timestamp(0L));

        List<LogMinerSession.Row> batch = session.nextBatch();

        assertThat(batch).hasSize(1);
        assertThat(batch.get(0).sqlRedo).contains("'a;b'").doesNotContain("\n");
        session.close();
    }

    @Test
    void nextBatchStopsAtTheRowCapAndResumesWithoutLosingRows() throws SQLException {
        // A large mining window (the consumer was down for hours) must not be materialised
        // in one go: nextBatch stops at the cap and the cursor stays open, so the next call
        // picks up exactly where the previous one stopped. The consumer loops until the
        // list is empty, so an early stop is transparent.
        Fixture fx = new Fixture(1000L,
                new String[]{"/arch/1.log"}, new String[]{"/redo/cur.log"});
        LogMinerSession session = LogMinerSession.openDefault(fx.conn, 500L, 1000);

        when(fx.rows.next()).thenReturn(true, true, true, true, true, false);
        when(fx.rows.getString(1)).thenReturn("100", "101", "102", "103", "104");
        when(fx.rows.getLong(2)).thenReturn(501L, 502L, 503L, 504L, 505L);
        when(fx.rows.getString(3)).thenReturn("tx", "tx", "tx", "tx", "tx");
        when(fx.rows.getString(4)).thenReturn("INSERT", "INSERT", "INSERT", "INSERT", "INSERT");
        when(fx.rows.getString(5)).thenReturn("SRC", "SRC", "SRC", "SRC", "SRC");
        when(fx.rows.getString(6)).thenReturn("T", "T", "T", "T", "T");
        when(fx.rows.getString(7))
                .thenReturn("insert into \"SRC\".\"T\"(\"ID\") values ('1');")
                .thenReturn("insert into \"SRC\".\"T\"(\"ID\") values ('2');")
                .thenReturn("insert into \"SRC\".\"T\"(\"ID\") values ('3');")
                .thenReturn("insert into \"SRC\".\"T\"(\"ID\") values ('4');")
                .thenReturn("insert into \"SRC\".\"T\"(\"ID\") values ('5');");
        when(fx.rows.getTimestamp(8)).thenReturn(new Timestamp(1_000L));

        assertThat(session.nextBatch(2)).extracting(row -> row.rsId)
                .containsExactly("100", "101");
        assertThat(session.nextBatch(2)).extracting(row -> row.rsId)
                .containsExactly("102", "103");
        assertThat(session.nextBatch(2)).extracting(row -> row.rsId)
                .containsExactly("104");
        // Still a non-empty batch would have meant "more to read"; empty is the drained
        // signal the consumer terminates on, so the cap must never fake it.
        assertThat(session.nextBatch(2)).isEmpty();
        session.close();
    }

    @Test
    void closeIsQuietWhenEndLogmnrFails() throws SQLException {
        Fixture fx = new Fixture(1000L,
                new String[]{"/arch/1.log"}, new String[]{"/redo/cur.log"});
        LogMinerSession session = LogMinerSession.openDefault(fx.conn, 500L, 1000);
        when(fx.st.execute(Mockito.contains("END_LOGMNR")))
                .thenThrow(new SQLException("session already ended"));

        // Must not throw.
        session.close();
        session.close();   // idempotent

        verify(fx.st, times(1)).execute(Mockito.contains("END_LOGMNR"));
    }

    @Test
    void closeWarnsWhenUnterminatedFragmentsRemain() throws SQLException {
        // P1-8: a fragment that never reaches its ';' terminator (statement split across
        // RS_ID rows, session killed / high-water reached mid-statement) stays in the
        // pending map. close() currently drops it silently → the change is lost with no
        // breadcrumb. It must WARN naming the stranded RS_ID(s).
        Fixture fx = new Fixture(1000L,
                new String[]{"/arch/1.log"}, new String[]{"/redo/cur.log"});
        LogMinerSession session = LogMinerSession.openDefault(fx.conn, 500L, 1000);

        when(fx.rows.next()).thenReturn(true, false);
        when(fx.rows.getString(1)).thenReturn("55");
        when(fx.rows.getLong(2)).thenReturn(520L);
        when(fx.rows.getString(3)).thenReturn("txA");
        when(fx.rows.getString(4)).thenReturn("INSERT");
        when(fx.rows.getString(5)).thenReturn("SRC");
        when(fx.rows.getString(6)).thenReturn("BIG");
        // No trailing ';' — accumulate() keeps this in pending.
        when(fx.rows.getString(7))
                .thenReturn("insert into \"SRC\".\"BIG\"(\"ID\",\"V\") values ('1', 'unterminated");
        when(fx.rows.getTimestamp(8)).thenReturn(new Timestamp(0L));

        List<LogMinerSession.Row> batch = session.nextBatch();
        assertThat(batch).isEmpty();   // fragment never completed

        ListAppender<ILoggingEvent> appender = LogCapture.attach(LogMinerSession.class);
        try {
            session.close();
            assertThat(appender.list)
                    .anyMatch(e -> e.getLevel() == Level.WARN
                            && e.getFormattedMessage().contains("55"));
        } finally {
            LogCapture.detach(LogMinerSession.class, appender);
        }
    }

    @Test
    void closeIsQuietWhenNoPendingFragments() throws SQLException {
        // Clean drain → close() must not manufacture a spurious WARN.
        Fixture fx = new Fixture(1000L,
                new String[]{"/arch/1.log"}, new String[]{"/redo/cur.log"});
        LogMinerSession session = LogMinerSession.openDefault(fx.conn, 500L, 1000);
        when(fx.rows.next()).thenReturn(false);
        session.nextBatch();

        ListAppender<ILoggingEvent> appender = LogCapture.attach(LogMinerSession.class);
        try {
            session.close();
            assertThat(appender.list)
                    .noneMatch(e -> e.getLevel() == Level.WARN);
        } finally {
            LogCapture.detach(LogMinerSession.class, appender);
        }
    }

    @Test
    void pre12cConnectionsSelectAConstantContainerId() throws SQLException {
        // Oracle 11g's V$LOGMNR_CONTENTS has no SRC_CON_ID (11.2.0.2 实测: ORA-00904), and
        // LogMinerSession is the only mining entry point every 11g project runs. The query
        // must select a constant there so the result shape (and the CDB filter's no-op on
        // ownConId=0) stays identical; otherwise the first read after START_LOGMNR fails.
        Fixture fx = new Fixture(1000L,
                new String[]{"/arch/1.log"}, new String[]{"/redo/cur.log"}, 11);
        ArgumentCaptor<String> prepared = ArgumentCaptor.forClass(String.class);
        when(fx.conn.prepareStatement(prepared.capture())).thenAnswer(invocation ->
                LogMinerSession.Q_ARCHIVED_LOGS_SINCE.equals(invocation.getArgument(0))
                        ? fx.archivePs : fx.cursor);

        LogMinerSession session = LogMinerSession.openDefault(fx.conn, 500L, 1000);

        assertThat(prepared.getAllValues())
                .as("11g must not reference the 12c-only SRC_CON_ID column")
                .anyMatch(sql -> sql.contains("V$LOGMNR_CONTENTS")
                        && sql.contains("0 AS SRC_CON_ID"));
        session.close();
    }

    @Test
    void contentsQuerySelectsCscnNotNonexistentCsnColumn() {
        // V$LOGMNR_CONTENTS 只有 SCN 与 CSCN 列,没有 CSN(spike 实测 ORA-00904)。
        // 全部 JDBC 走 mock,列名笔误在单测里静默通过、上真库即全灭 —— 用 SQL 文本断言钉死。
        assertThat(LogMinerSession.Q_CONTENTS)
                .contains("RS_ID, CSCN,")
                .doesNotContain("RS_ID, CSN,");
    }

    @Test
    void archivedLogSelectionIgnoresDeletedFiles() {
        // V$ARCHIVED_LOG keeps a row (with its old SCN) after the file is gone. Adding that
        // path makes ADD_LOGFILE raise ORA-01291 even though the resume point is "covered".
        assertThat(LogMinerSession.Q_ARCHIVED_LOGS_SINCE).contains("DELETED = 'NO'");
    }

    @Test
    void archivedLogSelectionDoesNotHardCodeDestinationOne() {
        // LOG_ARCHIVE_DEST_1 is not always the local copy; the fixed query reads all
        // destinations and deduplicates by thread+sequence, preferring DEST_ID 1.
        assertThat(LogMinerSession.Q_ARCHIVED_LOGS_SINCE).doesNotContain("DEST_ID = 1");
        assertThat(LogMinerSession.Q_ARCHIVED_LOGS_SINCE).contains("ORDER BY FIRST_CHANGE#, DEST_ID");
        // Standby copies are not locally readable; only local destinations may be mined.
        assertThat(LogMinerSession.Q_ARCHIVED_LOGS_SINCE).contains("STANDBY_DEST");
    }


    @Test
    void anOpenTransactionWidensOnlyTheFileFloorNotTheAppliedResume() throws Exception {
        Fixture fx = new Fixture(2_000L,
                new Archived[] {new Archived("/arch/1.log", 1, 1)},
                new Redo[] {new Redo(1, "/redo/current.log", 1, 2)});
        ResultSet active = mock(ResultSet.class);
        when(active.next()).thenReturn(true);
        when(active.getLong(1)).thenReturn(500L);
        when(fx.st.executeQuery(contains("V$TRANSACTION"))).thenReturn(active);

        LogMinerSession session = LogMinerSession.open(fx.conn, 1_000L, 1000,
                OracleLogMinerDialect.INSTANCE);

        assertThat(session.miningStartScn()).isEqualTo(500L);
        assertThat(session.startScn()).isEqualTo(1_000L);
        assertThat(session.safeResumeScn())
                .as("the applied position must still advance; only FILE discovery is widened")
                .isEqualTo(2_000L);
        session.close();
    }

    @Test
    void anOpenDmTransactionUsesItsStartLsnAsTheFileFloorAndStillAdvancesResume()
            throws Exception {
        Connection conn = mock(Connection.class);
        MiningDialect dialect = mock(MiningDialect.class);
        PreparedStatement cursor = mock(PreparedStatement.class);
        ResultSet rows = mock(ResultSet.class);
        when(dialect.waitsForArchives()).thenReturn(true);
        when(dialect.highWaterScn(conn)).thenReturn(2_000L);
        when(dialect.oldestActiveTransactionScn(conn)).thenReturn(400L);
        when(dialect.selectArchiveLogs(conn, 400L, 2000L))
                .thenReturn(new MiningDialect.ArchiveSelection(List.of("/arch/1.log")));
        when(dialect.contentsQuery(conn)).thenReturn("select 1 from v$logmnr_contents");
        when(conn.prepareStatement("select 1 from v$logmnr_contents")).thenReturn(cursor);
        when(cursor.executeQuery()).thenReturn(rows);

        LogMinerSession session = LogMinerSession.open(conn, 1_000L, 1000, dialect);

        assertThat(session.miningStartScn())
                .as("DM V$TRX.START_LSN is the transaction's LogMiner start SCN")
                .isEqualTo(400L);
        assertThat(session.startScn()).isEqualTo(1_000L);
        assertThat(session.safeResumeScn())
                .as("the applied position advances; the cursor still filters from startScn")
                .isEqualTo(2_000L);
        session.close();
    }

    @Test
    void theSafeResumeScnAdvancesDespiteAnOpenTransaction() {
        // The open transaction only widens FILE discovery; the applied position must
        // advance to high-water so the same window is not re-applied every poll.
        assertThat(new LogMinerSession(null, 1_000L, 1_002L, null, null,
                OracleLogMinerDialect.INSTANCE, 1_001L, true).safeResumeScn())
                .isEqualTo(1_002L);
        assertThat(new LogMinerSession(null, 1_000L, 1_002L, null, null,
                OracleLogMinerDialect.INSTANCE, null, true).safeResumeScn())
                .isEqualTo(1_002L);
        // Defensive sentinel: no real dialect emits 0 now, but a hand-built one that
        // cannot name an SCN must hold rather than advance blindly.
        assertThat(new LogMinerSession(null, 1_000L, 1_002L, null, null,
                DmLogMinerDialect.INSTANCE, 0L, true).safeResumeScn())
                .isEqualTo(1_000L);
        // The view could not be read: hold the anchor rather than advance blindly.
        assertThat(new LogMinerSession(null, 1_000L, 1_002L, null, null,
                OracleLogMinerDialect.INSTANCE, null, false).safeResumeScn())
                .isEqualTo(1_000L);
    }

    @Test
    void anUnreadableActiveTransactionViewSkipsMiningInsteadOfReplayingForever()
            throws SQLException {
        Connection conn = mock(Connection.class);
        MiningDialect dialect = mock(MiningDialect.class);
        when(dialect.highWaterScn(conn)).thenReturn(2_000L);
        when(dialect.oldestActiveTransactionScn(conn))
                .thenThrow(new IllegalStateException("probe shape mismatch"));

        LogMinerSession session = LogMinerSession.open(conn, 1_000L, 100, dialect);

        assertThat(session.isIdle()).isTrue();
        assertThat(session.activeTransactionKnown()).isFalse();
        assertThat(session.safeResumeScn()).isEqualTo(1_000L);
        verify(dialect, never()).prepareSession(conn);
        verify(dialect, never()).startMining(any(), any(), anyLong(), anyLong());
        session.close();
    }

    @Test
    void aPollWithNoNewScnSkipsLogMinerStartupEntirely() throws SQLException {
        Connection conn = mock(Connection.class);
        MiningDialect dialect = mock(MiningDialect.class);
        when(dialect.highWaterScn(conn)).thenReturn(1_000L);

        LogMinerSession session = LogMinerSession.open(conn, conn, 1_000L, 100, dialect,
                null, null);

        assertThat(session.isIdle()).isTrue();
        assertThat(session.safeResumeScn()).isEqualTo(1_000L);
        verify(dialect, never()).prepareSession(conn);
        verify(dialect, never()).logfilesCovering(conn, 1_000L);
        verify(dialect, never()).startMining(any(), any(), anyLong(), anyLong());
        verify(dialect, never()).endMining(conn);
    }

    @Test
    void anIdlePollWithAPersistedFloorSkipsTheTransactionCatalogScan() throws SQLException {
        Connection conn = mock(Connection.class);
        MiningDialect dialect = mock(MiningDialect.class);
        when(dialect.highWaterScn(conn)).thenReturn(1_000L);

        LogMinerSession session = LogMinerSession.open(conn, conn, 1_000L, 100, dialect,
                900L, null);

        assertThat(session.isIdle()).isTrue();
        assertThat(session.safeResumeScn()).isEqualTo(1_000L);
        verify(dialect, never()).oldestActiveTransactionScn(conn);
        verify(dialect, never()).prepareSession(conn);
        verify(dialect, never()).startMining(any(), any(), anyLong(), anyLong());
    }

    @Test
    void anIdlePollStillCarriesTheOpenTransactionFileFloor() throws SQLException {
        // No commit happened since the anchor, but a transaction opened at 900 can still
        // commit later; its DML predates startScn and needs the floor persisted now.
        Connection conn = mock(Connection.class);
        MiningDialect dialect = mock(MiningDialect.class);
        when(dialect.highWaterScn(conn)).thenReturn(1_000L);
        when(dialect.oldestActiveTransactionScn(conn)).thenReturn(900L);

        LogMinerSession session = LogMinerSession.open(conn, conn, 1_000L, 100, dialect,
                null, null);

        assertThat(session.isIdle()).isTrue();
        assertThat(session.activeTransactionFloorScn()).isEqualTo(900L);
        assertThat(session.safeResumeScn()).isEqualTo(1_000L);
        verify(dialect, never()).startMining(any(), any(), anyLong(), anyLong());
    }

    @Test
    void theProjectOwnerAndTableFilterIsPushedIntoTheContentsQuery() {
        LogMinerSession.ContentsFilter filter = new LogMinerSession.ContentsFilter(
                "app", List.of("orders", "Customers", "ORDERS"));

        String sql = LogMinerSession.contentsQuery(23, false, filter);

        assertThat(sql)
                .contains("AND UPPER(SEG_OWNER) = ?")
                .contains("AND UPPER(TABLE_NAME) IN (?,?)")
                .contains("ORDER BY CSCN, RS_ID");
        assertThat(sql.indexOf("UPPER(SEG_OWNER)"))
                .isLessThan(sql.indexOf("ORDER BY CSCN"));

        LogMinerSession.ContentsFilter cdb =
                new LogMinerSession.ContentsFilter("app", List.of("orders"), 3);
        String cdbSql = LogMinerSession.contentsQuery(23, false, cdb);
        assertThat(cdbSql)
                .contains("AND (SRC_CON_ID = ? OR SRC_CON_ID = 0 OR SRC_CON_ID IS NULL)");
        // 11g has no SRC_CON_ID column at all.
        assertThat(LogMinerSession.contentsQuery(11, false, cdb))
                .doesNotContain("SRC_CON_ID = ?");
    }

    @Test
    void anExplicitEmptySelectionShortCircuitsTheContentsQuery() {
        LogMinerSession.ContentsFilter filter = new LogMinerSession.ContentsFilter(
                "app", List.of(), 0, java.util.Set.of());

        String sql = LogMinerSession.contentsQuery(23, false, filter);

        assertThat(sql)
                .contains("AND UPPER(SEG_OWNER) = ?")
                .contains("AND 1 = 0")
                .doesNotContain("UPPER(TABLE_NAME) IN");
    }

    @Test
    void contentsQueryDropsEngineInternalTablesInsideUserSchemas() {
        String sql = LogMinerSession.contentsQuery(23, false);

        assertThat(sql)
                .contains("UPPER(SUBSTR(TABLE_NAME, 1, 4)) <> 'BIN$'")
                .contains("NOT IN ('MLOG$', 'RUPD$')")
                .contains("UPPER(SUBSTR(TABLE_NAME, 1, 7)) <> 'MVIEW$_'")
                .contains("UPPER(SUBSTR(TABLE_NAME, 1, 8)) <> 'SYS_IOT_'")
                .contains("TABLE_NAME IS NULL")
                .doesNotContain("'##'");
        assertThat(sql.indexOf("SYS_IOT_"))
                .isLessThan(sql.indexOf("ORDER BY CSCN"));
    }

    @Test
    void aSelectionLargerThanOracleInListLimitIsSplitIntoOrChunks() {
        java.util.List<String> tables = new java.util.ArrayList<>();
        for (int i = 0; i < 1_801; i++) {
            tables.add("t" + i);
        }
        LogMinerSession.ContentsFilter filter =
                new LogMinerSession.ContentsFilter("app", tables);

        String sql = LogMinerSession.contentsQuery(23, false, filter);

        assertThat(sql)
                .contains("AND (UPPER(TABLE_NAME) IN (")
                .contains(" OR UPPER(TABLE_NAME) IN (")
                .contains("ORDER BY CSCN, RS_ID");
        long placeholders = sql.chars().filter(c -> c == '?').count();
        // 1 CSCN start bind + 1 owner bind + 1801 table binds
        assertThat(placeholders).isEqualTo(1 + 1 + 1_801);
    }

    @Test
    void theFilterValuesAreBoundInSqlOrder() throws SQLException {
        Connection conn = mock(Connection.class);
        MiningDialect dialect = mock(MiningDialect.class);
        PreparedStatement cursor = mock(PreparedStatement.class);
        ResultSet rows = mock(ResultSet.class);
        LogMinerSession.ContentsFilter filter = new LogMinerSession.ContentsFilter(
                "app", List.of("orders", "customers"));
        when(dialect.highWaterScn(conn)).thenReturn(2_000L);
        when(dialect.selectArchiveLogs(conn, 1_000L, 2_000L))
                .thenReturn(new MiningDialect.ArchiveSelection(List.of("/arch/1.log")));
        when(dialect.contentsQuery(conn, filter)).thenReturn("SELECT filtered");
        when(conn.prepareStatement("SELECT filtered")).thenReturn(cursor);
        when(cursor.executeQuery()).thenReturn(rows);

        LogMinerSession session = LogMinerSession.open(conn, conn, 1_000L, 100, dialect,
                null, filter);

        verify(cursor).setLong(1, 1_000L);
        verify(cursor).setString(2, "APP");
        verify(cursor).setString(3, "ORDERS");
        verify(cursor).setString(4, "CUSTOMERS");
        session.close();
    }

    @Test
    void anArchiveSwitchGapIsRetriedBeforeReportingPurged() throws SQLException {
        Connection conn = mock(Connection.class);
        MiningDialect dialect = mock(MiningDialect.class);
        PreparedStatement cursor = mock(PreparedStatement.class);
        ResultSet rows = mock(ResultSet.class);
        when(dialect.highWaterScn(conn)).thenReturn(2_000L);
        LogMinerSession.ArchiveCoverageException gap =
                new LogMinerSession.ArchiveCoverageException(
                        "No archived or online redo logs cover SCN 1000", 1_000L, 1_000L,
                        2_000L);
        when(dialect.selectArchiveLogs(conn, 1_000L, 2_000L))
                .thenThrow(gap)
                .thenReturn(new MiningDialect.ArchiveSelection(
                        List.of("/arch/79427.log", "/redo/79428.log")));
        when(dialect.contentsQuery(conn)).thenReturn("SELECT 1 FROM V$LOGMNR_CONTENTS");
        when(conn.prepareStatement("SELECT 1 FROM V$LOGMNR_CONTENTS")).thenReturn(cursor);
        when(cursor.executeQuery()).thenReturn(rows);

        LogMinerSession session = LogMinerSession.open(conn, 1_000L, 100, dialect);

        verify(dialect, times(2)).selectArchiveLogs(conn, 1_000L, 2_000L);
        verify(dialect).startMining(conn,
                List.of("/arch/79427.log", "/redo/79428.log"), 1_000L, 2_000L);
        session.close();
    }

    @Test
    void aPersistentArchiveGapStillFailsAfterTheShortRetryBudget() throws SQLException {
        Connection conn = mock(Connection.class);
        MiningDialect dialect = mock(MiningDialect.class);
        when(dialect.highWaterScn(conn)).thenReturn(2_000L);
        LogMinerSession.ArchiveCoverageException gap =
                new LogMinerSession.ArchiveCoverageException(
                        "No archived or online redo logs cover SCN 1000", 1_000L, 1_000L,
                        2_000L);
        when(dialect.selectArchiveLogs(conn, 1_000L, 2_000L)).thenThrow(gap);

        assertThatThrownBy(() -> LogMinerSession.open(conn, 1_000L, 100, dialect))
                .isSameAs(gap);
        verify(dialect, times(1 + LogMinerSession.ARCHIVE_SWITCH_MAX_RETRIES))
                .selectArchiveLogs(conn, 1_000L, 2_000L);
        verify(dialect, never()).startMining(any(), any(), anyLong(), anyLong());
    }

    @Test
    void theContainerFilterBindsAfterOwnerAndTables() throws SQLException {
        Connection conn = mock(Connection.class);
        MiningDialect dialect = mock(MiningDialect.class);
        PreparedStatement cursor = mock(PreparedStatement.class);
        ResultSet rows = mock(ResultSet.class);
        LogMinerSession.ContentsFilter filter =
                new LogMinerSession.ContentsFilter("app", List.of("orders"), 3);
        when(dialect.highWaterScn(conn)).thenReturn(2_000L);
        when(dialect.selectArchiveLogs(conn, 1_000L, 2_000L))
                .thenReturn(new MiningDialect.ArchiveSelection(List.of("/arch/1.log")));
        when(dialect.contentsQuery(conn, filter))
                .thenReturn("SELECT x WHERE AND (SRC_CON_ID = ?");
        when(conn.prepareStatement("SELECT x WHERE AND (SRC_CON_ID = ?")).thenReturn(cursor);
        when(cursor.executeQuery()).thenReturn(rows);

        LogMinerSession session = LogMinerSession.open(conn, conn, 1_000L, 100, dialect,
                null, filter);

        verify(cursor).setLong(1, 1_000L);
        verify(cursor).setString(2, "APP");
        verify(cursor).setString(3, "ORDERS");
        verify(cursor).setInt(4, 3);
        session.close();
    }


    @Test
    void anUnterminatedQQuoteFragmentEndingInSemicolonIsNotComplete() {
        // Oracle may split a SQL_REDO row anywhere, including inside q'[...]'. If the first
        // fragment ends with a ';' inside the literal and contains an apostrophe, the old
        // plain-quote fallback toggled inSingle twice and accepted the truncated fragment.
        assertThat(LogMinerSession.endsComplete(
                "INSERT INTO t VALUES (q'[it's;")).isFalse();
        assertThat(LogMinerSession.endsComplete(
                "INSERT INTO t VALUES (q'[it's;]');")).isTrue();
        // A complete statement with a normal string ending in ; still terminates.
        assertThat(LogMinerSession.endsComplete("INSERT INTO t VALUES ('a;');")).isTrue();
    }
}
