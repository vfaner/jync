package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

/**
 * A replication slot that disappears while a committed position exists is a silent data
 * loss, not a hiccup.
 *
 * <p>{@code ensureSlot} used to create a missing slot unconditionally. After the slot was
 * dropped (operator cleanup, {@code enable_slot_log=off} on openGauss surviving a restart,
 * a restored standby, a truncated WAL) the freshly created slot starts at "now": every
 * change committed since the stored LSN is gone, yet the consumer resumes, advances the
 * stored position from the new stream and reports a healthy project. The guard turns that
 * into a PURGED-classified failure so the project parks and asks for a re-baseline.
 */
class PgLogicalCdcSlotGuardTest {

    private Connection conn;
    private Statement check;
    private Statement create;

    private void sourceWithSlot(boolean present) throws SQLException {
        sourceWithSlot(present, present ? "0/16B6C50" : null);
    }

    private void sourceWithSlot(boolean present, String restartLsn) throws SQLException {
        conn = mock(Connection.class);
        check = mock(Statement.class);
        create = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(present);
        when(rs.getString(1)).thenReturn(restartLsn);
        when(check.executeQuery(anyString())).thenReturn(rs);
        // The existence check is always the first statement; a create is a second one.
        when(conn.createStatement()).thenReturn(check, create);
    }

    @Test
    void anExistingSlotIsLeftAloneEvenWhenAPositionIsCommitted() throws Exception {
        sourceWithSlot(true);

        PgLogicalCdcConsumer.ensureSlot(conn, "jync_1", "0/16B6C50");

        verify(create, never()).execute(anyString());
    }

    @Test
    void aMissingSlotIsCreatedBeforeTheFirstCommit() throws Exception {
        sourceWithSlot(false);

        PgLogicalCdcConsumer.ensureSlot(conn, "jync_1", null);

        verify(create).execute(contains("pg_create_logical_replication_slot"));
    }

    /** A blank LSN is "no committed position yet" — baseline not finished, create freely. */
    @Test
    void aMissingSlotWithABlankPositionIsStillCreated() throws Exception {
        sourceWithSlot(false);

        PgLogicalCdcConsumer.ensureSlot(conn, "jync_1", "  ");

        verify(create).execute(contains("pg_create_logical_replication_slot"));
    }

    @Test
    void anInvalidSlotAfterACommitIsReportedAsAPurgeWithoutRecreatingIt() throws Exception {
        sourceWithSlot(true, null);

        assertThatThrownBy(() -> PgLogicalCdcConsumer.ensureSlot(conn, "jync_1", "0/16B6C50"))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("PG cdc purge")
                .hasMessageContaining("restart_lsn is NULL")
                .hasMessageContaining("jync_1");
        verify(check, never()).execute(contains("pg_create_logical_replication_slot"));
        verify(create, never()).execute(anyString());
    }

    /**
     * The rebaseline path deletes the committed position first, so ensureSlot sees no
     * position. The invalid slot has no usable WAL and is safe to drop; recreating it is
     * what makes the one-click rebuild actually recover instead of re-hitting the same row.
     */
    @Test
    void anInvalidSlotWithoutACommittedPositionIsDroppedAndRecreated() throws Exception {
        sourceWithSlot(true, null);

        PgLogicalCdcConsumer.ensureSlot(conn, "jync_1", null);

        verify(check).execute(contains("pg_drop_replication_slot"));
        verify(create).execute(contains("pg_create_logical_replication_slot"));
    }

    /**
     * A baseline that stopped halfway keeps its anchor and chunk checkpoints. Its position
     * row is not-done, so the caller cannot pass an LSN as "committed", but recreating the
     * lost slot at "now" would still skip every change between the anchor and now while the
     * baseline resumes only the unfinished tables. That is silent data loss, so a pending
     * baseline must park even when the anchor LSN is unavailable.
     */
    @Test
    void anInvalidSlotWithAPendingBaselineIsAPurgeEvenWithoutAnLsn() throws Exception {
        sourceWithSlot(true, null);

        assertThatThrownBy(() -> PgLogicalCdcConsumer.ensureSlot(conn, "jync_1", null, false))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("PG cdc purge")
                .hasMessageContaining("restart_lsn is NULL")
                .hasMessageContaining("recorded baseline anchor");
        verify(check, never()).execute(contains("pg_drop_replication_slot"));
        verify(create, never()).execute(anyString());
    }

    /** The same guard for a slot an operator already removed from the source. */
    @Test
    void aMissingSlotWithAPendingBaselineIsAPurgeEvenWithoutAnLsn() throws Exception {
        sourceWithSlot(false);

        assertThatThrownBy(() -> PgLogicalCdcConsumer.ensureSlot(conn, "jync_1", null, false))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("PG cdc purge")
                .hasMessageContaining("recorded baseline anchor");
        verify(create, never()).execute(anyString());
    }

    @Test
    void aMissingSlotAfterACommitIsReportedAsAPurge() throws Exception {
        sourceWithSlot(false);

        assertThatThrownBy(() -> PgLogicalCdcConsumer.ensureSlot(conn, "jync_1", "0/16B6C50"))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("PG cdc purge")
                .hasMessageContaining("jync_1")
                .hasMessageContaining("0/16B6C50");
        // Creating the slot here is exactly the bug: it would start at "now" and the
        // gap between the stored LSN and now would never be read.
        verify(create, never()).execute(anyString());
    }

    // —— 槽位 WAL 滞留量(openGauss 没有 pg_lsn,必须静默降级)——

    @Test
    void retainedWalReadsTheSlotDistance() throws Exception {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("pg_wal_lsn_diff"))).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getLong(1)).thenReturn(1_234_567L);

        assertThat(PgLogicalCdcConsumer.readRetainedWalBytes(conn, "jync_1"))
                .isEqualTo(1_234_567L);
    }

    @Test
    void retainedWalIsUnknownWhenTheSlotRowIsGone() throws Exception {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("pg_wal_lsn_diff"))).thenReturn(rs);
        when(rs.next()).thenReturn(false);

        assertThat(PgLogicalCdcConsumer.readRetainedWalBytes(conn, "jync_1")).isNull();
    }

    /**
     * A SQL NULL means restart_lsn is NULL (PostgreSQL invalidated the slot). It must not
     * read as "0 bytes held"; the -1 sentinel lets the panel clear the stale value instead
     * of keeping the last pre-invalidation reading.
     */
    @Test
    void retainedWalReportsAnInvalidatedSlotDistinctlyFromUnknown() throws Exception {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("pg_wal_lsn_diff"))).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getLong(1)).thenReturn(0L);
        when(rs.wasNull()).thenReturn(true);

        assertThat(PgLogicalCdcConsumer.readRetainedWalBytes(conn, "jync_1")).isEqualTo(-1L);
    }

    /**
     * openGauss has no {@code pg_lsn} type, so the whole statement fails (42883
     * undefined_function). That must degrade to "unknown" — never fail the cycle: the
     * consumer's job is replication, and the gauge is diagnostic.
     */
    @Test
    void retainedWalDegradesQuietlyWhenTheServerLacksTheFunction() throws Exception {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("pg_wal_lsn_diff")))
                .thenThrow(new SQLException("function pg_wal_lsn_diff does not exist", "42883"));

        assertThat(PgLogicalCdcConsumer.readRetainedWalBytes(conn, "jync_1")).isNull();
    }

    @Test
    void slotLagReadsTheConfirmedFlushDistance() throws Exception {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("confirmed_flush_lsn"))).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getLong(1)).thenReturn(2_345_678L);

        assertThat(PgLogicalCdcConsumer.readSlotLagBytes(conn, "jync_1"))
                .isEqualTo(2_345_678L);
    }

    @Test
    void slotLagReportsMissingConfirmedFlushDistinctlyFromUnknown() throws Exception {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("confirmed_flush_lsn"))).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getLong(1)).thenReturn(0L);
        when(rs.wasNull()).thenReturn(true);

        assertThat(PgLogicalCdcConsumer.readSlotLagBytes(conn, "jync_1")).isEqualTo(-1L);
    }

    @Test
    void slotLagIsUnknownWhenTheSlotRowIsGoneOrTheServerLacksTheFunction() throws Exception {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("confirmed_flush_lsn"))).thenReturn(rs);
        when(rs.next()).thenReturn(false);
        assertThat(PgLogicalCdcConsumer.readSlotLagBytes(conn, "jync_1")).isNull();

        Connection conn2 = mock(Connection.class);
        Statement st2 = mock(Statement.class);
        when(conn2.createStatement()).thenReturn(st2);
        when(st2.executeQuery(contains("confirmed_flush_lsn")))
                .thenThrow(new SQLException("function pg_wal_lsn_diff does not exist", "42883"));
        assertThat(PgLogicalCdcConsumer.readSlotLagBytes(conn2, "jync_1")).isNull();
    }

    @Test
    void confirmedFlushIsReadForSlotAlignmentAndMissingColumnDegrades() throws Exception {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("confirmed_flush_lsn"))).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getString(1)).thenReturn("1B3E/DF8BCDE8");
        assertThat(PgLogicalCdcConsumer.readConfirmedFlushLsn(conn, "jync_7"))
                .isEqualTo("1B3E/DF8BCDE8");

        Connection old = mock(Connection.class);
        Statement oldSt = mock(Statement.class);
        when(old.createStatement()).thenReturn(oldSt);
        when(oldSt.executeQuery(contains("confirmed_flush_lsn")))
                .thenThrow(new SQLException("column confirmed_flush_lsn does not exist", "42703"));
        assertThat(PgLogicalCdcConsumer.readConfirmedFlushLsn(old, "jync_7")).isNull();
    }

    @Test
    void sourceLongTransactionDiagnosticFormatsTheOldestSession() throws Exception {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("pg_stat_activity"))).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getLong(1)).thenReturn(4242L);
        when(rs.getString(2)).thenReturn("idle in transaction");
        when(rs.getLong(3)).thenReturn(320L);
        when(rs.getString(4)).thenReturn("UPDATE orders SET status='x'");

        String finding = PgLogicalCdcConsumer.readSourceLongTransaction(conn);

        assertThat(finding).contains("pid=4242").contains("idle in transaction")
                .contains("age=320s").contains("UPDATE orders");
    }

    @Test
    void targetSlowQueryDiagnosticFormatsWaitAndDurationAndDegrades() throws Exception {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("pg_stat_activity"))).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getLong(1)).thenReturn(77L);
        when(rs.getString(2)).thenReturn("active");
        when(rs.getString(3)).thenReturn("Lock");
        when(rs.getString(4)).thenReturn("transactionid");
        when(rs.getLong(5)).thenReturn(42L);
        when(rs.getString(6)).thenReturn("INSERT INTO dw.orders ...");

        String finding = PgLogicalCdcConsumer.readTargetSlowQuery(conn);

        assertThat(finding).contains("pid=77").contains("Lock:transactionid")
                .contains("running=42s").contains("INSERT INTO dw.orders");

        Connection broken = mock(Connection.class);
        Statement brokenSt = mock(Statement.class);
        when(broken.createStatement()).thenReturn(brokenSt);
        when(brokenSt.executeQuery(contains("pg_stat_activity")))
                .thenThrow(new java.sql.SQLException("permission denied"));
        assertThat(PgLogicalCdcConsumer.readTargetSlowQuery(broken))
                .contains("could not query").contains("permission denied");
    }

    /** The sentinel must classify as PURGED so the consumer parks instead of retrying. */
    @Test
    void thePurgeSentinelClassifiesAsPurged() {
        assertThat(CdcFailureClassifier.classify(new SQLException(
                "PG cdc purge: replication slot 'jync_1' is gone")))
                .isEqualTo(CdcFailureClassifier.Kind.PURGED);
    }

    // —— 释放槽(删除任务 / 切换策略 / 更换源库三条路径共用)——

    /**
     * 三条释放路径都会在"槽根本不存在"的源上调用:项目从未启动过 CDC、DBA 已经手工
     * 清理过、或者上一次释放已经做过。PG 抛 42704 undefined_object,那不是需要人工
     * 处理的状况;打 WARN 只会训练用户忽略这条真正重要的告警(槽还在、WAL 在涨)。
     */
    @Test
    void releasingASlotThatIsAlreadyGoneIsNotAWarning() throws Exception {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true);
        when(rs.getBoolean(1)).thenReturn(true);
        when(st.executeQuery(anyString())).thenReturn(rs);
        when(st.execute(contains("pg_drop_replication_slot")))
                .thenThrow(new SQLException("replication slot \"jync_1\" does not exist", "42704"));

        ListAppender<ILoggingEvent> logs = LogCapture.attach(PgLogicalCdcConsumer.class);
        try {
            PgLogicalCdcConsumer.dropSlotQuietly(conn, 1L, new SyncProperties());

            assertThat(LogCapture.messagesAt(Level.WARN, logs)).isEmpty();
        } finally {
            LogCapture.detach(PgLogicalCdcConsumer.class, logs);
        }
    }

    /**
     * 55006 object_in_use 表示消费者还没退干净。此时叫用户"手工 drop"是做不到的
     * —— 活跃槽 PG 拒绝删除。告警必须指向真正的原因和下一步。
     */
    @Test
    void releasingASlotStillInUseSaysWhyItCannotBeDropped() throws Exception {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true);
        when(rs.getBoolean(1)).thenReturn(true);
        when(st.executeQuery(anyString())).thenReturn(rs);
        when(st.execute(contains("pg_drop_replication_slot")))
                .thenThrow(new SQLException("replication slot \"jync_1\" is active for PID 42",
                        "55006"));

        ListAppender<ILoggingEvent> logs = LogCapture.attach(PgLogicalCdcConsumer.class);
        try {
            PgLogicalCdcConsumer.dropSlotQuietly(conn, 1L, new SyncProperties());

            assertThat(LogCapture.messagesAt(Level.WARN, logs))
                    .singleElement()
                    .satisfies(message -> assertThat(message)
                            .contains("still in use")
                            .doesNotContain("drop it by hand"));
        } finally {
            LogCapture.detach(PgLogicalCdcConsumer.class, logs);
        }
    }


    @Test
    void sourceIdentityDiffersIgnoresMissingComponentsButDetectsRealChanges() {
        org.assertj.core.api.Assertions.assertThat(PgLogicalCdcConsumer.sourceIdentityDiffers(
                "sys=42;db=app", "sys=42;db=app")).isFalse();
        org.assertj.core.api.Assertions.assertThat(PgLogicalCdcConsumer.sourceIdentityDiffers(
                "sys=42;db=app", "sys=43;db=app")).isTrue();
        org.assertj.core.api.Assertions.assertThat(PgLogicalCdcConsumer.sourceIdentityDiffers(
                "sys=42;db=app", "sys=42;db=other")).isTrue();
        org.assertj.core.api.Assertions.assertThat(PgLogicalCdcConsumer.sourceIdentityDiffers(
                "sys=?;db=app", "sys=42;db=app")).isFalse();
        org.assertj.core.api.Assertions.assertThat(PgLogicalCdcConsumer.sourceIdentityDiffers(
                "db=app", "sys=42;db=app")).isFalse();
        org.assertj.core.api.Assertions.assertThat(PgLogicalCdcConsumer.sourceIdentityDiffers(
                "sys=42;db=?", "sys=42;db=app")).isFalse();
        org.assertj.core.api.Assertions.assertThat(PgLogicalCdcConsumer.sourceIdentityDiffers(
                "sys=?;db=?", "sys=42;db=app")).isFalse();
    }

    @Test
    void slotLookupIsScopedToTheCurrentDatabase() throws Exception {
        sourceWithSlot(false);

        PgLogicalCdcConsumer.ensureSlot(conn, "jync_1", null);

        verify(check).executeQuery(contains("database = current_database()"));
    }
}
