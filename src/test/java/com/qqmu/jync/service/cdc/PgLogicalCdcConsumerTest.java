package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import org.mockito.InOrder;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * PG 逻辑复制 slot 命名与回收的项目删除路径(P0-5)。
 *
 * <p>pg_logical_slot_get_changes 的 slot 是持久对象:项目删除后 slot 仍留在源库,
 * PG 会为它无限保留 WAL —— 源库磁盘被一个已删除的项目撑爆。dropSlotQuietly 是
 * ProjectService.delete 的 best-effort 回收口:必须吞掉 SQLException(源库不可达
 * 不能挡住项目删除),且 SQL 里的 slot 名必须与消费端 slotName 完全一致。
 */
class PgLogicalCdcConsumerTest {

    private final SyncProperties properties = testDecodingProperties();

    private static SyncProperties testDecodingProperties() {
        SyncProperties props = new SyncProperties();
        props.getCdc().getPg().setPlugin("test_decoding");
        return props;
    }

    @Test
    void missingPublicationFailureIsRecognizedForRecreation() {
        assertThat(PgLogicalCdcConsumer.isMissingPublicationError(new SQLException(
                "ERROR: publication \"jync_pub_1\" does not exist", "42704"))).isTrue();
        assertThat(PgLogicalCdcConsumer.isMissingPublicationError(new SQLException(
                "publication contains no tables"))).isFalse();
    }

    @Test
    void syslogicalNoPendingWalSkipDetectsCaughtUpSlot() throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("pg_wal_lsn_diff"))).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getLong(1)).thenReturn(0L);
        when(rs.wasNull()).thenReturn(false);
        assertThat(PgLogicalCdcConsumer.syslogicalSlotHasNoPendingWal(conn, "jync_1")).isTrue();

        when(rs.getLong(1)).thenReturn(128L);
        assertThat(PgLogicalCdcConsumer.syslogicalSlotHasNoPendingWal(conn, "jync_1")).isFalse();

        Connection broken = mock(Connection.class);
        when(broken.createStatement()).thenThrow(new SQLException("down"));
        assertThat(PgLogicalCdcConsumer.syslogicalSlotHasNoPendingWal(broken, "jync_1")).isFalse();
    }

    @Test
    void slotNameIsPrefixPlusProjectId() {
        // 基线防回归:dropSlotQuietly 与 ensureSlot 必须用同一个名字,否则删的是
        // 不存在的 slot、真 slot 继续膨胀。
        assertThat(PgLogicalCdcConsumer.slotName(42L, properties)).isEqualTo("jync_42");
        SyncProperties custom = new SyncProperties();
        custom.getCdc().getPg().setSlotPrefix("cdc_");
        assertThat(PgLogicalCdcConsumer.slotName(42L, custom)).isEqualTo("cdc_42");
        SyncProperties blank = new SyncProperties();
        blank.getCdc().getPg().setSlotPrefix("  ");
        assertThat(PgLogicalCdcConsumer.slotName(42L, blank)).isEqualTo("jync_42");
    }

    @Test
    void publicationOptionNameQuotesOnlyNonPlainIdentifiers() {
        assertThat(PgLogicalCdcConsumer.publicationOptionName("jync_pub_1"))
                .isEqualTo("jync_pub_1");
        assertThat(PgLogicalCdcConsumer.publicationOptionName("JYNC_PUB_1"))
                .isEqualTo("\"JYNC_PUB_1\"");
        assertThat(PgLogicalCdcConsumer.publicationOptionName("my pub\"x"))
                .isEqualTo("\"my pub\"\"x\"");
    }

    @Test
    void dropSlotQuietlyExecutesDropForTheProjectsSlot() throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true);
        when(rs.getBoolean(1)).thenReturn(true);
        when(st.executeQuery(anyString())).thenReturn(rs);

        PgLogicalCdcConsumer.dropSlotQuietly(conn, 42L, properties);

        verify(st).execute("SELECT pg_drop_replication_slot('jync_42')");
    }

    @Test
    void dropSlotQuietlyDropsTheSlotBeforeThePublication() throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true);
        when(rs.getBoolean(1)).thenReturn(true);
        when(st.executeQuery(anyString())).thenReturn(rs);

        assertThat(PgLogicalCdcConsumer.dropSlotQuietly(conn, 42L, properties)).isTrue();

        InOrder order = inOrder(st);
        order.verify(st).execute("SELECT pg_drop_replication_slot('jync_42')");
        order.verify(st).execute(contains("DROP PUBLICATION IF EXISTS"));
    }

    @Test
    void dropSlotQuietlyLeavesThePublicationWhenTheSlotCannotBeDropped() throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true);
        when(rs.getBoolean(1)).thenReturn(true);
        when(st.executeQuery(anyString())).thenReturn(rs);
        when(st.execute(contains("pg_drop_replication_slot")))
                .thenThrow(new SQLException("replication slot is active", "55006"));

        assertThat(PgLogicalCdcConsumer.dropSlotQuietly(conn, 42L, properties)).isFalse();
        verify(st, never()).execute(contains("DROP PUBLICATION"));
    }

    @Test
    void dropSlotQuietlyUsesTheRecordedSlotNameAfterAPrefixChange() throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true);
        when(rs.getBoolean(1)).thenReturn(true);
        when(st.executeQuery(anyString())).thenReturn(rs);
        SyncProperties changed = new SyncProperties();
        changed.getCdc().getPg().setSlotPrefix("cdc_");

        assertThat(PgLogicalCdcConsumer.dropSlotQuietly(conn, 42L, "jync_42", changed)).isTrue();

        verify(st).execute("SELECT pg_drop_replication_slot('jync_42')");
        verify(st, never()).execute(contains("cdc_42"));
    }

    @Test
    void dropSlotQuietlyDropsTheRecordedPublicationAfterAPrefixChange() throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true);
        when(rs.getBoolean(1)).thenReturn(true);
        when(st.executeQuery(anyString())).thenReturn(rs);
        SyncProperties changed = new SyncProperties();
        changed.getCdc().getPg().setPublicationPrefix("cdc_pub_");

        assertThat(PgLogicalCdcConsumer.dropSlotQuietly(conn, 42L, "jync_42",
                "jync_pub_42", changed)).isTrue();

        verify(st).execute("DROP PUBLICATION IF EXISTS \"jync_pub_42\"");
        verify(st).execute("DROP PUBLICATION IF EXISTS \"cdc_pub_42\"");
    }

    @Test
    void dropSlotQuietlyNeverDropsASlotOwnedByAnotherDatabase() throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true);
        when(rs.getBoolean(1)).thenReturn(false);
        when(st.executeQuery(anyString())).thenReturn(rs);

        PgLogicalCdcConsumer.dropSlotQuietly(conn, 42L, properties);

        verify(st, never()).execute(contains("pg_drop_replication_slot"));
    }

    @Test
    void dropSlotQuietlySwallowsSourceFailures() throws SQLException {
        // 源库不可达/slot 已被人工删除:项目删除不能被回收失败挡住(best-effort)。
        Connection conn = mock(Connection.class);
        when(conn.createStatement()).thenThrow(new SQLException("connection refused"));

        assertThatCode(() -> PgLogicalCdcConsumer.dropSlotQuietly(conn, 42L, properties))
                .doesNotThrowAnyException();
    }

    // —— P2-9:slot 创建竞态(TOCTOU)42710 吞掉降 DEBUG ——

    @Test
    void ensureSlotToleratesConcurrentCreation42710() throws SQLException {
        // ensureSlot 先查后建:两个节点/两次启动贴脸时,SELECT 都说"不存在",
        // 一方 CREATE 成功,另一方吃 42710 duplicate_object。旧行为:SQLException
        // 上抛 → drain 中止、退避重试一整个周期(自愈但白扔+错误噪音)。
        // 修复:42710 吞掉记 DEBUG —— slot 存在正是想要的状态。
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet absent = mock(ResultSet.class);
        when(absent.next()).thenReturn(false); // SELECT 说 slot 不存在
        ResultSet winner = mock(ResultSet.class);
        when(winner.next()).thenReturn(true);
        when(winner.getBoolean(1)).thenReturn(true);
        when(winner.getString(2)).thenReturn("test_decoding");
        when(st.executeQuery(anyString())).thenReturn(absent, winner);
        when(st.execute(contains("pg_create_logical_replication_slot")))
                .thenThrow(new SQLException(
                        "replication slot \"jync_1\" already exists", "42710"));

        assertThatCode(() -> PgLogicalCdcConsumer.ensureSlot(conn, "jync_1", null))
                .doesNotThrowAnyException();
    }

    @Test
    void ensureSlotDoesNotSwallowADuplicateSlotFromAnotherDatabase() throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet absent = mock(ResultSet.class);
        when(absent.next()).thenReturn(false);
        ResultSet foreignInfo = mock(ResultSet.class);
        when(foreignInfo.next()).thenReturn(true);
        when(foreignInfo.getBoolean(1)).thenReturn(false);
        when(st.executeQuery(anyString())).thenReturn(absent, foreignInfo);
        when(st.execute(contains("pg_create_logical_replication_slot")))
                .thenThrow(new SQLException(
                        "replication slot \"jync_1\" already exists", "42710"));

        assertThatThrownBy(() -> PgLogicalCdcConsumer.ensureSlot(conn, "jync_1", null))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("does not belong to the current database");
    }

    @Test
    void ensureSlotRejectsADuplicateSlotWithADifferentPlugin() throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet absent = mock(ResultSet.class);
        when(absent.next()).thenReturn(false);
        ResultSet wrongPlugin = mock(ResultSet.class);
        when(wrongPlugin.next()).thenReturn(true);
        when(wrongPlugin.getBoolean(1)).thenReturn(true);
        when(wrongPlugin.getString(2)).thenReturn("pgoutput");
        when(st.executeQuery(anyString())).thenReturn(absent, wrongPlugin);
        when(st.execute(contains("pg_create_logical_replication_slot")))
                .thenThrow(new SQLException(
                        "replication slot \"jync_1\" already exists", "42710"));

        assertThatThrownBy(() -> PgLogicalCdcConsumer.ensureSlot(conn, "jync_1", null))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("was created with plugin");
    }

    @Test
    void ensureSlotStillPropagatesRealErrors() throws SQLException {
        // 守护:非 42710 的建槽失败(如 42501 权限不足)必须照常上抛——吞错的代价
        // 是消费端对着永远建不起来的 slot 空转。
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(false);
        when(st.executeQuery(anyString())).thenReturn(rs);
        when(st.execute(contains("pg_create_logical_replication_slot")))
                .thenThrow(new SQLException("permission denied to create replication slot",
                        "42501"));

        assertThatThrownBy(() -> PgLogicalCdcConsumer.ensureSlot(conn, "jync_1", null))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("permission denied");
    }

    // —— P2-10:slot 名白名单(纵深;PG 服务端本就只接受 [a-z0-9_]) ——

    @Test
    void slotNameRejectsPrefixOutsidePgWhitelist() {
        // PG 对 slot 名只接受小写字母/数字/下划线。旧行为:转义后拼 SQL,PG 在
        // create 时报它自己的错(甚至 drop 一条永远不会存在的 slot)。纵深:在
        // slotName() 就 fail-fast,报出是 prefix 配置问题。
        SyncProperties evil = new SyncProperties();
        evil.getCdc().getPg().setSlotPrefix("bad'name");
        assertThatThrownBy(() -> PgLogicalCdcConsumer.slotName(1L, evil))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("slot-prefix");
        SyncProperties upper = new SyncProperties();
        upper.getCdc().getPg().setSlotPrefix("JYNC_");
        assertThatThrownBy(() -> PgLogicalCdcConsumer.slotName(1L, upper))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void dropSlotQuietlyWithRejectedPrefixStillNeverThrows() throws SQLException {
        // P2-10 裁定:含引号的前缀不再"转义后拼 SQL"(PG 服务端反正会拒),改为在
        // slotName() fail-fast。删除路径因此变成:IllegalStateException 被
        // dropSlotQuietly 的 RuntimeException catch 吞掉记 WARN,一条 SQL 都不发——
        // 项目删除永远不能被一个奇怪的 slot-prefix 配置挡住。
        SyncProperties evil = new SyncProperties();
        evil.getCdc().getPg().setSlotPrefix("jy'nc_");
        Connection conn = mock(Connection.class);

        assertThatCode(() -> PgLogicalCdcConsumer.dropSlotQuietly(conn, 42L, evil))
                .doesNotThrowAnyException();
        verify(conn, org.mockito.Mockito.never()).createStatement();
    }

    @Test
    void anInvalidSlotPrefixStillReleasesTheLeaseAndRecordsTheFailure() {
        // run() 的启动前置步骤必须在主 try 之内。slotName() 校验 sync.cdc.pg.slot-prefix,
        // 前缀配置错了会抛 IllegalStateException —— 它过去写在 try 之前,异常直接逃出
        // run() 进入线程的未捕获处理器,finally 里那唯一一次 lock.close() 永远不会执行:
        // 该项目的 JVM 信号量永久泄漏(本节点再也抢不到锁,supervise 的除名重建也无效),
        // DB 租约还被 LockHandle 的守护线程无限续期。这里钉住:配置错误必须走 catch-all
        // (recordCdcFailure 戴 ERROR 帽)并且租约放回。
        SyncProperties broken = new SyncProperties();
        broken.getCdc().getPg().setSlotPrefix("JYNC_");
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        PgLogicalCdcConsumer consumer = new PgLogicalCdcConsumer(
                projectOf(81L), lock, mock(com.qqmu.jync.service.sync.SyncContext.class),
                mock(CdcPositionStore.class), mock(CdcBaselineService.class), taskStore,
                mock(SyncStateWriter.class), mock(DataSourceManager.class),
                new CdcRuntimeStats(), broken);

        assertThatCode(consumer::run).doesNotThrowAnyException();

        verify(lock).close();                                          // 租约必须放回
        verify(taskStore).recordCdcFailure(
                org.mockito.ArgumentMatchers.eq(81L), contains("slot-prefix"));
    }

    @Test
    void slotNameAcceptsLowercaseAlnumUnderscorePrefix() {
        // 守护:默认与常规小写前缀不受影响。
        assertThat(PgLogicalCdcConsumer.slotName(1L, properties)).isEqualTo("jync_1");
        SyncProperties custom = new SyncProperties();
        custom.getCdc().getPg().setSlotPrefix("cdc9_");
        assertThat(PgLogicalCdcConsumer.slotName(1L, custom)).isEqualTo("cdc9_1");
    }

    @Test
    void isSafeSlotNamePredicate() {
        assertThat(PgLogicalCdcConsumer.isSafeSlotName("jync_42")).isTrue();
        assertThat(PgLogicalCdcConsumer.isSafeSlotName("jync_probe_slot_123")).isTrue();
        assertThat(PgLogicalCdcConsumer.isSafeSlotName("bad'name")).isFalse();
        assertThat(PgLogicalCdcConsumer.isSafeSlotName("UPPER")).isFalse();
        assertThat(PgLogicalCdcConsumer.isSafeSlotName("with space")).isFalse();
        assertThat(PgLogicalCdcConsumer.isSafeSlotName("")).isFalse();
        assertThat(PgLogicalCdcConsumer.isSafeSlotName(null)).isFalse();
    }

    // —— F-8(docker 实测):slot 必须在基线之前建好 ——

    @Test
    void slotIsCreatedBeforeTheBaselineRuns() throws Exception {
        // 实测根因:旧代码先跑基线、首轮 drain 才懒建 slot。基线完成后、slot 建立前
        // 提交的事务落在 slot 起始位点之前 —— pg_create_logical_replication_slot 只
        // 保留创建点之后的 WAL,那批变更永久丢失(UPDATE 永不生效即此症)。
        // 钉住顺序:启动 → 开连接建 slot → 才允许 runBaseline。
        Project project = new Project();
        project.setId(1L);
        project.setName("pg-1");
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(false); // 进入 drain 循环即让出,测试只关心启动顺序

        com.qqmu.jync.service.sync.SyncContext ctx =
                mock(com.qqmu.jync.service.sync.SyncContext.class);
        DatabaseConfig sourceConfig = mock(DatabaseConfig.class);
        when(ctx.getSourceConfig()).thenReturn(sourceConfig);

        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.flushDurably(org.mockito.ArgumentMatchers.anyLong())).thenReturn(true);
        CdcPosition anchored = mock(CdcPosition.class);
        when(anchored.getLsn()).thenReturn("0/16BC000");
        when(positionStore.find(1L))
                .thenReturn(Optional.empty())                  // 启动时:基线未做
                .thenReturn(Optional.of(anchored));           // 基线后:LSN 锚点就绪

        CdcBaselineService baselineService = mock(CdcBaselineService.class);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncStateWriter stateWriter = mock(SyncStateWriter.class);

        // 预建 slot 用的源连接:SELECT 说不存在 → CREATE 成功。
        Connection slotConn = mock(Connection.class);
        Statement slotStmt = mock(Statement.class);
        when(slotConn.createStatement()).thenReturn(slotStmt);
        ResultSet slotRs = mock(ResultSet.class);
        when(slotRs.next()).thenReturn(false);
        when(slotStmt.executeQuery(anyString())).thenReturn(slotRs);

        DataSourceManager dsm = mock(DataSourceManager.class);
        when(dsm.getConnection(sourceConfig)).thenReturn(slotConn);

        PgLogicalCdcConsumer consumer = new PgLogicalCdcConsumer(
                project, lock, ctx, positionStore, baselineService, taskStore,
                stateWriter, dsm, new CdcRuntimeStats(), properties);

        consumer.run();

        // 启动行与停机行配对,重启不再看起来像崩溃。
        verify(stateWriter).recordLog(1L, ObjectType.PROJECT, "pg-1", ChangeType.INFO,
                "PG consumer started", true, 0L);
        InOrder order = inOrder(dsm, baselineService, slotStmt);
        order.verify(dsm).getConnection(sourceConfig);
        order.verify(slotStmt).execute(contains("pg_create_logical_replication_slot"));
        order.verify(baselineService).runBaseline(any(), any(), any());
        // 预建连接必须关闭:不泄漏,也避免占着源端连接池。
        verify(slotConn).close();
    }

    // —— 基线期间量 WAL:分块全量可能跑几个小时,drain 循环的采样一次也不执行 ——

    /**
     * 基线是分块全量,可能跑几个小时;主线程在 {@code runBaseline} 里出不来,drain
     * 循环里的采样一次也轮不到。槽在基线期间停住(WAL 写速超过全量、目标端异常、
     * 加载卡死)时源库会一直攒 WAL 直到磁盘写满 —— 正是这个仪表存在的意义,而基线
     * 期恰好完全不可见。采样线程必须只在基线期间活着:基线一结束主循环自己就采样,
     * 留着它等于整个运行期每 30 秒空开一条连接。
     */
    @Test
    void theBaselineSamplerDoesNotOutliveTheBaseline() throws Exception {
        Project project = new Project();
        project.setId(77L);
        project.setName("pg-77");
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(false);      // 进 drain 循环立刻让出

        com.qqmu.jync.service.sync.SyncContext ctx =
                mock(com.qqmu.jync.service.sync.SyncContext.class);
        DatabaseConfig sourceConfig = mock(DatabaseConfig.class);
        when(ctx.getSourceConfig()).thenReturn(sourceConfig);
        when(ctx.getConfig()).thenReturn(new com.qqmu.jync.dto.SyncConfig());

        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.flushDurably(org.mockito.ArgumentMatchers.anyLong())).thenReturn(true);
        CdcPosition anchored = mock(CdcPosition.class);
        when(anchored.getLsn()).thenReturn("0/16BC000");
        when(positionStore.find(77L))
                .thenReturn(Optional.empty())
                .thenReturn(Optional.of(anchored));

        // 版本 banner + pg_lsn 能力探测都成功 → 判定为 vanilla PostgreSQL(会量 WAL)。
        Connection slotConn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(slotConn.createStatement()).thenReturn(st);
        ResultSet versionRs = mock(ResultSet.class);
        when(versionRs.next()).thenReturn(true);
        when(versionRs.getString(1)).thenReturn("PostgreSQL 16.1");
        ResultSet capabilityRs = mock(ResultSet.class);
        when(capabilityRs.next()).thenReturn(true);
        when(capabilityRs.getLong(1)).thenReturn(1L);
        ResultSet slotAbsent = mock(ResultSet.class);
        when(slotAbsent.next()).thenReturn(false);
        when(st.executeQuery(contains("version()"))).thenReturn(versionRs);
        when(st.executeQuery(contains("pg_type"))).thenReturn(capabilityRs);
        when(st.executeQuery(contains("pg_replication_slots"))).thenReturn(slotAbsent);

        DataSourceManager dsm = mock(DataSourceManager.class);
        when(dsm.getConnection(sourceConfig)).thenReturn(slotConn);

        PgLogicalCdcConsumer consumer = new PgLogicalCdcConsumer(
                project, lock, ctx, positionStore, mock(CdcBaselineService.class),
                mock(SyncTaskStore.class), mock(SyncStateWriter.class), dsm,
                new CdcRuntimeStats(), properties);

        consumer.run();

        awaitNoLiveThread("jync-pg-wal-77");
    }

    /** 采样用自己的连接、只量一次、用完即还 —— 不占着全量加载的源端连接。 */
    @Test
    void theBaselineSamplerMeasuresOnItsOwnConnection() throws Exception {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(contains("pg_wal_lsn_diff"))).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getLong(1)).thenReturn(8L * 1024 * 1024);

        // 采样线程每 10 ms 一轮，中断落下之前跑了几轮取决于调度。所以数「借了几次、还了几次」，
        // 而不是假定只借一次：轮数多少都行，但每次借出都必须还回来。
        AtomicInteger checkouts = new AtomicInteger();
        AtomicInteger closes = new AtomicInteger();
        DataSourceManager dsm = mock(DataSourceManager.class);
        DatabaseConfig sourceConfig = mock(DatabaseConfig.class);
        when(dsm.getConnection(sourceConfig)).thenAnswer(inv -> {
            checkouts.incrementAndGet();
            return conn;
        });
        doAnswer(inv -> {
            closes.incrementAndGet();
            return null;
        }).when(conn).close();
        com.qqmu.jync.service.sync.SyncContext ctx =
                mock(com.qqmu.jync.service.sync.SyncContext.class);
        when(ctx.getSourceConfig()).thenReturn(sourceConfig);

        CdcRuntimeStats stats = new CdcRuntimeStats();
        PgLogicalCdcConsumer consumer = new PgLogicalCdcConsumer(
                projectOf(78L), mock(SyncLockService.LockHandle.class), ctx,
                mock(CdcPositionStore.class), mock(CdcBaselineService.class),
                mock(SyncTaskStore.class), mock(SyncStateWriter.class), dsm, stats, properties);

        Thread sampler = consumer.startBaselineWalSampler(
                "jync_78", 10L, PgLogicalDialect.POSTGRES);
        try {
            awaitGauge(stats, 8L * 1024 * 1024);
        } finally {
            sampler.interrupt();
            sampler.join(2_000L);
        }

        assertThat(sampler.isAlive()).isFalse();
        assertThat(checkouts.get()).isPositive();              // 确实借过连接
        assertThat(closes.get()).isEqualTo(checkouts.get());   // 用完即还,一次不漏
    }

    /** 诊断仪表的铁律:取不到值就记 DEBUG,基线的全量一行都不能因此受影响。 */
    @Test
    void aFailedBaselineSampleLeavesTheGaugeAlone() throws Exception {
        DataSourceManager dsm = mock(DataSourceManager.class);
        DatabaseConfig sourceConfig = mock(DatabaseConfig.class);
        when(dsm.getConnection(sourceConfig))
                .thenThrow(new IllegalStateException("connection pool exhausted"));
        com.qqmu.jync.service.sync.SyncContext ctx =
                mock(com.qqmu.jync.service.sync.SyncContext.class);
        when(ctx.getSourceConfig()).thenReturn(sourceConfig);

        CdcRuntimeStats stats = new CdcRuntimeStats();
        PgLogicalCdcConsumer consumer = new PgLogicalCdcConsumer(
                projectOf(79L), mock(SyncLockService.LockHandle.class), ctx,
                mock(CdcPositionStore.class), mock(CdcBaselineService.class),
                mock(SyncTaskStore.class), mock(SyncStateWriter.class), dsm, stats, properties);

        assertThatCode(() -> consumer.sampleRetainedWalDuringBaseline(
                "jync_79", PgLogicalDialect.POSTGRES))
                .doesNotThrowAnyException();
        assertThat(stats.getRetainedWalBytes()).isNull();   // "未知",不是 0
    }

    /** openGauss 没有 pg_lsn:线程根本不启动,连一次空转都不要。 */
    @Test
    void noBaselineSamplerOnAServerWithoutPgLsn() {
        PgLogicalCdcConsumer consumer = new PgLogicalCdcConsumer(
                projectOf(80L), mock(SyncLockService.LockHandle.class),
                mock(com.qqmu.jync.service.sync.SyncContext.class),
                mock(CdcPositionStore.class), mock(CdcBaselineService.class),
                mock(SyncTaskStore.class), mock(SyncStateWriter.class),
                mock(DataSourceManager.class), new CdcRuntimeStats(), properties);

        assertThat(consumer.startBaselineWalSampler("jync_80", 10L,
                PgLogicalDialect.OPENGAUSS)).isNull();
    }

    /**
     * P1: an empty peek must still move the slot. Without this a low-write source retains
     * WAL forever (no COMMIT ever advances it) until max_slot_wal_keep_size kills the slot.
     * The assertion pins the safe shape: capture the flush LSN before the peek, then advance
     * to that captured LSN and persist the same position locally.
     */
    @Test
    void anIdleCycleAdvancesTheSlotToTheCapturedFlushLsn() throws Exception {
        SyncProperties idle = new SyncProperties();
        idle.getCdc().getPg().setIdleFlushMs(1L);

        Connection conn = mock(Connection.class);
        when(conn.getAutoCommit()).thenReturn(true);

        PreparedStatement peek = mock(PreparedStatement.class);
        ResultSet noChanges = mock(ResultSet.class);
        when(noChanges.next()).thenReturn(false);
        when(peek.executeQuery()).thenReturn(noChanges);
        when(conn.prepareStatement(contains("pg_logical_slot_peek_changes")))
                .thenReturn(peek);

        Statement flushStmt = mock(Statement.class);
        ResultSet flushRs = mock(ResultSet.class);
        when(flushRs.next()).thenReturn(true);
        when(flushRs.getString(1)).thenReturn("0/16BC000");
        when(flushStmt.executeQuery(contains("pg_current_wal_flush_lsn")))
                .thenReturn(flushRs);
        ResultSet noPrepared = mock(ResultSet.class);
        when(noPrepared.next()).thenReturn(false);
        when(flushStmt.executeQuery(contains("pg_prepared_xacts"))).thenReturn(noPrepared);
        when(conn.createStatement()).thenReturn(flushStmt);

        PreparedStatement advance = mock(PreparedStatement.class);
        ResultSet advanced = mock(ResultSet.class);
        when(advanced.next()).thenReturn(true);
        when(advanced.getString(1)).thenReturn("0/16BC000");
        when(advance.executeQuery()).thenReturn(advanced);
        when(conn.prepareStatement(contains("pg_replication_slot_advance")))
                .thenReturn(advance);

        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.flushDurably(org.mockito.ArgumentMatchers.anyLong())).thenReturn(true);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        PgLogicalCdcConsumer consumer = new PgLogicalCdcConsumer(
                projectOf(90L), mock(SyncLockService.LockHandle.class),
                mock(com.qqmu.jync.service.sync.SyncContext.class), positionStore,
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), mock(DataSourceManager.class), stats, idle);

        assertThat(consumer.drain(conn, "jync_90")).isZero();

        verify(advance).setString(2, "0/16BC000");
        verify(advance).executeQuery();
        verify(positionStore).advanceLsn(90L, "0/16BC000");
        assertThat(stats.getPositionLsn()).isEqualTo("0/16BC000");
        verify(conn).commit();
    }

    /**
     * A failed flush-LSN probe aborts the PostgreSQL transaction (25P02). Without a rollback
     * the peek immediately after it would fail on every cycle and never recover.
     */
    @Test
    void aFailedFlushLsnProbeRollsBackBeforeThePeek() throws Exception {
        SyncProperties idle = new SyncProperties();
        idle.getCdc().getPg().setIdleFlushMs(1L);

        Connection conn = mock(Connection.class);
        when(conn.getAutoCommit()).thenReturn(true);

        Statement probe = mock(Statement.class);
        when(probe.executeQuery(contains("pg_current_wal_flush_lsn")))
                .thenThrow(new SQLException("function does not exist", "42883"));
        ResultSet noPrepared = mock(ResultSet.class);
        when(noPrepared.next()).thenReturn(false);
        when(probe.executeQuery(contains("pg_prepared_xacts"))).thenReturn(noPrepared);
        when(conn.createStatement()).thenReturn(probe);

        PreparedStatement peek = mock(PreparedStatement.class);
        ResultSet noChanges = mock(ResultSet.class);
        when(noChanges.next()).thenReturn(false);
        when(peek.executeQuery()).thenReturn(noChanges);
        when(conn.prepareStatement(contains("pg_logical_slot_peek_changes")))
                .thenReturn(peek);

        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.flushDurably(org.mockito.ArgumentMatchers.anyLong())).thenReturn(true);
        PgLogicalCdcConsumer consumer = new PgLogicalCdcConsumer(
                projectOf(92L), mock(SyncLockService.LockHandle.class),
                mock(com.qqmu.jync.service.sync.SyncContext.class), positionStore,
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), mock(DataSourceManager.class),
                new CdcRuntimeStats(), idle);

        assertThat(consumer.drain(conn, "jync_92")).isZero();

        verify(conn).rollback();
        verify(conn, never()).prepareStatement(contains("pg_replication_slot_advance"));
        verify(conn).commit();
    }

    /**
     * Prepared transactions are not in the normal logical stream until COMMIT PREPARED, so
     * advancing an idle slot while any exists could skip them. The guard must suppress the
     * advance for that cycle.
     */
    @Test
    void anIdleCycleDoesNotAdvanceWhileAPreparedTransactionExists() throws Exception {
        SyncProperties idle = new SyncProperties();
        idle.getCdc().getPg().setIdleFlushMs(1L);

        Connection conn = mock(Connection.class);
        when(conn.getAutoCommit()).thenReturn(true);

        PreparedStatement peek = mock(PreparedStatement.class);
        ResultSet noChanges = mock(ResultSet.class);
        when(noChanges.next()).thenReturn(false);
        when(peek.executeQuery()).thenReturn(noChanges);
        when(conn.prepareStatement(contains("pg_logical_slot_peek_changes")))
                .thenReturn(peek);

        Statement probe = mock(Statement.class);
        ResultSet flushRs = mock(ResultSet.class);
        when(flushRs.next()).thenReturn(true);
        when(flushRs.getString(1)).thenReturn("0/16BC000");
        when(probe.executeQuery(contains("pg_current_wal_flush_lsn"))).thenReturn(flushRs);
        ResultSet prepared = mock(ResultSet.class);
        when(prepared.next()).thenReturn(true);
        when(probe.executeQuery(contains("pg_prepared_xacts"))).thenReturn(prepared);
        when(conn.createStatement()).thenReturn(probe);

        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.flushDurably(org.mockito.ArgumentMatchers.anyLong())).thenReturn(true);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        PgLogicalCdcConsumer consumer = new PgLogicalCdcConsumer(
                projectOf(91L), mock(SyncLockService.LockHandle.class),
                mock(com.qqmu.jync.service.sync.SyncContext.class), positionStore,
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), mock(DataSourceManager.class), stats, idle);

        assertThat(consumer.drain(conn, "jync_91")).isZero();

        verify(conn, never()).prepareStatement(contains("pg_replication_slot_advance"));
        verify(positionStore, never()).advanceLsn(91L, "0/16BC000");
        assertThat(stats.getPositionLsn()).isNull();
        verify(conn).commit();
    }

    @Test
    void anIdleCycleFailsWhenTheLocalPositionCannotBeMadeDurable() throws Exception {
        SyncProperties idle = new SyncProperties();
        idle.getCdc().getPg().setIdleFlushMs(1L);

        Connection conn = mock(Connection.class);
        when(conn.getAutoCommit()).thenReturn(true);

        PreparedStatement peek = mock(PreparedStatement.class);
        ResultSet noChanges = mock(ResultSet.class);
        when(noChanges.next()).thenReturn(false);
        when(peek.executeQuery()).thenReturn(noChanges);
        when(conn.prepareStatement(contains("pg_logical_slot_peek_changes")))
                .thenReturn(peek);

        Statement probe = mock(Statement.class);
        ResultSet flushRs = mock(ResultSet.class);
        when(flushRs.next()).thenReturn(true);
        when(flushRs.getString(1)).thenReturn("0/16BC000");
        when(probe.executeQuery(contains("pg_current_wal_flush_lsn"))).thenReturn(flushRs);
        ResultSet prepared = mock(ResultSet.class);
        when(prepared.next()).thenReturn(false);
        when(probe.executeQuery(contains("pg_prepared_xacts"))).thenReturn(prepared);
        when(conn.createStatement()).thenReturn(probe);

        CdcPositionStore positionStore = mock(CdcPositionStore.class);
        when(positionStore.flushDurably(org.mockito.ArgumentMatchers.anyLong())).thenReturn(false);
        PgLogicalCdcConsumer consumer = new PgLogicalCdcConsumer(
                projectOf(93L), mock(SyncLockService.LockHandle.class),
                mock(com.qqmu.jync.service.sync.SyncContext.class), positionStore,
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(SyncStateWriter.class), mock(DataSourceManager.class),
                new CdcRuntimeStats(), idle);

        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> consumer.drain(conn, "jync_93"))
                .isInstanceOf(java.sql.SQLException.class)
                .hasMessageContaining("could not be persisted");
        verify(conn, never()).prepareStatement(contains("pg_replication_slot_advance"));
    }

    private static Project projectOf(long id) {
        Project project = new Project();
        project.setId(id);
        project.setName("pg-" + id);
        return project;
    }

    private static void awaitGauge(CdcRuntimeStats stats, long expected)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + 2_000L;
        while (System.currentTimeMillis() < deadline
                && !Long.valueOf(expected).equals(stats.getRetainedWalBytes())) {
            Thread.sleep(10L);
        }
        assertThat(stats.getRetainedWalBytes()).isEqualTo(expected);
    }

    private static void awaitNoLiveThread(String name) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 2_000L;
        while (System.currentTimeMillis() < deadline && liveThreadNamed(name)) {
            Thread.sleep(10L);
        }
        assertThat(liveThreadNamed(name)).isFalse();
    }

    private static boolean liveThreadNamed(String name) {
        return Thread.getAllStackTraces().keySet().stream()
                .anyMatch(t -> t.isAlive() && name.equals(t.getName()));
    }
    @Test
    void streamingTransportUnsupportedClassifierSeparatesFallbackFromTransientFailures() {
        assertThat(PgLogicalCdcConsumer.isStreamingTransportUnsupported(new SQLException(
                "Logical replication streaming needs the PostgreSQL JDBC driver;"
                        + " connection 'src' uses com.kingbase8.Driver"))).isTrue();
        assertThat(PgLogicalCdcConsumer.isStreamingTransportUnsupported(new SQLException(
                "unsupported startup parameter: replication"))).isTrue();
        assertThat(PgLogicalCdcConsumer.isStreamingTransportUnsupported(new SQLException(
                "no pg_hba.conf entry for host \"10.0.0.1\", user \"jync\", database \"db\"")))
                .isTrue();
        assertThat(PgLogicalCdcConsumer.isStreamingTransportUnsupported(new SQLException(
                "replication connections are not supported by this proxy"))).isTrue();
        // A full pool of walsenders is a transient capacity error: retry streaming with
        // backoff instead of permanently downgrading the rest of this run to polling.
        assertThat(PgLogicalCdcConsumer.isStreamingTransportUnsupported(new SQLException(
                "number of requested standby connections exceeds max_wal_senders (currently 10)")))
                .isFalse();
        assertThat(PgLogicalCdcConsumer.isStreamingTransportUnsupported(
                new java.net.ConnectException("Connection refused"))).isFalse();
        assertThat(PgLogicalCdcConsumer.isStreamingTransportUnsupported(new SQLException(
                "This replication stream has been closed."))).isFalse();
        assertThat(PgLogicalCdcConsumer.isStreamingTransportUnsupported(new SQLException(
                "PG cdc purge: replication slot 'jync_1' no longer exists"))).isFalse();
    }

}
