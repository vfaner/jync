package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.sync.AutoSyncService;
import com.qqmu.jync.service.projection.redis.RedisBaselineService;
import com.qqmu.jync.service.sync.LockLostException;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncTaskStore;
import com.qqmu.jync.util.CryptoUtil;

class CdcBaselineServiceTest {

    private final DataSourceManager dataSourceManager = mock(DataSourceManager.class);
    private final SyncEngine engine = mock(SyncEngine.class);
    private final CdcPositionStore positionStore = mock(CdcPositionStore.class);
    private final SyncTaskStore taskStore = mock(SyncTaskStore.class);
    private final CryptoUtil crypto = new CryptoUtil(props());   // @Component,构造吃 SyncProperties(默认 key/salt)
    private final BinlogClientFactory clientFactory =
            new BinlogClientFactory(crypto, props());
    private final RedisBaselineService redisBaseline = mock(RedisBaselineService.class);
    private final CdcBaselineService service = new CdcBaselineService(
            positionStore, clientFactory, taskStore, dataSourceManager, engine, redisBaseline);

    private static com.qqmu.jync.config.SyncProperties props() {
        return new com.qqmu.jync.config.SyncProperties();
    }

    /** SHOW BINARY LOG STATUS 可用(8.4+)、gtid_mode=ON 的源库。 */
    private Connection stubSource(String file, long pos, String gtidMode, String gtidExecuted)
            throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet rs = mock(ResultSet.class);
        when(st.executeQuery(any(String.class))).thenAnswer(inv -> {
            String sql = inv.getArgument(0);
            if (sql.contains("SHOW BINARY LOG STATUS") || sql.contains("SHOW MASTER STATUS")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getString("File")).thenReturn(file);
                when(rs.getLong("Position")).thenReturn(pos);
            } else if (sql.contains("gtid_mode")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getString(1)).thenReturn(gtidMode);
            } else if (sql.contains("gtid_executed")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getString(1)).thenReturn(gtidExecuted);
            }
            return rs;
        });
        return conn;
    }

    private DatabaseConfig source() {
        DatabaseConfig config = new DatabaseConfig();
        config.setType(DatabaseType.MYSQL);
        config.setHost("db.local");
        config.setPort(3306);
        config.setUsername("repl");
        config.setPassword(crypto.encrypt("secret"));
        return config;
    }

    private SyncContext ctx(long projectId) {
        com.qqmu.jync.model.Project project = new com.qqmu.jync.model.Project();
        project.setId(projectId);
        project.setName("cdc-test");
        // Project 实体没有 sourceConfig 字段(只有 sourceDbId 外键);ctx 的 sourceConfig
        // 由 SyncContextFactory 解析注入,测试直接塞 builder
        return SyncContext.builder().project(project).sourceConfig(source()).build();
    }

    private SyncContext ystreamCtx(long projectId) {
        com.qqmu.jync.model.Project project = new com.qqmu.jync.model.Project();
        project.setId(projectId);
        project.setName("ystream-test");
        com.qqmu.jync.dto.SyncConfig cfg = new com.qqmu.jync.dto.SyncConfig();
        cfg.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.YSTREAM_CDC);
        return SyncContext.builder().project(project).sourceConfig(source()).config(cfg).build();
    }

    private SyncContext redisCtx(long projectId) {
        com.qqmu.jync.model.Project project = new com.qqmu.jync.model.Project();
        project.setId(projectId);
        project.setName("redis-test");
        project.setTargetKind(com.qqmu.jync.model.SyncTargetKind.REDIS);
        com.qqmu.jync.dto.SyncConfig cfg = new com.qqmu.jync.dto.SyncConfig();
        cfg.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);
        return SyncContext.builder().project(project).sourceConfig(source()).config(cfg).build();
    }

    private SyncContext logMinerCtx(long projectId) {
        com.qqmu.jync.model.Project project = new com.qqmu.jync.model.Project();
        project.setId(projectId);
        project.setName("lm-test");
        com.qqmu.jync.dto.SyncConfig cfg = new com.qqmu.jync.dto.SyncConfig();
        cfg.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.LOGMINER_CDC);
        return SyncContext.builder().project(project).sourceConfig(source()).config(cfg).build();
    }

    @Test
    void readsPositionFromModernStatement() throws SQLException {
        // stubSource 先于 when(...) 求值:它自己也在打桩,塞进 thenReturn 实参位会撞上
        // Mockito 的 UnfinishedStubbing(嵌套打桩),语义不变、只求值顺序提前。
        Connection sourceConn = stubSource("mysql-bin.000003", 154L, "ON", "uuid:1-9");
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        CdcPositionMark mark = service.readCurrentPosition(source());
        assertThat(mark.getFile()).isEqualTo("mysql-bin.000003");
        assertThat(mark.getPos()).isEqualTo(154L);
        assertThat(mark.getGtidSet()).isEqualTo("uuid:1-9");
    }

    @Test
    void fallsBackToMasterStatusWhenModernMissing() throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery("SHOW BINARY LOG STATUS"))
                .thenThrow(new SQLException("unknown statement"));
        ResultSet rs = mock(ResultSet.class);
        when(st.executeQuery("SHOW MASTER STATUS")).thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getString("File")).thenReturn("mysql-bin.000001");
        when(rs.getLong("Position")).thenReturn(4L);
        ResultSet gtidOff = mock(ResultSet.class);
        when(st.executeQuery("SELECT @@GLOBAL.gtid_mode")).thenReturn(gtidOff);
        when(gtidOff.next()).thenReturn(true, false);
        when(gtidOff.getString(1)).thenReturn("OFF");
        when(dataSourceManager.getConnection(any())).thenReturn(conn);

        CdcPositionMark mark = service.readCurrentPosition(source());
        assertThat(mark.getFile()).isEqualTo("mysql-bin.000001");
        assertThat(mark.getPos()).isEqualTo(4L);
        assertThat(mark.getGtidSet()).isNull();
    }

    @Test
    void aSourceWithoutTheGtidModeVariableStillYieldsItsPosition() throws SQLException {
        // MariaDB 及部分 MySQL 兼容库没有 @@GLOBAL.gtid_mode。旧实现把这条查询放在
        // 同一个 try 里，变量不存在就抛 SQLException，整条基线直接失败——位点明明
        // 已经读到了。GTID 只是恢复位点的优化，读不到就退回 file+pos。
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet status = mock(ResultSet.class);
        when(st.executeQuery("SHOW BINARY LOG STATUS")).thenReturn(status);
        when(status.next()).thenReturn(true, false);
        when(status.getString("File")).thenReturn("mysql-bin.000009");
        when(status.getLong("Position")).thenReturn(321L);
        when(st.executeQuery("SELECT @@GLOBAL.gtid_mode"))
                .thenThrow(new SQLException("Unknown system variable 'gtid_mode'"));
        when(dataSourceManager.getConnection(any())).thenReturn(conn);

        CdcPositionMark mark = service.readCurrentPosition(source());

        assertThat(mark.getFile()).isEqualTo("mysql-bin.000009");
        assertThat(mark.getPos()).isEqualTo(321L);
        assertThat(mark.getGtidSet()).isNull();
    }

    @Test
    void anUnfinishedBaselineResumesItsAnchorWithoutResetting() {
        CdcPosition position = new CdcPosition();
        position.setProjectId(7L);
        position.setScn(777L);
        position.setBaselineDone(false);
        when(positionStore.find(7L)).thenReturn(java.util.Optional.of(position));

        Long anchor = service.recordBaselineAnchor(ctx(7L));

        assertThat(anchor).isEqualTo(777L);
        verify(engine, never()).resetProject(7L);
        verify(positionStore, never()).recordBaselineStart(any(), any(), anyLong(), any(), anyLong());
    }

    @Test
    void aResetRowWithoutAnAnchorDoesNotCountAsAResume() throws SQLException {
        // Switching a project's target kind resets the row (the Redis key contract lives in
        // it) but clears the capture columns. Treating that as a resume would leave the new
        // target with no anchor at all — a skip-full-load Kafka retry would silently drop
        // every change made before it started streaming.
        CdcPosition reset = new CdcPosition();
        reset.setProjectId(7L);
        reset.setBaselineDone(false);
        when(positionStore.find(7L)).thenReturn(java.util.Optional.of(reset));
        Connection sourceConn = stubSource("mysql-bin.000004", 400L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);

        Long anchor = service.recordBaselineAnchor(ctx(7L));

        assertThat(anchor).isNull();
        verify(positionStore).recordBaselineStart(eq(7L), eq("mysql-bin.000004"), eq(400L),
                org.mockito.ArgumentMatchers.isNull(), anyLong());
    }

    @Test
    void baselineSequenceIsPositionResetRunMarkDone() throws SQLException {
        Connection sourceConn = stubSource("mysql-bin.000003", 154L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        // 真实 runCycle 不抛异常、把失败折进 result:成功的基线必须显式给出 success 结果
        when(engine.runCycle(any(SyncContext.class))).thenReturn(new SyncResult());

        service.runBaseline(ctx(7L), () -> true);

        InOrder order = inOrder(positionStore, engine);
        order.verify(positionStore).recordBaselineStart(eq(7L), eq("mysql-bin.000003"),
                eq(154L), org.mockito.ArgumentMatchers.isNull(), anyLong());
        order.verify(engine).resetProject(7L);
        order.verify(engine).runCycle(any(SyncContext.class));
        order.verify(positionStore).markBaselineDone(7L);
        // 关键顺序:位点先落库再全量——全量期间发生的变更不会漏(B4)
    }

    /**
     * 基线重新加载的是「目标端此刻的样子」,进程内那些「这张表已经核对过/刚审计过」的
     * 结论必须一起作废。只调 stateWriter.resetProject 清掉库里的进度与快照时,验证通过
     * 的缓存(verifiedTables)会活过基线:目标表在基线前被手工重建/换 schema,全量却
     * 跳过形状复核,把旧结论套到新表上,数据阶段才开始逐行报错。
     */
    @Test
    void baselineEvictsTheEngineInMemoryVerdictsToo() throws SQLException {
        Connection sourceConn = stubSource("mysql-bin.000003", 154L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        when(engine.runCycle(any(SyncContext.class))).thenReturn(new SyncResult());

        service.runBaseline(ctx(7L), () -> true);

        verify(engine).resetProject(7L);
    }

    @Test
    void aBaselineThatLandedRowsAdvancesLastSync() throws SQLException {
        Connection sourceConn = stubSource("mysql-bin.000003", 154L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        SyncResult loaded = new SyncResult();
        loaded.setRowsInserted(1200L);
        when(engine.runCycle(any(SyncContext.class))).thenReturn(loaded);

        service.runBaseline(ctx(7L), () -> true);

        // The baseline re-copied the source, so data landed at 21:47 even though the stream
        // afterwards saw nothing new. Without this stamp the page kept the timestamp of the
        // last CDC change window — days old right next to a fresh position.
        verify(taskStore).markCdcDataApplied(7L);
        verify(positionStore).markBaselineDone(7L);
    }

    @Test
    void aBaselineThatCopiedIdenticalRowsStillAdvancesLastSync() throws SQLException {
        Connection sourceConn = stubSource("mysql-bin.000003", 154L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        SyncResult loaded = new SyncResult();
        loaded.setRowsCopied(800L);
        when(engine.runCycle(any(SyncContext.class))).thenReturn(loaded);

        service.runBaseline(ctx(7L), () -> true);

        verify(taskStore).markCdcDataApplied(7L);
        verify(positionStore).markBaselineDone(7L);
    }

    @Test
    void aBaselineThatMovedNothingKeepsThePreviousLastSync() throws SQLException {
        Connection sourceConn = stubSource("mysql-bin.000003", 154L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        when(engine.runCycle(any(SyncContext.class))).thenReturn(new SyncResult());

        service.runBaseline(ctx(7L), () -> true);

        // Empty source: nothing landed, so "上次同步" keeps its old value, same rule as a
        // polling cycle that moved no rows.
        verify(taskStore, never()).markCdcDataApplied(anyLong());
    }

    @Test
    void failureRecordsErrorAndKeepsTheAnchorForResume() throws SQLException {
        Connection sourceConn = stubSource("mysql-bin.000003", 154L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        doThrow(new IllegalStateException("ORA-01031: insufficient privileges"))
                .when(engine).runCycle(any(SyncContext.class));

        assertThatThrownBy(() -> service.runBaseline(ctx(7L), () -> true))
                .isInstanceOf(IllegalStateException.class);
        verify(positionStore, never()).delete(7L);              // 保留锚点与检查点，供继续基线使用
        verify(positionStore, never()).markBaselineDone(anyLong());
        verify(taskStore).recordCdcFailure(eq(7L),
                org.mockito.ArgumentMatchers.contains("ORA-01031"));
    }

    @Test
    void aTransientBaselineFailureKeepsTheAnchorWithoutParking() throws SQLException {
        Connection sourceConn = stubSource("mysql-bin.000003", 154L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        doThrow(new IllegalStateException("Connection refused"))
                .when(engine).runCycle(any(SyncContext.class));

        assertThatThrownBy(() -> service.runBaseline(ctx(7L), () -> true))
                .isInstanceOf(IllegalStateException.class);
        verify(positionStore, never()).delete(7L);
        verify(positionStore, never()).markBaselineDone(anyLong());
        verify(taskStore, never()).recordCdcFailure(anyLong(), any());
    }

    @Test
    void failedFullLoadDoesNotMarkBaselineDone() throws SQLException {
        Connection sourceConn = stubSource("mysql-bin.000003", 154L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        // runCycle 把 SQLException/LockLost/RuntimeException 折进 result 而不外抛
        // (SyncEngine.java:144-159):失败的全量必须按失败处理,否则残缺快照 +
        // baseline_done=true,流从记下的位点回放,漏掉的行永久丢失(任务书 B4:
        // 全量失败整体重来)。
        SyncResult failed = new SyncResult();
        failed.addError("ORA-01031: insufficient privileges");
        when(engine.runCycle(any(SyncContext.class))).thenReturn(failed);

        assertThatThrownBy(() -> service.runBaseline(ctx(7L), () -> true))
                .isInstanceOf(IllegalStateException.class);
        verify(positionStore, never()).delete(7L);              // 保留锚点与检查点，供继续基线使用
        verify(positionStore, never()).markBaselineDone(anyLong());
        verify(taskStore).recordCdcFailure(eq(7L),
                org.mockito.ArgumentMatchers.contains("ORA-01031"));
    }

    @Test
    void aBaselineFailureWithADroppedTargetTableRepairsAndRetriesToCompletion()
            throws SQLException {
        Connection sourceConn = stubSource("mysql-bin.000003", 154L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        SyncResult failed = new SyncResult();
        failed.addError("yaudit_impdata_hall: Table 'tgt.yaudit_impdata_hall' doesn't exist");
        SyncResult ok = new SyncResult();
        when(engine.runCycle(any(SyncContext.class))).thenReturn(failed, ok);
        CdcTargetRepairService repair = mock(CdcTargetRepairService.class);
        when(repair.repairMissingTargets(any())).thenReturn(new CdcTargetRepairService.Outcome(
                CdcTargetRepairService.Status.REPAIRED, java.util.List.of("yaudit_impdata_hall"),
                "recreated and reloaded [yaudit_impdata_hall]"));
        org.springframework.test.util.ReflectionTestUtils.setField(service, "targetRepair", repair);

        service.runBaseline(ctx(7L), () -> true);

        verify(engine, org.mockito.Mockito.times(2)).runCycle(any(SyncContext.class));
        verify(positionStore).markBaselineDone(7L);
        verify(taskStore, never()).recordCdcFailure(anyLong(), any());
    }

    /**
     * 退让轮不是失败,却也没有读过一行:被占满的连接让本轮什么都没做。若按 isSuccess
     * 处理,残缺快照会被标成 baseline_done,流从记下的位点回放,漏掉的行永久丢失 ——
     * 与上面失败轮的后果完全一样,所以这里同样必须拒绝收尾。
     */
    @Test
    void aDeferredBaselineIsNotMarkedDone() throws SQLException {
        Connection sourceConn = stubSource("mysql-bin.000003", 154L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        SyncResult deferred = new SyncResult();
        deferred.setDeferred(true);
        when(engine.runCycle(any(SyncContext.class))).thenReturn(deferred);

        assertThatThrownBy(() -> service.runBaseline(ctx(7L), () -> true))
                .isInstanceOf(IllegalStateException.class);
        verify(positionStore, never()).markBaselineDone(anyLong());     // 基线绝不算完成
    }

    /**
     * R1(租约丢失):基线全量期间租约被他节点接管时,引擎把 {@link LockLostException}
     * 折进失败 result。旧代码按普通失败处理 —— 删掉位点行(可能正砸掉接管节点刚写的
     * 基线锚点)并按 ERROR 帽子停摆(所有节点的 supervise 因 ERROR-skip 冻结)。租约
     * 已丢 = 本节点无权收尾:安静退出,位点行留给接管节点,基线由它重跑。
     */
    @Test
    void leaseLostMidBaselineLeavesThePositionRowAndSkipsTheErrorHat() throws SQLException {
        Connection sourceConn = stubSource("mysql-bin.000003", 154L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        SyncResult failed = new SyncResult();
        failed.addError("Sync lock lost mid-run (lease expired or reclaimed by another instance)");
        when(engine.runCycle(any(SyncContext.class))).thenReturn(failed);

        assertThatThrownBy(() -> service.runBaseline(ctx(7L), () -> false))  // renew 返回 false
                .isInstanceOf(LockLostException.class);
        verify(positionStore, never()).delete(anyLong());        // 不砸接管节点的锚点
        verify(taskStore, never()).recordCdcFailure(anyLong(), any());  // 绝不 ERROR 帽子
        verify(positionStore, never()).markBaselineDone(anyLong());     // 基线绝不算完成
    }

    /**
     * 异常路径同样必须先确认租约。runCycle 直接外抛(而不是把失败折进 result)时,
     * 旧代码在 catch 里无条件删位点行 + 摘 ERROR 帽子:租约已被接管的话,删掉的可能是
     * 接管节点刚写的基线锚点,ERROR 帽子还会冻结所有节点的 supervise —— 与成功路径
     * 的 lease-lost 处理同理,本节点无权收尾。
     */
    @Test
    void leaseLostOnTheExceptionPathLeavesThePositionRowAndSkipsTheErrorHat() throws SQLException {
        Connection sourceConn = stubSource("mysql-bin.000003", 154L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        doThrow(new IllegalStateException("ORA-01031: insufficient privileges"))
                .when(engine).runCycle(any(SyncContext.class));

        assertThatThrownBy(() -> service.runBaseline(ctx(7L), () -> false))  // renew 返回 false
                .isInstanceOf(LockLostException.class);
        verify(positionStore, never()).delete(anyLong());        // 不砸接管节点的锚点
        verify(taskStore, never()).recordCdcFailure(anyLong(), any());  // 绝不 ERROR 帽子
        verify(positionStore, never()).markBaselineDone(anyLong());     // 基线绝不算完成
    }

    /**
     * 终审 FIX 2:stop-requested 中止 ≠ 失败。分块全量在 chunk 边界被 interrupt 中止后,
     * SyncEngine 把它折成【失败 result】(runBaseline 看到的世界与真失败相同)——唯一的
     * 区分依据是顺序循环刻意保留的中断位。中止时:不摘 ERROR 帽子(recordCdcFailure 会把
     * 项目在所有节点的 supervise 上冻死)、不删位点行(它保持 baseline_done=false,下次
     * 启动整体重跑;rebaseline-竞态下新消费者刚写的行也绝不会被旧线程退出时删掉)。
     */
    @Test
    void stopRequestedAbortKeepsBaselinePendingAndSkipsTheErrorHat() throws SQLException {
        Connection sourceConn = stubSource("mysql-bin.000003", 154L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(sourceConn);
        SyncResult aborted = new SyncResult();
        aborted.addError("Full load of ITEMS aborted at chunk 3: stop requested"
                + " (thread interrupted)");
        when(engine.runCycle(any(SyncContext.class))).thenReturn(aborted);

        Thread.currentThread().interrupt();   // 顺序循环退出时刻意保留的中断位
        try {
            assertThatThrownBy(() -> service.runBaseline(ctx(7L), () -> true))
                    .isInstanceOf(IllegalStateException.class);
            verify(taskStore, never()).recordCdcFailure(anyLong(), any());  // 绝不 ERROR 帽子
            verify(positionStore, never()).delete(anyLong());               // 位点行保持 not-done
            verify(positionStore, never()).markBaselineDone(anyLong());     // 基线绝不算完成
        } finally {
            Thread.interrupted();             // 清掉,别影响本线程上的后续测试
        }
    }

    @Test
    void aBaselineWhoseBinlogAnchorWasPurgedDuringTheLoadFailsBeforeMarkingDone()
            throws SQLException {
        CdcPosition anchor = new CdcPosition();
        anchor.setProjectId(7L);
        anchor.setBinlogFile("mysql-bin.000003");
        anchor.setBinlogPos(154L);
        anchor.setGtidSet("3E11FA47-71CA-11E1-9E33-C80AA9429562:1-100");
        when(positionStore.find(7L))
                .thenReturn(java.util.Optional.empty(), java.util.Optional.of(anchor));
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(any(String.class))).thenAnswer(inv -> {
            String sql = inv.getArgument(0);
            ResultSet rs = mock(ResultSet.class);
            if (sql.contains("SHOW BINARY LOG STATUS") || sql.contains("SHOW MASTER STATUS")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getString("File")).thenReturn("mysql-bin.000003");
                when(rs.getLong("Position")).thenReturn(154L);
            } else if (sql.contains("gtid_mode")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getString(1)).thenReturn("ON");
            } else if (sql.contains("gtid_executed")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getString(1)).thenReturn(
                        "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-200");
            } else if (sql.contains("gtid_purged")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getString(1)).thenReturn(
                        "3E11FA47-71CA-11E1-9E33-C80AA9429562:101-150");
            }
            return rs;
        });
        when(dataSourceManager.getConnection(any())).thenReturn(conn);
        when(engine.runCycle(any(SyncContext.class))).thenReturn(new SyncResult());

        assertThatThrownBy(() -> service.runBaseline(ctx(7L), () -> true))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("purged required binary logs");

        verify(positionStore, never()).markBaselineDone(anyLong());
        verify(taskStore).recordCdcFailure(eq(7L), contains("purged required binary logs"));
    }

    @Test
    void aBaselineWithoutGtidFailsWhenItsAnchorFileWasPurgedDuringTheLoad()
            throws SQLException {
        CdcPosition anchor = new CdcPosition();
        anchor.setProjectId(7L);
        anchor.setBinlogFile("mysql-bin.000003");
        anchor.setBinlogPos(154L);
        when(positionStore.find(7L))
                .thenReturn(java.util.Optional.empty(), java.util.Optional.of(anchor));
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery(any(String.class))).thenAnswer(inv -> {
            String sql = inv.getArgument(0);
            ResultSet rs = mock(ResultSet.class);
            if (sql.contains("SHOW BINARY LOG STATUS") || sql.contains("SHOW MASTER STATUS")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getString("File")).thenReturn("mysql-bin.000003");
                when(rs.getLong("Position")).thenReturn(154L);
            } else if (sql.contains("gtid_mode")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getString(1)).thenReturn("OFF");
            } else if (sql.contains("SHOW BINARY LOGS")) {
                when(rs.next()).thenReturn(true, false);
                when(rs.getString(1)).thenReturn("mysql-bin.000004");
            }
            return rs;
        });
        when(dataSourceManager.getConnection(any())).thenReturn(conn);
        when(engine.runCycle(any(SyncContext.class))).thenReturn(new SyncResult());

        assertThatThrownBy(() -> service.runBaseline(ctx(7L), () -> true))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("purged required binary logs");

        verify(positionStore, never()).markBaselineDone(anyLong());
    }

    // —— v1.6.0 LogMiner SCN 分支 ——

    @Test
    void logMinerBaselineRecordsScnInsteadOfBinlogPosition() throws SQLException {
        // Oracle 源:CURRENT_SCN 是基线锚点;binlog SHOW 语句在 Oracle 上不存在。
        Connection oracle = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(oracle.createStatement()).thenReturn(st);
        ResultSet scnRs = mock(ResultSet.class);
        when(st.executeQuery("SELECT CURRENT_SCN FROM V$DATABASE")).thenReturn(scnRs);
        when(scnRs.next()).thenReturn(true);
        when(scnRs.getLong(1)).thenReturn(77777L);
        stubNoActiveLogMinerTransactions(st);
        when(dataSourceManager.getConnection(any())).thenReturn(oracle);
        when(engine.runCycle(any(SyncContext.class))).thenReturn(new SyncResult());

        service.runBaseline(logMinerCtx(12L), () -> true);

        // 关键差异:recordBaselineStartScn(而不是 recordBaselineStart),binlog serverId 不读。
        verify(positionStore).recordBaselineStartScn(12L, 77777L);
        verify(positionStore, never()).recordBaselineStart(anyLong(), any(),
                org.mockito.ArgumentMatchers.anyLong(), any(), anyLong());
        verify(engine).resetProject(12L);
        verify(positionStore).markBaselineDone(12L);
    }

    /** Oracle 源:V$DATABASE.CURRENT_SCN 返回锚点,聚合查询返回源端最早可挖的 SCN。 */
    private Connection oracleWithFloor(long currentScn, Long floor) throws SQLException {
        Connection oracle = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(oracle.createStatement()).thenReturn(st);
        ResultSet scnRs = mock(ResultSet.class);
        when(st.executeQuery("SELECT CURRENT_SCN FROM V$DATABASE")).thenReturn(scnRs);
        when(scnRs.next()).thenReturn(true);
        when(scnRs.getLong(1)).thenReturn(currentScn);
        stubNoActiveLogMinerTransactions(st);
        java.sql.PreparedStatement archivePs = mock(java.sql.PreparedStatement.class);
        when(oracle.prepareStatement(LogMinerSession.Q_ARCHIVED_LOGS_SINCE))
                .thenReturn(archivePs);
        ResultSet floorRs = mock(ResultSet.class);
        when(archivePs.executeQuery()).thenReturn(floorRs);
        if (floor == null) {
            when(floorRs.next()).thenReturn(false);
        } else {
            when(floorRs.next()).thenReturn(true, false);
            when(floorRs.getString(1)).thenReturn("/arch/1.log");
            when(floorRs.getInt(2)).thenReturn(1);
            when(floorRs.getLong(3)).thenReturn(1L);
            when(floorRs.getLong(4)).thenReturn(floor);
            when(floorRs.getLong(5)).thenReturn(Long.MAX_VALUE);
            when(floorRs.getInt(6)).thenReturn(1);
        }
        ResultSet noRedo = mock(ResultSet.class);
        when(st.executeQuery(LogMinerSession.Q_CURRENT_REDO_MEMBERS)).thenReturn(noRedo);
        when(noRedo.next()).thenReturn(false);
        return oracle;
    }

    /**
     * 全量跑完后源端最早可挖的 SCN 已经越过锚点:锚点之后的归档日志在基线期间被清掉了,
     * 这一段永远挖不回来。必须在标 baseline_done 之前失败并说清原因,而不是让第一次
     * START_LOGMNR 抛一句用户看不懂的 ORA-01291。
     */
    @Test
    void logMinerBaselineFailsWhenTheArchiveStoppedCoveringTheAnchorDuringTheLoad()
            throws SQLException {
        // oracleWithFloor 自己也在打桩,必须先求值再传进 thenReturn(嵌套打桩会 UnfinishedStubbing)。
        Connection oracle = oracleWithFloor(77_777L, 80_000L);
        when(dataSourceManager.getConnection(any())).thenReturn(oracle);
        when(engine.runCycle(any(SyncContext.class))).thenReturn(new SyncResult());

        assertThatThrownBy(() -> service.runBaseline(logMinerCtx(12L), () -> true))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("SCN 77777")
                .hasMessageContaining("SCN 80000")
                .hasMessageContaining("archive retention");

        verify(positionStore, never()).markBaselineDone(12L);
    }

    @Test
    void logMinerBaselineCompletesWhileTheAnchorIsStillCovered() throws SQLException {
        Connection oracle = oracleWithFloor(77_777L, 70_000L);
        when(dataSourceManager.getConnection(any())).thenReturn(oracle);
        when(engine.runCycle(any(SyncContext.class))).thenReturn(new SyncResult());

        service.runBaseline(logMinerCtx(12L), () -> true);

        verify(positionStore).markBaselineDone(12L);
    }

    /**
     * 探测查询本身失败(权限不足、在 PDB 连接上查不到 V$ 视图)只是少了一条诊断,不能让一次
     * 已经成功的全量白跑;第一次挖掘会话反正会再撞上一次。
     */
    @Test
    void logMinerBaselineIgnoresACoverageProbeFailure() throws SQLException {
        Connection oracle = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(oracle.createStatement()).thenReturn(st);
        ResultSet scnRs = mock(ResultSet.class);
        when(st.executeQuery("SELECT CURRENT_SCN FROM V$DATABASE")).thenReturn(scnRs);
        when(scnRs.next()).thenReturn(true);
        when(scnRs.getLong(1)).thenReturn(77_777L);
        stubNoActiveLogMinerTransactions(st);
        when(oracle.prepareStatement(LogMinerSession.Q_ARCHIVED_LOGS_SINCE))
                .thenThrow(new SQLException("ORA-00942: table or view does not exist"));
        when(dataSourceManager.getConnection(any())).thenReturn(oracle);
        when(engine.runCycle(any(SyncContext.class))).thenReturn(new SyncResult());

        service.runBaseline(logMinerCtx(12L), () -> true);

        verify(positionStore).markBaselineDone(12L);
    }

    // —— v1.9.0 崖山 YStream 锚点 ——

    /**
     * 崖山没有 {@code SHOW MASTER STATUS}。YStream 的锚点由 {@code YStreamServiceLifecycle}
     * 在创建服务时从 {@code RESTART_POSITION} 读出并写成 {@code recordBaselineStartLsn},
     * 基线阶段不需要、也不能再去读 binlog 位点:落进 default 分支就会读到 "Could not read
     * binary log position",项目一开始就被 park。
     */
    @Test
    void ystreamBaselineReusesTheAnchorTheServiceAlreadyRecorded() throws SQLException {
        when(dataSourceManager.getConnection(any()))
                .thenThrow(new IllegalStateException(
                        "Could not read binary log position — is log_bin enabled?"));
        when(engine.runCycle(any(SyncContext.class))).thenReturn(new SyncResult());

        service.runBaseline(ystreamCtx(9L), () -> true);

        verify(dataSourceManager, never()).getConnection(any());
        verify(positionStore, never()).recordBaselineStart(anyLong(), any(), anyLong(), any(),
                anyLong());
        verify(engine).resetProject(9L);
        verify(positionStore).markBaselineDone(9L);
    }

    // —— SQL Server LSN 锚点 ——

    /**
     * 实证(SQL Server 2022 容器):库级 CDC 已启用、表 capture 实例也建好,但只要 capture
     * 作业还没处理过任何事务,{@code sys.fn_cdc_get_max_lsn()} 就返回 NULL —— 这不是
     * 「CDC 未启用」。旧代码据此直接抛异常:消费者戴上 ERROR 帽停机,只能人工 rebaseline,
     * 而启用后暂时没有写入的小表会一直停在这里。此刻库里没有任何已捕获变更,锚定 0 等价于
     * 「从此刻开始」:回放不可能早于任何真实事件。
     */
    @Test
    void sqlServerBaselineAnchorsAtZeroWhenCdcIsEnabledButNothingWasCapturedYet()
            throws SQLException {
        Connection mssql = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(mssql.createStatement()).thenReturn(st);
        ResultSet maxRs = mock(ResultSet.class);
        when(maxRs.next()).thenReturn(true);
        when(maxRs.getString(1)).thenReturn(null);
        when(st.executeQuery(contains("fn_cdc_get_max_lsn"))).thenReturn(maxRs);
        ResultSet enabledRs = mock(ResultSet.class);
        when(enabledRs.next()).thenReturn(true);
        when(enabledRs.getBoolean(1)).thenReturn(true);
        when(st.executeQuery(contains("is_cdc_enabled"))).thenReturn(enabledRs);
        when(dataSourceManager.getConnection(any())).thenReturn(mssql);

        assertThat(service.readCurrentLsnSqlServer(source()))
                .isEqualTo("0x00000000000000000000");
    }

    @Test
    void sqlServerBaselineStillFailsWhenCdcIsGenuinelyDisabled() throws SQLException {
        // 区分两种 NULL:库级 is_cdc_enabled=0 是真关闭(基线必须失败并说清原因),
        // 已启用只是还没有已捕获变更(上一条测试)才锚定 0。
        Connection mssql = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(mssql.createStatement()).thenReturn(st);
        ResultSet maxRs = mock(ResultSet.class);
        when(maxRs.next()).thenReturn(true);
        when(maxRs.getString(1)).thenReturn(null);
        when(st.executeQuery(contains("fn_cdc_get_max_lsn"))).thenReturn(maxRs);
        ResultSet enabledRs = mock(ResultSet.class);
        when(enabledRs.next()).thenReturn(true);
        when(enabledRs.getBoolean(1)).thenReturn(false);
        when(st.executeQuery(contains("is_cdc_enabled"))).thenReturn(enabledRs);
        when(dataSourceManager.getConnection(any())).thenReturn(mssql);

        assertThatThrownBy(() -> service.readCurrentLsnSqlServer(source()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("is_cdc_enabled=0");
    }

    // —— v1.9.0:PG 家族基线锚点 ——

    /**
     * openGauss 5.0.0(docker 实测)没有 {@code pg_current_wal_lsn()}——它源自 PG 9.2,只有
     * {@code pg_current_xlog_location()};产品名仍是 "PostgreSQL",靠 version() 横幅识别。
     * 基线锚点取错会直接让 PG_LOGICAL_CDC 启动即失败。
     */
    @Test
    void readCurrentLsnPgUsesTheOpenGaussFunctionWhenTheServerIsOpenGauss() throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        // 目录读不到 → 退回横幅判定,这条用例钉的就是退回后的那条路。
        when(st.executeQuery(contains("pg_type")))
                .thenThrow(new SQLException("catalog is not readable"));
        ResultSet banner = mock(ResultSet.class);
        when(banner.next()).thenReturn(true, false);
        when(banner.getString(1)).thenReturn("(openGauss 5.0.0 build ) compiled at"
                + " 2023-04-18 10:27:05 commit 0 last mr  on aarch64-unknown-linux-gnu");
        when(st.executeQuery(contains("version()"))).thenReturn(banner);
        ResultSet lsn = mock(ResultSet.class);
        when(lsn.next()).thenReturn(true, false);
        when(lsn.getString(1)).thenReturn("0/D890C70");
        when(st.executeQuery("SELECT pg_current_xlog_location()::text")).thenReturn(lsn);
        when(dataSourceManager.getConnection(any())).thenReturn(conn);

        assertThat(service.readCurrentLsnPg(source())).isEqualTo("0/D890C70");
        verify(st, never()).executeQuery("SELECT pg_current_wal_lsn()::text");
    }

    @Test
    void readCurrentLsnPgKeepsTheWalLsnFunctionOnVanillaPostgres() throws SQLException {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        // 能力判定先跑:pg_lsn 与 pg_current_wal_lsn 都在 → 原生 POSTGRES 分支。
        ResultSet catalog = mock(ResultSet.class);
        when(catalog.next()).thenReturn(true, false);
        when(catalog.getLong(1)).thenReturn(1L);
        when(catalog.getLong(2)).thenReturn(1L);
        when(st.executeQuery(contains("pg_type"))).thenReturn(catalog);
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true, false);
        when(rs.getString(1)).thenReturn("0/16B3748");
        when(st.executeQuery("SELECT pg_current_wal_lsn()::text")).thenReturn(rs);
        when(dataSourceManager.getConnection(any())).thenReturn(conn);

        assertThat(service.readCurrentLsnPg(source())).isEqualTo("0/16B3748");
    }

    @Test
    void readCurrentScnSurfacesSqlExceptionsAsIllegalState() throws SQLException {
        Connection oracle = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(oracle.createStatement()).thenReturn(st);
        when(st.executeQuery("SELECT CURRENT_SCN FROM V$DATABASE"))
                .thenThrow(new SQLException("ORA-00942: table or view does not exist"));
        // 能力探测两条都失败(达梦那条在 Oracle 上同样报错),否则探测会退到 DM 分支。
        when(st.executeQuery("SELECT COUNT(*) FROM V$RLOGFILE"))
                .thenThrow(new SQLException("ORA-00942: table or view does not exist"));
        when(dataSourceManager.getConnection(any())).thenReturn(oracle);

        assertThatThrownBy(() -> service.readCurrentScn(source()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("start SCN");
    }

    /**
     * v1.9.0 DM: {@code V$DATABASE} has no CURRENT_SCN (measured, {@code [-2111]}), so the
     * baseline anchor is the newest archived file's boundary — the same value the mining
     * session uses as its resume point (spike §2.3.1).
     */
    @Test
    void readCurrentScnOnDmUsesTheNewestArchivedFileBoundary() throws SQLException {
        dmConnection(44_740L, false);

        assertThat(service.readCurrentScn(source())).isEqualTo(44_740L);
    }

    @Test
    void readCurrentScnOnDmLowersTheAnchorToAnOpenTransactionsStartLsn() throws SQLException {
        Statement st = dmConnection(44_740L, false);
        ResultSet active = mock(ResultSet.class);
        when(active.next()).thenReturn(true);
        when(active.getLong(1)).thenReturn(44_500L);
        when(st.executeQuery(contains("MIN(START_LSN) FROM V$TRX"))).thenReturn(active);

        assertThat(service.readCurrentScn(source()))
                .as("the open transaction's DML starts at START_LSN; anchor there so it"
                        + " is replayed after commit, without lowering to the oldest archive")
                .isEqualTo(44_500L);
    }

    @Test
    void readCurrentScnDegradesOnlyForTheDocumentedMissingViewGrant() throws SQLException {
        Statement st = dmConnection(44_740L, false);
        when(st.executeQuery(contains("FROM V$TRX"))).thenThrow(
                new SQLException("ORA-00942: table or view does not exist"));

        assertThat(service.readCurrentScn(source()))
                .as("a missing V$TRANSACTION grant is the one case allowed to give up the"
                        + " open-transaction floor")
                .isEqualTo(44_740L);
    }

    @Test
    void readCurrentScnFailsOnATransientActiveTransactionReadFailure() throws SQLException {
        Statement st = dmConnection(44_740L, false);
        when(st.executeQuery(contains("FROM V$TRX")))
                .thenThrow(new SQLException("ORA-03113: end-of-file on communication channel"));

        assertThatThrownBy(() -> service.readCurrentScn(source()))
                .as("anchoring after a transient failure would mark the baseline done and"
                        + " permanently skip an open transaction that commits later")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("active-transaction watermark")
                .hasMessageContaining("ORA-03113");
    }

    /**
     * Archiving is enabled but no redo file has been switched yet: V$ARCHIVED_LOG is empty
     * while the online redo already has an LSN. The baseline must anchor instead of failing,
     * so the full load can run while LogMiner waits for the first archive file.
     */
    @Test
    void readCurrentScnOnDmWithoutArchivedRedoAnchorsAtTheCurrentOnlineRedoLsn()
            throws SQLException {
        Statement st = dmConnection(0L, true);
        ResultSet fileLsn = mock(ResultSet.class);
        when(fileLsn.next()).thenReturn(true);
        when(fileLsn.getLong(1)).thenReturn(50_000L);
        when(fileLsn.wasNull()).thenReturn(false);
        when(st.executeQuery(DmLogMinerDialect.Q_FILE_LSN)).thenReturn(fileLsn);

        assertThat(service.readCurrentScn(source())).isEqualTo(50_000L);
    }

    @Test
    void readCurrentScnOnDmWithoutArchiveOrOnlineLsnSaysWhatToDo() throws SQLException {
        Statement st = dmConnection(0L, true);
        ResultSet fileLsn = mock(ResultSet.class);
        when(fileLsn.next()).thenReturn(true);
        when(fileLsn.getLong(1)).thenReturn(0L);
        when(fileLsn.wasNull()).thenReturn(true);
        when(st.executeQuery(DmLogMinerDialect.Q_FILE_LSN)).thenReturn(fileLsn);

        assertThatThrownBy(() -> service.readCurrentScn(source()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("SWITCH LOGFILE")
                .hasMessageContaining("RLOG_APPEND_LOGIC");
    }

    /**
     * Wire the service's data source manager to a connection that answers the DM probe and
     * the archive ceiling, and rejects Oracle's.
     */
    private static void stubNoActiveLogMinerTransactions(Statement st) throws SQLException {
        ResultSet none = mock(ResultSet.class);
        when(none.next()).thenReturn(false);
        when(st.executeQuery(contains("V$TRANSACTION"))).thenReturn(none);
        when(st.executeQuery(contains("FROM V$TRX"))).thenReturn(none);
    }

    private Statement dmConnection(long nextChange, boolean nullCeiling) throws SQLException {
        Connection dm = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(dm.createStatement()).thenReturn(st);
        when(st.executeQuery("SELECT CURRENT_SCN FROM V$DATABASE"))
                .thenThrow(new SQLException("[-2111] Invalid column name [CURRENT_SCN]"));

        ResultSet probe = mock(ResultSet.class);
        when(probe.next()).thenReturn(true);
        when(st.executeQuery("SELECT COUNT(*) FROM V$RLOGFILE")).thenReturn(probe);

        stubNoActiveLogMinerTransactions(st);
        ResultSet ceiling = mock(ResultSet.class);
        when(ceiling.next()).thenReturn(true);
        when(ceiling.getLong(1)).thenReturn(nextChange);
        when(ceiling.wasNull()).thenReturn(nullCeiling);
        when(st.executeQuery(DmLogMinerDialect.Q_HIGH_WATER)).thenReturn(ceiling);
        when(dataSourceManager.getConnection(any())).thenReturn(dm);
        return st;
    }

    @Test
    void aRedisProjectRunsTheRedisBaselineInsteadOfTheEngine() {
        service.runBaseline(redisCtx(11L), () -> true);

        verify(redisBaseline).run(any(SyncContext.class), any(), any());
        verify(engine, never()).runCycle(any(SyncContext.class));
        verify(positionStore, never()).markBaselineDone(anyLong());
        verify(positionStore, never()).delete(anyLong());
    }

    @Test
    void aFailedRedisBaselineKeepsTheCacheContractAndRecordsTheError() {
        doThrow(new IllegalStateException("ORA-01031: insufficient privileges"))
                .when(redisBaseline).run(any(SyncContext.class), any(), any());

        assertThatThrownBy(() -> service.runBaseline(redisCtx(12L), () -> true))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("ORA-01031");

        // The keys written before the failure are still in Redis. Deleting the row would
        // drop the only record of their value format, and the rerun's baseline could then
        // write a different format over them and answer WRONGTYPE. Reset the anchor, keep
        // the contract until a completed baseline replaces it.
        verify(positionStore).resetAnchorKeepingProjectionSignature(12L);
        verify(positionStore, never()).delete(anyLong());
        verify(taskStore).recordCdcFailure(eq(12L), contains("ORA-01031"));
        verify(positionStore, never()).markBaselineDone(anyLong());
    }

    private com.qqmu.jync.dto.SyncConfig autoSyncConfig(
            com.qqmu.jync.model.CaptureStrategy strategy) {
        com.qqmu.jync.dto.SyncConfig cfg = new com.qqmu.jync.dto.SyncConfig();
        cfg.setCaptureStrategy(strategy);
        cfg.setAutoSyncNewTables(true);
        return cfg;
    }

    private SyncContext autoSyncCtx(long projectId,
                                    com.qqmu.jync.model.CaptureStrategy strategy)
            throws SQLException {
        com.qqmu.jync.model.Project project = new com.qqmu.jync.model.Project();
        project.setId(projectId);
        project.setName("auto-sync-test");
        project.setTargetDbId(2L);
        MetadataReader reader = mock(MetadataReader.class);
        when(reader.listTableNames(any(Connection.class), any())).thenReturn(java.util.List.of());
        Connection conn = mock(Connection.class);
        when(dataSourceManager.getConnection(any(DatabaseConfig.class))).thenReturn(conn);
        return SyncContext.builder().project(project).sourceConfig(source())
                .config(autoSyncConfig(strategy)).sourceReader(reader).build();
    }

    @Test
    void pgLogicalProjectsScanTheCatalogForNewTables() throws Exception {
        AutoSyncService autoSync = mock(AutoSyncService.class);
        CdcBaselineService pgService = new CdcBaselineService(
                positionStore, clientFactory, taskStore, dataSourceManager, engine,
                redisBaseline, autoSync);
        when(autoSync.reconcile(any(), any(), any(), any())).thenReturn(java.util.List.of());

        assertThat(pgService.reconcileAutoSync(autoSyncCtx(21L,
                com.qqmu.jync.model.CaptureStrategy.PG_LOGICAL_CDC))).isFalse();

        verify(autoSync).reconcile(any(), any(), any(), any());
    }

    @Test
    void pollingProjectsDoNotScanTheCatalogForNewTables() throws Exception {
        AutoSyncService autoSync = mock(AutoSyncService.class);
        CdcBaselineService lmService = new CdcBaselineService(
                positionStore, clientFactory, taskStore, dataSourceManager, engine,
                redisBaseline, autoSync);

        assertThat(lmService.reconcileAutoSync(autoSyncCtx(22L,
                com.qqmu.jync.model.CaptureStrategy.POLLING))).isFalse();

        verify(autoSync, never()).reconcile(any(), any(), any(), any());
    }

    private SyncContext logMinerAutoSyncCtx(String schema, String product,
                                            Connection conn) throws SQLException {
        return autoSyncCtxFor(com.qqmu.jync.model.CaptureStrategy.LOGMINER_CDC, schema,
                product, conn);
    }

    private SyncContext autoSyncCtxFor(com.qqmu.jync.model.CaptureStrategy strategy,
                                       String schema, String product, Connection conn)
            throws SQLException {
        com.qqmu.jync.model.Project project = new com.qqmu.jync.model.Project();
        project.setId(31L);
        project.setName("lm-auto-sync");
        project.setTargetDbId(2L);
        com.qqmu.jync.dto.SyncConfig cfg = autoSyncConfig(strategy);
        MetadataReader reader = mock(MetadataReader.class);
        when(reader.listTableNames(any(Connection.class), any()))
                .thenReturn(java.util.List.of("orders", "orders2"));
        java.sql.DatabaseMetaData meta = mock(java.sql.DatabaseMetaData.class);
        when(meta.getDatabaseProductName()).thenReturn(product);
        when(conn.getMetaData()).thenReturn(meta);
        when(dataSourceManager.getConnection(any(DatabaseConfig.class))).thenReturn(conn);
        return SyncContext.builder().project(project).sourceConfig(source())
                .config(cfg).sourceReader(reader).sourceSchema(schema).build();
    }

    @Test
    void oracleNewTablesGetAllColumnLoggingBeforeTheLoad() throws Exception {
        AutoSyncService autoSync = mock(AutoSyncService.class);
        CdcBaselineService svc = new CdcBaselineService(
                positionStore, clientFactory, taskStore, dataSourceManager, engine,
                redisBaseline, autoSync);
        when(autoSync.reconcile(any(), any(), any(), any()))
                .thenReturn(java.util.List.of("orders2"));
        SyncResult ok = successResult();
        when(engine.runCycle(any())).thenReturn(ok);
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);

        svc.reconcileAutoSync(logMinerAutoSyncCtx("OWNER", "Oracle", conn));

        verify(st).execute("ALTER TABLE \"OWNER\".\"orders2\""
                + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS");
    }

    @Test
    void dmNeedsNoAlterBecauseTheSystemParameterCoversNewTables() throws Exception {
        AutoSyncService autoSync = mock(AutoSyncService.class);
        CdcBaselineService svc = new CdcBaselineService(
                positionStore, clientFactory, taskStore, dataSourceManager, engine,
                redisBaseline, autoSync);
        when(autoSync.reconcile(any(), any(), any(), any()))
                .thenReturn(java.util.List.of("orders2"));
        SyncResult ok = successResult();
        when(engine.runCycle(any())).thenReturn(ok);
        Connection conn = mock(Connection.class);

        svc.reconcileAutoSync(logMinerAutoSyncCtx("SYSDBA", "DM DBMS", conn));

        verify(conn, never()).createStatement();
    }

    @Test
    void aFailedSupplementalLoggingAttemptRollsTheAdditionBack() throws Exception {
        AutoSyncService autoSync = mock(AutoSyncService.class);
        CdcBaselineService svc = new CdcBaselineService(
                positionStore, clientFactory, taskStore, dataSourceManager, engine,
                redisBaseline, autoSync);
        when(autoSync.reconcile(any(), any(), any(), any()))
                .thenReturn(java.util.List.of("orders2"));
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        when(conn.createStatement()).thenReturn(st);
        doThrow(new SQLException("ORA-01031: insufficient privileges"))
                .when(st).execute(any(String.class));

        assertThatThrownBy(() -> svc.reconcileAutoSync(
                logMinerAutoSyncCtx("OWNER", "Oracle", conn)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("ORA-01031");
        verify(autoSync).rollback(any(), any(), eq(java.util.List.of("orders2")));
    }

    private SyncContext sqlServerAutoSyncCtx(Connection conn) throws SQLException {
        return autoSyncCtxFor(com.qqmu.jync.model.CaptureStrategy.SQLSERVER_CDC, "dbo",
                "Microsoft SQL Server", conn);
    }

    @Test
    void sqlServerNewTablesGetACaptureInstanceWithTheExistingRole() throws Exception {
        AutoSyncService autoSync = mock(AutoSyncService.class);
        CdcBaselineService svc = new CdcBaselineService(
                positionStore, clientFactory, taskStore, dataSourceManager, engine,
                redisBaseline, autoSync);
        when(autoSync.reconcile(any(), any(), any(), any()))
                .thenReturn(java.util.List.of("orders2"));
        SyncResult ok = successResult();
        when(engine.runCycle(any())).thenReturn(ok);
        Connection conn = mock(Connection.class);
        Statement roleSt = mock(Statement.class);
        ResultSet roleRs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(roleSt);
        when(roleSt.executeQuery(any(String.class))).thenReturn(roleRs);
        when(roleRs.next()).thenReturn(true);
        when(roleRs.getString(1)).thenReturn("cdc_Admin");
        java.sql.PreparedStatement existsPs = mock(java.sql.PreparedStatement.class);
        ResultSet exists = mock(ResultSet.class);
        when(exists.next()).thenReturn(true);
        when(exists.getLong(1)).thenReturn(0L);
        when(existsPs.executeQuery()).thenReturn(exists);
        java.sql.PreparedStatement enablePs = mock(java.sql.PreparedStatement.class);
        when(conn.prepareStatement(contains("sp_cdc_enable_table"))).thenReturn(enablePs);
        when(conn.prepareStatement(contains("cdc.change_tables"))).thenReturn(existsPs);

        svc.reconcileAutoSync(sqlServerAutoSyncCtx(conn));

        verify(enablePs).setString(1, "dbo");
        verify(enablePs).setString(2, "orders2");
        verify(enablePs).setString(3, "cdc_Admin");
        verify(enablePs).execute();
    }

    @Test
    void anExistingSqlServerCaptureInstanceIsNotEnabledTwice() throws Exception {
        AutoSyncService autoSync = mock(AutoSyncService.class);
        CdcBaselineService svc = new CdcBaselineService(
                positionStore, clientFactory, taskStore, dataSourceManager, engine,
                redisBaseline, autoSync);
        when(autoSync.reconcile(any(), any(), any(), any()))
                .thenReturn(java.util.List.of("orders2"));
        SyncResult ok = successResult();
        when(engine.runCycle(any())).thenReturn(ok);
        Connection conn = mock(Connection.class);
        Statement roleSt = mock(Statement.class);
        ResultSet roleRs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(roleSt);
        when(roleSt.executeQuery(any(String.class))).thenReturn(roleRs);
        when(roleRs.next()).thenReturn(false);
        java.sql.PreparedStatement existsPs = mock(java.sql.PreparedStatement.class);
        ResultSet exists = mock(ResultSet.class);
        when(exists.next()).thenReturn(true);
        when(exists.getLong(1)).thenReturn(1L);
        when(existsPs.executeQuery()).thenReturn(exists);
        when(conn.prepareStatement(contains("cdc.change_tables"))).thenReturn(existsPs);

        svc.reconcileAutoSync(sqlServerAutoSyncCtx(conn));

        verify(conn, never()).prepareStatement(contains("sp_cdc_enable_table"));
    }

    @Test
    void aFailedSqlServerEnablementRollsTheAdditionBack() throws Exception {
        AutoSyncService autoSync = mock(AutoSyncService.class);
        CdcBaselineService svc = new CdcBaselineService(
                positionStore, clientFactory, taskStore, dataSourceManager, engine,
                redisBaseline, autoSync);
        when(autoSync.reconcile(any(), any(), any(), any()))
                .thenReturn(java.util.List.of("orders2"));
        Connection conn = mock(Connection.class);
        Statement roleSt = mock(Statement.class);
        ResultSet roleRs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(roleSt);
        when(roleSt.executeQuery(any(String.class))).thenReturn(roleRs);
        when(roleRs.next()).thenReturn(false);
        java.sql.PreparedStatement existsPs = mock(java.sql.PreparedStatement.class);
        ResultSet exists = mock(ResultSet.class);
        when(exists.next()).thenReturn(true);
        when(exists.getLong(1)).thenReturn(0L);
        when(existsPs.executeQuery()).thenReturn(exists);
        java.sql.PreparedStatement enablePs = mock(java.sql.PreparedStatement.class);
        doThrow(new SQLException("SQL Server Agent is not running")).when(enablePs).execute();
        when(conn.prepareStatement(contains("sp_cdc_enable_table"))).thenReturn(enablePs);
        when(conn.prepareStatement(contains("cdc.change_tables"))).thenReturn(existsPs);

        assertThatThrownBy(() -> svc.reconcileAutoSync(sqlServerAutoSyncCtx(conn)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("SQL Server Agent is not running");
        verify(autoSync).rollback(any(), any(), eq(java.util.List.of("orders2")));
    }

    @Test
    void theYStreamHookRunsWithTheTablesAddedInThisScan() throws Exception {
        AutoSyncService autoSync = mock(AutoSyncService.class);
        CdcBaselineService svc = new CdcBaselineService(
                positionStore, clientFactory, taskStore, dataSourceManager, engine,
                redisBaseline, autoSync);
        when(autoSync.reconcile(any(), any(), any(), any()))
                .thenReturn(java.util.List.of("orders2"));
        SyncResult ok = successResult();
        when(engine.runCycle(any())).thenReturn(ok);
        Connection conn = mock(Connection.class);
        java.util.List<java.util.List<String>> seen = new java.util.ArrayList<>();

        svc.reconcileAutoSync(autoSyncCtxFor(com.qqmu.jync.model.CaptureStrategy.YSTREAM_CDC,
                "APP", "YashanDB", conn), seen::add);

        assertThat(seen).containsExactly(java.util.List.of("orders2"));
    }

    // —— 停止任务后新增勾选表：只补这些表的基线，位点保持不动 ——

    private SyncContext newSelectionCtx(long projectId, String... tables) {
        com.qqmu.jync.model.Project project = new com.qqmu.jync.model.Project();
        project.setId(projectId);
        project.setName("new-selection");
        com.qqmu.jync.dto.SyncConfig cfg = new com.qqmu.jync.dto.SyncConfig();
        cfg.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);
        cfg.setObjectSelectionExplicit(true);
        for (String table : tables) {
            cfg.getTables().add(table);
        }
        return SyncContext.builder().project(project).config(cfg).sourceConfig(source())
                .sourceSchema("app").build();
    }

    private CdcPosition donePosition(long projectId, String... coveredTables) {
        CdcPosition position = new CdcPosition();
        position.setProjectId(projectId);
        position.setBaselineDone(true);
        position.setBinlogFile("mysql-bin.000010");
        position.setBinlogPos(1000L);
        position.setBaselineTableNames(java.util.Set.of(coveredTables));
        return position;
    }

    @Test
    void newlySelectedTablesGetATargetedBaselineWithoutResettingThePosition() throws Exception {
        CdcPosition position = donePosition(7L, "orders", "customers");
        when(positionStore.find(7L)).thenReturn(java.util.Optional.of(position));
        Connection anchorConn = stubSource("mysql-bin.000010", 1500L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(anchorConn);
        SyncResult ok = successResult();
        when(engine.runCycle(any())).thenReturn(ok);

        boolean changed = service.reconcileNewSelectedTables(
                newSelectionCtx(7L, "orders", "new_orders", "customers"));

        assertThat(changed).isTrue();
        org.mockito.ArgumentCaptor<SyncContext> used =
                org.mockito.ArgumentCaptor.forClass(SyncContext.class);
        verify(engine).runCycle(used.capture());
        assertThat(used.getValue().getRepairTables()).containsExactly("new_orders");
        assertThat(used.getValue().isCdcRepairRun()).isTrue();
        verify(engine, never()).resetProject(7L);
        verify(positionStore, never()).recordBaselineStart(any(), any(), anyLong(), any(),
                anyLong());
        verify(positionStore).recordTableBaselineAnchors(eq(7L),
                org.mockito.ArgumentMatchers.argThat(anchors ->
                        "mysql-bin.000010:1500".equals(anchors.get("new_orders"))
                                && anchors.size() == 1));
        verify(positionStore).updateBaselineTableScope(eq(7L),
                org.mockito.ArgumentMatchers.argThat(scope ->
                        scope.size() == 3 && scope.contains("orders")
                                && scope.contains("customers")
                                && scope.contains("new_orders")));
    }

    @Test
    void aPrunedTableIsRemovedFromCoverageSoReAddingItBaselinesAgain() throws Exception {
        CdcPosition position = donePosition(7L, "orders", "customers");
        when(positionStore.find(7L)).thenReturn(java.util.Optional.of(position));

        boolean changed = service.reconcileNewSelectedTables(newSelectionCtx(7L, "orders"));

        assertThat(changed).isFalse();
        verify(engine, never()).runCycle(any());
        verify(positionStore).updateBaselineTableScope(eq(7L),
                org.mockito.ArgumentMatchers.argThat(scope ->
                        scope.size() == 1 && scope.contains("orders")));
    }

    @Test
    void allCoveredSelectedTablesDoNotRunAnotherBaseline() throws Exception {
        CdcPosition position = donePosition(7L, "orders", "customers");
        when(positionStore.find(7L)).thenReturn(java.util.Optional.of(position));

        boolean changed = service.reconcileNewSelectedTables(
                newSelectionCtx(7L, "ORDERS", "customers"));

        assertThat(changed).isFalse();
        verify(engine, never()).runCycle(any());
        verify(positionStore, never()).updateBaselineTableScope(anyLong(), any());
    }

    @Test
    void aFailedTargetedBaselineLeavesCoverageAndAnchorsUnchanged() throws Exception {
        CdcPosition position = donePosition(7L, "orders");
        when(positionStore.find(7L)).thenReturn(java.util.Optional.of(position));
        Connection anchorConn = stubSource("mysql-bin.000010", 1500L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(anchorConn);
        SyncResult failed = new SyncResult();
        failed.addError("target table missing");
        when(engine.runCycle(any())).thenReturn(failed);

        assertThatThrownBy(() -> service.reconcileNewSelectedTables(
                newSelectionCtx(7L, "orders", "new_orders")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("new_orders")
                .hasMessageContaining("target table missing");
        verify(positionStore, never()).recordTableBaselineAnchors(anyLong(), any());
        verify(positionStore, never()).updateBaselineTableScope(anyLong(), any());
    }

    @Test
    void aDeferredTargetedBaselineSurfacesAsPoolContention() throws Exception {
        CdcPosition position = donePosition(7L, "orders");
        when(positionStore.find(7L)).thenReturn(java.util.Optional.of(position));
        Connection anchorConn = stubSource("mysql-bin.000010", 1500L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(anchorConn);
        SyncResult deferred = new SyncResult();
        deferred.setDeferred(true);
        when(engine.runCycle(any())).thenReturn(deferred);

        assertThatThrownBy(() -> service.reconcileNewSelectedTables(
                newSelectionCtx(7L, "orders", "new_orders")))
                .isInstanceOf(com.qqmu.jync.service.connection.PoolContentionException.class);
        verify(positionStore, never()).updateBaselineTableScope(anyLong(), any());
    }

    @Test
    void aLegacyPositionDerivesCoverageFromCompletedProgressRows() throws Exception {
        CdcPosition legacy = new CdcPosition();
        legacy.setProjectId(7L);
        legacy.setBaselineDone(true);
        // A row written before the baseline-table scope column existed.
        legacy.setBaselineTables(null);
        when(positionStore.find(7L)).thenReturn(java.util.Optional.of(legacy));
        com.qqmu.jync.service.sync.SyncStateWriter stateWriter =
                mock(com.qqmu.jync.service.sync.SyncStateWriter.class);
        com.qqmu.jync.model.SyncProgress ordersProgress =
                new com.qqmu.jync.model.SyncProgress();
        ordersProgress.setProjectId(7L);
        ordersProgress.setObjectName("orders");
        ordersProgress.setInitialLoadDone(true);
        when(stateWriter.loadProgressByTable(7L))
                .thenReturn(java.util.Map.of("orders", ordersProgress));
        org.springframework.test.util.ReflectionTestUtils.setField(
                service, "stateWriter", stateWriter);
        Connection anchorConn = stubSource("mysql-bin.000010", 1500L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(anchorConn);
        SyncResult ok = successResult();
        when(engine.runCycle(any())).thenReturn(ok);

        boolean changed = service.reconcileNewSelectedTables(
                newSelectionCtx(7L, "orders", "new_orders"));

        assertThat(changed).isTrue();
        org.mockito.ArgumentCaptor<SyncContext> used =
                org.mockito.ArgumentCaptor.forClass(SyncContext.class);
        verify(engine).runCycle(used.capture());
        assertThat(used.getValue().getRepairTables()).containsExactly("new_orders");
        verify(positionStore).updateBaselineTableScope(eq(7L),
                org.mockito.ArgumentMatchers.argThat(scope ->
                        scope.size() == 1 && scope.contains("orders")));
        verify(positionStore).updateBaselineTableScope(eq(7L),
                org.mockito.ArgumentMatchers.argThat(scope ->
                        scope.size() == 2 && scope.contains("new_orders")));
    }

    @Test
    void keylessNewTableStaysOutOfTheCoveredScopeSoALaterPrimaryKeyStillBaselinesIt()
            throws Exception {
        CdcPosition position = donePosition(7L, "orders");
        when(positionStore.find(7L)).thenReturn(java.util.Optional.of(position));
        Connection anchorConn = stubSource("mysql-bin.000010", 1500L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(anchorConn);
        MetadataReader reader = mock(MetadataReader.class);
        com.qqmu.jync.dto.meta.TableMeta keyless =
                new com.qqmu.jync.dto.meta.TableMeta();
        keyless.setName("new_orders");
        com.qqmu.jync.dto.meta.TableMeta keyed =
                new com.qqmu.jync.dto.meta.TableMeta();
        keyed.setName("good_orders");
        keyed.getPrimaryKeys().add("id");
        when(reader.readTable(any(Connection.class), eq("app"), eq("new_orders")))
                .thenReturn(keyless);
        when(reader.readTable(any(Connection.class), eq("app"), eq("good_orders")))
                .thenReturn(keyed);
        SyncResult ok = successResult();
        when(engine.runCycle(any())).thenReturn(ok);
        com.qqmu.jync.model.Project project = new com.qqmu.jync.model.Project();
        project.setId(7L);
        project.setName("keyless-scope");
        com.qqmu.jync.dto.SyncConfig cfg = new com.qqmu.jync.dto.SyncConfig();
        cfg.setCaptureStrategy(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC);
        cfg.setObjectSelectionExplicit(true);
        cfg.getTables().addAll(java.util.List.of("orders", "new_orders", "good_orders"));
        SyncContext ctx = SyncContext.builder().project(project).config(cfg)
                .sourceConfig(source()).sourceSchema("app").sourceReader(reader).build();

        boolean changed = service.reconcileNewSelectedTables(ctx);

        assertThat(changed).isTrue();
        org.mockito.ArgumentCaptor<SyncContext> used =
                org.mockito.ArgumentCaptor.forClass(SyncContext.class);
        verify(engine).runCycle(used.capture());
        assertThat(used.getValue().getRepairTables()).containsExactly("good_orders");
        verify(positionStore).updateBaselineTableScope(eq(7L),
                org.mockito.ArgumentMatchers.argThat(scope ->
                        scope.size() == 2 && scope.contains("orders")
                                && scope.contains("good_orders")
                                && !scope.contains("new_orders")));
    }

    @Test
    void anExternalAllTablesWildcardStillBaselinesAnExplicitSelectionOnce() throws Exception {
        CdcPosition position = donePosition(7L);
        position.setBaselineTableNames(null);
        position.setExternalBaselineTableNames(
                java.util.Set.of(CdcPosition.EXTERNAL_ALL_TABLES));
        when(positionStore.find(7L)).thenReturn(java.util.Optional.of(position));
        Connection anchorConn = stubSource("mysql-bin.000010", 1500L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(anchorConn);
        SyncResult ok = successResult();
        when(engine.runCycle(any())).thenReturn(ok);

        boolean changed = service.reconcileNewSelectedTables(
                newSelectionCtx(7L, "orders", "new_orders"));

        assertThat(changed).isTrue();
        org.mockito.ArgumentCaptor<SyncContext> used =
                org.mockito.ArgumentCaptor.forClass(SyncContext.class);
        verify(engine).runCycle(used.capture());
        assertThat(used.getValue().getRepairTables())
                .containsExactlyInAnyOrder("orders", "new_orders");
    }

    @Test
    void autoSyncRecordsAMySqlReplayFloorForTheNewTables() throws Exception {
        AutoSyncService autoSync = mock(AutoSyncService.class);
        CdcBaselineService svc = new CdcBaselineService(
                positionStore, clientFactory, taskStore, dataSourceManager, engine,
                redisBaseline, autoSync);
        when(autoSync.reconcile(any(), any(), any(), any()))
                .thenReturn(java.util.List.of("orders2"));
        Connection anchorConn = stubSource("mysql-bin.000010", 1500L, "OFF", null);
        when(dataSourceManager.getConnection(any())).thenReturn(anchorConn);
        MetadataReader reader = mock(MetadataReader.class);
        when(reader.listTableNames(any(Connection.class), any()))
                .thenReturn(java.util.List.of("orders", "orders2"));
        SyncResult ok = successResult();
        when(engine.runCycle(any())).thenReturn(ok);
        com.qqmu.jync.model.Project project = new com.qqmu.jync.model.Project();
        project.setId(51L);
        project.setName("auto-sync-anchor");
        SyncContext ctx = SyncContext.builder().project(project).sourceConfig(source())
                .config(autoSyncConfig(com.qqmu.jync.model.CaptureStrategy.BINLOG_CDC))
                .sourceReader(reader).sourceSchema("app").build();

        assertThat(svc.reconcileAutoSync(ctx)).isTrue();

        verify(positionStore).recordTableBaselineAnchors(eq(51L),
                org.mockito.ArgumentMatchers.argThat(anchors ->
                        anchors.size() == 1
                                && "mysql-bin.000010:1500".equals(anchors.get("orders2"))));
    }

    private SyncResult successResult() {
        SyncResult result = mock(SyncResult.class);
        when(result.isSuccess()).thenReturn(true);
        return result;
    }

    @Test
    void aRedisBaselineThatLostItsLeaseLeavesThePositionRow() {
        doThrow(new LockLostException("lost"))
                .when(redisBaseline).run(any(SyncContext.class), any(), any());

        assertThatThrownBy(() -> service.runBaseline(redisCtx(13L), () -> false))
                .isInstanceOf(LockLostException.class);

        verify(positionStore, never()).delete(anyLong());
        verify(taskStore, never()).recordCdcFailure(anyLong(), any());
    }
}
