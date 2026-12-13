package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * 聚合变更日志的落库契约:窗口到龄才写、一张表一条(ObjectType.DATA + ChangeType.INFO,
 * 行数=upsert+delete),明细带 upsert/delete 拆分与「截至位点」;未到龄不写;
 * close 兜底把剩余窗口全部落库;元数据库写失败只 warn 不外抛(消费线程不能被
 * 可观测性旁路带崩)。
 */
class CdcChangeWindowLoggerTest {

    private final AtomicLong clock = new AtomicLong(1_000L);
    private final SyncStateWriter stateWriter = mock(SyncStateWriter.class);
    private final SyncTaskStore taskStore = mock(SyncTaskStore.class);

    private CdcChangeWindowLogger logger(CdcRuntimeStats stats, long windowMs) {
        return new CdcChangeWindowLogger(7L, stats, stateWriter, taskStore, windowMs,
                1_000L, clock::get);
    }

    @Test
    void dueWindowWritesOneAggregatedLogPerTableWithPositionLabel() {
        CdcRuntimeStats stats = new CdcRuntimeStats(clock::get);
        stats.recordPositionScn(2_112_284L);
        stats.addTableUpserts("ORDERS", 123);
        stats.addTableDeletes("ORDERS", 4);
        CdcChangeWindowLogger logger = logger(stats, 10_000L);

        clock.set(5_000L);
        logger.flushDue();   // 窗口只活了 4s
        verify(stateWriter, never()).recordLogBatch(anyLong(), any());

        clock.set(11_000L);
        logger.flushDue();

        @SuppressWarnings("unchecked")
        ArgumentCaptor<java.util.List<SyncStateWriter.LogRow>> batch =
                ArgumentCaptor.forClass(java.util.List.class);
        verify(stateWriter).recordLogBatch(eq(7L), batch.capture());
        SyncStateWriter.LogRow row = batch.getValue().get(0);
        assertThat(row.objectType()).isEqualTo(ObjectType.DATA);
        assertThat(row.objectName()).isEqualTo("ORDERS");
        assertThat(row.changeType()).isEqualTo(ChangeType.INFO);
        assertThat(row.details()).contains("123 upserts", "4 deletes", "through SCN 2112284");
        assertThat(row.affectedRows()).isEqualTo(127);
        org.mockito.ArgumentCaptor<java.util.Map<String, Long>> progressRows =
                org.mockito.ArgumentCaptor.forClass(java.util.Map.class);
        verify(stateWriter).recordCdcTableProgressBatch(eq(7L), progressRows.capture(), any());
        assertThat(progressRows.getValue()).containsEntry("ORDERS", 127L);

        // 已交接:到龄再刷不重复写
        clock.set(20_000L);
        logger.flushDue();
        verify(stateWriter, org.mockito.Mockito.times(1)).recordLogBatch(anyLong(), any());
    }

    @Test
    void closeFlushesRemainingUndueWindows() {
        CdcRuntimeStats stats = new CdcRuntimeStats(clock::get);
        stats.recordPosition("mysql-bin.000003", 154L, null);
        stats.addTableUpserts("AUDIT", 9);
        CdcChangeWindowLogger logger = logger(stats, 10_000L);

        logger.close();   // 不推进时钟:未到龄也必须在停机时落库

        @SuppressWarnings("unchecked")
        ArgumentCaptor<java.util.List<SyncStateWriter.LogRow>> batch =
                ArgumentCaptor.forClass(java.util.List.class);
        verify(stateWriter).recordLogBatch(eq(7L), batch.capture());
        SyncStateWriter.LogRow row = batch.getValue().get(0);
        assertThat(row.objectName()).isEqualTo("AUDIT");
        assertThat(row.details()).contains("9 upserts", "through mysql-bin.000003:154");
        assertThat(row.affectedRows()).isEqualTo(9);
    }

    @Test
    void aFailingLogWriteDoesNotEscape() {
        CdcRuntimeStats stats = new CdcRuntimeStats(clock::get);
        stats.addTableDeletes("ORDERS", 2);
        doThrow(new RuntimeException("meta DB down")).when(stateWriter)
                .recordLogBatch(anyLong(), any());
        CdcChangeWindowLogger logger = logger(stats, 10_000L);
        clock.set(20_000L);

        assertThatCode(logger::flushDue).doesNotThrowAnyException();
    }

    @Test
    void noPositionMeansNoThroughClause() {
        CdcRuntimeStats stats = new CdcRuntimeStats(clock::get);
        stats.addTableUpserts("T", 1);
        CdcChangeWindowLogger logger = logger(stats, 10_000L);
        clock.set(20_000L);

        logger.flushDue();

        @SuppressWarnings("unchecked")
        ArgumentCaptor<java.util.List<SyncStateWriter.LogRow>> batch =
                ArgumentCaptor.forClass(java.util.List.class);
        verify(stateWriter).recordLogBatch(eq(7L), batch.capture());
        SyncStateWriter.LogRow row = batch.getValue().get(0);
        assertThat(row.details()).contains("1 upserts");
        assertThat(row.affectedRows()).isEqualTo(1);
    }

    @Test
    void aWindowWithAppliedRowsAdvancesTheLastSyncTimeOncePerFlush() {
        CdcRuntimeStats stats = new CdcRuntimeStats(clock::get);
        stats.addTableUpserts("ORDERS", 3);
        stats.addTableDeletes("ORDERS", 1);
        stats.addTableUpserts("AUDIT", 2);   // 两表同批落库,只推进一次
        CdcChangeWindowLogger logger = logger(stats, 10_000L);
        clock.set(20_000L);

        logger.flushDue();

        verify(taskStore, times(1)).markCdcDataApplied(7L);
    }

    @Test
    void anIdleTickDoesNotTouchTheTask() {
        CdcChangeWindowLogger logger = logger(new CdcRuntimeStats(clock::get), 10_000L);
        clock.set(20_000L);

        logger.flushDue();

        verify(taskStore, never()).markCdcDataApplied(anyLong());
    }

    @Test
    void aFailingLogWriteDoesNotSuppressTheTimestamp() {
        // 数据已经落进目标库,变更日志写失败只是少了审计记录,不能连带瞒掉「上次同步」。
        CdcRuntimeStats stats = new CdcRuntimeStats(clock::get);
        stats.addTableDeletes("ORDERS", 2);
        doThrow(new RuntimeException("meta DB down")).when(stateWriter)
                .recordLogBatch(anyLong(), any());
        CdcChangeWindowLogger logger = logger(stats, 10_000L);
        clock.set(20_000L);

        logger.flushDue();

        verify(taskStore).markCdcDataApplied(7L);
    }

    @Test
    void aFailingTaskWriteDoesNotEscape() {
        // 时间戳写入同样是旁路:元数据库不可用时消费线程不能被它带崩。
        CdcRuntimeStats stats = new CdcRuntimeStats(clock::get);
        stats.addTableUpserts("ORDERS", 1);
        doThrow(new RuntimeException("meta DB down")).when(taskStore)
                .markCdcDataApplied(anyLong());
        CdcChangeWindowLogger logger = logger(stats, 10_000L);
        clock.set(20_000L);

        assertThatCode(logger::flushDue).doesNotThrowAnyException();
    }
}
