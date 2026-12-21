package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import java.sql.Types;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;

class DataSyncServiceAdaptiveChunkTest {

    private static ColumnMeta column(String name, int type, Integer size) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        column.setJdbcType(type);
        column.setSize(size);
        return column;
    }

    private static TableMeta table(ColumnMeta... columns) {
        TableMeta table = new TableMeta();
        table.setName("T");
        table.setColumns(java.util.List.of(columns));
        return table;
    }

    @Test
    void narrowTablesKeepTheConfiguredChunkSize() {
        SyncProperties properties = new SyncProperties();
        properties.setChunkSize(100_000);

        int chunk = new DataSyncService(properties).chunkSizeFor(
                table(column("ID", Types.BIGINT, null),
                        column("NAME", Types.VARCHAR, 64)));

        assertThat(chunk).isEqualTo(100_000);
    }

    @Test
    void aLobColumnShrinksTheChunkButNotBelowTheFloor() {
        SyncProperties properties = new SyncProperties();
        properties.setChunkSize(100_000);

        int chunk = new DataSyncService(properties).chunkSizeFor(
                table(column("ID", Types.BIGINT, null),
                        column("BODY", Types.CLOB, null)));

        assertThat(chunk).isLessThan(100_000).isGreaterThanOrEqualTo(1_000);
    }

    @Test
    void theAdaptiveModeCanBeDisabled() {
        SyncProperties properties = new SyncProperties();
        properties.setChunkSize(100_000);
        properties.setAdaptiveChunkSize(false);

        assertThat(new DataSyncService(properties).chunkSizeFor(
                table(column("BODY", Types.CLOB, null)))).isEqualTo(100_000);
    }

    @Test
    void serverSidePagesAreCappedByRowsAndBytes() {
        SyncProperties properties = new SyncProperties();
        properties.setSameInstanceChunkMaxRows(20_000);
        properties.setSameInstanceChunkTargetBytes(32L * 1024 * 1024);
        DataSyncService service = new DataSyncService(properties);

        assertThat(service.serverSideChunkSize(100_000, 100)).isEqualTo(20_000);
        assertThat(service.serverSideChunkSize(100_000, 64L * 1024)).isEqualTo(512);
        assertThat(service.serverSideChunkSize(100_000, 64L * 1024 * 1024)).isEqualTo(1);
        assertThat(service.serverSideChunkSize(100, 100)).isEqualTo(100);

        properties.setSameInstanceChunkMaxRows(0);
        properties.setSameInstanceChunkTargetBytes(0);
        assertThat(service.serverSideChunkSize(100_000, 64L * 1024)).isEqualTo(100_000);
    }

    @Test
    void wideTablesAreNotSmallTablesAndUseASmallerFetchBuffer() {
        SyncProperties properties = new SyncProperties();
        properties.setSmallTableFastPathMaxBytes(1L * 1024 * 1024);
        properties.setFullLoadFetchSize(2000);
        DataSyncService service = new DataSyncService(properties);
        TableMeta narrow = table(column("ID", Types.BIGINT, null),
                column("NAME", Types.VARCHAR, 64));
        TableMeta wide = table(column("ID", Types.BIGINT, null),
                column("BODY", Types.CLOB, null));

        SyncContext ctx = SyncContext.builder().fullLoadFetchSize(2000).build();
        assertThat(service.smallTableFitsFastPathBytes(narrow, null, ctx, 100)).isTrue();
        assertThat(service.smallTableFitsFastPathBytes(wide, null, ctx, 100)).isFalse();
        assertThat(service.fullLoadFetchSize(SyncContext.builder().fullLoadFetchSize(2000).build(),
                wide, null)).isLessThan(2000).isGreaterThanOrEqualTo(1);
        assertThat(service.fullLoadFetchSize(SyncContext.builder().fullLoadFetchSize(2000).build(),
                narrow, null)).isEqualTo(2000);
        assertThat(service.adaptiveFetchSize(2000, wide, null, ctx)).isLessThan(2000);
        assertThat(service.adaptiveFetchSize(2000, narrow, null, ctx)).isEqualTo(2000);
    }

    @Test
    void histogramCutsAndPhysicalBlockRangesAreDisjointAndBalanced() {
        java.util.List<String> bounds = new java.util.ArrayList<>();
        for (int i = 0; i < 101; i++) {
            bounds.add(String.format("k%03d", i));
        }
        java.util.List<java.util.List<Object>> cuts =
                DataSyncService.histogramCuts(bounds, 4);
        assertThat(cuts).hasSize(3);
        assertThat(cuts).allSatisfy(cut -> assertThat(cut).hasSize(1));
        assertThat(DataSyncService.histogramCuts(bounds, 1)).isEmpty();
        assertThat(DataSyncService.histogramCuts(bounds.subList(0, 2), 4)).isEmpty();

        java.util.List<long[]> ranges = DataSyncService.physicalBlockRanges(1000, 4);
        assertThat(ranges).hasSize(4);
        assertThat(ranges.get(0)[0]).isZero();
        assertThat(ranges.get(ranges.size() - 1)[1]).isEqualTo(1000);
        for (int i = 1; i < ranges.size(); i++) {
            assertThat(ranges.get(i)[0]).isEqualTo(ranges.get(i - 1)[1]);
        }
    }

    @Test
    void onlyConnectionShapedFailuresAreRetryable() {
        assertThat(DataSyncService.isRetryableCopyFailure(
                new SQLException("broken", "08006"))).isTrue();
        assertThat(DataSyncService.isRetryableCopyFailure(
                new SQLException("Connection is closed"))).isTrue();
        assertThat(DataSyncService.isRetryableCopyFailure(
                new SQLException("Error retrieving record: Can not read response from server."
                        + " Expected to read 273 bytes, read 237 bytes before connection was"
                        + " unexpectedly lost", null,
                        new java.io.EOFException("server closed the stream")))).isTrue();
        assertThat(DataSyncService.isRetryableCopyFailure(
                new NullPointerException(
                        "Cannot invoke \"com.mysql.cj.NativeSession.getCancelTimer()\""
                                + " because \"this.session\" is null"))).isTrue();
        assertThat(DataSyncService.isRetryableCopyFailure(
                new SQLException("deadlock", "40001"))).isTrue();
        assertThat(DataSyncService.isRetryableCopyFailure(
                new SQLException("lock wait timeout", "HY000", 1205))).isTrue();
        assertThat(DataSyncService.isRetryableCopyFailure(
                new SQLException("syntax error"))).isFalse();
        assertThat(DataSyncService.isRetryableCopyFailure(
                new StopRequestedException("stop"))).isFalse();
    }
}
