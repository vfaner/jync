package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TransactionPayloadEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.ColumnType;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import com.qqmu.jync.dto.SyncConfig;

/**
 * Deterministic hot-path regression benchmark for the binlog table filter: wide unselected
 * rows must be discarded without decoding, and a multi-table stream must decode only the
 * selected tables. The time bound is deliberately generous so it guards against accidental
 * full-row decoding rather than machine speed.
 */
class CdcFilteringBenchmarkTest {

    @Test
    void wideUnselectedRowsAreDiscardedWithoutDecoding() throws IOException {
        Map<Long, TableMapEventData> tables = new LinkedHashMap<>();
        tables.put(7L, tableMap(7L, "app", "noise"));
        CdcEventDeserializers.SignedTimeV2WriteRows deserializer =
                new CdcEventDeserializers.SignedTimeV2WriteRows(tables,
                        CdcEventDeserializers.tableFilter(selection("orders"), "app"));
        byte[] wire = new byte[8 + 256 * 1024];
        wire[0] = 7; // table_id = 7, flags zero, then an undecodable wide payload.
        int filtered = 0;
        long started = System.nanoTime();
        for (int i = 0; i < 100; i++) {
            ByteArrayInputStream in = new ByteArrayInputStream(wire);
            in.enterBlock(in.available());
            WriteRowsEventData data = deserializer.deserialize(in);
            if (data instanceof CdcEventDeserializers.FilteredRowsMarker) {
                filtered++;
            }
            assertThat(data.getRows()).isEmpty();
            assertThat(in.available()).isZero();
        }
        long elapsedMs = (System.nanoTime() - started) / 1_000_000L;
        System.out.println("[cdc filtering benchmark] wideUnselectedEvents=100 bytes=256KB"
                + " elapsedMs=" + elapsedMs);
        assertThat(filtered).isEqualTo(100);
        assertThat(elapsedMs).isLessThan(5_000L);
    }

    @Test
    void multiTableStreamDecodesOnlySelectedTables() throws IOException {
        Map<Long, TableMapEventData> tables = new LinkedHashMap<>();
        for (long id = 1; id <= 100; id++) {
            tables.put(id, tableMap(id, "app", id <= 4 ? "selected_" + id : "noise_" + id));
        }
        SyncConfig config = new SyncConfig();
        config.setObjectSelectionExplicit(true);
        for (int i = 1; i <= 4; i++) {
            config.getTables().add("selected_" + i);
        }
        CdcEventDeserializers.SignedTimeV2WriteRows deserializer =
                new CdcEventDeserializers.SignedTimeV2WriteRows(tables,
                        CdcEventDeserializers.tableFilter(config, "app"));
        int decoded = 0;
        int skipped = 0;
        long started = System.nanoTime();
        for (long id = 1; id <= 100; id++) {
            byte[] wire = writeRows(id, 42);
            for (int repeat = 0; repeat < 5; repeat++) {
                ByteArrayInputStream in = new ByteArrayInputStream(wire);
                in.enterBlock(in.available());
                WriteRowsEventData data = deserializer.deserialize(in);
                if (data instanceof CdcEventDeserializers.FilteredRowsMarker) {
                    skipped++;
                } else {
                    decoded++;
                    assertThat(data.getRows()).hasSize(1);
                }
            }
        }
        long elapsedMs = (System.nanoTime() - started) / 1_000_000L;
        System.out.println("[cdc filtering benchmark] multiTableEvents=500 decoded=" + decoded
                + " skipped=" + skipped + " elapsedMs=" + elapsedMs);
        assertThat(decoded).isEqualTo(20);
        assertThat(skipped).isEqualTo(480);
        assertThat(elapsedMs).isLessThan(5_000L);
    }

    @Test
    void compressedPayloadEnvelopeParsingStaysDeferred() throws IOException {
        byte[] payload = new byte[] {1, 2, 3};
        // payload_size=3, compression_type=0, terminator, then raw payload bytes.
        byte[] withPayload = new byte[] {1, 1, 3, 2, 1, 0, 0,
                payload[0], payload[1], payload[2]};
        CdcEventDeserializers.DeferredTransactionPayloadEventDataDeserializer deserializer =
                new CdcEventDeserializers.DeferredTransactionPayloadEventDataDeserializer();
        long started = System.nanoTime();
        for (int i = 0; i < 1000; i++) {
            ByteArrayInputStream in = new ByteArrayInputStream(withPayload);
            in.enterBlock(in.available());
            TransactionPayloadEventData data = deserializer.deserialize(in);
            assertThat(data.getPayload()).hasSize(3);
        }
        long elapsedMs = (System.nanoTime() - started) / 1_000_000L;
        System.out.println("[cdc filtering benchmark] compressedEnvelopes=1000 elapsedMs="
                + elapsedMs);
        assertThat(elapsedMs).isLessThan(5_000L);
    }

    private static SyncConfig selection(String... tables) {
        SyncConfig config = new SyncConfig();
        config.setObjectSelectionExplicit(true);
        for (String table : tables) {
            config.getTables().add(table);
        }
        return config;
    }

    private static TableMapEventData tableMap(long id, String database, String table) {
        TableMapEventData data = new TableMapEventData();
        data.setTableId(id);
        data.setDatabase(database);
        data.setTable(table);
        data.setColumnTypes(new byte[]{(byte) ColumnType.TINY.getCode()});
        data.setColumnMetadata(new int[]{0});
        data.setColumnNullability(new java.util.BitSet());
        return data;
    }

    private static byte[] writeRows(long tableId, int value) {
        byte[] bytes = new byte[12];
        for (int i = 0; i < 6; i++) {
            bytes[i] = (byte) (tableId >>> (8 * i));
        }
        bytes[8] = 1;
        bytes[9] = 1;
        bytes[10] = 0;
        bytes[11] = (byte) value;
        return bytes;
    }
}
