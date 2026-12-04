package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.service.cdc.CdcTableBinding;

class KafkaEventCodecTest {

    private final KafkaEventCodec codec = new KafkaEventCodec();

    @Test
    void aRowIsKeyedByTableAndPrimaryKeyAndCarriesTheAfterImage() {
        CdcTableBinding binding = binding("orders", "ID");
        Map<String, Object> row = row(1L, "widget", new BigDecimal("12.50"));

        String key = codec.key(binding, row);
        String event = codec.upsert(binding, row, 7L, "mysql-bin.000001:120");

        assertThat(key).isEqualTo(
                "{\"schema\":\"shop\",\"table\":\"orders\",\"pk\":{\"ID\":1}}");
        assertThat(event).contains("\"event\":\"jync.change\"")
                .contains("\"op\":\"UPSERT\"")
                .contains("\"projectId\":7")
                .contains("\"after\":")
                .contains("\"NAME\":\"widget\"")
                .contains("\"AMOUNT\":\"12.50\"")
                .contains("\"position\":\"mysql-bin.000001:120\"");
    }

    @Test
    void deleteAndSnapshotUseTheirOwnOperation() {
        CdcTableBinding binding = binding("orders", "ID");
        Map<String, Object> row = row(1L, "widget", new BigDecimal("12.50"));

        assertThat(codec.delete(binding, row, 7L, null))
                .contains("\"op\":\"DELETE\"")
                .doesNotContain("\"after\":");
        assertThat(codec.snapshot(binding, row, 7L))
                .contains("\"op\":\"SNAPSHOT\"")
                .contains("\"after\":");
    }

    @Test
    void theSnapshotAndStreamRepresentationsOfATemporalKeyAgree() {
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setJdbcType(Types.TIMESTAMP);
        id.setTypeName("TIMESTAMP");
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        meta.setPrimaryKeys(List.of("ID"));
        meta.setColumns(List.of(id));
        CdcTableBinding binding = CdcTableBinding.of("shop", "orders", meta, "orders", null);

        Map<String, Object> snapshot = new LinkedHashMap<>();
        snapshot.put("ID", "2026-01-01 00:00:00");
        Map<String, Object> stream = new LinkedHashMap<>();
        stream.put("ID", java.sql.Timestamp.valueOf("2026-01-01 00:00:00"));

        String snapshotKey = codec.key(binding, snapshot);
        String streamKey = codec.key(binding, stream);
        assertThat(snapshotKey).isEqualTo(streamKey)
                .contains("2026-01-01T00:00:00");
        assertThat(codec.snapshot(binding, snapshot, 1L))
                .contains("\"op\":\"SNAPSHOT\"")
                .contains("\"after\":{\"ID\":\"2026-01-01T00:00:00\"}");
        assertThat(codec.upsert(binding, stream, 1L, null))
                .contains("\"op\":\"UPSERT\"")
                .contains("\"after\":{\"ID\":\"2026-01-01T00:00:00\"}");
    }

    @Test
    void pkOnlyModeDropsTheSchemaAndTableFromTheKey() {
        CdcTableBinding binding = binding("orders", "ID");
        Map<String, Object> row = row(1L, "widget", new BigDecimal("12.50"));

        assertThat(codec.key(binding, row, com.qqmu.jync.model.KafkaKeyMode.PK_ONLY))
                .isEqualTo("{\"pk\":{\"ID\":1}}");
        assertThat(codec.key(binding, row, null))
                .isEqualTo("{\"schema\":\"shop\",\"table\":\"orders\",\"pk\":{\"ID\":1}}");
    }

    @Test
    void aRowWithoutACompletePrimaryKeyHasNoKey() {
        CdcTableBinding binding = binding("orders", "ID");
        Map<String, Object> row = row(null, "widget", new BigDecimal("1"));
        assertThat(codec.key(binding, row)).isNull();
    }

    @Test
    void unsupportedValuesFailInsteadOfSilentlyDroppingTheChange() {
        CdcTableBinding binding = binding("orders", "ID");
        Map<String, Object> row = row(1L, "widget", new Object());

        assertThatThrownBy(() -> codec.upsert(binding, row, 7L, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot encode");
    }

    private static CdcTableBinding binding(String table, String... pk) {
        TableMeta meta = new TableMeta();
        meta.setName(table);
        meta.setPrimaryKeys(List.of(pk));
        return CdcTableBinding.of("shop", table, meta, table, null);
    }

    private static Map<String, Object> row(Object id, String name, Object amount) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("ID", id);
        row.put("NAME", name);
        row.put("AMOUNT", amount);
        return row;
    }
}
