package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.KafkaKeyMode;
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
                .contains("\"AMOUNT\":12.50")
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
    void combinedKeyAndValueEncodingMatchesSeparateEncoding() {
        java.util.List<com.qqmu.jync.dto.meta.ColumnMeta> columns = new java.util.ArrayList<>();
        for (String[] spec : new String[][]{{"ID", "BIGINT"}, {"D", "DATE"},
                {"FLAG", "BIT"}, {"N", "INTEGER"}, {"NAME", "VARCHAR"}}) {
            com.qqmu.jync.dto.meta.ColumnMeta column =
                    new com.qqmu.jync.dto.meta.ColumnMeta();
            column.setName(spec[0]);
            column.setTypeName(spec[1]);
            column.setJdbcType(switch (spec[1]) {
                case "BIGINT" -> Types.BIGINT;
                case "DATE" -> Types.DATE;
                case "BIT" -> Types.BIT;
                case "INTEGER" -> Types.INTEGER;
                default -> Types.VARCHAR;
            });
            columns.add(column);
        }
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        meta.setPrimaryKeys(List.of("ID"));
        meta.setColumns(columns);
        CdcTableBinding binding = CdcTableBinding.of("shop", "orders", meta, "orders", null);
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 7L);
        row.put("d", "2026-01-02");
        row.put("flag", true);
        row.put("n", true);
        row.put("name", "widget");

        KafkaEventCodec.Encoded upsert = codec.encodeUpsert(binding, row,
                com.qqmu.jync.model.KafkaKeyMode.TABLE_AND_PK, 9L, "pos-1");
        assertThat(upsert.key()).isEqualTo(codec.key(binding, row,
                com.qqmu.jync.model.KafkaKeyMode.TABLE_AND_PK));
        assertThat(withoutAt(upsert.value()))
                .isEqualTo(withoutAt(codec.upsert(binding, row, 9L, "pos-1")));
        assertThat(upsert.value()).contains("\"d\":\"2026-01-02\"")
                .contains("\"flag\":1").contains("\"n\":1");

        KafkaEventCodec.Encoded snapshot = codec.encodeSnapshot(binding, row,
                com.qqmu.jync.model.KafkaKeyMode.PK_ONLY, 9L);
        assertThat(snapshot.key()).isEqualTo(codec.key(binding, row,
                com.qqmu.jync.model.KafkaKeyMode.PK_ONLY));
        assertThat(withoutAt(snapshot.value()))
                .isEqualTo(withoutAt(codec.snapshot(binding, row, 9L)));

        KafkaEventCodec.Encoded delete = codec.encodeDelete(binding, row,
                com.qqmu.jync.model.KafkaKeyMode.TABLE_AND_PK, 9L, null);
        assertThat(delete.key()).isEqualTo(codec.key(binding, row,
                com.qqmu.jync.model.KafkaKeyMode.TABLE_AND_PK));
        assertThat(withoutAt(delete.value()))
                .isEqualTo(withoutAt(codec.delete(binding, row, 9L, null)));
    }

    private static String withoutAt(String json) {
        return json.replaceAll(",\"at\":\"[^\"]+\"", "");
    }

    @Test
    void dateAndTimeTextsAreCanonicalizedAndControlCharactersEscaped() {
        java.util.List<com.qqmu.jync.dto.meta.ColumnMeta> columns = new java.util.ArrayList<>();
        for (String[] spec : new String[][]{{"ID", "BIGINT"}, {"D", "DATE"}, {"T", "TIME"},
                {"TEXT", "VARCHAR"}}) {
            com.qqmu.jync.dto.meta.ColumnMeta column =
                    new com.qqmu.jync.dto.meta.ColumnMeta();
            column.setName(spec[0]);
            column.setTypeName(spec[1]);
            column.setJdbcType(switch (spec[1]) {
                case "BIGINT" -> Types.BIGINT;
                case "DATE" -> Types.DATE;
                case "TIME" -> Types.TIME;
                default -> Types.VARCHAR;
            });
            columns.add(column);
        }
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        meta.setPrimaryKeys(List.of("ID"));
        meta.setColumns(columns);
        CdcTableBinding binding = CdcTableBinding.of("shop", "orders", meta, "orders", null);
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("ID", 1L);
        row.put("D", "2026-01-02");
        row.put("T", "12:34:56");
        row.put("TEXT", "a\u0001b\n");

        String event = codec.upsert(binding, row, 1L, null);

        assertThat(event).contains("\"D\":\"2026-01-02\"")
                .contains("\"T\":\"12:34:56\"")
                .contains("a\\u0001b\\n");
    }

    @Test
    void isoDateAndTimestampTextsUseTheFastCanonicalPath() {
        List<ColumnMeta> columns = new ArrayList<>();
        columns.add(column("ID", Types.BIGINT, "BIGINT"));
        columns.add(column("D", Types.DATE, "DATE"));
        columns.add(column("T", Types.TIME, "TIME"));
        columns.add(column("TS", Types.TIMESTAMP, "TIMESTAMP"));
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        meta.setPrimaryKeys(List.of("ID"));
        meta.setColumns(columns);
        CdcTableBinding binding = CdcTableBinding.of("shop", "orders", meta, "orders", null);
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("ID", 1L);
        row.put("D", "2026-01-02");
        row.put("T", "12:34:56");
        row.put("TS", "2026-01-02T03:04:05");

        String event = codec.upsert(binding, row, 1L, null);

        assertThat(event).contains("\"D\":\"2026-01-02\"")
                .contains("\"T\":\"12:34:56\"")
                .contains("\"TS\":\"2026-01-02T03:04:05\"");
    }

    private static ColumnMeta column(String name, int jdbcType, String typeName) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        column.setJdbcType(jdbcType);
        column.setTypeName(typeName);
        return column;
    }

    @Test
    void optionalBeforeImageIsEncodedOnlyWhenProvided() {
        CdcTableBinding binding = binding("orders", "ID");
        Map<String, Object> before = new LinkedHashMap<>(row(1L, "old", BigDecimal.ONE));
        Map<String, Object> after = row(1L, "new", new BigDecimal("2.50"));
        KafkaKeyMode mode = KafkaKeyMode.TABLE_AND_PK;

        KafkaEventCodec.Encoded withBefore = codec.encodeUpsert(binding, after, mode, 7L,
                null, before);
        assertThat(withBefore.value()).contains("\"before\":")
                .contains("\"NAME\":\"old\"").contains("\"after\":")
                .contains("\"NAME\":\"new\"");
        KafkaEventCodec.Encoded noBefore = codec.encodeUpsert(binding, after, mode, 7L,
                null, null);
        assertThat(withoutAt(noBefore.value()))
                .isEqualTo(withoutAt(codec.encodeUpsert(binding, after, mode, 7L, null)
                        .value()))
                .isEqualTo(withoutAt(codec.upsert(binding, after, 7L, null)))
                .doesNotContain("\"before\"");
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
