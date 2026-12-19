package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.LinkedHashSet;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.service.cdc.CdcTableBinding;

import tools.jackson.databind.json.JsonMapper;

class KafkaSourceDecoderTest {

    private final KafkaSourceDecoder decoder =
            new KafkaSourceDecoder(JsonMapper.builderWithJackson2Defaults().build());

    @Test
    void decodesAnUpsertWithItsFullAfterImage() {
        KafkaSourceEvent event = decoder.decode(record(null,
                "{\"event\":\"jync.change\",\"op\":\"UPSERT\",\"table\":\"orders\","
                        + "\"pk\":{\"id\":7},\"after\":{\"id\":7,\"name\":\"widget\"}}"),
                new SyncConfig()).orElseThrow();

        assertThat(event.table()).isEqualTo("orders");
        assertThat(event.op()).isEqualTo(KafkaSourceEvent.Op.UPSERT);
        assertThat(event.row()).containsEntry("id", 7L).containsEntry("name", "widget");
        assertThat(event.pk()).containsEntry("id", 7L);
    }

    @Test
    void decimalNumbersStayBigDecimalForTypeInference() {
        KafkaSourceEvent event = decoder.decode(record(null,
                "{\"op\":\"UPSERT\",\"table\":\"orders\",\"pk\":{\"id\":1},"
                        + "\"after\":{\"id\":1,\"amount\":12.50}}"),
                new SyncConfig()).orElseThrow();

        Object amount = event.row().get("amount");
        assertThat(amount).isInstanceOf(java.math.BigDecimal.class);
        assertThat((java.math.BigDecimal) amount).isEqualByComparingTo("12.50");
    }

    @Test
    void aSnapshotIsAnUpsertForTheTarget() {
        KafkaSourceEvent event = decoder.decode(record(null,
                "{\"op\":\"SNAPSHOT\",\"table\":\"orders\",\"pk\":{\"id\":1},"
                        + "\"after\":{\"id\":1,\"name\":\"seed\"}}"),
                new SyncConfig()).orElseThrow();

        assertThat(event.op()).isEqualTo(KafkaSourceEvent.Op.UPSERT);
        assertThat(event.row()).containsEntry("name", "seed");
    }

    @Test
    void aTombstoneUsesTheKeyTableAndPk() {
        KafkaSourceEvent event = decoder.decode(record(
                "{\"schema\":\"shop\",\"table\":\"orders\",\"pk\":{\"id\":9}}", null),
                new SyncConfig()).orElseThrow();

        assertThat(event.table()).isEqualTo("orders");
        assertThat(event.op()).isEqualTo(KafkaSourceEvent.Op.DELETE);
        assertThat(event.row()).containsEntry("id", 9L);
    }

    @Test
    void aJsonDeleteUsesItsPkObject() {
        KafkaSourceEvent event = decoder.decode(record(null,
                "{\"op\":\"DELETE\",\"table\":\"orders\",\"pk\":{\"id\":3}}"),
                new SyncConfig()).orElseThrow();

        assertThat(event.op()).isEqualTo(KafkaSourceEvent.Op.DELETE);
        assertThat(event.row()).containsEntry("id", 3L);
    }

    @Test
    void theProjectTableSelectionFiltersOtherTables() {
        SyncConfig config = new SyncConfig();
        config.setTables(new LinkedHashSet<>(java.util.List.of("orders")));

        assertThat(decoder.decode(record(null,
                "{\"op\":\"UPSERT\",\"table\":\"customers\",\"pk\":{\"id\":1},"
                        + "\"after\":{\"id\":1}}"), config)).isEmpty();
    }

    @Test
    void anExplicitEmptySelectionMatchesNoTable() {
        SyncConfig config = new SyncConfig();
        config.setObjectSelectionExplicit(true);

        assertThat(decoder.decode(record(null,
                "{\"op\":\"UPSERT\",\"table\":\"orders\",\"pk\":{\"id\":1},"
                        + "\"after\":{\"id\":1}}"), config)).isEmpty();
    }

    @Test
    void bindingCoverageUsesCaseInsensitiveCachedColumnLookup() {
        com.qqmu.jync.dto.meta.TableMeta meta = new com.qqmu.jync.dto.meta.TableMeta();
        meta.setName("orders");
        meta.setPrimaryKeys(java.util.List.of("ID"));
        com.qqmu.jync.dto.meta.ColumnMeta id = new com.qqmu.jync.dto.meta.ColumnMeta();
        id.setName("ID");
        meta.setColumns(java.util.List.of(id));
        CdcTableBinding binding = CdcTableBinding.of("shop", "orders", meta, "orders", null);

        assertThat(binding.coversColumns(java.util.Map.of("id", 1))).isTrue();
        assertThat(binding.coversColumns(java.util.Map.of("id", 1, "extra", 2))).isFalse();
    }

    @Test
    void aTombstoneWithoutAKeyTableIsRefused() {
        assertThatThrownBy(() -> decoder.decode(record("{\"pk\":{\"id\":1}}", null),
                new SyncConfig()))
                .isInstanceOf(KafkaSourceFormatException.class)
                .hasMessageContaining("table");
    }

    @Test
    void anOptionalBeforeFieldIsIgnoredByTheSource() {
        KafkaSourceEvent event = decoder.decode(record(null,
                "{\"op\":\"UPSERT\",\"table\":\"orders\",\"pk\":{\"id\":1},"
                        + "\"before\":{\"id\":1,\"name\":\"old\"},"
                        + "\"after\":{\"id\":1,\"name\":\"new\"}}"),
                new SyncConfig()).orElseThrow();

        assertThat(event.op()).isEqualTo(KafkaSourceEvent.Op.UPSERT);
        assertThat(event.row()).containsEntry("name", "new")
                .doesNotContainKey("before");
    }

    @Test
    void anEmptyValueIsNotMistakenForATombstone() {
        assertThatThrownBy(() -> decoder.decode(
                "orders-topic", 0, 5L,
                "{\"schema\":\"shop\",\"table\":\"orders\",\"pk\":{\"id\":9}}",
                "", new SyncConfig()))
                .isInstanceOfSatisfying(KafkaSourceFormatException.class, e -> {
                    assertThat(e.messageKey())
                            .isEqualTo("error.project.kafkaSource.event.invalid");
                    assertThat(e.getMessage()).contains("value is empty");
                });
    }

    @Test
    void anUpsertWithoutAfterIsRefused() {
        assertThatThrownBy(() -> decoder.decode(record(null,
                "{\"op\":\"UPSERT\",\"table\":\"orders\",\"pk\":{\"id\":1}}"),
                new SyncConfig()))
                .isInstanceOf(KafkaSourceFormatException.class)
                .hasMessageContaining("after");
    }

    @Test
    void nonStringHeaderFieldsAreFormatErrorsInsteadOfRetryWedges() {
        assertThatThrownBy(() -> decoder.decode(record(null,
                "{\"op\":\"UPSERT\",\"table\":{\"bad\":1},\"pk\":{\"id\":1},"
                        + "\"after\":{\"id\":1}}"), new SyncConfig()))
                .isInstanceOf(KafkaSourceFormatException.class)
                .hasMessageContaining("table");
        assertThatThrownBy(() -> decoder.decode(record(null,
                "{\"op\":[\"UPSERT\"],\"table\":\"orders\",\"pk\":{\"id\":1},"
                        + "\"after\":{\"id\":1}}"), new SyncConfig()))
                .isInstanceOf(KafkaSourceFormatException.class)
                .hasMessageContaining("op");
    }

    @Test
    void aPlainBusinessKeyIsIgnoredWhenTheValueSuppliesTheEvent() {
        KafkaSourceEvent event = decoder.decode(record("order-123",
                "{\"op\":\"UPSERT\",\"table\":\"orders\",\"pk\":{\"id\":1},"
                        + "\"after\":{\"id\":1,\"name\":\"widget\"}}"),
                new SyncConfig()).orElseThrow();

        assertThat(event.table()).isEqualTo("orders");
        assertThat(event.op()).isEqualTo(KafkaSourceEvent.Op.UPSERT);
        assertThat(event.row()).containsEntry("name", "widget");
    }

    @Test
    void aNonObjectJsonKeyIsIgnoredForANormalValue() {
        KafkaSourceEvent event = decoder.decode(record("123",
                "{\"op\":\"UPSERT\",\"table\":\"orders\",\"pk\":{\"id\":1},"
                        + "\"after\":{\"id\":1}}"), new SyncConfig()).orElseThrow();

        assertThat(event.table()).isEqualTo("orders");
    }

    @Test
    void anUnrelatedBusinessJsonKeyNeitherPoisonsNorFabricatesSchema() {
        KafkaSourceEvent numericSchema = decoder.decode(record(
                "{\"id\":1,\"schema\":123}",
                "{\"op\":\"UPSERT\",\"table\":\"orders\",\"pk\":{\"id\":1},"
                        + "\"after\":{\"id\":1}}"), new SyncConfig()).orElseThrow();
        assertThat(numericSchema.schema()).isNull();

        KafkaSourceEvent foreignSchema = decoder.decode(record(
                "{\"id\":1,\"schema\":\"other\"}",
                "{\"op\":\"UPSERT\",\"table\":\"orders\",\"pk\":{\"id\":1},"
                        + "\"after\":{\"id\":1}}"), new SyncConfig()).orElseThrow();
        assertThat(foreignSchema.schema()).isNull();
    }

    @Test
    void aTombstoneStillRequiresAJsonKeyObject() {
        assertThatThrownBy(() -> decoder.decode(record("order-123", null),
                new SyncConfig()))
                .isInstanceOfSatisfying(KafkaSourceFormatException.class,
                        e -> assertThat(e.messageKey())
                                .isEqualTo("error.project.kafkaSource.event.invalid"));
    }

    private static ConsumerRecord<String, String> record(String key, String value) {
        return new ConsumerRecord<>("jync-changes", 0, 1L, key, value);
    }
}
