package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.KafkaKeyMode;
import com.qqmu.jync.service.cdc.CdcTableBinding;

import tools.jackson.databind.json.JsonMapper;

/**
 * The relay contract: what the MQ target publishes must be exactly what the next hop's MQ
 * source decodes. Codec and decoder each have unit tests against hand-written JSON, so a
 * field renamed or reshaped on only one side would pass both suites — only this round trip
 * (codec output straight into the decoder, tombstones and key modes included) catches drift.
 */
class KafkaEventRelayContractTest {

    private final KafkaEventCodec codec = new KafkaEventCodec();
    private final KafkaSourceDecoder decoder =
            new KafkaSourceDecoder(JsonMapper.builder().build());

    @Test
    void anUpsertPublishedByTheTargetDecodesIntoTheSameRowOnTheNextHop() {
        CdcTableBinding binding = binding("orders");
        String key = codec.key(binding, row());
        String value = codec.upsert(binding, row(), 3L, "pos-1");

        KafkaSourceEvent event = decoder.decode("jync-changes", 0, 42L, key, value,
                new SyncConfig()).orElseThrow();

        assertThat(event.op()).isEqualTo(KafkaSourceEvent.Op.UPSERT);
        assertThat(event.schema()).isEqualTo("shop");
        assertThat(event.table()).isEqualTo("orders");
        assertThat(event.pk()).containsEntry("ID", 7L);
        assertThat(event.row()).containsEntry("NAME", "tea");
        // The decoder normalizes decimal scale (12.50 -> 12.5); numerically equal is the
        // contract — the target column's own scale decides the stored representation.
        assertThat((BigDecimal) event.row().get("AMOUNT")).isEqualByComparingTo("12.50");
    }

    /** The initial snapshot rides the same contract; the source folds it into an upsert. */
    @Test
    void aSnapshotEventDecodesAsAnUpsertWithTheFullRow() {
        CdcTableBinding binding = binding("orders");
        String key = codec.key(binding, row());
        String value = codec.snapshot(binding, row(), 3L);

        KafkaSourceEvent event = decoder.decode("jync-changes", 0, 7L, key, value,
                new SyncConfig()).orElseThrow();

        assertThat(event.op()).isEqualTo(KafkaSourceEvent.Op.UPSERT);
        assertThat(event.row()).containsEntry("ID", 7L).containsEntry("NAME", "tea");
    }

    /** JSON DELETE carries no after image; the pk survives the round trip. */
    @Test
    void aJsonDeleteDecodesIntoADeleteWithTheSameKey() {
        CdcTableBinding binding = binding("orders");
        String key = codec.key(binding, row());
        String value = codec.delete(binding, row(), 3L, "pos-2");

        KafkaSourceEvent event = decoder.decode("jync-changes", 0, 99L, key, value,
                new SyncConfig()).orElseThrow();

        assertThat(event.op()).isEqualTo(KafkaSourceEvent.Op.DELETE);
        assertThat(event.pk()).containsEntry("ID", 7L);
    }

    /** Tombstone DELETE: null value, identity entirely in the key. */
    @Test
    void aTombstoneDecodesIntoADeleteKeyedByIdenticalPkValues() {
        CdcTableBinding binding = binding("orders");
        String key = codec.key(binding, row(), KafkaKeyMode.TABLE_AND_PK);

        KafkaSourceEvent event = decoder.decode("jync-changes", 0, 100L, key, null,
                new SyncConfig()).orElseThrow();

        assertThat(event.op()).isEqualTo(KafkaSourceEvent.Op.DELETE);
        assertThat(event.table()).isEqualTo("orders");
        assertThat(event.pk()).containsEntry("ID", 7L);
    }

    /** The documented guard: PK_ONLY keys drop the table, so tombstones cannot be decoded. */
    @Test
    void aTombstoneWithAPkOnlyKeyIsRefusedInsteadOfMisrouted() {
        CdcTableBinding binding = binding("orders");
        String key = codec.key(binding, row(), KafkaKeyMode.PK_ONLY);

        assertThatThrownBy(() -> decoder.decode("jync-changes", 0, 101L, key, null,
                new SyncConfig()))
                .isInstanceOf(KafkaSourceFormatException.class)
                .hasMessageContaining("table");
    }

    /** A relay hop only consumes its selected tables; others pass through untouched. */
    @Test
    void theNextHopSelectionStillFiltersForeignTables() {
        CdcTableBinding binding = binding("orders");
        String key = codec.key(binding, row());
        String value = codec.upsert(binding, row(), 3L, "pos-3");
        SyncConfig config = new SyncConfig();
        config.setTables(new LinkedHashSet<>(List.of("customers")));

        assertThat(decoder.decode("jync-changes", 0, 102L, key, value, config)).isEmpty();
    }

    private static CdcTableBinding binding(String table) {
        TableMeta meta = new TableMeta();
        meta.setName(table);
        meta.setPrimaryKeys(List.of("ID"));
        return CdcTableBinding.of("shop", table, meta, table, null);
    }

    private static Map<String, Object> row() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("ID", 7L);
        row.put("NAME", "tea");
        row.put("AMOUNT", new BigDecimal("12.50"));
        return row;
    }
}
