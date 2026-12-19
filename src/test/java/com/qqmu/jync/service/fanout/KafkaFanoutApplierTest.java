package com.qqmu.jync.service.fanout;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.sync.SyncContext;

class KafkaFanoutApplierTest {

    @Test
    void aFanoutUpsertUsesTheSameKeyAndEventContractAsASingleKafkaTarget() throws Exception {
        Producer<String, String> producer = mock(Producer.class);
        KafkaFanoutApplier applier = applier(producer, false);

        applier.applyTransaction("tx:binlog:1", "binlog:1",
                List.of(ChangeEvent.row("binlog:1", "tx:binlog:1", "shop", "orders",
                        ChangeEvent.ChangeOperation.UPSERT, row(1L, "widget"), null, 1L)));

        ProducerRecord<String, String> record = singleRecord(producer);
        assertThat(record.topic()).isEqualTo("jync-orders");
        assertThat(record.key()).isEqualTo(
                "{\"schema\":\"shop\",\"table\":\"orders\",\"pk\":{\"ID\":1}}");
        assertThat(record.value()).contains("\"op\":\"UPSERT\"").contains("\"ID\":1");
        assertThat(header(record, "jync-op")).isEqualTo("UPSERT");
    }

    @Test
    void includeBeforeTargetPublishesTheUpdatePreImage() throws Exception {
        Producer<String, String> producer = mock(Producer.class);
        KafkaFanoutApplier applier = applier(producer, false, true);

        applier.applyTransaction("tx:binlog:3", "binlog:3",
                List.of(ChangeEvent.row("binlog:3", "tx:binlog:3", "shop", "orders",
                        ChangeEvent.ChangeOperation.UPDATE, row(1L, "new"), row(1L, "old"), 3L)));

        ProducerRecord<String, String> record = singleRecord(producer);
        assertThat(record.value()).contains("\"before\":")
                .contains("\"NAME\":\"old\"").contains("\"after\":")
                .contains("\"NAME\":\"new\"");
    }

    @Test
    void includeBeforeOffIgnoresAnEventPreImage() throws Exception {
        Producer<String, String> producer = mock(Producer.class);
        KafkaFanoutApplier applier = applier(producer, false, false);

        applier.applyTransaction("tx:binlog:4", "binlog:4",
                List.of(ChangeEvent.row("binlog:4", "tx:binlog:4", "shop", "orders",
                        ChangeEvent.ChangeOperation.UPDATE, row(1L, "new"), row(1L, "old"), 4L)));

        assertThat(singleRecord(producer).value()).doesNotContain("\"before\"");
    }

    @Test
    void aTombstoneConfiguredTargetSendsANullValueForDeletes() throws Exception {
        Producer<String, String> producer = mock(Producer.class);
        KafkaFanoutApplier applier = applier(producer, true);

        applier.applyTransaction("tx:binlog:2", "binlog:2",
                List.of(ChangeEvent.row("binlog:2", "tx:binlog:2", "shop", "orders",
                        ChangeEvent.ChangeOperation.DELETE, null, row(2L, "old"), 2L)));

        ProducerRecord<String, String> record = singleRecord(producer);
        assertThat(record.value()).isNull();
        assertThat(record.key()).contains("\"ID\":2");
        assertThat(header(record, "jync-op")).isEqualTo("DELETE");
    }

    @Test
    void aBaselineTransactionBecomesSnapshotEvents() throws Exception {
        Producer<String, String> producer = mock(Producer.class);
        KafkaFanoutApplier applier = applier(producer, false);

        applier.applyTransaction("baseline:run:orders:0", "baseline:run", List.of(
                ChangeEvent.row("baseline:run", "baseline:run:orders:0", "shop", "orders",
                        ChangeEvent.ChangeOperation.UPSERT, row(3L, "seed"), null, 3L)));

        ProducerRecord<String, String> record = singleRecord(producer);
        assertThat(record.value()).contains("\"op\":\"SNAPSHOT\"");
        assertThat(header(record, "jync-op")).isEqualTo("SNAPSHOT");
    }

    private static KafkaFanoutApplier applier(Producer<String, String> producer,
                                              boolean tombstone) {
        return applier(producer, tombstone, false);
    }

    private static KafkaFanoutApplier applier(Producer<String, String> producer,
                                              boolean tombstone, boolean includeBefore) {
        Project project = new Project();
        project.setId(7L);
        SyncConfig config = new SyncConfig();
        SyncContext ctx = SyncContext.builder().project(project).config(config).build();
        KafkaTarget target = new KafkaTarget();
        target.setId(3L);
        target.setName("events");
        target.setTopicTemplate("jync-{table}");
        target.setTombstoneDeletes(tombstone);
        target.setIncludeBefore(includeBefore);
        CdcTableBinding binding = binding();
        return new KafkaFanoutApplier(ctx, target, producer, (schema, table) -> binding,
                new CdcRuntimeStats());
    }

    private static CdcTableBinding binding() {
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        meta.setPrimaryKeys(List.of("ID"));
        return CdcTableBinding.of("shop", "orders", meta, "orders", null);
    }

    private static Map<String, Object> row(Long id, String name) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("ID", id);
        row.put("NAME", name);
        return row;
    }

    @SuppressWarnings("unchecked")
    private static ProducerRecord<String, String> singleRecord(
            Producer<String, String> producer) {
        ArgumentCaptor<ProducerRecord<String, String>> records =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(producer, times(1)).send(records.capture(), any(Callback.class));
        return records.getValue();
    }

    private static String header(ProducerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
