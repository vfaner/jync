package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.sync.SyncContext;

class KafkaCdcTargetTransactionTest {

    @Test
    void upsertsAndDeletesAreSentAndFlushedBeforeTheTransactionCommits() throws Exception {
        Producer<String, String> producer = mock(Producer.class);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        KafkaCdcTargetTransaction tx = transaction(producer, stats);
        CdcTableBinding binding = binding();

        tx.applyUpserts(binding, List.of(row(1L, "one")));
        tx.applyDeletes(binding, List.of(row(2L, "two")));
        tx.commit();

        ArgumentCaptor<ProducerRecord<String, String>> records =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(producer, times(2)).send(records.capture(), any(Callback.class));
        verify(producer).flush();
        assertThat(records.getAllValues().get(0).topic()).isEqualTo("jync-orders");
        assertThat(records.getAllValues().get(0).value()).contains("\"op\":\"UPSERT\"");
        assertThat(records.getAllValues().get(1).value()).contains("\"op\":\"DELETE\"");
        // Per-table counters already advance the project-wide totals; counting the sums
        // again would show every streamed row twice on the detail card.
        assertThat(stats.getRowsApplied()).isEqualTo(2L);
    }

    @Test
    void aTombstoneDeleteSendsANullValueButKeepsTheKeyAndOperationHeader() throws Exception {
        Producer<String, String> producer = mock(Producer.class);
        KafkaCdcTargetTransaction tx = transaction(producer, new CdcRuntimeStats(), true);

        tx.applyDeletes(binding(), List.of(row(2L, "two")));
        tx.commit();

        ArgumentCaptor<ProducerRecord<String, String>> records =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(producer).send(records.capture(), any(Callback.class));
        ProducerRecord<String, String> record = records.getValue();
        assertThat(record.value()).isNull();
        assertThat(record.key()).contains("\"ID\":2");
        assertThat(record.headers().lastHeader("jync-op").value())
                .isEqualTo("DELETE".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    @Test
    void includeBeforeOptionAddsTheBeforeImageToUpserts() throws Exception {
        Producer<String, String> producer = mock(Producer.class);
        KafkaCdcTargetTransaction tx = transaction(producer, new CdcRuntimeStats(), false, true);

        tx.applyUpsertsWithBefore(binding(), List.of(row(1L, "new")),
                List.of(java.util.Map.of("ID", 1L, "NAME", "old")));
        tx.commit();

        ArgumentCaptor<ProducerRecord<String, String>> records =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(producer).send(records.capture(), any(Callback.class));
        assertThat(records.getValue().value()).contains("\"before\":")
                .contains("\"NAME\":\"old\"").contains("\"NAME\":\"new\"");
    }

    @Test
    void includeBeforeOffIgnoresBeforeRows() throws Exception {
        Producer<String, String> producer = mock(Producer.class);
        KafkaCdcTargetTransaction tx = transaction(producer, new CdcRuntimeStats(), false, false);

        tx.applyUpsertsWithBefore(binding(), List.of(row(1L, "new")),
                List.of(java.util.Map.of("ID", 1L, "NAME", "old")));
        tx.commit();

        ArgumentCaptor<ProducerRecord<String, String>> records =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(producer).send(records.capture(), any(Callback.class));
        assertThat(records.getValue().value()).doesNotContain("\"before\"");
    }

    @Test
    void oversizedBeforeImageIsOmittedAndCounted() throws Exception {
        Producer<String, String> producer = mock(Producer.class);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        KafkaCdcTargetTransaction tx =
                transactionWithLimits(producer, stats, false, true, 10, 1_048_576);

        tx.applyUpsertsWithBefore(binding(), List.of(row(1L, "new")),
                List.of(java.util.Map.of("ID", 1L, "NAME", "old-value-that-exceeds")));
        tx.commit();

        ArgumentCaptor<ProducerRecord<String, String>> records =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(producer).send(records.capture(), any(Callback.class));
        assertThat(records.getValue().value()).doesNotContain("\"before\"");
        assertThat(stats.snapshot().get("beforeOversize")).isEqualTo(1L);
    }

    @Test
    void combinedEventOverMaxRequestBytesOmitsBefore() throws Exception {
        Producer<String, String> producer = mock(Producer.class);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        KafkaCdcTargetTransaction tx =
                transactionWithLimits(producer, stats, false, true, 0, 1_024);

        // The guard counts key + headers too, so make before large enough to push the
        // complete record over 1 KiB while after alone still fits.
        tx.applyUpsertsWithBefore(binding(), List.of(row(1L, "new")),
                List.of(java.util.Map.of("ID", 1L, "NAME", "old-" + "x".repeat(900))));
        tx.commit();

        ArgumentCaptor<ProducerRecord<String, String>> records =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(producer).send(records.capture(), any(Callback.class));
        assertThat(records.getValue().value()).doesNotContain("\"before\"");
        assertThat(stats.snapshot().get("beforeOversize")).isEqualTo(1L);
    }

    @Test
    void aSynchronousProduceFailureDoesNotAdvanceThePosition() {
        Producer<String, String> producer = mock(Producer.class);
        doThrow(new KafkaException("broker down")).when(producer)
                .send(any(ProducerRecord.class), any(Callback.class));
        KafkaCdcTargetTransaction tx = transaction(producer);

        assertThatThrownBy(() -> tx.applyUpserts(binding(), List.of(row(1L, "one"))))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("Kafka send failed");
    }

    private static KafkaCdcTargetTransaction transaction(Producer<String, String> producer) {
        return transaction(producer, new CdcRuntimeStats());
    }

    private static KafkaCdcTargetTransaction transaction(Producer<String, String> producer,
                                                        CdcRuntimeStats stats) {
        return transaction(producer, stats, false);
    }

    private static KafkaCdcTargetTransaction transaction(Producer<String, String> producer,
                                                        CdcRuntimeStats stats,
                                                        boolean tombstoneDeletes) {
        return transaction(producer, stats, tombstoneDeletes, false);
    }

    private static KafkaCdcTargetTransaction transaction(Producer<String, String> producer,
                                                        CdcRuntimeStats stats,
                                                        boolean tombstoneDeletes,
                                                        boolean includeBefore) {
        return transactionWithLimits(producer, stats, tombstoneDeletes, includeBefore,
                262_144, 1_048_576);
    }

    private static KafkaCdcTargetTransaction transactionWithLimits(
            Producer<String, String> producer, CdcRuntimeStats stats, boolean tombstoneDeletes,
            boolean includeBefore, int beforeMaxBytes, int maxRequestBytes) {
        Project project = new Project();
        project.setId(7L);
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(new SyncConfig())
                .build();
        KafkaTarget target = new KafkaTarget();
        target.setId(3L);
        target.setName("events");
        target.setTopicTemplate("jync-{table}");
        target.setTombstoneDeletes(tombstoneDeletes);
        target.setIncludeBefore(includeBefore);
        target.setBeforeMaxBytes(beforeMaxBytes);
        target.setMaxRequestBytes(maxRequestBytes);
        return new KafkaCdcTargetTransaction(ctx, target, producer, stats);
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
}
