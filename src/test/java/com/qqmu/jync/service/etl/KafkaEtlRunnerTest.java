package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Types;
import java.util.List;
import java.util.Optional;

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.service.kafka.KafkaClients;
import com.qqmu.jync.service.kafka.KafkaTargetService;

/**
 * The Kafka side of ETL: the extraction defines the rows, and every row becomes one keyed
 * UPSERT event. These tests pin the two things a wrong implementation silently gets wrong —
 * which topic the event lands in, and that a database-only write mode never reaches the source.
 */
class KafkaEtlRunnerTest {

    private final EtlSourceFactory sourceFactory = mock(EtlSourceFactory.class);
    private final KafkaTargetService kafkaTargets = mock(KafkaTargetService.class);
    private final KafkaClients kafkaClients = mock(KafkaClients.class);
    private final SyncProperties properties = new SyncProperties();
    private final KafkaEtlRunner runner =
            new KafkaEtlRunner(sourceFactory, kafkaTargets, kafkaClients, properties);

    @Test
    void publishesOneKeyedUpsertPerRowToTheResolvedTopic() throws Exception {
        EtlTask task = task(EtlWriteMode.UPSERT);
        DatabaseConfig source = source();
        KafkaTarget target = target("etl.orders");
        when(kafkaTargets.find(10L)).thenReturn(Optional.of(target));

        EtlSource etlSource = mock(EtlSource.class);
        EtlSourceCursor cursor = mock(EtlSourceCursor.class);
        when(sourceFactory.open(eq(source), any())).thenReturn(etlSource);
        when(etlSource.query(any(), any())).thenReturn(cursor);
        when(cursor.columns()).thenReturn(List.of(
                new EtlSourceColumn("id", Types.INTEGER, "INTEGER", null, null, false),
                new EtlSourceColumn("name", Types.VARCHAR, "VARCHAR", 64, null, true)));
        when(cursor.next()).thenReturn(true, false);
        when(cursor.getObject(1)).thenReturn(7);
        when(cursor.getObject(2)).thenReturn("widget");

        @SuppressWarnings("unchecked")
        Producer<String, String> producer = mock(Producer.class);
        when(kafkaClients.producer(target)).thenReturn(producer);

        EtlRunResult result = runner.run(task, source, 10L, mock(EtlConnectionProvider.class),
                null, null);

        assertThat(result.success()).isTrue();
        assertThat(result.rowsRead()).isEqualTo(1);
        assertThat(result.rowsWritten()).isEqualTo(1);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> record =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(producer).send(record.capture(), any());
        assertThat(record.getValue().topic()).isEqualTo("etl.orders");
        assertThat(record.getValue().key()).contains("\"id\":7");
        assertThat(record.getValue().value()).contains("\"op\":\"UPSERT\"")
                .contains("\"table\":\"orders\"");
        assertThat(header(record.getValue(), "jync-op")).isEqualTo("UPSERT");
        assertThat(header(record.getValue(), "jync-table")).isEqualTo("orders");
        assertThat(header(record.getValue(), "jync-etl-task")).isEqualTo("9");
        verify(producer).flush();
    }

    /** Rows whose async send callback failed never reached the broker: not "written". */
    @Test
    void aFailedAsyncSendIsNotCountedAsWrittenInTheFailureResult() throws Exception {
        EtlTask task = task(EtlWriteMode.UPSERT);
        DatabaseConfig source = source();
        KafkaTarget target = target("etl.orders");
        when(kafkaTargets.find(10L)).thenReturn(Optional.of(target));

        EtlSource etlSource = mock(EtlSource.class);
        EtlSourceCursor cursor = mock(EtlSourceCursor.class);
        when(sourceFactory.open(eq(source), any())).thenReturn(etlSource);
        when(etlSource.query(any(), any())).thenReturn(cursor);
        when(cursor.columns()).thenReturn(List.of(
                new EtlSourceColumn("id", Types.INTEGER, "INTEGER", null, null, false),
                new EtlSourceColumn("name", Types.VARCHAR, "VARCHAR", 64, null, true)));
        when(cursor.next()).thenReturn(true, true, false);
        when(cursor.getObject(1)).thenReturn(7, 8);
        when(cursor.getObject(2)).thenReturn("widget", "gadget");

        @SuppressWarnings("unchecked")
        Producer<String, String> producer = mock(Producer.class);
        when(kafkaClients.producer(target)).thenReturn(producer);
        java.util.concurrent.atomic.AtomicInteger sends =
                new java.util.concurrent.atomic.AtomicInteger();
        when(producer.send(any(), any())).thenAnswer(invocation -> {
            org.apache.kafka.clients.producer.Callback callback = invocation.getArgument(1);
            if (sends.incrementAndGet() == 1) {
                callback.onCompletion(null, null);
            } else {
                callback.onCompletion(null, new RuntimeException("broker disk full"));
            }
            return null;
        });

        EtlRunResult result = runner.run(task, source, 10L,
                mock(EtlConnectionProvider.class), null, null);

        assertThat(result.success()).isFalse();
        assertThat(result.rowsRead()).isEqualTo(2);
        assertThat(result.rowsWritten()).isEqualTo(1);
    }

    @Test
    void aCanceledRunDoesNotCountFailedAsyncSendsAsWritten() throws Exception {
        EtlTask task = task(EtlWriteMode.UPSERT);
        DatabaseConfig source = source();
        KafkaTarget target = target("etl.orders");
        when(kafkaTargets.find(10L)).thenReturn(Optional.of(target));

        EtlSource etlSource = mock(EtlSource.class);
        EtlSourceCursor cursor = mock(EtlSourceCursor.class);
        when(sourceFactory.open(eq(source), any())).thenReturn(etlSource);
        when(etlSource.query(any(), any())).thenReturn(cursor);
        when(cursor.columns()).thenReturn(List.of(
                new EtlSourceColumn("id", Types.INTEGER, "INTEGER", null, null, false),
                new EtlSourceColumn("name", Types.VARCHAR, "VARCHAR", 64, null, true)));
        when(cursor.next()).thenReturn(true, true, false);
        when(cursor.getObject(1)).thenReturn(7, 8);
        when(cursor.getObject(2)).thenReturn("widget", "gadget");

        @SuppressWarnings("unchecked")
        Producer<String, String> producer = mock(Producer.class);
        when(kafkaClients.producer(target)).thenReturn(producer);
        EtlRunControl control = new EtlRunControl(0L);
        EtlRunControl.Handle handle = control.registerTask(9L, null);
        when(producer.send(any(), any())).thenAnswer(invocation -> {
            org.apache.kafka.clients.producer.Callback callback = invocation.getArgument(1);
            callback.onCompletion(null, new RuntimeException("broker disk full"));
            control.cancelTask(9L);
            return null;
        });

        EtlRunResult result = runner.run(task, source, 10L,
                mock(EtlConnectionProvider.class), null, handle);

        assertThat(result.canceled()).isTrue();
        assertThat(result.rowsRead()).isEqualTo(1);
        assertThat(result.rowsWritten()).isZero();
    }

    @Test
    void aRunCanceledBeforeReadingReturnsCanceledEvenForAnEmptySource() throws Exception {
        EtlTask task = task(EtlWriteMode.UPSERT);
        DatabaseConfig source = source();
        KafkaTarget target = target("etl.orders");
        when(kafkaTargets.find(10L)).thenReturn(Optional.of(target));
        EtlSource etlSource = mock(EtlSource.class);
        EtlSourceCursor cursor = mock(EtlSourceCursor.class);
        when(sourceFactory.open(eq(source), any())).thenReturn(etlSource);
        when(etlSource.query(any(), any())).thenReturn(cursor);
        when(cursor.columns()).thenReturn(List.of(
                new EtlSourceColumn("id", Types.INTEGER, "INTEGER", null, null, false)));
        when(cursor.next()).thenReturn(false);
        @SuppressWarnings("unchecked")
        Producer<String, String> producer = mock(Producer.class);
        when(kafkaClients.producer(target)).thenReturn(producer);
        EtlRunControl control = new EtlRunControl(0L);
        EtlRunControl.Handle handle = control.registerTask(9L, null);
        control.cancelTask(9L);

        EtlRunResult result = runner.run(task, source, 10L,
                mock(EtlConnectionProvider.class), null, handle);

        assertThat(result.canceled()).isTrue();
        assertThat(result.rowsRead()).isZero();
        assertThat(result.rowsWritten()).isZero();
        verify(cursor, never()).next();
    }

    @Test
    void aLostLeaseBeforeReadingFailsEvenForAnEmptySource() throws Exception {
        EtlTask task = task(EtlWriteMode.UPSERT);
        DatabaseConfig source = source();
        KafkaTarget target = target("etl.orders");
        when(kafkaTargets.find(10L)).thenReturn(Optional.of(target));
        EtlSource etlSource = mock(EtlSource.class);
        EtlSourceCursor cursor = mock(EtlSourceCursor.class);
        when(sourceFactory.open(eq(source), any())).thenReturn(etlSource);
        when(etlSource.query(any(), any())).thenReturn(cursor);
        when(cursor.columns()).thenReturn(List.of(
                new EtlSourceColumn("id", Types.INTEGER, "INTEGER", null, null, false)));
        when(cursor.next()).thenReturn(false);
        @SuppressWarnings("unchecked")
        Producer<String, String> producer = mock(Producer.class);
        when(kafkaClients.producer(target)).thenReturn(producer);

        EtlRunResult result = runner.run(task, source, 10L,
                mock(EtlConnectionProvider.class), null, null, () -> false);

        assertThat(result.success()).isFalse();
        assertThat(result.errorMessage()).isEqualTo("error.etl.leaseLost");
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.PROGRAM);
        assertThat(result.rowsRead()).isZero();
        verify(cursor, never()).next();
    }

    @Test
    void aDatabaseOnlyWriteModeNeverOpensTheSource() throws Exception {
        EtlTask task = task(EtlWriteMode.OVERWRITE);
        when(kafkaTargets.find(10L)).thenReturn(Optional.of(target("etl.orders")));

        EtlRunResult result = runner.run(task, source(), 10L,
                mock(EtlConnectionProvider.class), null, null);

        assertThat(result.success()).isFalse();
        assertThat(result.errorMessage()).isEqualTo("error.etl.kafka.writeMode");
        verify(sourceFactory, never()).open(any(), any());
    }

    @Test
    void aMissingTargetFailsBeforeAnythingIsRead() {
        EtlRunResult result = runner.run(task(EtlWriteMode.UPSERT), source(), 10L,
                mock(EtlConnectionProvider.class), null, null);

        assertThat(result.success()).isFalse();
        assertThat(result.errorMessage()).isEqualTo("error.etl.kafka.target.missing");
    }

    private static String header(ProducerRecord<String, String> record, String name) {
        var header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(),
                java.nio.charset.StandardCharsets.UTF_8);
    }

    private static EtlTask task(EtlWriteMode mode) {
        EtlTask task = new EtlTask();
        task.setId(9L);
        task.setSourceDbId(1L);
        task.setTargetDbId(10L);
        task.setTargetTable("orders");
        task.setSourceSql("select id, name from orders");
        task.setWriteMode(mode);
        task.setUpsertKeyColumns("id");
        return task;
    }

    private static DatabaseConfig source() {
        DatabaseConfig source = new DatabaseConfig();
        source.setId(1L);
        source.setType(DatabaseType.MYSQL);
        source.setSchemaName("public");
        return source;
    }

    private static KafkaTarget target(String topicTemplate) {
        KafkaTarget target = new KafkaTarget();
        target.setId(10L);
        target.setName("events");
        target.setTopicTemplate(topicTemplate);
        return target;
    }
}
