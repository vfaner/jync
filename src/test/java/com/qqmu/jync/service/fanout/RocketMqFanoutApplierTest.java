package com.qqmu.jync.service.fanout;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.MessageQueueSelector;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.MqType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.sync.SyncContext;

/** RocketMQ fan-out publishes the same JSON contract as a single-target RocketMQ sink. */
class RocketMqFanoutApplierTest {

    @Test
    void aFanoutUpsertUsesTheSameKeyAndEventContractAsASingleTarget() throws Exception {
        DefaultMQProducer producer = successfulProducer();
        RocketMqFanoutApplier applier = applier(producer, false);

        applier.applyTransaction("tx:binlog:1", "binlog:1",
                List.of(ChangeEvent.row("binlog:1", "tx:binlog:1", "shop", "orders",
                        ChangeEvent.ChangeOperation.UPSERT, row(1L, "widget"), null, 1L)));

        Message message = singleMessage(producer);
        assertThat(message.getTopic()).isEqualTo("jync-orders");
        assertThat(message.getKeys()).isEqualTo(
                "{\"schema\":\"shop\",\"table\":\"orders\",\"pk\":{\"ID\":1}}");
        assertThat(body(message)).contains("\"op\":\"UPSERT\"").contains("\"ID\":1");
        assertThat(message.getUserProperty("jync-op")).isEqualTo("UPSERT");
        assertThat(message.getUserProperty("jync-project")).isEqualTo("7");
    }

    @Test
    void includeBeforeTargetPublishesTheUpdatePreImage() throws Exception {
        DefaultMQProducer producer = successfulProducer();
        RocketMqFanoutApplier applier = applier(producer, false, false, true);

        applier.applyTransaction("tx:binlog:5", "binlog:5",
                List.of(ChangeEvent.row("binlog:5", "tx:binlog:5", "shop", "orders",
                        ChangeEvent.ChangeOperation.UPDATE, row(1L, "new"), row(1L, "old"), 5L)));

        assertThat(body(singleMessage(producer))).contains("\"before\":")
                .contains("\"NAME\":\"old\"");
    }

    @Test
    void staleKafkaMaxRequestDoesNotCapRocketMqFanoutBefore() throws Exception {
        DefaultMQProducer producer = successfulProducer();
        Project project = new Project();
        project.setId(7L);
        SyncContext ctx = SyncContext.builder()
                .project(project).config(new SyncConfig()).build();
        KafkaTarget target = new KafkaTarget();
        target.setId(3L);
        target.setName("events");
        target.setMqType(MqType.ROCKETMQ);
        target.setTopicTemplate("jync-{table}");
        target.setIncludeBefore(true);
        target.setMaxRequestBytes(1_024);
        CdcTableBinding binding = binding();
        RocketMqFanoutApplier applier = new RocketMqFanoutApplier(ctx, target, producer,
                (schema, table) -> binding, new CdcRuntimeStats());

        String large = "x".repeat(2_000);
        applier.applyTransaction("tx:binlog:6", "binlog:6",
                List.of(ChangeEvent.row("binlog:6", "tx:binlog:6", "shop", "orders",
                        ChangeEvent.ChangeOperation.UPDATE, row(1L, "new"), row(1L, large), 6L)));

        assertThat(body(singleMessage(producer))).contains("\"before\":");
    }

    @Test
    void aDeleteIsAlwaysAJsonEventEvenWhenTombstonesAreConfigured() throws Exception {
        DefaultMQProducer producer = successfulProducer();
        RocketMqFanoutApplier applier = applier(producer, true);

        applier.applyTransaction("tx:binlog:2", "binlog:2",
                List.of(ChangeEvent.row("binlog:2", "tx:binlog:2", "shop", "orders",
                        ChangeEvent.ChangeOperation.DELETE, null, row(2L, "old"), 2L)));

        Message message = singleMessage(producer);
        assertThat(body(message)).contains("\"op\":\"DELETE\"");
        assertThat(message.getUserProperty("jync-op")).isEqualTo("DELETE");
    }

    @Test
    void aBaselineTransactionBecomesSnapshotEvents() throws Exception {
        DefaultMQProducer producer = successfulProducer();
        RocketMqFanoutApplier applier = applier(producer, false);

        applier.applyTransaction("baseline:run:orders:0", "baseline:run", List.of(
                ChangeEvent.row("baseline:run", "baseline:run:orders:0", "shop", "orders",
                        ChangeEvent.ChangeOperation.UPSERT, row(3L, "seed"), null, 3L)));

        Message message = singleMessage(producer);
        assertThat(body(message)).contains("\"op\":\"SNAPSHOT\"");
        assertThat(message.getUserProperty("jync-op")).isEqualTo("SNAPSHOT");
    }

    @Test
    void skipFullLoadDropsTheBaselineTransaction() throws Exception {
        DefaultMQProducer producer = successfulProducer();
        RocketMqFanoutApplier applier = applier(producer, false, true);

        applier.applyTransaction("baseline:run:orders:0", "baseline:run", List.of(
                ChangeEvent.row("baseline:run", "baseline:run:orders:0", "shop", "orders",
                        ChangeEvent.ChangeOperation.UPSERT, row(3L, "seed"), null, 3L)));

        verify(producer, never()).send(any(Message.class), any(MessageQueueSelector.class), any(),
                any(SendCallback.class));
    }

    @Test
    void aFailedAsyncSendFailsTheTransaction() throws Exception {
        DefaultMQProducer producer = mock(DefaultMQProducer.class);
        doAnswer(invocation -> {
            SendCallback callback = invocation.getArgument(3);
            callback.onException(new RuntimeException("broker down"));
            return null;
        }).when(producer).send(any(Message.class), any(MessageQueueSelector.class), any(),
                any(SendCallback.class));
        RocketMqFanoutApplier applier = applier(producer, false);

        assertThatThrownBy(() -> applier.applyTransaction("tx:binlog:3", "binlog:3",
                List.of(ChangeEvent.row("binlog:3", "tx:binlog:3", "shop", "orders",
                        ChangeEvent.ChangeOperation.UPSERT, row(4L, "x"), null, 4L))))
                .isInstanceOf(java.sql.SQLException.class)
                .hasMessageContaining("broker down");
    }

    /**
     * An oversized body is rejected by the client synchronously and fails identically on every
     * replay; the fan-out supervisor must park the target as fatal instead of restarting the
     * worker every five minutes forever.
     */
    @Test
    void anOversizedBodyParksTheTargetAsFatal() throws Exception {
        DefaultMQProducer producer = mock(DefaultMQProducer.class);
        doAnswer(invocation -> {
            SendCallback callback = invocation.getArgument(3);
            callback.onException(new org.apache.rocketmq.client.exception.MQClientException(
                    "the message body size over max value, MAX: 4194304", null));
            return null;
        }).when(producer).send(any(Message.class), any(MessageQueueSelector.class), any(),
                any(SendCallback.class));
        RocketMqFanoutApplier applier = applier(producer, false);

        assertThatThrownBy(() -> applier.applyTransaction("tx:binlog:3", "binlog:3",
                List.of(ChangeEvent.row("binlog:3", "tx:binlog:3", "shop", "orders",
                        ChangeEvent.ChangeOperation.UPSERT, row(4L, "x"), null, 4L))))
                .isInstanceOf(FanoutFatalTargetException.class)
                .hasMessageContaining("size over max");
    }

    private static RocketMqFanoutApplier applier(DefaultMQProducer producer,
                                                 boolean tombstone) {
        return applier(producer, tombstone, false);
    }

    private static RocketMqFanoutApplier applier(DefaultMQProducer producer,
                                                 boolean tombstone, boolean skipFullLoad) {
        return applier(producer, tombstone, skipFullLoad, false);
    }

    private static RocketMqFanoutApplier applier(DefaultMQProducer producer,
                                                 boolean tombstone, boolean skipFullLoad,
                                                 boolean includeBefore) {
        Project project = new Project();
        project.setId(7L);
        SyncConfig config = new SyncConfig();
        SyncContext ctx = SyncContext.builder().project(project).config(config).build();
        KafkaTarget target = new KafkaTarget();
        target.setId(3L);
        target.setName("events");
        target.setMqType(MqType.ROCKETMQ);
        target.setTopicTemplate("jync-{table}");
        target.setTombstoneDeletes(tombstone);
        target.setSkipFullLoad(skipFullLoad);
        target.setIncludeBefore(includeBefore);
        CdcTableBinding binding = binding();
        return new RocketMqFanoutApplier(ctx, target, producer,
                (schema, table) -> binding, new CdcRuntimeStats());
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

    private static DefaultMQProducer successfulProducer() throws Exception {
        DefaultMQProducer producer = mock(DefaultMQProducer.class);
        doAnswer(invocation -> {
            SendCallback callback = invocation.getArgument(3);
            callback.onSuccess(new SendResult());
            return null;
        }).when(producer).send(any(Message.class), any(MessageQueueSelector.class), any(),
                any(SendCallback.class));
        return producer;
    }

    private static Message singleMessage(DefaultMQProducer producer) throws Exception {
        ArgumentCaptor<Message> messages = ArgumentCaptor.forClass(Message.class);
        verify(producer).send(messages.capture(), any(MessageQueueSelector.class), any(),
                any(SendCallback.class));
        return messages.getValue();
    }

    private static String body(Message message) {
        return new String(message.getBody(), StandardCharsets.UTF_8);
    }
}
