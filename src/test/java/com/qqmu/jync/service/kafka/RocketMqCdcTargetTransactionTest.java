package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.sql.Types;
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
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.MqType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.sync.SyncContext;

class RocketMqCdcTargetTransactionTest {

    @Test
    void publishesKeyedJsonWithJyncProperties() throws Exception {
        DefaultMQProducer producer = successfulProducer();
        RocketMqCdcTargetTransaction transaction =
                new RocketMqCdcTargetTransaction(context(), target(), producer,
                        new CdcRuntimeStats());

        transaction.applyUpserts(binding(), List.of(Map.of("id", 7, "name", "widget")));
        transaction.commit();

        ArgumentCaptor<Message> captor = ArgumentCaptor.forClass(Message.class);
        verify(producer).send(captor.capture(), any(MessageQueueSelector.class), any(),
                any(SendCallback.class));
        Message message = captor.getValue();
        assertThat(message.getTopic()).isEqualTo("jync-orders");
        assertThat(message.getKeys()).contains("\"id\":7");
        assertThat(new String(message.getBody(), java.nio.charset.StandardCharsets.UTF_8))
                .contains("\"op\":\"UPSERT\"").contains("\"table\":\"orders\"");
        assertThat(message.getUserProperty("jync-op")).isEqualTo("UPSERT");
        assertThat(message.getUserProperty("jync-table")).isEqualTo("orders");
        assertThat(message.getUserProperty("jync-project")).isEqualTo("9");
    }

    /** Tags configured on the target must reach the wire, or broker-side tag filters drop every event. */
    @Test
    void configuredTagsReachTheMessageSoBrokerTagFiltersKeepWorking() throws Exception {
        DefaultMQProducer producer = successfulProducer();
        KafkaTarget target = target();
        target.setTags("jync-sync");

        RocketMqCdcTargetTransaction transaction =
                new RocketMqCdcTargetTransaction(context(), target, producer,
                        new CdcRuntimeStats());
        transaction.applyUpserts(binding(), List.of(Map.of("id", 7, "name", "widget")));
        transaction.commit();

        ArgumentCaptor<Message> captor = ArgumentCaptor.forClass(Message.class);
        verify(producer).send(captor.capture(), any(MessageQueueSelector.class), any(),
                any(SendCallback.class));
        assertThat(captor.getValue().getTags()).isEqualTo("jync-sync");
    }

    @Test
    void aTombstoneSettingStillUsesJsonDeleteOnRocketMq() throws Exception {
        DefaultMQProducer producer = successfulProducer();
        KafkaTarget target = target();
        target.setTombstoneDeletes(true);
        RocketMqCdcTargetTransaction transaction =
                new RocketMqCdcTargetTransaction(context(), target, producer,
                        new CdcRuntimeStats());

        transaction.applyDeletes(binding(), List.of(Map.of("id", 7)));
        transaction.commit();

        ArgumentCaptor<Message> captor = ArgumentCaptor.forClass(Message.class);
        verify(producer).send(captor.capture(), any(MessageQueueSelector.class), any(),
                any(SendCallback.class));
        assertThat(new String(captor.getValue().getBody(),
                java.nio.charset.StandardCharsets.UTF_8)).contains("\"op\":\"DELETE\"");
    }

    @Test
    void includeBeforeOptionAddsTheBeforeImageToUpserts() throws Exception {
        DefaultMQProducer producer = successfulProducer();
        KafkaTarget target = target();
        target.setIncludeBefore(true);
        RocketMqCdcTargetTransaction transaction =
                new RocketMqCdcTargetTransaction(context(), target, producer,
                        new CdcRuntimeStats());

        transaction.applyUpsertsWithBefore(binding(), List.of(Map.of("id", 7, "name", "new")),
                List.of(Map.of("id", 7, "name", "old")));
        transaction.commit();

        ArgumentCaptor<Message> captor = ArgumentCaptor.forClass(Message.class);
        verify(producer).send(captor.capture(), any(MessageQueueSelector.class), any(),
                any(SendCallback.class));
        assertThat(new String(captor.getValue().getBody(),
                java.nio.charset.StandardCharsets.UTF_8))
                .contains("\"before\":").contains("\"name\":\"old\"");
    }

    @Test
    void oversizedBeforeIsOmittedButHiddenMaxRequestDoesNotDropIt() throws Exception {
        DefaultMQProducer producer = successfulProducer();
        KafkaTarget target = target();
        target.setIncludeBefore(true);
        target.setBeforeMaxBytes(10);
        RocketMqCdcTargetTransaction cut = new RocketMqCdcTargetTransaction(
                context(), target, producer, new CdcRuntimeStats());
        cut.applyUpsertsWithBefore(binding(), List.of(Map.of("id", 7, "name", "new")),
                List.of(Map.of("id", 7, "name", "old-value-too-long")));
        cut.commit();
        ArgumentCaptor<Message> captor = ArgumentCaptor.forClass(Message.class);
        verify(producer).send(captor.capture(), any(MessageQueueSelector.class), any(),
                any(SendCallback.class));
        assertThat(new String(captor.getValue().getBody(),
                java.nio.charset.StandardCharsets.UTF_8)).doesNotContain("\"before\"");

        DefaultMQProducer keepProducer = successfulProducer();
        KafkaTarget keepTarget = target();
        keepTarget.setIncludeBefore(true);
        // RocketMQ has no Kafka max-request form field; a stale 1 KB value must not cap it.
        keepTarget.setMaxRequestBytes(1_024);
        RocketMqCdcTargetTransaction keep = new RocketMqCdcTargetTransaction(
                context(), keepTarget, keepProducer, new CdcRuntimeStats());
        String large = "x".repeat(2_000);
        keep.applyUpsertsWithBefore(binding(), List.of(Map.of("id", 7, "name", "new")),
                List.of(Map.of("id", 7, "name", large)));
        keep.commit();
        ArgumentCaptor<Message> keepCaptor = ArgumentCaptor.forClass(Message.class);
        verify(keepProducer).send(keepCaptor.capture(), any(MessageQueueSelector.class), any(),
                any(SendCallback.class));
        assertThat(new String(keepCaptor.getValue().getBody(),
                java.nio.charset.StandardCharsets.UTF_8)).contains("\"before\":");
    }

    @Test
    void aFailedAsyncSendFailsTheCommit() throws Exception {
        DefaultMQProducer producer = mock(DefaultMQProducer.class);
        doAnswer(invocation -> {
            SendCallback callback = invocation.getArgument(3);
            callback.onException(new RuntimeException("broker down"));
            return null;
        }).when(producer).send(any(Message.class), any(MessageQueueSelector.class), any(),
                any(SendCallback.class));
        RocketMqCdcTargetTransaction transaction =
                new RocketMqCdcTargetTransaction(context(), target(), producer,
                        new CdcRuntimeStats());

        transaction.applyUpserts(binding(), List.of(Map.of("id", 7, "name", "widget")));

        assertThatThrownBy(transaction::commit)
                .isInstanceOf(java.sql.SQLException.class)
                .hasMessageContaining("broker down");
    }

    /** The async sender only reports success through the callback. */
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

    private static SyncContext context() {
        Project project = new Project();
        project.setId(9L);
        return SyncContext.builder().project(project).config(new SyncConfig()).build();
    }

    private static KafkaTarget target() {
        KafkaTarget target = new KafkaTarget();
        target.setId(10L);
        target.setName("rocket");
        target.setMqType(MqType.ROCKETMQ);
        target.setTopicTemplate("jync-{table}");
        return target;
    }

    private static CdcTableBinding binding() {
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        meta.getColumns().add(column("id", Types.BIGINT, true));
        meta.getColumns().add(column("name", Types.VARCHAR, false));
        meta.getPrimaryKeys().add("id");
        return CdcTableBinding.of("shop", "orders", meta, "orders", null);
    }

    private static ColumnMeta column(String name, int type, boolean pk) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        column.setJdbcType(type);
        column.setTypeName(type == Types.BIGINT ? "BIGINT" : "VARCHAR");
        column.setPrimaryKey(pk);
        return column;
    }
}
