package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.MessageQueueSelector;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.model.KafkaTarget;

/**
 * The baseline hop of a RocketMQ relay must keep same-key rows on one queue, exactly like
 * the CDC and fan-out paths; a bare send() would let an UPDATE and its DELETE land in
 * different queues and reach the next hop out of causal order.
 */
class KafkaBaselineRocketMqPublisherTest {

    @Test
    void baselineSendsThroughTheKeyAffineQueueSelector() throws Exception {
        DefaultMQProducer producer = mock(DefaultMQProducer.class);
        doAnswer(invocation -> {
            SendCallback callback = invocation.getArgument(3);
            callback.onSuccess(new SendResult());
            return null;
        }).when(producer).send(any(Message.class), any(MessageQueueSelector.class), any(),
                any(SendCallback.class));
        KafkaTarget target = new KafkaTarget();
        target.setName("events");
        target.setTopicTemplate("jync-{table}");
        KafkaBaselineService.RocketMqPublisher publisher =
                new KafkaBaselineService.RocketMqPublisher(target, producer);

        publisher.send(
                "jync-orders", "{\"schema\":\"shop\",\"table\":\"orders\",\"pk\":{\"ID\":7}}",
                "{\"op\":\"UPSERT\"}", "UPSERT", "orders", "shop", "9");
        publisher.flush();

        ArgumentCaptor<Message> message = ArgumentCaptor.forClass(Message.class);
        ArgumentCaptor<Object> selectorArg = ArgumentCaptor.forClass(Object.class);
        verify(producer).send(message.capture(),
                org.mockito.ArgumentMatchers.same(RocketMqKeyQueueSelector.BY_KEY),
                selectorArg.capture(), any(SendCallback.class));
        assertThat(message.getValue().getKeys())
                .contains("\"table\":\"orders\"").contains("\"ID\":7");
        assertThat(selectorArg.getValue()).isEqualTo(message.getValue().getKeys());
    }

    @Test
    void aFailedAsyncBaselineSendFailsFlush() throws Exception {
        DefaultMQProducer producer = mock(DefaultMQProducer.class);
        doAnswer(invocation -> {
            SendCallback callback = invocation.getArgument(3);
            callback.onException(new RuntimeException("broker down"));
            return null;
        }).when(producer).send(any(Message.class), any(MessageQueueSelector.class), any(),
                any(SendCallback.class));
        KafkaTarget target = new KafkaTarget();
        target.setName("events");
        target.setTopicTemplate("jync-{table}");
        KafkaBaselineService.RocketMqPublisher publisher =
                new KafkaBaselineService.RocketMqPublisher(target, producer);

        publisher.send("jync-orders", "key", "{\"op\":\"UPSERT\"}", "UPSERT",
                "orders", "shop", "9");

        assertThatThrownBy(publisher::flush)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("broker down");
    }
}
