package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.MessageQueueSelector;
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
        KafkaTarget target = new KafkaTarget();
        target.setName("events");
        target.setTopicTemplate("jync-{table}");

        new KafkaBaselineService.RocketMqPublisher(target, producer).send(
                "jync-orders", "{\"schema\":\"shop\",\"table\":\"orders\",\"pk\":{\"ID\":7}}",
                "{\"op\":\"UPSERT\"}", "UPSERT", "orders", "shop", "9");

        ArgumentCaptor<Message> message = ArgumentCaptor.forClass(Message.class);
        ArgumentCaptor<Object> selectorArg = ArgumentCaptor.forClass(Object.class);
        verify(producer).send(message.capture(),
                org.mockito.ArgumentMatchers.same(RocketMqKeyQueueSelector.BY_KEY),
                selectorArg.capture());
        assertThat(message.getValue().getKeys())
                .contains("\"table\":\"orders\"").contains("\"ID\":7");
        assertThat(selectorArg.getValue()).isEqualTo(message.getValue().getKeys());
    }
}
