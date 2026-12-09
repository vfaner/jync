package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.apache.rocketmq.common.message.MessageQueue;
import org.junit.jupiter.api.Test;

/**
 * The selector is what gives RocketMQ the per-key ordering Kafka's partitioner provides:
 * one row's events must stay in one queue or a consumer can apply them out of causal order.
 */
class RocketMqKeyQueueSelectorTest {

    private static List<MessageQueue> queues(int count) {
        return java.util.stream.IntStream.range(0, count)
                .mapToObj(i -> new MessageQueue("t", "broker-a", i))
                .toList();
    }

    @Test
    void theSameKeyAlwaysPicksTheSameQueue() {
        List<MessageQueue> queues = queues(8);
        MessageQueue first = RocketMqKeyQueueSelector.BY_KEY.select(queues, null, "orders:7");
        for (int i = 0; i < 50; i++) {
            assertThat(RocketMqKeyQueueSelector.BY_KEY.select(queues, null, "orders:7"))
                    .isEqualTo(first);
        }
    }

    @Test
    void differentKeysSpreadOverTheQueues() {
        List<MessageQueue> queues = queues(4);
        java.util.Set<Integer> picked = new java.util.HashSet<>();
        for (int i = 0; i < 40; i++) {
            picked.add(RocketMqKeyQueueSelector.BY_KEY.select(queues, null, "key-" + i)
                    .getQueueId());
        }
        assertThat(picked).hasSize(4);
    }

    @Test
    void aNullKeyAndASingleQueueNeverThrow() {
        assertThat(RocketMqKeyQueueSelector.BY_KEY.select(queues(1), null, null).getQueueId())
                .isZero();
    }
}
