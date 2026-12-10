package com.qqmu.jync.service.kafka;

import org.apache.rocketmq.client.producer.MessageQueueSelector;

/**
 * Routes a message to a queue by its key hash, so events of the same row always land in the
 * same queue and keep their relative order there.
 *
 * <p>RocketMQ's default selection is round-robin over the topic's write queues: without a
 * selector, an UPDATE and the DELETE that follows it can reach different queues and a
 * consumer sees them out of causal order. Kafka gets the same guarantee from its key
 * partitioner; this selector is the RocketMQ equivalent. Ordering is per queue (and thus
 * per key) — a concurrent consumer still sees no global order, exactly like Kafka.
 */
public final class RocketMqKeyQueueSelector {

    /**
     * {@code arg} is the message key. Jync producers never emit a null key (rows without a
     * complete primary key are skipped before publishing), so the null branch is defensive
     * only: it pins to queue 0 rather than spreading, keeping one key on one queue always.
     */
    public static final MessageQueueSelector BY_KEY = (queues, message, arg) -> {
        int hash = arg == null ? 0 : arg.hashCode();
        return queues.get(Math.floorMod(hash, queues.size()));
    };

    private RocketMqKeyQueueSelector() {
    }
}
