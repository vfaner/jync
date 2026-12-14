package com.qqmu.jync.service.kafka;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import jakarta.annotation.PreDestroy;

import org.apache.rocketmq.acl.common.AclClientRPCHook;
import org.apache.rocketmq.acl.common.SessionCredentials;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.remoting.RPCHook;
import org.springframework.stereotype.Component;

import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.util.CryptoUtil;

import lombok.extern.slf4j.Slf4j;

/** RocketMQ 5.x classic-client factory; producers are cached per target row. */
@Slf4j
@Component
public class RocketMqClients {

    private final CryptoUtil crypto;
    private final Map<Long, Holder> producers = new ConcurrentHashMap<>();

    public RocketMqClients(CryptoUtil crypto) {
        this.crypto = crypto;
    }

    public DefaultMQProducer producer(KafkaTarget target) {
        if (target.getId() == null) {
            return startProducer(target);
        }
        String version = versionOf(target);
        Holder holder = producers.compute(target.getId(), (id, current) -> {
            if (current != null && current.version().equals(version)) {
                return current;
            }
            if (current != null) {
                current.producer().shutdown();
            }
            return new Holder(version, startProducer(target));
        });
        return holder.producer();
    }

    /** Start + lookup the topic's queues, then shut down; used by the form check. */
    public void verify(KafkaTarget target) {
        DefaultMQProducer producer = startProducer(target);
        try {
            producer.fetchPublishMessageQueues(target.getTopicTemplate());
        } catch (Exception e) {
            throw new IllegalStateException(clean(e, target), e);
        } finally {
            producer.shutdown();
        }
    }

    /** Start/shutdown only; a template with placeholders has no literal topic to fetch. */
    public void verifyCluster(KafkaTarget target) {
        startProducer(target).shutdown();
    }

    /** Start a throwaway producer and ask the broker for the topic's queues. */
    public void topicExists(KafkaTarget target, String topic) {
        DefaultMQProducer producer = startProducer(target);
        try {
            producer.fetchPublishMessageQueues(topic);
        } catch (Exception e) {
            throw new IllegalStateException(clean(e, target), e);
        } finally {
            producer.shutdown();
        }
    }

    public DefaultMQPushConsumer consumer(KafkaTarget target, String groupId,
                                          String topic, String tags, String offsetReset) {
        DefaultMQPushConsumer consumer = new DefaultMQPushConsumer(groupId, hook(target));
        // One JVM-wide client per (group, instance) is RocketMQ's rule. A stopped/restarted
        // consumer and a health probe may briefly overlap, so give each its own instance.
        consumer.setInstanceName("jync-c-" + java.util.UUID.randomUUID());
        consumer.setNamesrvAddr(namesrv(target));
        if (target.getNamespace() != null && !target.getNamespace().isBlank()) {
            consumer.setNamespace(target.getNamespace().trim());
        }
        consumer.setConsumeFromWhere("LATEST".equalsIgnoreCase(offsetReset)
                ? ConsumeFromWhere.CONSUME_FROM_LAST_OFFSET
                : ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        consumer.setConsumeMessageBatchMaxSize(32);
        try {
            consumer.subscribe(topic, tags == null || tags.isBlank() ? "*" : tags);
        } catch (Exception e) {
            try {
                consumer.shutdown();
            } catch (RuntimeException ignored) {
                // Best-effort cleanup of a consumer that never started.
            }
            throw new IllegalStateException(clean(e, target), e);
        }
        return consumer;
    }

    private DefaultMQProducer startProducer(KafkaTarget target) {
        String group = target.getProducerGroup() == null || target.getProducerGroup().isBlank()
                ? "jync-" + (target.getId() == null ? target.getName() : target.getId())
                : target.getProducerGroup().trim();
        DefaultMQProducer producer = new DefaultMQProducer(group, hook(target));
        producer.setInstanceName("jync-p-" + java.util.UUID.randomUUID());
        producer.setNamesrvAddr(namesrv(target));
        if (target.getNamespace() != null && !target.getNamespace().isBlank()) {
            producer.setNamespace(target.getNamespace().trim());
        }
        producer.setVipChannelEnabled(false);
        producer.setSendMsgTimeout(10_000);
        producer.setRetryTimesWhenSendFailed(2);
        try {
            producer.start();
            return producer;
        } catch (Exception e) {
            try {
                // start() may already have allocated the MQClientInstance / Netty threads
                // before failing; without shutdown they leak for the life of the process.
                producer.shutdown();
            } catch (RuntimeException ignored) {
                // Best-effort cleanup; the original failure is what the caller reports.
            }
            throw new IllegalStateException(clean(e, target), e);
        }
    }

    /** RocketMQ joins NameServer addresses with ';'; accept a comma-separated list too. */
    private static String namesrv(KafkaTarget target) {
        String value = target.getBootstrapServers();
        return value == null ? null : value.replace(',', ';').trim();
    }

    private RPCHook hook(KafkaTarget target) {
        if (target.getAccessKey() == null || target.getAccessKey().isBlank()
                || target.getSecretKeyEnc() == null || target.getSecretKeyEnc().isBlank()) {
            return null;
        }
        return new AclClientRPCHook(new SessionCredentials(target.getAccessKey(),
                crypto.decrypt(target.getSecretKeyEnc())));
    }

    @PreDestroy
    void close() {
        producers.values().forEach(holder -> holder.producer().shutdown());
        producers.clear();
    }

    public void evict(Long targetId) {
        if (targetId == null) {
            return;
        }
        Holder holder = producers.remove(targetId);
        if (holder != null) {
            holder.producer().shutdown();
        }
    }

    private static String versionOf(KafkaTarget target) {
        return String.valueOf(target.getOptVersion()) + "|" + target.getUpdatedAt()
                + "|" + target.getSecretKeyEnc();
    }

    private static String clean(Exception e, KafkaTarget target) {
        String message = e.getMessage() == null ? e.toString() : e.getMessage();
        if (target.getBootstrapServers() != null) {
            message = message.replace(target.getBootstrapServers(), "***");
        }
        if (target.getAccessKey() != null && !target.getAccessKey().isBlank()) {
            message = message.replace(target.getAccessKey(), "***");
        }
        return message;
    }

    private record Holder(String version, DefaultMQProducer producer) {
    }
}
