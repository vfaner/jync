package com.qqmu.jync.service.kafka;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import jakarta.annotation.PreDestroy;

import org.apache.rocketmq.acl.common.AclClientRPCHook;
import org.apache.rocketmq.acl.common.SessionCredentials;
import org.apache.rocketmq.client.consumer.DefaultMQPullConsumer;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.PullResult;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;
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
        try {
            String expression = RocketMqTopics.validateTags(tags);
            consumer.subscribe(topic, expression == null ? "*" : expression);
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

    /**
     * Pulls up to {@code maxMessages} existing messages from the start of a topic without
     * committing any consumer-group offsets. Used by source precheck to validate the event
     * contract before a project is started; broker overloads/timeouts surface as
     * {@link IllegalStateException}.
     */
    public List<MessageExt> sampleMessages(KafkaTarget target, String topic, String tags,
                                           int maxMessages) {
        if (maxMessages <= 0) {
            return List.of();
        }
        DefaultMQPullConsumer consumer = startPullConsumer(target);
        try {
            Set<MessageQueue> queues = consumer.fetchSubscribeMessageQueues(topic);
            if (queues == null || queues.isEmpty()) {
                return List.of();
            }
            String validatedTags = RocketMqTopics.validateTags(tags);
            String expression = validatedTags == null ? "*" : validatedTags;
            List<MessageExt> samples = new ArrayList<>(Math.min(maxMessages, 32));
            for (MessageQueue queue : queues) {
                if (samples.size() >= maxMessages) {
                    break;
                }
                long min = consumer.minOffset(queue);
                long max = consumer.maxOffset(queue);
                if (min >= max) {
                    continue;
                }
                int want = (int) Math.min(Math.min(32L, max - min),
                        maxMessages - samples.size());
                if (want <= 0) {
                    continue;
                }
                PullResult result = consumer.pull(queue, expression, min, want, 3_000L);
                if (result == null || result.getMsgFoundList() == null) {
                    continue;
                }
                for (MessageExt message : result.getMsgFoundList()) {
                    samples.add(message);
                    if (samples.size() >= maxMessages) {
                        break;
                    }
                }
            }
            return samples;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(clean(e, target), e);
        } catch (Exception e) {
            throw new IllegalStateException(clean(e, target), e);
        } finally {
            try {
                consumer.shutdown();
            } catch (RuntimeException e) {
                log.debug("RocketMQ precheck pull consumer shutdown failed: {}",
                        e.toString());
            }
        }
    }

    private DefaultMQPullConsumer startPullConsumer(KafkaTarget target) {
        DefaultMQPullConsumer consumer = new DefaultMQPullConsumer(
                "jync-precheck-" + java.util.UUID.randomUUID(), hook(target));
        consumer.setInstanceName("jync-pull-" + java.util.UUID.randomUUID());
        consumer.setNamesrvAddr(namesrv(target));
        if (target.getNamespace() != null && !target.getNamespace().isBlank()) {
            consumer.setNamespace(target.getNamespace().trim());
        }
        consumer.setConsumerPullTimeoutMillis(3_000L);
        try {
            consumer.start();
            return consumer;
        } catch (Exception e) {
            try {
                consumer.shutdown();
            } catch (RuntimeException ignored) {
                // Best-effort cleanup; the original failure is what the caller reports.
            }
            throw new IllegalStateException(clean(e, target), e);
        }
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
