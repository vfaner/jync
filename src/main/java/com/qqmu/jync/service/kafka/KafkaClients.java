package com.qqmu.jync.service.kafka;

import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import jakarta.annotation.PreDestroy;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.stereotype.Component;

import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Builds and caches Kafka producers per target.
 *
 * <p>One producer is shared by every consumer run of a target on this node; a producer is
 * thread-safe. The cache is keyed by the target id and its optimistic version, so editing a
 * target closes the old producer and the next transaction builds one from the new settings.
 */
@Component
public class KafkaClients {

    private static final Duration ADMIN_TIMEOUT = Duration.ofSeconds(15);

    private final CryptoUtil crypto;
    private final Map<Long, Holder> producers = new ConcurrentHashMap<>();

    public KafkaClients(CryptoUtil crypto) {
        this.crypto = crypto;
    }

    public Producer<String, String> producer(KafkaTarget target) {
        if (target.getId() == null) {
            return new KafkaProducer<>(properties(target, plainPassword(target)));
        }
        String version = versionOf(target);
        Holder holder = producers.compute(target.getId(), (id, current) -> {
            if (current != null && current.version().equals(version)) {
                return current;
            }
            if (current != null) {
                current.producer().close(Duration.ofSeconds(5));
            }
            return new Holder(version, new KafkaProducer<>(
                    properties(target, plainPassword(target))));
        });
        return holder.producer();
    }

    /**
     * Checks that the broker answers an AdminClient request. It deliberately does not create or
     * describe the business topic: topic auto-creation is the broker's policy, and a broker with
     * auto-create disabled must still pass the form's connectivity test.
     */
    public String verify(KafkaTarget target, String rawPassword) {
        return probe(target, rawPassword, null, ADMIN_TIMEOUT).clusterId();
    }

    /**
     * One AdminClient for the broker check and, when {@code literalTopic} is non-null, the
     * topic-existence check. The old health path created two AdminClients per target, so a
     * dead broker produced two client threads and two sets of metadata-failure logs per probe.
     * One shared deadline also keeps both calls inside the caller's health budget.
     */
    public ProbeResult probe(KafkaTarget target, String rawPassword, String literalTopic,
                             Duration timeout) {
        try (AdminClient admin = AdminClient.create(
                adminProperties(target, rawPassword, timeout))) {
            long deadline = System.nanoTime() + timeout.toNanos();
            String clusterId = await(admin.describeCluster().clusterId(), deadline);
            boolean topicExists = literalTopic == null
                    || await(admin.listTopics().names(), deadline).contains(literalTopic);
            return new ProbeResult(clusterId, topicExists);
        } catch (Exception e) {
            throw new IllegalStateException(clean(e, rawPassword), e);
        }
    }

    private static <T> T await(Future<T> future, long deadlineNanos) throws Exception {
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0) {
            throw new java.util.concurrent.TimeoutException("AdminClient probe timed out");
        }
        return future.get(remaining, TimeUnit.NANOSECONDS);
    }

    /** Whether the broker already knows the concrete topic; does not create it. */
    public boolean topicExists(KafkaTarget target, String topic) {
        return topicExists(target, plainPassword(target), topic);
    }

    /** Whether the broker already knows the concrete topic; does not create it. */
    public boolean topicExists(KafkaTarget target, String rawPassword, String topic) {
        try (AdminClient admin = AdminClient.create(adminProperties(target, rawPassword))) {
            return admin.listTopics().names().get(ADMIN_TIMEOUT.toMillis(),
                    TimeUnit.MILLISECONDS).contains(topic);
        } catch (Exception e) {
            throw new IllegalStateException(clean(e, rawPassword), e);
        }
    }

    public record ProbeResult(String clusterId, boolean topicExists) {
    }

    private Properties adminProperties(KafkaTarget target, String rawPassword) {
        return adminProperties(target, rawPassword, ADMIN_TIMEOUT);
    }

    private Properties adminProperties(KafkaTarget target, String rawPassword, Duration timeout) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, target.getBootstrapServers());
        String clientId = target.getClientId();
        if (clientId == null || clientId.isBlank()) {
            clientId = target.getId() == null
                    ? "jync-kafka-verify" : "jync-kafka-verify-" + target.getId();
        }
        props.put(AdminClientConfig.CLIENT_ID_CONFIG, clientId);
        long timeoutMs = Math.max(1_000L, timeout.toMillis());
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG,
                (int) Math.max(1_000L, Math.min(10_000L, timeoutMs - 500L)));
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG,
                (int) Math.min(Integer.MAX_VALUE, timeoutMs));
        applySecurity(props, target, rawPassword);
        return props;
    }

    /**
     * Removes a consumer group's committed offsets for one topic, so the next start applies
     * the project's initial-offset policy. Used when a Kafka source project's target changes:
     * otherwise the new target would only receive events after the old target's position.
     *
     * @throws IllegalStateException when the group is still active or the broker refuses
     */
    public void deleteConsumerGroupOffsets(KafkaTarget target, String group, String topic) {
        String password = plainPassword(target);
        try (AdminClient admin = AdminClient.create(adminProperties(target, password))) {
            org.apache.kafka.clients.admin.TopicDescription description = admin
                    .describeTopics(java.util.List.of(topic)).allTopicNames()
                    .get(ADMIN_TIMEOUT.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS)
                    .get(topic);
            java.util.Set<org.apache.kafka.common.TopicPartition> partitions =
                    description.partitions().stream()
                            .map(partition -> new org.apache.kafka.common.TopicPartition(
                                    topic, partition.partition()))
                            .collect(java.util.stream.Collectors.toSet());
            admin.deleteConsumerGroupOffsets(group, partitions).all()
                    .get(ADMIN_TIMEOUT.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            // A brand-new/never-consumed group (or one already reset) has no offsets to
            // delete; the broker reports it as GroupIdNotFound. Treat that as success so a
            // target change is not blocked forever by a reset that has nothing to remove.
            for (Throwable cause = e; cause != null; cause = cause.getCause() == cause ? null
                    : cause.getCause()) {
                if (cause instanceof org.apache.kafka.common.errors.GroupIdNotFoundException) {
                    return;
                }
            }
            throw new IllegalStateException(clean(e, password), e);
        }
    }

    /** Drops the cached producer for a target that is being deleted or repointed. */
    public void evict(Long targetId) {
        if (targetId == null) {
            return;
        }
        Holder holder = producers.remove(targetId);
        if (holder != null) {
            holder.producer().close(Duration.ofSeconds(5));
        }
    }

    @PreDestroy
    void close() {
        producers.values().forEach(holder -> holder.producer().close(Duration.ofSeconds(5)));
        producers.clear();
    }

    /**
     * Consumer properties for a Kafka source. The same broker/SASL/SSL fields as the producer
     * are reused, so an operator configures the cluster once. Auto-commit stays off: the
     * source service commits only after the target transaction succeeded.
     */
    public Properties consumerProperties(KafkaTarget target, String groupId,
                                         String autoOffsetReset) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, target.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "LATEST".equalsIgnoreCase(autoOffsetReset) ? "latest" : "earliest");
        // One poll batch becomes one target transaction: the default 500 records can pin
        // hundreds of megabytes of heap when messages are wide, and piles the same volume
        // onto the target in a single commit. 200 keeps both peaks bounded.
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 200);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        props.put(ConsumerConfig.CLIENT_ID_CONFIG,
                target.getClientId() == null || target.getClientId().isBlank()
                        ? "jync-source-" + target.getId() : target.getClientId());
        applySecurity(props, target, plainPassword(target));
        return props;
    }

    /** A consumer built from {@link #consumerProperties}; the caller owns closing it. */
    public KafkaConsumer<String, String> consumer(KafkaTarget target, String groupId,
                                                  String autoOffsetReset) {
        return new KafkaConsumer<>(consumerProperties(target, groupId, autoOffsetReset));
    }

    /** Package-private for the property-shape test; production goes through producer(). */
    Properties properties(KafkaTarget target, String password) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, target.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.CLIENT_ID_CONFIG,
                target.getClientId() == null || target.getClientId().isBlank()
                        ? "jync-kafka-" + target.getId() : target.getClientId());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10000);
        String compression = target.getCompressionType() == null
                || target.getCompressionType().isBlank()
                ? "lz4" : target.getCompressionType().toLowerCase(java.util.Locale.ROOT);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, compression);
        props.put(ProducerConfig.LINGER_MS_CONFIG,
                target.getLingerMs() == null ? 5 : Math.max(0, target.getLingerMs()));
        // The client default (16KB) fragments a CDC burst into many requests; a batch
        // still leaves on linger/at most size, so latency stays bounded.
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 65_536);
        props.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG,
                target.getMaxRequestBytes() == null || target.getMaxRequestBytes() <= 0
                        ? 1_048_576 : target.getMaxRequestBytes());
        applySecurity(props, target, password);
        return props;
    }

    private void applySecurity(Properties props, KafkaTarget target, String password) {
        String protocol = target.getSecurityProtocol() == null
                || target.getSecurityProtocol().isBlank()
                ? "PLAINTEXT" : target.getSecurityProtocol().toUpperCase(java.util.Locale.ROOT);
        props.put("security.protocol", protocol);
        if (protocol.contains("SSL")) {
            applySslStores(props, target);
        }
        if (!protocol.startsWith("SASL")) {
            return;
        }
        String mechanism = target.getSaslMechanism() == null
                || target.getSaslMechanism().isBlank()
                ? "PLAIN" : target.getSaslMechanism().toUpperCase(java.util.Locale.ROOT);
        props.put("sasl.mechanism", mechanism);
        String module = mechanism.startsWith("SCRAM")
                ? "org.apache.kafka.common.security.scram.ScramLoginModule"
                : "org.apache.kafka.common.security.plain.PlainLoginModule";
        String user = target.getSaslUsername() == null ? "" : target.getSaslUsername();
        String pass = password == null ? "" : password;
        props.put("sasl.jaas.config", module + " required username=\""
                + escape(user) + "\" password=\"" + escape(pass) + "\";");
    }

    /**
     * Custom truststore/keystore. Both are optional: without them the client keeps the JVM
     * defaults, which is what a public CA or a JVM-wide truststore expects.
     */
    private void applySslStores(Properties props, KafkaTarget target) {
        String type = target.getSslStoreType() == null || target.getSslStoreType().isBlank()
                ? "JKS" : target.getSslStoreType().trim().toUpperCase(java.util.Locale.ROOT);
        String truststore = trimToNull(target.getSslTruststoreLocation());
        if (truststore != null) {
            props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, truststore);
            props.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, type);
            putSecret(props, SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG,
                    target.getSslTruststorePasswordEnc());
        }
        String keystore = trimToNull(target.getSslKeystoreLocation());
        if (keystore != null) {
            props.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, keystore);
            props.put(SslConfigs.SSL_KEYSTORE_TYPE_CONFIG, type);
            putSecret(props, SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG,
                    target.getSslKeystorePasswordEnc());
            putSecret(props, SslConfigs.SSL_KEY_PASSWORD_CONFIG, target.getSslKeyPasswordEnc());
        }
    }

    private void putSecret(Properties props, String key, String encrypted) {
        if (encrypted != null && !encrypted.isBlank()) {
            props.put(key, crypto.decrypt(encrypted));
        }
    }

    private static String trimToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

    private String plainPassword(KafkaTarget target) {
        return target.getSaslPasswordEnc() == null || target.getSaslPasswordEnc().isBlank()
                ? null : crypto.decrypt(target.getSaslPasswordEnc());
    }

    private static String versionOf(KafkaTarget target) {
        return String.valueOf(target.getOptVersion()) + "|" + target.getUpdatedAt();
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static String clean(Throwable error, String password) {
        String message = error.getClass().getSimpleName()
                + (error.getMessage() == null ? "" : ": " + error.getMessage());
        if (password != null && !password.isEmpty()) {
            message = message.replace(password, "***");
        }
        return message.length() > 300 ? message.substring(0, 300) : message;
    }

    private record Holder(String version, Producer<String, String> producer) {
    }
}
