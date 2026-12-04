package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.testcontainers.containers.FixedHostPortGenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.dto.RedisProjectionConfig;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.RedisTarget;
import com.qqmu.jync.model.SyncSourceKind;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.repository.KafkaTargetRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.RedisTargetRepository;
import com.qqmu.jync.service.kafka.KafkaSourceManager;
import com.qqmu.jync.service.task.SyncTaskStore;

/** Real Kafka topic → Jync Kafka source → real Redis cache, read through a plain client. */
@Testcontainers(disabledWithoutDocker = true)
class KafkaToRedisIT extends CdcMySqlContainerHarnessIT {

    @Container
    private static final FixedHostPortGenericContainer<?> KAFKA =
            new FixedHostPortGenericContainer<>(DockerImageName.parse("apache/kafka:3.9.0").asCanonicalNameString())
                    .withEnv("KAFKA_NODE_ID", "1")
                    .withEnv("KAFKA_PROCESS_ROLES", "broker,controller")
                    .withEnv("KAFKA_LISTENERS", "PLAINTEXT://:9092,CONTROLLER://:9093")
                    .withEnv("KAFKA_ADVERTISED_LISTENERS", "PLAINTEXT://localhost:29092")
                    .withEnv("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
                    .withEnv("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                            "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT")
                    .withEnv("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
                    .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
                    .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
                    .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
                    .withFixedExposedPort(29092, 9092);

    @Autowired private KafkaSourceManager manager;
    @Autowired private ProjectRepository projects;
    @Autowired private KafkaTargetRepository kafkaTargets;
    @Autowired private RedisTargetRepository redisTargets;
    @Autowired private SyncTaskStore taskStore;

    @Test
    void eventsLandInRedisAndOffsetsAdvance() throws Exception {
        String topic = "jync-source-redis-" + UUID.randomUUID().toString().replace("-", "");
        String bootstrap = "localhost:29092";
        createTopic(bootstrap, topic);

        RedisTarget redis = RedisItSupport.newTarget(redisTargets, "kafka-source");
        KafkaTarget source = new KafkaTarget();
        source.setName("it-kafka-redis-" + UUID.randomUUID());
        source.setBootstrapServers(bootstrap);
        source.setSecurityProtocol("PLAINTEXT");
        source = kafkaTargets.save(source);
        Long sourceId = source.getId();

        Project project = new Project();
        project.setName("kafka-redis-it-" + UUID.randomUUID());
        project.setSourceKind(SyncSourceKind.KAFKA);
        project.setSourceKafkaId(sourceId);
        project.setTargetKind(SyncTargetKind.REDIS);
        project.setTargetRedisId(redis.getId());
        project.setEnabled(true);
        project = projects.save(project);
        RedisProjectionConfig projection = RedisProjectionConfig.defaultFor(project.getId());
        SyncConfig config = new SyncConfig();
        config.setKafkaSourceTopic(topic);
        config.setKafkaSourceConsumerGroup("jync-source-redis-" + UUID.randomUUID());
        config.setKafkaSourceOffsetReset("EARLIEST");
        config.setRedisProjection(projection);
        Project wired = project;
        wired.setSyncConfig(contextFactory.serializeConfig(config));
        wired = projects.save(wired);
        taskStore.ensureTask(wired);

        String key = projection.getKeyPrefix() + "kafka_redis_orders:5";
        try (KafkaProducer<String, String> producer = producer(bootstrap)) {
            manager.ensureStarted(wired);
            producer.send(new ProducerRecord<>(topic, key(5), upsert(5, "cache"))).get();
            producer.flush();

            RedisItSupport.waitFor("the projected row", 60_000L,
                    () -> RedisItSupport.get(key) != null);
            assertThat(RedisItSupport.get(key)).contains("\"name\":\"cache\"");
            assertThat(manager.offsets(wired.getId())).isNotEmpty();
        } finally {
            manager.ensureStopped(wired.getId());
        }
    }

    private static String key(long id) {
        return "{\"schema\":\"shop\",\"table\":\"kafka_redis_orders\",\"pk\":{\"id\":"
                + id + "}}";
    }

    private static String upsert(long id, String name) {
        return "{\"event\":\"jync.change\",\"op\":\"UPSERT\",\"table\":\"kafka_redis_orders\","
                + "\"pk\":{\"id\":" + id + "},\"after\":{\"id\":" + id
                + ",\"name\":\"" + name + "\"}}";
    }

    private static KafkaProducer<String, String> producer(String bootstrap) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        return new KafkaProducer<>(props);
    }

    private static void createTopic(String bootstrap, String topic) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        try (AdminClient admin = AdminClient.create(props)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
                    .all().get(30, TimeUnit.SECONDS);
        }
    }
}
