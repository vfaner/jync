package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.FixedHostPortGenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.springframework.beans.factory.annotation.Autowired;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CaptureStrategy;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.repository.KafkaTargetRepository;
import com.qqmu.jync.service.cdc.CdcConsumerManager;

/**
 * Real MySQL binlog → Jync → real Kafka broker. Proves the whole target path, not only the
 * producer seam: baseline SNAPSHOT, streamed UPSERT and DELETE, and the project lifecycle.
 *
 * <p>Named *IT so the normal surefire suite skips it; run explicitly with Docker.
 */
@Testcontainers(disabledWithoutDocker = true)
class MysqlToKafkaIT extends CdcMySqlContainerHarnessIT {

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

    @Autowired private CdcConsumerManager manager;
    @Autowired private KafkaTargetRepository kafkaTargets;

    @Test
    void baselineAndStreamedChangesReachKafka() throws Exception {
        String table = "kafka_orders";
        String topic = "jync-it-" + UUID.randomUUID().toString().replace("-", "");
        String bootstrap = "localhost:29092";
        createTopic(bootstrap, topic);

        try (var src = sourceJdbc(); var st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS " + table);
            st.execute("CREATE TABLE " + table
                    + " (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            for (int i = 1; i <= 10; i++) {
                st.execute("INSERT INTO " + table + " VALUES (" + i + ", 'seed-" + i + "')");
            }
        }

        KafkaTarget target = new KafkaTarget();
        target.setName("it-kafka-target-" + UUID.randomUUID());
        target.setBootstrapServers(bootstrap);
        target.setTopicTemplate(topic);
        target.setSecurityProtocol("PLAINTEXT");
        target = kafkaTargets.save(target);

        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.BINLOG_CDC);
        config.getTables().add(table);

        Project project = new Project();
        project.setName("kafka-it-" + UUID.randomUUID());
        project.setSourceDbId(sourceConfig().getId());
        project.setTargetKind(SyncTargetKind.KAFKA);
        project.setTargetKafkaId(target.getId());
        project.setSyncConfig(contextFactory.serializeConfig(config));
        project.setEnabled(true);
        Project saved = projectRepository.save(project);
        taskStore.ensureTask(saved);

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "jync-it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            manager.ensureStarted(saved);

            List<String> snapshot = consume(consumer, 10, 90_000,
                    v -> v.contains("\"op\":\"SNAPSHOT\""));
            assertThat(snapshot).hasSize(10);
            assertThat(snapshot.get(0)).contains("\"table\":\"kafka_orders\"");

            try (var src = sourceJdbc(); var st = src.createStatement()) {
                st.execute("INSERT INTO " + table + " VALUES (11, 'streamed')");
                st.execute("UPDATE " + table + " SET name='changed' WHERE id=7");
                st.execute("DELETE FROM " + table + " WHERE id=3");
            }

            List<String> changes = consume(consumer, 3, 60_000,
                    v -> v.contains("\"op\":\"UPSERT\"") || v.contains("\"op\":\"DELETE\""));
            assertThat(changes).anyMatch(v -> v.contains("\"op\":\"UPSERT\""));
            assertThat(changes).anyMatch(v -> v.contains("\"op\":\"DELETE\""));
        } finally {
            manager.ensureStopped(saved.getId());
            disableProject(saved);
        }
    }

    @Test
    void updateEventsIncludeBeforeWhenTheTargetOptsIn() throws Exception {
        String table = "before_orders";
        String topic = "jync-before-it-" + UUID.randomUUID().toString().replace("-", "");
        String bootstrap = "localhost:29092";
        createTopic(bootstrap, topic);

        try (var src = sourceJdbc(); var st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS " + table);
            st.execute("CREATE TABLE " + table
                    + " (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            st.execute("INSERT INTO " + table + " VALUES (1, 'seed-before')");
        }

        KafkaTarget target = new KafkaTarget();
        target.setName("it-kafka-before-" + UUID.randomUUID());
        target.setBootstrapServers(bootstrap);
        target.setTopicTemplate(topic);
        target.setSecurityProtocol("PLAINTEXT");
        target.setIncludeBefore(true);
        target = kafkaTargets.save(target);

        SyncConfig config = new SyncConfig();
        config.setCaptureStrategy(CaptureStrategy.BINLOG_CDC);
        config.getTables().add(table);

        Project project = new Project();
        project.setName("kafka-before-it-" + UUID.randomUUID());
        project.setSourceDbId(sourceConfig().getId());
        project.setTargetKind(SyncTargetKind.KAFKA);
        project.setTargetKafkaId(target.getId());
        project.setSyncConfig(contextFactory.serializeConfig(config));
        project.setEnabled(true);
        Project saved = projectRepository.save(project);
        taskStore.ensureTask(saved);

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "jync-it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            manager.ensureStarted(saved);

            List<String> snapshot = consume(consumer, 1, 90_000,
                    v -> v.contains("\"op\":\"SNAPSHOT\"") && v.contains(table));
            assertThat(snapshot).singleElement()
                    .satisfies(v -> assertThat(v).doesNotContain("\"before\""));

            try (var src = sourceJdbc(); var st = src.createStatement()) {
                st.execute("UPDATE " + table + " SET name='changed' WHERE id=1");
            }

            List<String> updates = consume(consumer, 1, 60_000,
                    v -> v.contains("\"op\":\"UPSERT\"") && v.contains(table)
                            && v.contains("\"before\":"));
            assertThat(updates).singleElement().satisfies(v -> assertThat(v)
                    .contains("\"before\":")
                    .contains("seed-before")
                    .contains("changed"));
        } finally {
            manager.ensureStopped(saved.getId());
            disableProject(saved);
        }
    }

    private static void createTopic(String bootstrap, String topic) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        try (AdminClient admin = AdminClient.create(props)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
                    .all().get(30, TimeUnit.SECONDS);
        }
    }

    private static List<String> consume(KafkaConsumer<String, String> consumer, int expected,
                                        long timeoutMs,
                                        java.util.function.Predicate<String> filter) {
        List<String> values = new ArrayList<>();
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (values.size() < expected && System.currentTimeMillis() < deadline) {
            for (ConsumerRecord<String, String> record
                    : consumer.poll(Duration.ofMillis(500))) {
                if (filter.test(record.value())) {
                    values.add(record.value());
                }
            }
        }
        return values;
    }
}
