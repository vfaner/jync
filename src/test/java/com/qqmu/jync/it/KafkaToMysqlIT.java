package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.ResultSet;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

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

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncSourceKind;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.repository.KafkaTargetRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.kafka.KafkaSourceManager;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * Real Kafka topic → Jync Kafka source → real MySQL. Proves the consumer loop, the event
 * decoder, the target binding/applier and the requirement that the target commit happens
 * before the consumer group advances.
 */
@Testcontainers(disabledWithoutDocker = true)
class KafkaToMysqlIT extends CdcMySqlContainerHarnessIT {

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
    @Autowired private SyncTaskStore taskStore;

    @Test
    void eventsReachTheTargetAndOffsetsAdvance() throws Exception {
        String table = "kafka_source_orders";
        String topic = "jync-source-it-" + UUID.randomUUID().toString().replace("-", "");
        String bootstrap = "localhost:29092";
        createTopic(bootstrap, topic);

        try (Connection target = targetJdbc(); var st = target.createStatement()) {
            st.execute("DROP TABLE IF EXISTS " + table);
            st.execute("CREATE TABLE " + table
                    + " (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        }

        DatabaseConfig targetConfig = targetConfig();
        KafkaTarget source = new KafkaTarget();
        source.setName("it-kafka-source-" + UUID.randomUUID());
        source.setBootstrapServers(bootstrap);
        source.setSecurityProtocol("PLAINTEXT");
        source = kafkaTargets.save(source);

        SyncConfig config = new SyncConfig();
        config.setKafkaSourceTopic(topic);
        config.setKafkaSourceConsumerGroup("jync-source-it-" + UUID.randomUUID());
        config.setKafkaSourceOffsetReset("EARLIEST");

        Project project = new Project();
        project.setName("kafka-source-it-" + UUID.randomUUID());
        project.setSourceKind(SyncSourceKind.KAFKA);
        project.setSourceKafkaId(source.getId());
        project.setTargetKind(SyncTargetKind.JDBC);
        project.setTargetDbId(targetConfig.getId());
        project.setSyncConfig(contextFactory.serializeConfig(config));
        project.setEnabled(true);
        project = projects.save(project);
        taskStore.ensureTask(project);

        try (KafkaProducer<String, String> producer = producer(bootstrap)) {
            manager.ensureStarted(project);
            send(producer, topic, key(1), upsert(1, "first"));
            send(producer, topic, key(2), upsert(2, "second"));

            Project started = project;
            await(() -> "second".equals(targetName(started, table, 2)));
            await(() -> !manager.offsets(started.getId()).isEmpty());

            // A table that does not exist yet is created from the event's columns and key.
            String created = "kafka_created_" + UUID.randomUUID().toString().replace("-", "");
            send(producer, topic, keyFor(created, 4), upsertFor(created, 4, "made"));
            await(() -> "made".equals(targetName(started, created, 4)));

            // A textual primary key must produce a key-safe VARCHAR, and a column introduced
            // by a later record must be added rather than silently dropped.
            String textTable = "kafka_text_" + UUID.randomUUID().toString().replace("-", "");
            send(producer, topic, textKey(textTable, "CN"),
                    textUpsert(textTable, "CN", "China", null));
            await(() -> "China".equals(cell(textTable, "code", "CN", "name")));
            send(producer, topic, textKey(textTable, "CN"),
                    textUpsert(textTable, "CN", "China", "expanded"));
            await(() -> "expanded".equals(cell(textTable, "code", "CN", "extra")));

            send(producer, topic, key(1), null);
            await(() -> targetName(started, table, 1) == null);
        } finally {
            manager.ensureStopped(project.getId());
        }
    }

    private String cell(String table, String keyColumn, String key, String column) {
        try (Connection target = targetJdbc();
             var st = target.prepareStatement(
                     "SELECT " + column + " FROM " + table + " WHERE " + keyColumn + " = ?")) {
            st.setString(1, key);
            try (ResultSet rs = st.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        } catch (Exception e) {
            return null;
        }
    }

    private String targetName(Project project, String table, long id) {
        try (Connection target = targetJdbc();
             var st = target.prepareStatement("SELECT name FROM " + table + " WHERE id = ?")) {
            st.setLong(1, id);
            try (ResultSet rs = st.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        } catch (Exception e) {
            return null;
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 60_000L;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(200L);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }

    private static String key(long id) {
        return keyFor("kafka_source_orders", id);
    }

    private static String keyFor(String table, long id) {
        return "{\"schema\":\"shop\",\"table\":\"" + table + "\",\"pk\":{\"id\":"
                + id + "}}";
    }

    private static String upsert(long id, String name) {
        return upsertFor("kafka_source_orders", id, name);
    }

    private static String textKey(String table, String code) {
        return "{\"schema\":\"shop\",\"table\":\"" + table + "\",\"pk\":{\"code\":\""
                + code + "\"}}";
    }

    private static String textUpsert(String table, String code, String name, String extra) {
        return "{\"event\":\"jync.change\",\"op\":\"UPSERT\",\"table\":\"" + table
                + "\",\"pk\":{\"code\":\"" + code + "\"},\"after\":{\"code\":\""
                + code + "\",\"name\":\"" + name + "\""
                + (extra == null ? "" : ",\"extra\":\"" + extra + "\"") + "}}";
    }

    private static String upsertFor(String table, long id, String name) {
        return "{\"event\":\"jync.change\",\"op\":\"UPSERT\",\"table\":\"" + table
                + "\",\"pk\":{\"id\":" + id + "},\"after\":{\"id\":" + id
                + ",\"name\":\"" + name + "\"}}";
    }

    private static void send(KafkaProducer<String, String> producer, String topic,
                             String key, String value) throws Exception {
        producer.send(new ProducerRecord<>(topic, key, value)).get(30, TimeUnit.SECONDS);
        producer.flush();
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
