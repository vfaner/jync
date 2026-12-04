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
import org.springframework.beans.factory.annotation.Autowired;
import org.testcontainers.containers.FixedHostPortGenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.EtlTargetKind;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.KafkaTargetRepository;
import com.qqmu.jync.service.etl.EtlRunResult;
import com.qqmu.jync.service.etl.EtlTaskService;

/**
 * Real MySQL → Jync ETL → real Kafka broker. Proves the ETL publisher end to end: the rows
 * selected from the source become keyed UPSERT events on the resolved topic, with the ETL
 * headers a consumer needs to tell them apart from CDC output.
 *
 * <p>Named *IT so the normal surefire suite skips it; run explicitly with Docker.
 */
@Testcontainers(disabledWithoutDocker = true)
class MysqlEtlToKafkaIT extends CdcMySqlContainerHarnessIT {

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

    @Autowired private EtlTaskService etlTasks;
    @Autowired private EtlTaskRepository tasks;
    @Autowired private KafkaTargetRepository kafkaTargets;

    @Test
    void extractionRowsBecomeKeyedUpsertEvents() throws Exception {
        String table = "etl_orders";
        String topic = "jync-etl-it-" + UUID.randomUUID().toString().replace("-", "");
        String bootstrap = "localhost:29092";
        createTopic(bootstrap, topic);

        try (var src = sourceJdbc(); var st = src.createStatement()) {
            st.execute("DROP TABLE IF EXISTS " + table);
            st.execute("CREATE TABLE " + table
                    + " (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            for (int i = 1; i <= 5; i++) {
                st.execute("INSERT INTO " + table + " VALUES (" + i + ", 'row-" + i + "')");
            }
        }

        DatabaseConfig source = sourceConfig();
        KafkaTarget target = new KafkaTarget();
        target.setName("it-etl-kafka-" + UUID.randomUUID());
        target.setBootstrapServers(bootstrap);
        target.setTopicTemplate(topic);
        target.setSecurityProtocol("PLAINTEXT");
        target = kafkaTargets.save(target);

        EtlTask task = new EtlTask();
        task.setName("it-etl-" + UUID.randomUUID());
        task.setSourceDbId(source.getId());
        task.setTargetKind(EtlTargetKind.KAFKA);
        task.setTargetDbId(target.getId());
        task.setSourceSql("SELECT id, name FROM " + table + " ORDER BY id");
        task.setTargetTable(table);
        task.setWriteMode(EtlWriteMode.UPSERT);
        task.setUpsertKeyColumns("id");
        task.setEnabled(false);
        task = tasks.save(task);
        long taskId = task.getId();

        EtlRunResult result = etlTasks.execute(taskId);
        assertThat(result.success()).isTrue();
        assertThat(result.rowsRead()).isEqualTo(5);
        assertThat(result.rowsWritten()).isEqualTo(5);

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "jync-etl-it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            List<ConsumerRecord<String, String>> records = consume(consumer, 5, 60_000);
            assertThat(records).hasSize(5);
            assertThat(records).allSatisfy(record -> {
                assertThat(record.value()).contains("\"event\":\"jync.change\"")
                        .contains("\"op\":\"UPSERT\"")
                        .contains("\"table\":\"" + table + "\"");
                assertThat(header(record, "jync-op")).isEqualTo("UPSERT");
                assertThat(header(record, "jync-table")).isEqualTo(table);
                assertThat(header(record, "jync-etl-task"))
                        .isEqualTo(String.valueOf(taskId));
            });
            assertThat(records).extracting(ConsumerRecord::key)
                    .allSatisfy(key -> assertThat(key).contains("\"pk\":{\"id\":"));
        }
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        var header = record.headers().lastHeader(name);
        return header == null ? null
                : new String(header.value(), java.nio.charset.StandardCharsets.UTF_8);
    }

    private static void createTopic(String bootstrap, String topic) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        try (AdminClient admin = AdminClient.create(props)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
                    .all().get(30, TimeUnit.SECONDS);
        }
    }

    private static List<ConsumerRecord<String, String>> consume(
            KafkaConsumer<String, String> consumer, int expected, long timeoutMs) {
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (records.size() < expected && System.currentTimeMillis() < deadline) {
            for (ConsumerRecord<String, String> record
                    : consumer.poll(Duration.ofMillis(500))) {
                records.add(record);
            }
        }
        return records;
    }
}
