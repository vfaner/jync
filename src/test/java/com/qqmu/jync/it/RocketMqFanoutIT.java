package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.FixedHostPortGenericContainer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.MqType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.fanout.ChangeEvent;
import com.qqmu.jync.service.fanout.RocketMqFanoutApplier;
import com.qqmu.jync.service.sync.SyncContext;

/**
 * Real RocketMQ broker end-to-end: the fan-out applier's asynchronous sends must land on the
 * topic with the documented JSON contract. Covers the seam the unit test mocks away (broker
 * reachability, topic auto-creation, callback settling) without a MySQL source.
 *
 * <p>Named *IT so the normal suite skips it; run explicitly with Docker:
 * {@code mvn -Dtest=RocketMqFanoutIT test}. The broker advertises {@code localhost:10911}
 * (brokerIP1 in the test config) so a client on the host can follow the nameserver's route.
 */
@Testcontainers(disabledWithoutDocker = true)
class RocketMqFanoutIT {

    private static final DockerImageName IMAGE =
            DockerImageName.parse("apache/rocketmq:5.3.2");
    private static final String BROKER_CONF = "/home/rocketmq/rocketmq-5.3.2/conf/it-broker.conf";

    private static Network network;
    private static GenericContainer<?> namesrv;
    private static FixedHostPortGenericContainer<?> broker;
    private static DefaultMQProducer producer;

    @BeforeAll
    static void startBroker() throws Exception {
        network = Network.newNetwork();
        namesrv = new GenericContainer<>(IMAGE)
                .withNetwork(network)
                .withNetworkAliases("namesrv")
                .withExposedPorts(9876)
                .withCommand("sh", "mqnamesrv");
        namesrv.start();
        broker = new FixedHostPortGenericContainer<>(IMAGE.asCanonicalNameString())
                .withNetwork(network)
                .withFixedExposedPort(10911, 10911)
                .withFixedExposedPort(10909, 10909)
                .withCopyToContainer(MountableFile.forClasspathResource(
                        "rocketmq/broker.conf"), BROKER_CONF)
                .withCommand("sh", "mqbroker", "-n", "namesrv:9876", "-c", BROKER_CONF)
                .waitingFor(org.testcontainers.containers.wait.strategy.Wait
                        .forLogMessage(".*boot success.*", 1)
                        .withStartupTimeout(Duration.ofMinutes(3)));
        broker.start();

        producer = new DefaultMQProducer("jync-it-producer-" + UUID.randomUUID());
        producer.setNamesrvAddr(namesrvAddr());
        producer.setSendMsgTimeout(5_000);
        producer.start();
    }

    @AfterAll
    static void stopBroker() {
        if (producer != null) {
            producer.shutdown();
        }
        if (broker != null) {
            broker.stop();
        }
        if (namesrv != null) {
            namesrv.stop();
        }
        if (network != null) {
            network.close();
        }
    }

    @Test
    @Timeout(90)
    void upsertAndDeleteReachTheRealBroker() throws Exception {
        String topic = "jync-it-" + UUID.randomUUID().toString().replace("-", "");
        createTopic(topic);
        RocketMqFanoutApplier applier = applier(producer, topic);

        applier.applyTransaction("tx:binlog:1", "binlog:1",
                List.of(ChangeEvent.row("binlog:1", "tx:binlog:1", "shop", "orders",
                        ChangeEvent.ChangeOperation.UPSERT, row(1L, "widget"), null, 1L)));
        applier.applyTransaction("tx:binlog:2", "binlog:2",
                List.of(ChangeEvent.row("binlog:2", "tx:binlog:2", "shop", "orders",
                        ChangeEvent.ChangeOperation.DELETE, null, row(2L, "old"), 2L)));

        List<MessageExt> received = consume(topic, 2);

        assertThat(received).hasSize(2);
        List<String> ops = new ArrayList<>();
        for (MessageExt message : received) {
            ops.add(message.getUserProperty("jync-op"));
            assertThat(message.getUserProperty("jync-table")).isEqualTo("orders");
            assertThat(message.getUserProperty("jync-project")).isEqualTo("7");
            String body = new String(message.getBody(), StandardCharsets.UTF_8);
            assertThat(body).contains("\"schema\":\"shop\"").contains("\"table\":\"orders\"");
        }
        assertThat(ops).containsExactlyInAnyOrder("UPSERT", "DELETE");
        MessageExt upsert = received.stream()
                .filter(message -> "UPSERT".equals(message.getUserProperty("jync-op")))
                .findFirst().orElseThrow();
        MessageExt delete = received.stream()
                .filter(message -> "DELETE".equals(message.getUserProperty("jync-op")))
                .findFirst().orElseThrow();
        assertThat(upsert.getKeys()).contains("\"pk\":{\"ID\":1}");
        assertThat(new String(upsert.getBody(), StandardCharsets.UTF_8))
                .contains("\"NAME\":\"widget\"");
        assertThat(new String(delete.getBody(), StandardCharsets.UTF_8)).contains("\"ID\":2");
    }

    /**
     * Creates the topic before the first send. The broker's auto-create flag does not give the
     * client a route for a brand-new topic on the first attempt (the nameserver has no route
     * yet), so the applier's very first async send would fail with "No route info".
     */
    private static void createTopic(String topic) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000L;
        String output = "";
        while (System.currentTimeMillis() < deadline) {
            var result = broker.execInContainer("sh", "mqadmin", "updateTopic",
                    "-n", "namesrv:9876", "-c", "DefaultCluster", "-t", topic);
            output = result.getStdout() + result.getStderr();
            if (result.getExitCode() == 0 && output.contains("success")) {
                return;
            }
            Thread.sleep(500L);
        }
        throw new IllegalStateException("Could not create topic " + topic + ": " + output);
    }

    private static List<MessageExt> consume(String topic, int expected) throws Exception {
        DefaultMQPushConsumer consumer =
                new DefaultMQPushConsumer("jync-it-consumer-" + UUID.randomUUID());
        consumer.setNamesrvAddr(namesrvAddr());
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        consumer.subscribe(topic, "*");
        List<MessageExt> received = new CopyOnWriteArrayList<>();
        consumer.registerMessageListener(
                (org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently)
                        (messages, context) -> {
                            received.addAll(messages);
                            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                        });
        consumer.start();
        try {
            long deadline = System.currentTimeMillis() + 60_000L;
            while (received.size() < expected && System.currentTimeMillis() < deadline) {
                Thread.sleep(200L);
            }
            return new ArrayList<>(received);
        } finally {
            consumer.shutdown();
        }
    }

    private static RocketMqFanoutApplier applier(DefaultMQProducer producer, String topic) {
        Project project = new Project();
        project.setId(7L);
        SyncContext ctx = SyncContext.builder()
                .project(project).config(new SyncConfig()).build();
        KafkaTarget target = new KafkaTarget();
        target.setId(3L);
        target.setName("it-fanout");
        target.setMqType(MqType.ROCKETMQ);
        target.setTopicTemplate(topic);
        CdcTableBinding binding = binding();
        return new RocketMqFanoutApplier(ctx, target, producer,
                (schema, table) -> binding, new CdcRuntimeStats());
    }

    private static CdcTableBinding binding() {
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        meta.setPrimaryKeys(List.of("ID"));
        return CdcTableBinding.of("shop", "orders", meta, "orders", null);
    }

    private static Map<String, Object> row(Long id, String name) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("ID", id);
        row.put("NAME", name);
        return row;
    }

    private static String namesrvAddr() {
        return namesrv.getHost() + ":" + namesrv.getMappedPort(9876);
    }
}
