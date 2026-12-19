package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;

import org.apache.rocketmq.common.message.MessageExt;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.MqType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.projection.redis.RedisTargetService;

import tools.jackson.databind.json.JsonMapper;

class KafkaSourcePrecheckServiceRocketMqTest {

    private final KafkaTargetService kafkaTargets = mock(KafkaTargetService.class);
    private final KafkaClients clients = mock(KafkaClients.class);
    private final KafkaSourceDecoder decoder =
            new KafkaSourceDecoder(JsonMapper.builderWithJackson2Defaults().build());
    private final DatabaseConfigRepository databaseConfigs =
            mock(DatabaseConfigRepository.class);
    private final DataSourceManager dataSourceManager = mock(DataSourceManager.class);
    private final RedisTargetService redisTargets = mock(RedisTargetService.class);
    private final RocketMqClients rocketMqClients = mock(RocketMqClients.class);

    @Test
    void validatesSampledRocketMqMessages() {
        KafkaTarget source = source();
        SyncConfig config = config();
        when(kafkaTargets.find(1L)).thenReturn(Optional.of(source));
        doNothing().when(rocketMqClients).topicExists(any(), eq("orders-topic"));
        when(rocketMqClients.sampleMessages(any(), eq("orders-topic"), any(), anyInt()))
                .thenReturn(List.of(message("orders-topic", 0, 0L,
                        "{\"event\":\"jync.change\",\"op\":\"UPSERT\",\"table\":\"orders\","
                                + "\"pk\":{\"id\":7},\"after\":{\"id\":7}}")));

        KafkaSourcePrecheckService.Result result = service().check(project(), config);

        assertThat(result.checks()).anySatisfy(check -> {
            assertThat(check.code()).isEqualTo("precheck.kafkaSource.sample");
            assertThat(check.level()).isEqualTo(KafkaSourcePrecheckService.Level.OK);
            assertThat(check.detail()).isEqualTo("1 / orders");
        });
    }

    @Test
    void rejectsKafkaStyleConsumerGroupForRocketMqSource() {
        SyncConfig config = config();
        config.setKafkaSourceConsumerGroup("bad.group");

        KafkaSourcePrecheckService.Result result = service().check(project(), config);

        assertThat(result.checks()).anySatisfy(check ->
                assertThat(check.code()).isEqualTo("error.mq.rocketmq.group.invalid"));
    }

    @Test
    void reportsAnEmptyRocketMqTopicAsWarning() {
        KafkaTarget source = source();
        SyncConfig config = config();
        when(kafkaTargets.find(1L)).thenReturn(Optional.of(source));
        doNothing().when(rocketMqClients).topicExists(any(), eq("orders-topic"));
        when(rocketMqClients.sampleMessages(any(), eq("orders-topic"), any(), anyInt()))
                .thenReturn(List.of());

        KafkaSourcePrecheckService.Result result = service().check(project(), config);

        assertThat(result.checks()).anySatisfy(check -> {
            assertThat(check.code()).isEqualTo("precheck.kafkaSource.empty");
            assertThat(check.level()).isEqualTo(KafkaSourcePrecheckService.Level.WARN);
        });
    }

    @Test
    void reportsAnUnreachableRocketMqBrokerAsBrokerFailure() {
        KafkaTarget source = source();
        SyncConfig config = config();
        when(kafkaTargets.find(1L)).thenReturn(Optional.of(source));
        org.mockito.Mockito.doThrow(new IllegalStateException("namesrv down"))
                .when(rocketMqClients).verifyCluster(any());

        KafkaSourcePrecheckService.Result result = service().check(project(), config);

        assertThat(result.checks()).anySatisfy(check -> {
            assertThat(check.code()).isEqualTo("precheck.kafkaSource.brokerFailed");
            assertThat(check.detail()).contains("namesrv down");
        });
        assertThat(result.checks()).noneMatch(
                check -> "precheck.kafkaSource.topicMissing".equals(check.code()));
    }

    private KafkaSourcePrecheckService service() {
        KafkaSourcePrecheckService service = new KafkaSourcePrecheckService(kafkaTargets,
                clients, decoder, databaseConfigs, dataSourceManager, redisTargets);
        ReflectionTestUtils.setField(service, "rocketMqClients", rocketMqClients);
        return service;
    }

    private static Project project() {
        Project project = new Project();
        project.setId(1L);
        project.setSourceKind(com.qqmu.jync.model.SyncSourceKind.ROCKETMQ);
        project.setSourceKafkaId(1L);
        return project;
    }

    private static SyncConfig config() {
        SyncConfig config = new SyncConfig();
        config.setKafkaSourceTopic("orders-topic");
        return config;
    }

    private static KafkaTarget source() {
        KafkaTarget target = new KafkaTarget();
        target.setId(1L);
        target.setName("rmq");
        target.setMqType(MqType.ROCKETMQ);
        target.setBootstrapServers("127.0.0.1:9876");
        return target;
    }

    private static MessageExt message(String topic, int queueId, long offset, String body) {
        MessageExt message = new MessageExt();
        message.setTopic(topic);
        message.setQueueId(queueId);
        message.setQueueOffset(offset);
        message.setKeys("{\"table\":\"orders\",\"pk\":{\"id\":7}}");
        message.setBody(body.getBytes(StandardCharsets.UTF_8));
        return message;
    }
}
