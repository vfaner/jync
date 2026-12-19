package com.qqmu.jync.service.kafka;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.MqType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.KafkaSourceOffsetRepository;
import com.qqmu.jync.repository.KafkaTargetRepository;
import com.qqmu.jync.service.projection.redis.RedisProjectionWriter;
import com.qqmu.jync.service.projection.redis.RedisTargetService;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

class KafkaSourceManagerResetTest {

    private final SyncContextFactory contextFactory = mock(SyncContextFactory.class);
    private final SyncLockService lockService = mock(SyncLockService.class);
    private final SyncTaskStore taskStore = mock(SyncTaskStore.class);
    private final KafkaTargetRepository kafkaTargets = mock(KafkaTargetRepository.class);
    private final KafkaClients clients = mock(KafkaClients.class);
    private final KafkaSourceDecoder decoder = mock(KafkaSourceDecoder.class);
    private final KafkaSourceOffsetRepository offsets = mock(KafkaSourceOffsetRepository.class);
    private final RedisTargetService redisTargets = mock(RedisTargetService.class);
    private final RedisProjectionWriter redisWriter = mock(RedisProjectionWriter.class);
    private KafkaSourceManager manager;
    private Project project;
    private KafkaTarget source;

    @BeforeEach
    void setUp() {
        manager = new KafkaSourceManager(contextFactory, lockService, taskStore, kafkaTargets,
                clients, decoder, offsets, new SyncProperties(), redisTargets, redisWriter);
        project = new Project();
        project.setId(1L);
        project.setSourceKafkaId(5L);
        SyncConfig config = new SyncConfig();
        config.setKafkaSourceTopic("events");
        config.setKafkaSourceConsumerGroup("group-1");
        when(contextFactory.parseConfig(project)).thenReturn(config);
        source = new KafkaTarget();
        source.setId(5L);
        source.setName("source");
        source.setMqType(MqType.KAFKA);
        source.setBootstrapServers("kafka:9092");
        when(kafkaTargets.findById(5L)).thenReturn(Optional.of(source));
    }

    @Test
    void aBrokerRefusalKeepsLocalOffsetRowsForTheRetry() {
        doThrow(new IllegalStateException("group active"))
                .when(clients).deleteConsumerGroupOffsets(source, "group-1", "events");

        assertThatThrownBy(() -> manager.resetConsumerGroup(project))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("group active");

        verify(offsets, never()).deleteByProjectId(1L);
    }

    @Test
    void aSuccessfulResetDropsLocalOffsetRows() {
        manager.resetConsumerGroup(project);

        verify(clients).deleteConsumerGroupOffsets(source, "group-1", "events");
        verify(offsets).deleteByProjectId(1L);
    }
}
