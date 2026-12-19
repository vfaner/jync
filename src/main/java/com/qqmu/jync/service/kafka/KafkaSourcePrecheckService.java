package com.qqmu.jync.service.kafka;

import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.rocketmq.common.message.MessageExt;
import org.springframework.stereotype.Service;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.projection.redis.RedisTargetService;

import lombok.extern.slf4j.Slf4j;

/** Non-destructive checks for a Kafka source: broker/topic/format and the target endpoint. */
@Slf4j
@Service
public class KafkaSourcePrecheckService {

    private final KafkaTargetService kafkaTargets;
    private final KafkaClients clients;
    private final KafkaSourceDecoder decoder;
    private final DatabaseConfigRepository databaseConfigs;
    private final DataSourceManager dataSourceManager;
    private final RedisTargetService redisTargets;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private RocketMqClients rocketMqClients;
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.projection.redis.RedisPrecheckService redisPrecheck;

    public KafkaSourcePrecheckService(KafkaTargetService kafkaTargets, KafkaClients clients,
                                      KafkaSourceDecoder decoder,
                                      DatabaseConfigRepository databaseConfigs,
                                      DataSourceManager dataSourceManager,
                                      RedisTargetService redisTargets) {
        this.kafkaTargets = kafkaTargets;
        this.clients = clients;
        this.decoder = decoder;
        this.databaseConfigs = databaseConfigs;
        this.dataSourceManager = dataSourceManager;
        this.redisTargets = redisTargets;
    }

    public Result check(Project project, SyncConfig config) {
        List<Check> checks = new ArrayList<>();
        String topic = config.getKafkaSourceTopic();
        if (topic == null || topic.isBlank()) {
            checks.add(new Check(Level.ERROR, "error.project.kafkaSource.topic.required", null));
            return new Result(checks);
        }
        topic = topic.trim();
        boolean rocketMqSource = project.getSourceKindOrDefault()
                == com.qqmu.jync.model.SyncSourceKind.ROCKETMQ;
        try {
            if (rocketMqSource) {
                RocketMqTopics.validate(topic);
            } else {
                KafkaTopics.validate(topic);
            }
        } catch (IllegalArgumentException e) {
            checks.add(new Check(Level.ERROR, "error.project.kafkaSource.topic.invalid", null));
            return new Result(checks);
        }
        String groupValue = config.getKafkaSourceConsumerGroup();
        if (groupValue != null && !groupValue.isBlank()) {
            if (rocketMqSource
                    && !java.util.regex.Pattern.matches("[A-Za-z0-9_-]{1,120}",
                            groupValue.trim())) {
                checks.add(new Check(Level.ERROR, "error.mq.rocketmq.group.invalid", null));
                return new Result(checks);
            }
            if (!rocketMqSource && !java.util.regex.Pattern.matches("[A-Za-z0-9._-]{1,249}",
                    groupValue.trim())) {
                checks.add(new Check(Level.ERROR, "error.project.kafkaSource.group.invalid", null));
                return new Result(checks);
            }
        }
        String offsetValue = config.getKafkaSourceOffsetReset();
        if (offsetValue != null && !offsetValue.isBlank()
                && !"EARLIEST".equalsIgnoreCase(offsetValue.trim())
                && !"LATEST".equalsIgnoreCase(offsetValue.trim())) {
            checks.add(new Check(Level.ERROR, "error.project.kafkaSource.offset.invalid", null));
            return new Result(checks);
        }
        if (rocketMqSource) {
            try {
                RocketMqTopics.validateTags(config.getKafkaSourceTags());
            } catch (IllegalArgumentException e) {
                checks.add(new Check(Level.ERROR, "error.project.mqSource.tags.invalid", null));
                return new Result(checks);
            }
        }
        KafkaTarget source = project.getSourceKafkaId() == null ? null
                : kafkaTargets.find(project.getSourceKafkaId()).orElse(null);
        if (source == null) {
            checks.add(new Check(Level.ERROR, "error.project.kafkaSource.target.required", null));
            return new Result(checks);
        }
        com.qqmu.jync.model.MqType expected = rocketMqSource
                ? com.qqmu.jync.model.MqType.ROCKETMQ : com.qqmu.jync.model.MqType.KAFKA;
        if (source.getMqTypeOrDefault() != expected) {
            checks.add(new Check(Level.ERROR, "error.project.mqSource.typeMismatch", null));
            return new Result(checks);
        }
        if (source.getMqTypeOrDefault() == com.qqmu.jync.model.MqType.ROCKETMQ) {
            checkRocketMq(source, topic, config, checks, project);
            return new Result(checks);
        }
        checks.add(new Check(Level.OK, "precheck.kafkaSource.broker", source.getName()));
        checkTopicAndFormat(source, topic, config, checks);
        checkTarget(project, config, checks);
        return new Result(checks);
    }

    private void checkRocketMq(KafkaTarget source, String topic, SyncConfig config,
                               List<Check> checks, Project project) {
        if (rocketMqClients == null) {
            checks.add(new Check(Level.ERROR, "precheck.kafkaSource.brokerFailed",
                    "RocketMQ client is not wired"));
            checkTarget(project, config, checks);
            return;
        }
        try {
            rocketMqClients.verifyCluster(source);
            checks.add(new Check(Level.OK, "precheck.kafkaSource.broker", source.getName()));
        } catch (RuntimeException e) {
            checks.add(new Check(Level.ERROR, "precheck.kafkaSource.brokerFailed",
                    message(e)));
            checkTarget(project, config, checks);
            return;
        }
        try {
            rocketMqClients.topicExists(source, topic);
            checks.add(new Check(Level.OK, "precheck.kafkaSource.partitions",
                    "RocketMQ topic " + topic));
        } catch (RuntimeException e) {
            checks.add(new Check(Level.ERROR, "precheck.kafkaSource.topicMissing", topic));
            checkTarget(project, config, checks);
            return;
        }
        try {
            List<MessageExt> samples = rocketMqClients.sampleMessages(source, topic,
                    config.getKafkaSourceTags(), 200);
            Set<String> tables = new LinkedHashSet<>();
            int count = 0;
            for (MessageExt message : samples) {
                count++;
                String key = message.getKeys();
                String value = message.getBody() == null ? null
                        : new String(message.getBody(), java.nio.charset.StandardCharsets.UTF_8);
                try {
                    decoder.decode(message.getTopic(), message.getQueueId(),
                                    message.getQueueOffset(), key, value, config)
                            .ifPresent(event -> tables.add(event.table()));
                } catch (KafkaSourceFormatException e) {
                    checks.add(new Check(Level.ERROR, e.messageKey(), e.getMessage()));
                    checkTarget(project, config, checks);
                    return;
                }
            }
            if (count == 0) {
                checks.add(new Check(Level.WARN, "precheck.kafkaSource.empty", topic));
            } else {
                checks.add(new Check(Level.OK, "precheck.kafkaSource.sample",
                        count + " / " + String.join(", ", tables)));
            }
        } catch (RuntimeException e) {
            checks.add(new Check(Level.ERROR, "precheck.kafkaSource.sampleFailed",
                    message(e)));
        }
        checkTarget(project, config, checks);
    }

    private void checkTopicAndFormat(KafkaTarget source, String topic, SyncConfig config,
                                     List<Check> checks) {
        try {
            // Ask the admin API instead of letting the consumer's metadata request trigger
            // auto-creation for a typo'd topic. A source cannot consume a topic that does not
            // exist yet; the operator creates it (or fixes the name) before starting.
            if (!clients.topicExists(source, topic)) {
                checks.add(new Check(Level.ERROR, "precheck.kafkaSource.topicMissing", topic));
                return;
            }
        } catch (RuntimeException e) {
            checks.add(new Check(Level.ERROR, "precheck.kafkaSource.brokerFailed",
                    message(e)));
            return;
        }
        // One throwaway consumer does both metadata and sampling: the old path opened two
        // consumers and fetched topic metadata twice for a single precheck request. Nothing is
        // committed, and a throwaway group avoids inheriting the production group's offsets.
        boolean metadataReady = false;
        try (KafkaConsumer<String, String> consumer = clients.consumer(source,
                "jync-precheck-" + UUID.randomUUID(), "earliest")) {
            List<PartitionInfo> partitions = consumer.partitionsFor(topic,
                    Duration.ofSeconds(10));
            if (partitions == null || partitions.isEmpty()) {
                checks.add(new Check(Level.ERROR, "precheck.kafkaSource.topicMissing", topic));
                return;
            }
            checks.add(new Check(Level.OK, "precheck.kafkaSource.partitions",
                    topic + " (" + partitions.size() + ")"));
            metadataReady = true;
            List<TopicPartition> assignments = new ArrayList<>(partitions.size());
            for (PartitionInfo partition : partitions) {
                assignments.add(new TopicPartition(partition.topic(), partition.partition()));
            }
            consumer.assign(assignments);
            consumer.seekToBeginning(assignments);
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(3));
            Set<String> tables = new LinkedHashSet<>();
            int count = 0;
            boolean formatError = false;
            for (ConsumerRecord<String, String> record : records) {
                count++;
                try {
                    decoder.decode(record, config)
                            .ifPresent(event -> tables.add(event.table()));
                } catch (KafkaSourceFormatException e) {
                    checks.add(new Check(Level.ERROR, e.messageKey(), e.getMessage()));
                    formatError = true;
                    break;
                }
            }
            if (!formatError) {
                if (count == 0) {
                    checks.add(new Check(Level.WARN, "precheck.kafkaSource.empty", topic));
                } else {
                    checks.add(new Check(Level.OK, "precheck.kafkaSource.sample",
                            count + " / " + String.join(", ", tables)));
                }
            }
        } catch (RuntimeException e) {
            checks.add(new Check(Level.ERROR, metadataReady
                    ? "precheck.kafkaSource.sampleFailed"
                    : "precheck.kafkaSource.brokerFailed", message(e)));
        }
    }

    private void checkTarget(Project project, SyncConfig config, List<Check> checks) {
        if (project.getTargetKindOrDefault() == SyncTargetKind.KAFKA) {
            checks.add(new Check(Level.ERROR, "error.project.kafkaSource.targetLoop", null));
            return;
        }
        if (project.getTargetKindOrDefault() == SyncTargetKind.REDIS) {
            com.qqmu.jync.model.RedisTarget target = project.getTargetRedisId() == null ? null
                    : redisTargets.find(project.getTargetRedisId()).orElse(null);
            if (target == null) {
                checks.add(new Check(Level.ERROR, "error.project.redis.target.required", null));
                return;
            }
            checks.add(new Check(Level.OK, "precheck.kafkaSource.redisOk", target.getName()));
            if (redisPrecheck != null) {
                for (com.qqmu.jync.dto.PrecheckReport.Check c
                        : redisPrecheck.precheckMqSource(project, target, config)) {
                    Level level = switch (c.severity()) {
                        case ERROR -> Level.ERROR;
                        case WARN -> Level.WARN;
                        default -> Level.OK;
                    };
                    checks.add(new Check(level, c.messageKey(), c.detail()));
                }
            }
            return;
        }
        DatabaseConfig target = project.getTargetDbId() == null ? null
                : databaseConfigs.findById(project.getTargetDbId()).orElse(null);
        if (target == null) {
            checks.add(new Check(Level.ERROR, "error.project.endpoints.required", null));
            return;
        }
        try (Connection ignored = dataSourceManager.getConnection(target)) {
            checks.add(new Check(Level.OK, "precheck.kafkaSource.targetDb", target.getName()));
        } catch (Exception e) {
            checks.add(new Check(Level.ERROR, "precheck.kafkaSource.targetDbFailed",
                    message(e)));
        }
    }

    private static String message(Throwable error) {
        return error.getMessage() == null ? error.toString() : error.getMessage();
    }

    public record Result(List<Check> checks) {
        public Result {
            checks = List.copyOf(checks);
        }

        public boolean passed() {
            return checks.stream().noneMatch(check -> check.level() == Level.ERROR);
        }
    }

    public enum Level {
        OK, WARN, ERROR
    }

    public record Check(Level level, String code, String detail) {
    }
}
