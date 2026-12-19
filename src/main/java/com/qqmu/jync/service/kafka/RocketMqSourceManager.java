package com.qqmu.jync.service.kafka;

import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.common.message.MessageExt;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.model.KafkaSourceOffset;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.MqType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncSourceKind;
import com.qqmu.jync.repository.KafkaSourceOffsetRepository;
import com.qqmu.jync.repository.KafkaTargetRepository;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.cdc.CdcTargetTransaction;
import com.qqmu.jync.service.cdc.CdcTargetTransactionFactory;
import com.qqmu.jync.service.projection.redis.RedisProjectionWriter;
import com.qqmu.jync.service.projection.redis.RedisTargetService;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

import lombok.extern.slf4j.Slf4j;

/**
 * RocketMQ 5.x push-consumer source. The broker commits the consumer-group offset only after
 * the listener returns {@code CONSUME_SUCCESS}; the listener returns success only after the
 * target transaction committed.
 */
@Slf4j
@Service
public class RocketMqSourceManager {

    /** Same policy as the Kafka source: skip a malformed record after three deliveries. */
    private static final int POISON_SKIP_AFTER = 3;
    /**
     * Target failures must not reach the DLQ after the broker's small default reconsume
     * budget (16-32); keep retrying far longer. A permanent failure still ends in the DLQ,
     * which is the broker-level backstop.
     */
    private static final int MAX_RECONSUME_TIMES = 1_000;

    private final SyncContextFactory contextFactory;
    private final SyncLockService lockService;
    private final SyncTaskStore taskStore;
    private final KafkaTargetRepository kafkaTargets;
    private final RocketMqClients clients;
    private final KafkaSourceDecoder decoder;
    private final KafkaSourceOffsetRepository offsets;
    private final SyncProperties properties;
    private final RedisTargetService redisTargets;
    private final RedisProjectionWriter redisWriter;

    private final Map<Long, Registration> registry = new ConcurrentHashMap<>();
    private final Map<Long, Long> stopGenerations = new ConcurrentHashMap<>();
    private final AtomicBoolean shuttingDown = new AtomicBoolean();

    public RocketMqSourceManager(SyncContextFactory contextFactory, SyncLockService lockService,
                                 SyncTaskStore taskStore, KafkaTargetRepository kafkaTargets,
                                 RocketMqClients clients, KafkaSourceDecoder decoder,
                                 KafkaSourceOffsetRepository offsets, SyncProperties properties,
                                 RedisTargetService redisTargets,
                                 RedisProjectionWriter redisWriter) {
        this.contextFactory = contextFactory;
        this.lockService = lockService;
        this.taskStore = taskStore;
        this.kafkaTargets = kafkaTargets;
        this.clients = clients;
        this.decoder = decoder;
        this.offsets = offsets;
        this.properties = properties;
        this.redisTargets = redisTargets;
        this.redisWriter = redisWriter;
    }

    public void ensureStarted(Project project) {
        if (project.getSourceKindOrDefault() != SyncSourceKind.ROCKETMQ
                || !Boolean.TRUE.equals(project.getEnabled())) {
            return;
        }
        Long projectId = project.getId();
        if (shuttingDown.get() || registry.containsKey(projectId)) {
            return;
        }
        try {
            taskStore.ensureTask(project);
        } catch (RuntimeException e) {
            log.warn("Could not ensure the sync-task row for RocketMQ source project {}: {}",
                    projectId, e.getMessage());
        }
        SyncLockService.LockHandle lock = lockService.tryAcquireForDaemon(
                projectId, properties.getCdc().getLockTtlMs());
        if (lock == null) {
            log.info("RocketMQ source project {} is consumed by another node; skipping here",
                    projectId);
            return;
        }
        long stopGeneration;
        synchronized (this) {
            stopGeneration = stopGenerations.getOrDefault(projectId, 0L);
        }
        try {
            SyncContext ctx = contextFactory.buildForKafkaSource(project, lock.owner(),
                    lock::renew, null);
            SyncConfig config = ctx.getConfig();
            KafkaTarget source = sourceTarget(project);
            String topic = requireTopic(config);
            String group = resolveGroupId(config, project);
            DefaultMQPushConsumer consumer = clients.consumer(source, group, topic,
                    config.getKafkaSourceTags(), config.getKafkaSourceOffsetResetOrDefault());
            Processor processor = new Processor(project, config, ctx);
            consumer.registerMessageListener((MessageListenerConcurrently) (messages, context) -> {
                if (processor.stopped.get()) {
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
                try {
                    processor.process(messages);
                    if (!processor.renewLease()) {
                        // Another instance may own the project now; stop this consumer so it
                        // cannot split the topic with the new owner. Shut down off the consume
                        // thread (shutdown waits for the listener to return). The broker may
                        // redeliver before shutdown lands, so only the thread that flips the
                        // flag spawns the stopper — otherwise every redelivery adds one.
                        if (processor.stopped.compareAndSet(false, true)) {
                            processor.lastError = "lost the project lease";
                            log.warn("RocketMQ source project {} lost its lease; stopping the"
                                    + " consumer", projectId);
                            Thread stopper = new Thread(() -> ensureStopped(projectId),
                                    "jync-rocketmq-lease-" + projectId);
                            stopper.setDaemon(true);
                            stopper.start();
                        }
                        return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                    }
                    processor.lastError = null;
                    processor.clearPoisonState();
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                } catch (Exception e) {
                    processor.lastError = e.getMessage() == null ? e.toString() : e.getMessage();
                    log.warn("RocketMQ source project {} failed: {}", projectId,
                            processor.lastError);
                    SyncResult result = new SyncResult();
                    result.addError("error.project.kafkaSource.apply.failed: "
                            + processor.lastError);
                    taskStore.recordBatchOutcome(projectId, result);
                    return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                }
            });
            consumer.setConsumeThreadMin(1);
            consumer.setConsumeThreadMax(1);
            // shutdown() otherwise awaits 0 ms and returns while the listener may still be
            // committing the target; the lease would be released under the next owner.
            consumer.setAwaitTerminationMillisWhenShutdown(10_000L);
            // One target transaction per message (the default batch of 1) turns every event
            // into a commit round trip. A pull batch comes from a single queue, so a bigger
            // batch keeps per-key order while amortizing the commit.
            consumer.setConsumeMessageBatchMaxSize(64);
            consumer.setMaxReconsumeTimes(MAX_RECONSUME_TIMES);
            try {
                consumer.start();
            } catch (Exception e) {
                throw new IllegalStateException("RocketMQ consumer start failed: "
                        + e.getMessage(), e);
            }
            synchronized (this) {
                if (shuttingDown.get() || registry.containsKey(projectId)
                        || stopGenerations.getOrDefault(projectId, 0L) != stopGeneration) {
                    consumer.shutdown();
                    lock.close();
                    return;
                }
                registry.put(projectId, new Registration(processor, consumer, lock));
            }
            taskStore.markCdcRunning(projectId);
            log.info("RocketMQ source consumer for project {} started on {} (topic {}, group {})",
                    projectId, lock.owner(), topic, group);
        } catch (RuntimeException e) {
            lock.close();
            log.warn("Could not start the RocketMQ source consumer for project {}: {}",
                    projectId, e.getMessage());
            throw e;
        }
    }

    public void ensureStopped(Long projectId) {
        Registration registration;
        synchronized (this) {
            stopGenerations.merge(projectId, 1L, Long::sum);
            registration = registry.remove(projectId);
        }
        if (registration == null) {
            return;
        }
        registration.processor().stopped.set(true);
        try {
            registration.consumer().shutdown();
        } catch (RuntimeException e) {
            log.debug("RocketMQ consumer shutdown for project {}: {}", projectId, e.toString());
        }
        registration.lock().close();
        log.info("RocketMQ source consumer for project {} stopped", projectId);
    }

    public boolean isRunning(Long projectId) {
        return registry.containsKey(projectId);
    }

    public Status status(Long projectId) {
        Registration registration = registry.get(projectId);
        if (registration == null) {
            return null;
        }
        return new Status(!registration.processor().stopped.get(),
                registration.processor().topic, registration.processor().group,
                registration.processor().lastPollAt, registration.processor().lastError);
    }

    public List<KafkaSourceOffset> offsets(Long projectId) {
        return offsets.findByProjectIdOrderByTopicAscPartitionAsc(projectId);
    }

    public void evictProject(Long projectId) {
        stopGenerations.remove(projectId);
    }

    public void drain() {
        shuttingDown.set(true);
        for (Long projectId : new ArrayList<>(registry.keySet())) {
            ensureStopped(projectId);
        }
    }

    @EventListener(ContextClosedEvent.class)
    public void onShutdown() {
        drain();
    }

    /**
     * RocketMQ stores consumer offsets on the broker; a target change cannot clear them from
     * this node without an admin tool. Drop our display rows and tell the operator to reset
     * the group before the next start.
     */
    public void resetConsumerGroup(Project project) {
        offsets.deleteByProjectId(project.getId());
        log.warn("RocketMQ source project {} target changed; reset consumer group '{}' offsets"
                        + " in RocketMQ before starting it again",
                project.getId(), resolveGroupId(contextFactory.parseConfig(project), project));
    }

    private KafkaTarget sourceTarget(Project project) {
        Long id = project.getSourceKafkaId();
        KafkaTarget source = id == null ? null : kafkaTargets.findById(id).orElse(null);
        if (source == null || source.getMqTypeOrDefault() != MqType.ROCKETMQ) {
            throw new IllegalStateException("error.project.mqSource.target.required");
        }
        return source;
    }

    private static String requireTopic(SyncConfig config) {
        String topic = config.getKafkaSourceTopic();
        if (topic == null || topic.isBlank()) {
            throw new IllegalStateException("error.project.kafkaSource.topic.required");
        }
        return topic.trim();
    }

    static String resolveGroupId(SyncConfig config, Project project) {
        String configured = config.getKafkaSourceConsumerGroup();
        return configured == null || configured.isBlank()
                ? "jync-project-" + project.getId() : configured.trim();
    }

    public record Status(boolean running, String topic, String groupId, Instant lastPollAt,
                         String lastError) {
    }

    private record Registration(Processor processor, DefaultMQPushConsumer consumer,
                                SyncLockService.LockHandle lock) {
    }

    private enum ItemOp {
        UPSERT, DELETE
    }

    private record Item(KafkaSourceEvent event, ItemOp op) {
    }

    private record Group(CdcTableBinding binding, List<Map<String, Object>> rows,
                         boolean delete) {
    }

    private final class Processor {
        private final Project project;
        private final SyncConfig config;
        private final SyncContext ctx;
        private final CdcTargetTransactionFactory targets;
        private final KafkaSourceTableBindings bindings;
        private final String topic;
        private final String group;
        private final AtomicBoolean stopped = new AtomicBoolean();
        private volatile Instant lastPollAt;
        private volatile String lastError;
        private final java.util.Map<String, Integer> poisonAttempts = new java.util.HashMap<>();
        private final java.util.Set<String> poisonSkipped = new java.util.HashSet<>();

        private Processor(Project project, SyncConfig config, SyncContext ctx) {
            this.project = project;
            this.config = config;
            this.ctx = ctx;
            this.topic = requireTopic(config);
            this.group = resolveGroupId(config, project);
            CdcRuntimeStats stats = new CdcRuntimeStats();
            this.targets = new CdcTargetTransactionFactory(stats,
                    properties.getQueryTimeoutSeconds(), redisTargets, redisWriter, null,
                    properties::cdcApplyBatchSize, null, null);
            this.bindings = new KafkaSourceTableBindings(ctx, config);
            this.targets.setRocketMqClients(clients);
        }

        /** Same per-record skip policy as the Kafka source, applied to normalization. */
        private boolean skipNormalization(String table, java.util.Map<String, Object> pk,
                                          KafkaSourceFormatException e) {
            // TreeMap: same identity must hash to the same key no matter what JSON field
            // order the producer emitted (parity with the Kafka source's poison tracking).
            String key = "norm:" + table.toLowerCase(java.util.Locale.ROOT) + ":"
                    + new java.util.TreeMap<>(pk);
            if (poisonSkipped.contains(key)) {
                return true;
            }
            int attempts = poisonAttempts.merge(key, 1, Integer::sum);
            if (attempts < POISON_SKIP_AFTER) {
                bindings.invalidate(table);
                return false;
            }
            log.error("RocketMQ source project {}: skipping record of table {} after {}"
                    + " normalization failures ({}): {}", project.getId(), table, attempts,
                    e.messageKey(), e.getMessage());
            poisonAttempts.remove(key);
            poisonSkipped.add(key);
            return true;
        }

        private void process(List<MessageExt> messages) throws Exception {
            lastPollAt = Instant.now();
            List<Item> items = new ArrayList<>();
            for (MessageExt message : messages) {
                String key = message.getKeys();
                String value = message.getBody() == null ? null
                        : new String(message.getBody(), java.nio.charset.StandardCharsets.UTF_8);
                Optional<KafkaSourceEvent> decoded;
                try {
                    decoded = decoder.decode(message.getTopic(),
                            message.getQueueId(), message.getQueueOffset(), key, value, config);
                    if (decoded.isPresent()) {
                        KafkaSourceEvent event = decoded.get();
                        bindings.checkSchema(event.schema(), event.table());
                        items.add(new Item(event, event.op() == KafkaSourceEvent.Op.DELETE
                                ? ItemOp.DELETE : ItemOp.UPSERT));
                    }
                } catch (KafkaSourceFormatException e) {
                    if (message.getReconsumeTimes() + 1 < POISON_SKIP_AFTER) {
                        throw e;
                    }
                    // Skip only this record, not the batch: the other messages must still be
                    // applied. Returning RECONSUME_LATER forever would route the whole batch
                    // (including valid rows) to the DLQ.
                    log.error("RocketMQ source project {}: skipping poison message {}@{} after"
                                    + " {} deliveries ({}): {}", project.getId(),
                            message.getQueueId(), message.getQueueOffset(),
                            message.getReconsumeTimes() + 1, e.messageKey(), e.getMessage());
                    continue;
                }
            }
            if (items.isEmpty()) {
                return;
            }
            List<Group> groups = new ArrayList<>();
            int index = 0;
            while (index < items.size()) {
                Item first = items.get(index);
                int runEnd = index + 1;
                while (runEnd < items.size()) {
                    Item next = items.get(runEnd);
                    if (!next.op().equals(first.op())
                            || !next.event().table().equalsIgnoreCase(first.event().table())) {
                        break;
                    }
                    runEnd++;
                }
                CdcTableBinding binding;
                try {
                    binding = binding(first);
                } catch (KafkaSourceFormatException e) {
                    if (first.op() == ItemOp.DELETE && "error.project.kafkaSource.tableMissing"
                            .equals(e.messageKey())) {
                        index = runEnd;
                        continue;
                    }
                    throw e;
                }
                int end = index + 1;
                while (end < runEnd
                        && KafkaSourceTableBindings.covers(binding,
                                items.get(end).event().row())) {
                    end++;
                }
                boolean delete = first.op() == ItemOp.DELETE;
                List<Map<String, Object>> rows = new ArrayList<>(end - index);
                for (int i = index; i < end; i++) {
                    KafkaSourceEvent event = items.get(i).event();
                    try {
                        rows.add(delete ? bindings.normalizeKey(binding, event.row())
                                : bindings.normalize(binding, event.row()));
                    } catch (KafkaSourceFormatException e) {
                        if (!skipNormalization(first.event().table(), event.pk(), e)) {
                            throw e;
                        }
                    }
                }
                if (!rows.isEmpty()) {
                    groups.add(new Group(binding, rows, delete));
                }
                index = end;
            }
            if (groups.isEmpty()) {
                return;
            }
            try (CdcTargetTransaction target = targets.open(project, ctx)) {
                for (Group group : groups) {
                    if (group.delete()) {
                        target.applyDeletes(group.binding(), group.rows());
                    } else {
                        target.applyUpserts(group.binding(), group.rows());
                    }
                }
                target.commit();
            } catch (SQLException | RuntimeException e) {
                for (Group group : groups) {
                    bindings.invalidate(group.binding().getTable());
                }
                throw e;
            }
            SyncResult result = new SyncResult();
            result.setRowsInserted(groups.stream().filter(g -> !g.delete())
                    .mapToLong(g -> g.rows().size()).sum());
            result.setRowsDeleted(groups.stream().filter(Group::delete)
                    .mapToLong(g -> g.rows().size()).sum());
            result.setTablesProcessed(groups.size());
            taskStore.recordBatchOutcome(project.getId(), result);
            poisonAttempts.clear();
            poisonSkipped.clear();
        }

        /** Clears per-record retry state after a successful delivery, including empty batches. */
        private void clearPoisonState() {
            poisonAttempts.clear();
            poisonSkipped.clear();
        }

        private boolean renewLease() {
            return ctx.renewLease();
        }

        private CdcTableBinding binding(Item item) throws SQLException {
            return bindings.resolve(item.event().table(), item.event().row(),
                    item.event().pk(), item.op() == ItemOp.UPSERT);
        }
    }
}
