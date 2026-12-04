package com.qqmu.jync.service.kafka;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.context.annotation.Lazy;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.model.KafkaSourceOffset;
import com.qqmu.jync.model.KafkaTarget;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncSourceKind;
import com.qqmu.jync.model.SyncTargetKind;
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
 * Consumes Jync change events from a Kafka source topic and applies them to a JDBC or Redis
 * target.
 *
 * <p>One long-lived consumer per project, elected by the same {@code sync_task} lease the CDC
 * consumers use, so two cluster nodes never split a project's partitions between them. The
 * consumer group is the resume point: offsets are committed only AFTER the target transaction
 * commits, which makes delivery at-least-once on a crash between the two.
 *
 * <p>This is not Jync's internal event transport. It exists so a business topic can be
 * replayed into a database/cache with the same target appliers CDC uses.
 */
@Slf4j
@Service
public class KafkaSourceManager {

    private final SyncContextFactory contextFactory;
    private final SyncLockService lockService;
    private final SyncTaskStore taskStore;
    private final KafkaTargetRepository kafkaTargets;
    private final KafkaClients clients;
    private final KafkaSourceDecoder decoder;
    private final KafkaSourceOffsetRepository offsets;
    private final SyncProperties properties;
    private final RedisTargetService redisTargets;
    private final RedisProjectionWriter redisWriter;

    private final Map<Long, Registration> registry = new ConcurrentHashMap<>();
    /** Bumped by every stop, so a start that was mid-connect cannot revive a stopped project. */
    private final Map<Long, Long> stopGenerations = new ConcurrentHashMap<>();
    private final AtomicBoolean shuttingDown = new AtomicBoolean();

    public KafkaSourceManager(SyncContextFactory contextFactory, SyncLockService lockService,
                              SyncTaskStore taskStore, KafkaTargetRepository kafkaTargets,
                              KafkaClients clients, KafkaSourceDecoder decoder,
                              KafkaSourceOffsetRepository offsets, SyncProperties properties,
                              @Lazy RedisTargetService redisTargets,
                              @Lazy RedisProjectionWriter redisWriter) {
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

    /** Called by start/startup/reconcile; idempotent and non-blocking on I/O under the lock. */
    public void ensureStarted(Project project) {
        if (project.getSourceKindOrDefault() != SyncSourceKind.KAFKA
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
            log.warn("Could not ensure the sync-task row for Kafka source project {}: {}",
                    projectId, e.getMessage());
        }
        SyncLockService.LockHandle lock = lockService.tryAcquireForDaemon(
                projectId, properties.getCdc().getLockTtlMs());
        if (lock == null) {
            log.info("Kafka source project {} is consumed by another node; skipping here",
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
            ConsumerWorker worker = new ConsumerWorker(project, config, source, ctx, lock);
            synchronized (this) {
                if (shuttingDown.get() || registry.containsKey(projectId)
                        || stopGenerations.getOrDefault(projectId, 0L) != stopGeneration) {
                    lock.close();
                    return;
                }
                Thread thread = new Thread(worker, "jync-kafka-source-" + projectId);
                thread.setDaemon(true);
                registry.put(projectId, new Registration(worker, thread, lock));
                thread.start();
            }
            log.info("Kafka source consumer for project {} started on {} (topic {}, group {})",
                    projectId, lock.owner(), config.getKafkaSourceTopic(),
                    worker.groupId());
        } catch (RuntimeException e) {
            lock.close();
            log.warn("Could not start the Kafka source consumer for project {}: {}",
                    projectId, e.getMessage());
            throw e;
        }
    }

    /** The worker removes its own registration when the thread ends on its own. */
    private void workerExited(Long projectId, ConsumerWorker worker) {
        synchronized (this) {
            Registration registration = registry.get(projectId);
            if (registration != null && registration.worker() == worker) {
                registry.remove(projectId);
                registration.lock().close();
            }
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
        registration.worker().stop();
        registration.thread().interrupt();
        try {
            registration.thread().join(10_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        registration.lock().close();
        log.info("Kafka source consumer for project {} stopped", projectId);
    }

    public boolean isRunning(Long projectId) {
        return registry.containsKey(projectId);
    }

    /** Lightweight page snapshot; null when this node does not run the project. */
    public Status status(Long projectId) {
        Registration registration = registry.get(projectId);
        if (registration == null) {
            return null;
        }
        return registration.worker().status();
    }

    public List<KafkaSourceOffset> offsets(Long projectId) {
        return offsets.findByProjectIdOrderByTopicAscPartitionAsc(projectId);
    }

    @EventListener(ContextClosedEvent.class)
    public void onShutdown() {
        shuttingDown.set(true);
        for (Long projectId : new ArrayList<>(registry.keySet())) {
            ensureStopped(projectId);
        }
    }

    private KafkaTarget sourceTarget(Project project) {
        Long id = project.getSourceKafkaId();
        KafkaTarget source = id == null ? null : kafkaTargets.findById(id).orElse(null);
        if (source == null) {
            throw new IllegalStateException("error.project.kafkaSource.target.required");
        }
        return source;
    }

    public record Status(boolean running, String topic, String groupId, Instant lastPollAt,
                         String lastError) {
    }

    private record Registration(ConsumerWorker worker, Thread thread,
                                SyncLockService.LockHandle lock) {
    }

    private enum ItemOp {
        UPSERT,
        DELETE
    }

    private record Item(KafkaSourceEvent event, ItemOp op) {
    }

    /** One consumer thread; failures seek back to the committed group position and retry. */
    private final class ConsumerWorker implements Runnable {

        private final Project project;
        private final SyncConfig config;
        private final KafkaTarget source;
        private final SyncContext ctx;
        private final SyncLockService.LockHandle lock;
        private final CdcTargetTransactionFactory targets;
        private final KafkaSourceTableBindings bindings;
        private final String topic;
        private final String groupId;
        private final AtomicBoolean stopped = new AtomicBoolean();
        private volatile KafkaConsumer<String, String> consumer;
        private volatile Instant lastPollAt;
        private volatile String lastError;

        private ConsumerWorker(Project project, SyncConfig config, KafkaTarget source,
                               SyncContext ctx, SyncLockService.LockHandle lock) {
            this.project = project;
            this.config = config;
            this.source = source;
            this.ctx = ctx;
            this.lock = lock;
            this.topic = requireTopic(config);
            this.groupId = resolveGroupId(config, project.getId());
            CdcRuntimeStats stats = new CdcRuntimeStats();
            this.targets = new CdcTargetTransactionFactory(stats, 0,
                    redisTargets, redisWriter, null, properties::getBatchSize, null, null);
            this.bindings = new KafkaSourceTableBindings(ctx, config);
        }

        private String groupId() {
            return groupId;
        }

        @Override
        public void run() {
            long backoffMs = 1_000L;
            try (KafkaConsumer<String, String> opened = clients.consumer(source, groupId,
                    config.getKafkaSourceOffsetResetOrDefault())) {
                consumer = opened;
                opened.subscribe(List.of(topic));
                taskStore.markCdcRunning(project.getId());
                while (!stopped.get()) {
                    try {
                        pollOnce(opened);
                        lastError = null;
                        backoffMs = 1_000L;
                    } catch (WakeupException e) {
                        if (stopped.get()) {
                            break;
                        }
                        throw e;
                    } catch (KafkaSourceFormatException e) {
                        fail(opened, e.messageKey(), e.getMessage());
                    } catch (Exception e) {
                        lastError = e.getMessage() == null ? e.toString() : e.getMessage();
                        fail(opened, "error.project.kafkaSource.apply.failed", lastError);
                    }
                    if (stopped.get()) {
                        break;
                    }
                    if (!lock.renew()) {
                        log.warn("Kafka source project {} lost its lease; stopping this consumer",
                                project.getId());
                        break;
                    }
                    if (lastError != null) {
                        seekToCommitted(opened);
                        sleep(backoffMs);
                        backoffMs = Math.min(30_000L, backoffMs * 2);
                    }
                }
            } catch (WakeupException e) {
                // stop() woke the poll; the loop is done.
            } catch (RuntimeException e) {
                log.warn("Kafka source consumer for project {} stopped: {}",
                        project.getId(), e.getMessage());
            } finally {
                lock.close();
                consumer = null;
                workerExited(project.getId(), this);
            }
        }

        private void pollOnce(KafkaConsumer<String, String> opened) throws Exception {
            ConsumerRecords<String, String> records = opened.poll(Duration.ofMillis(500));
            lastPollAt = Instant.now();
            if (records.isEmpty()) {
                return;
            }
            List<Item> items = new ArrayList<>();
            for (ConsumerRecord<String, String> record : records) {
                Optional<KafkaSourceEvent> decoded = decoder.decode(record, config);
                decoded.ifPresent(event -> items.add(new Item(event,
                        event.op() == KafkaSourceEvent.Op.DELETE
                                ? ItemOp.DELETE : ItemOp.UPSERT)));
            }
            if (items.isEmpty()) {
                // Every record was filtered out by the project's table selection; there is
                // no target work to protect, so the group may advance.
                commitOffsets(opened, records);
                return;
            }
            long started = System.currentTimeMillis();
            long upserts = 0;
            long deletes = 0;
            try (CdcTargetTransaction target = targets.open(project, ctx)) {
                int index = 0;
                while (index < items.size()) {
                    Item first = items.get(index);
                    int end = index + 1;
                    while (end < items.size()) {
                        Item next = items.get(end);
                        if (!next.op().equals(first.op())
                                || !next.event().table().equalsIgnoreCase(
                                        first.event().table())) {
                            break;
                        }
                        end++;
                    }
                    boolean delete = first.op() == ItemOp.DELETE;
                    CdcTableBinding binding;
                    try {
                        binding = binding(first);
                    } catch (KafkaSourceFormatException e) {
                        if (delete && "error.project.kafkaSource.tableMissing"
                                .equals(e.messageKey())) {
                            // The table does not exist yet, so there is no row to delete; a
                            // later UPSERT in the same topic creates it. Skipping here keeps
                            // a delete-before-insert sequence from blocking the topic forever.
                            log.info("Skipping a Kafka DELETE for table {} on project {}:"
                                    + " the target table does not exist yet", first.event().table(),
                                    project.getId());
                            index = end;
                            continue;
                        }
                        throw e;
                    }
                    List<Map<String, Object>> rows = new ArrayList<>(end - index);
                    try {
                        for (int i = index; i < end; i++) {
                            KafkaSourceEvent event = items.get(i).event();
                            rows.add(delete ? bindings.normalizeKey(binding, event.row())
                                    : bindings.normalize(binding, event.row()));
                        }
                        if (delete) {
                            target.applyDeletes(binding, rows);
                            deletes += rows.size();
                        } else {
                            target.applyUpserts(binding, rows);
                            upserts += rows.size();
                        }
                    } catch (SQLException | KafkaSourceFormatException e) {
                        // A dropped target table is rebuilt on the retry; do not keep applying
                        // later groups against the stale binding.
                        bindings.invalidate(first.event().table());
                        throw e;
                    }
                    index = end;
                }
                target.commit();
            }
            // The target transaction is committed: only now may the consumer group advance.
            // A crash in between replays this poll against idempotent upserts/deletes.
            commitOffsets(opened, records);
            SyncResult result = new SyncResult();
            result.setRowsInserted(upserts);
            result.setRowsDeleted(deletes);
            result.setTablesProcessed((int) items.stream()
                    .map(item -> item.event().table().toUpperCase(java.util.Locale.ROOT))
                    .distinct().count());
            result.setDurationMs(System.currentTimeMillis() - started);
            taskStore.recordOutcome(project.getId(), result);
        }

        private CdcTableBinding binding(Item item) throws SQLException {
            return bindings.resolve(item.event().table(), item.event().row(),
                    item.event().pk(), item.op() == ItemOp.UPSERT);
        }

        private void commitOffsets(KafkaConsumer<String, String> opened,
                                   ConsumerRecords<String, String> records) {
            Map<TopicPartition, OffsetAndMetadata> commits = new LinkedHashMap<>();
            List<KafkaSourceOffset> rows = new ArrayList<>();
            for (TopicPartition partition : records.partitions()) {
                List<ConsumerRecord<String, String>> list = records.records(partition);
                long next = list.get(list.size() - 1).offset() + 1;
                commits.put(partition, new OffsetAndMetadata(next));
                KafkaSourceOffset row = offsets
                        .findByProjectIdAndTopicAndPartition(project.getId(),
                                partition.topic(), partition.partition())
                        .orElseGet(KafkaSourceOffset::new);
                row.setProjectId(project.getId());
                row.setTopic(partition.topic());
                row.setPartition(partition.partition());
                row.setOffset(next);
                rows.add(row);
            }
            // Target rows are already committed; committing here is the at-least-once point
            // (a crash between the two replays this poll, and the target writes are idempotent).
            opened.commitSync(commits);
            offsets.saveAll(rows);
        }

        private void seekToCommitted(KafkaConsumer<String, String> opened) {
            try {
                for (TopicPartition partition : opened.assignment()) {
                    OffsetAndMetadata committed = opened.committed(partition);
                    if (committed != null) {
                        opened.seek(partition, committed.offset());
                    } else if ("LATEST".equals(config.getKafkaSourceOffsetResetOrDefault())) {
                        opened.seekToEnd(List.of(partition));
                    } else {
                        opened.seekToBeginning(List.of(partition));
                    }
                }
            } catch (RuntimeException e) {
                log.debug("Could not seek the Kafka source consumer of project {}: {}",
                        project.getId(), e.toString());
            }
        }

        private void fail(KafkaConsumer<String, String> opened, String messageKey,
                          String detail) {
            lastError = detail;
            log.warn("Kafka source project {} failed ({}): {}", project.getId(), messageKey,
                    detail);
            SyncResult result = new SyncResult();
            result.addError(messageKey + ": " + detail);
            taskStore.recordOutcome(project.getId(), result);
        }

        private void sleep(long millis) {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                stopped.set(true);
            }
        }

        private void stop() {
            stopped.set(true);
            KafkaConsumer<String, String> current = consumer;
            if (current != null) {
                current.wakeup();
            }
        }

        private Status status() {
            return new Status(!stopped.get(), topic, groupId, lastPollAt, lastError);
        }
    }

    private static String requireTopic(SyncConfig config) {
        String topic = config.getKafkaSourceTopic();
        if (topic == null || topic.isBlank()) {
            throw new IllegalStateException("error.project.kafkaSource.topic.required");
        }
        return topic.trim();
    }

    static String resolveGroupId(SyncConfig config, Long projectId) {
        String configured = config.getKafkaSourceConsumerGroup();
        return configured == null || configured.isBlank()
                ? "jync-project-" + projectId : configured.trim();
    }
}
