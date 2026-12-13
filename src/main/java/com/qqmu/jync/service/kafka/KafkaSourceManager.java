package com.qqmu.jync.service.kafka;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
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

    /**
     * Attempts at one malformed record before it is skipped with an ERROR. The alternative is
     * retrying forever: a single poison message would stall every later offset.
     */
    private static final int POISON_SKIP_AFTER = 3;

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
        if (registration.thread().isAlive()) {
            // The worker may still be inside a target commit. Releasing the lease here would
            // let another node start a second consumer while this one writes; the worker's
            // own finally block closes it when the statement returns.
            log.warn("Kafka source consumer for project {} did not stop within 10s; keeping its"
                    + " lease until the in-flight statement returns", projectId);
            return;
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

    /** Drops per-project bookkeeping when the project is deleted; ids are not reused often,
     *  but a long-lived instance should not keep one stale generation per historical id. */
    public void evictProject(Long projectId) {
        stopGenerations.remove(projectId);
    }

    /** Cluster drain: stop consumers and refuse new starts until the process exits. */
    public void drain() {
        shuttingDown.set(true);
        for (Long projectId : new ArrayList<>(registry.keySet())) {
            ensureStopped(projectId);
        }
    }

    /**
     * Clears the consumer group's offsets for a Kafka source whose target changed, so the
     * next start replays the topic into the new target according to the initial-offset policy.
     * Best-effort: a broker refusal (e.g. another node still consuming) is logged by the
     * caller; the page-visible offset rows are removed regardless.
     */
    public void resetConsumerGroup(Project project) {
        SyncConfig config = contextFactory.parseConfig(project);
        String topic = requireTopic(config);
        String group = resolveGroupId(config, project.getId());
        clients.deleteConsumerGroupOffsets(sourceTarget(project), group, topic);
        offsets.deleteByProjectId(project.getId());
    }

    @EventListener(ContextClosedEvent.class)
    public void onShutdown() {
        drain();
    }

    private KafkaTarget sourceTarget(Project project) {
        Long id = project.getSourceKafkaId();
        KafkaTarget source = id == null ? null : kafkaTargets.findById(id).orElse(null);
        if (source == null
                || source.getMqTypeOrDefault() != com.qqmu.jync.model.MqType.KAFKA) {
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

    private record Group(CdcTableBinding binding, List<Map<String, Object>> rows,
                         boolean delete) {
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
        /** First offset of each partition in the latest poll, used to retry without loss. */
        private volatile Map<TopicPartition, Long> pollStartOffsets = Map.of();
        /**
         * Decode attempts per malformed record, plus records already skipped in the current
         * retry loop. Per record, not one shared slot: a batch can contain several poison
         * messages, and each must reach its own limit instead of resetting the other.
         */
        private final Map<String, Integer> poisonAttempts = new LinkedHashMap<>();
        private final Set<String> poisonSkipped = new java.util.LinkedHashSet<>();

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
            this.targets = new CdcTargetTransactionFactory(stats,
                    properties.getQueryTimeoutSeconds(),
                    redisTargets, redisWriter, null, properties::cdcApplyBatchSize, null, null);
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
                        // The batch was applied and committed; any skip state is stale.
                        poisonAttempts.clear();
                        poisonSkipped.clear();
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

        /**
         * Deterministic normalization failures (missing column, key cannot be built) are
         * retried with the same record; after three attempts skip that record so later
         * offsets can advance. The key is the event identity, since normalization happens
         * after the consumer record has been decoded.
         */
        private boolean skipNormalization(String table, Map<String, Object> pk,
                                          KafkaSourceFormatException e) {
            // TreeMap: the pk map's iteration order is the JSON field order, which two
            // equivalent events from different producers may not share; the poison counter
            // must track the identity, not the ordering.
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
            log.error("Kafka source project {}: skipping record of table {} after {}"
                    + " normalization failures ({}): {}", project.getId(), table, attempts,
                    e.messageKey(), e.getMessage());
            poisonAttempts.remove(key);
            poisonSkipped.add(key);
            return true;
        }

        private void pollOnce(KafkaConsumer<String, String> opened) throws Exception {
            ConsumerRecords<String, String> records = opened.poll(Duration.ofMillis(500));
            lastPollAt = Instant.now();
            if (records.isEmpty()) {
                return;
            }
            Map<TopicPartition, Long> starts = new LinkedHashMap<>();
            for (TopicPartition partition : records.partitions()) {
                starts.put(partition, records.records(partition).get(0).offset());
            }
            pollStartOffsets = starts;
            List<Item> items = new ArrayList<>();
            for (ConsumerRecord<String, String> record : records) {
                Optional<KafkaSourceEvent> decoded;
                try {
                    decoded = decoder.decode(record, config);
                    if (decoded.isPresent()) {
                        KafkaSourceEvent event = decoded.get();
                        bindings.checkSchema(event.schema(), event.table());
                        items.add(new Item(event, event.op() == KafkaSourceEvent.Op.DELETE
                                ? ItemOp.DELETE : ItemOp.UPSERT));
                    }
                } catch (KafkaSourceFormatException e) {
                    String key = record.topic() + "-" + record.partition()
                            + "@" + record.offset();
                    if (poisonSkipped.contains(key)) {
                        // Already skipped in this retry loop; another record is still failing.
                        continue;
                    }
                    int attempts = poisonAttempts.merge(key, 1, Integer::sum);
                    if (attempts < POISON_SKIP_AFTER) {
                        throw e;
                    }
                    // Skipping is deliberate after repeated deterministic failures; the
                    // alternative (seek back forever) keeps every later offset unapplied.
                    log.error("Kafka source project {}: skipping poison record {} after {}"
                                    + " attempts ({}): {}", project.getId(), key,
                            attempts, e.messageKey(), e.getMessage());
                    poisonAttempts.remove(key);
                    poisonSkipped.add(key);
                    continue;
                }
            }
            if (items.isEmpty()) {
                // Every record was filtered out by the project's table selection; there is
                // no target work to protect, so the group may advance.
                commitOffsets(opened, records);
                return;
            }
            long started = System.currentTimeMillis();
            // Resolve bindings and normalize every group BEFORE opening the target
            // transaction. Binding resolution may CREATE/ALTER the target table on its own
            // connection; doing that while a target transaction is already open can block on
            // that transaction's metadata lock (and on MySQL deadlock until timeout).
            List<Group> groups = new ArrayList<>();
            int index = 0;
            while (index < items.size()) {
                if (stopped.get()) {
                    return;
                }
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
                boolean delete = first.op() == ItemOp.DELETE;
                CdcTableBinding binding;
                try {
                    binding = binding(first);
                } catch (KafkaSourceFormatException e) {
                    if (delete && "error.project.kafkaSource.tableMissing"
                            .equals(e.messageKey())) {
                        // The table does not exist yet, so there is no row to delete; a later
                        // UPSERT in the same topic creates it. Skipping here keeps a
                        // delete-before-insert sequence from blocking the topic forever.
                        log.info("Skipping a Kafka DELETE for table {} on project {}:"
                                + " the target table does not exist yet", first.event().table(),
                                project.getId());
                        index = runEnd;
                        continue;
                    }
                    throw e;
                } catch (SQLException e) {
                    bindings.invalidate(first.event().table());
                    throw e;
                }
                // A producer rolling out a new column must not lose it just because the first
                // record of this run was written with the old layout: split the run where the
                // layout changes, so the new records get a re-read/extended binding.
                int end = index + 1;
                while (end < runEnd
                        && KafkaSourceTableBindings.covers(binding,
                                items.get(end).event().row())) {
                    end++;
                }
                List<Map<String, Object>> rows = new ArrayList<>(end - index);
                for (int i = index; i < end; i++) {
                    KafkaSourceEvent event = items.get(i).event();
                    try {
                        rows.add(delete ? bindings.normalizeKey(binding, event.row())
                                : bindings.normalize(binding, event.row()));
                    } catch (KafkaSourceFormatException e) {
                        // The event disagreed with the cached/read layout; rebuild it, and
                        // after repeated failures skip this record instead of looping.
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
            if (stopped.get()) {
                return;
            }
            if (groups.isEmpty()) {
                // Every group was a DELETE for a table that does not exist yet.
                commitOffsets(opened, records);
                return;
            }
            long upserts = 0;
            long deletes = 0;
            try (CdcTargetTransaction target = targets.open(project, ctx)) {
                for (Group group : groups) {
                    if (group.delete()) {
                        target.applyDeletes(group.binding(), group.rows());
                        deletes += group.rows().size();
                    } else {
                        target.applyUpserts(group.binding(), group.rows());
                        upserts += group.rows().size();
                    }
                }
                target.commit();
            } catch (SQLException | RuntimeException e) {
                // The target may have been dropped/changed under a cached binding. Rebuild
                // every binding on the retry so a missing table can be recreated instead of
                // failing against the same stale layout forever.
                for (Group group : groups) {
                    bindings.invalidate(group.binding().getTable());
                }
                throw e;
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
            taskStore.recordBatchOutcome(project.getId(), result);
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
                    // Kafka 4.x removed the single-partition overload; ask for the one-key set.
                    OffsetAndMetadata committed = opened.committed(java.util.Set.of(partition))
                            .get(partition);
                    if (committed != null) {
                        opened.seek(partition, committed.offset());
                        continue;
                    }
                    Long pollStart = pollStartOffsets.get(partition);
                    if (pollStart != null) {
                        // No committed offset yet: retry the exact records this poll read.
                        // Seeking to the log end here (LATEST) would discard a whole batch.
                        opened.seek(partition, pollStart);
                    } else if ("LATEST".equals(config.getKafkaSourceOffsetResetOrDefault())) {
                        opened.seekToEnd(List.of(partition));
                    } else {
                        opened.seekToBeginning(List.of(partition));
                    }
                }
            } catch (RuntimeException e) {
                // Without a successful seek the consumer would resume after the failed
                // records and silently skip them. Stop; the reconciler restarts from the
                // group's committed offsets.
                lastError = "could not seek to the committed offset: " + e.getMessage();
                log.warn("Could not seek the Kafka source consumer of project {}; stopping"
                        + " this consumer so a restart resumes from committed offsets: {}",
                        project.getId(), e.toString());
                stopped.set(true);
            }
        }

        private void fail(KafkaConsumer<String, String> opened, String messageKey,
                          String detail) {
            lastError = detail;
            log.warn("Kafka source project {} failed ({}): {}", project.getId(), messageKey,
                    detail);
            SyncResult result = new SyncResult();
            result.addError(messageKey + ": " + detail);
            taskStore.recordBatchOutcome(project.getId(), result);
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
                try {
                    current.wakeup();
                } catch (IllegalStateException e) {
                    // The worker's try-with-resources may have closed the consumer between the
                    // field read and this call; a closed consumer is already stopping, and an
                    // escaping exception would skip ensureStopped's interrupt/join/lock.close.
                    log.debug("Kafka source consumer already closed during stop: {}",
                            e.toString());
                }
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
